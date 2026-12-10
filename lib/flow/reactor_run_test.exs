defmodule Ariadne.Flow.ReactorRunTest do
  use ExUnit.Case, async: true
  import ExUnit.CaptureLog
  alias Ariadne.Flow.Envelope
  alias Ariadne.Flow.ReactorError
  alias Ariadne.Flow.ReactorRun
  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Test.Gwt.Helpers

  defmodule CountEvent do
    @derive Ariadne.Flow.Event
    defstruct count: 1

    def tags(%{count: count}), do: ["count:#{count}"]
  end

  defmodule UnrelatedEvent do
    @derive Ariadne.Flow.Event
    defstruct []

    def tags(_), do: []
  end

  defmodule Recorder do
    alias Ariadne.Flow.Reactor
    alias Ariadne.Flow.ReactorRunTest.CountEvent

    def reactor(name, attrs \\ %{}) do
      Reactor.new(
        Map.merge(%{name: name, filter: %{types: [CountEvent]}}, attrs),
        fn event, metadata ->
          send(Process.get(:inbox), {:got, name, event, metadata})
          :ok
        end
      )
    end
  end

  defmodule CountsReactor do
    alias Ariadne.Flow.ReactorRunTest.Recorder
    def reactor, do: Recorder.reactor("counts")
  end

  defmodule AlphaReactor do
    alias Ariadne.Flow.ReactorRunTest.Recorder
    def reactor, do: Recorder.reactor("alpha")
  end

  defmodule BetaReactor do
    alias Ariadne.Flow.ReactorRunTest.Recorder
    def reactor, do: Recorder.reactor("beta")
  end

  defmodule SyncReactor do
    alias Ariadne.Flow.ReactorRunTest.Recorder
    def reactor, do: Recorder.reactor("sync", %{sync: true})
  end

  defmodule RejectsZeroReactor do
    alias Ariadne.Flow.Reactor
    alias Ariadne.Flow.ReactorRunTest.CountEvent

    def reactor do
      Reactor.new(%{name: "rejects-zero", filter: %{types: [CountEvent]}}, fn
        %CountEvent{count: 0}, _metadata -> {:error, :zero_not_allowed}
        _event, _metadata -> :ok
      end)
    end
  end

  defmodule AcceptsAllReactor do
    alias Ariadne.Flow.Reactor
    alias Ariadne.Flow.ReactorRunTest.CountEvent

    def reactor do
      Reactor.new(%{name: "rejects-zero", filter: %{types: [CountEvent]}}, fn
        _event, _metadata -> :ok
      end)
    end
  end

  defmodule ResultReactor do
    alias Ariadne.Flow.Reactor
    alias Ariadne.Flow.ReactorRunTest.CountEvent

    def reactor do
      Reactor.new(%{name: "results", filter: %{types: [CountEvent]}}, fn
        %CountEvent{count: 0}, _metadata -> {:error, :zero_not_allowed}
        %CountEvent{count: count}, _metadata when rem(count, 2) == 1 -> {:ok, {:odd, count}}
        _event, _metadata -> :ok
      end)
    end
  end

  defmodule RaisesAtZeroReactor do
    alias Ariadne.Flow.Reactor
    alias Ariadne.Flow.ReactorRunTest.CountEvent

    def reactor do
      Reactor.new(%{name: "raises-at-zero", filter: %{types: [CountEvent]}}, fn
        %CountEvent{count: 0}, _metadata -> raise "zero"
        _event, _metadata -> :ok
      end)
    end
  end

  defmodule ScopeReactor do
    alias Ariadne.Flow.Reactor
    alias Ariadne.Flow.ReactorRunTest.CountEvent

    def reactor do
      Reactor.new(%{name: "scope", filter: %{types: [CountEvent]}}, fn event, _metadata ->
        send(Process.get(:inbox), {:handled_under, Process.get(:event_scope), event})
        :ok
      end)
    end
  end

  defmodule GatedReactor do
    alias Ariadne.Flow.Reactor
    alias Ariadne.Flow.ReactorRunTest.CountEvent

    def reactor do
      Reactor.new(%{name: "gated", filter: %{types: [CountEvent]}}, fn event, metadata ->
        pass_gate()
        send(Process.get(:inbox), {:got, "gated", event, metadata})
        :ok
      end)
    end

    defp pass_gate do
      case Process.delete(:gate) do
        nil -> :ok
        gate -> hold(gate)
      end
    end

    defp hold(gate) do
      send(gate, {:gated, self()})

      receive do
        :open -> :ok
      end
    end
  end

  # Module reactors cannot close over the test pid, so they report back through the
  # :inbox of the process their handler runs in — the one driving the store.
  defp inbox_store do
    Process.put(:inbox, self())

    Store.InMemory.init()
  end

  defp run(reactor_module, attrs \\ %{}) do
    ReactorRun.new(Map.merge(%{reactor: reactor_module}, attrs))
  end

  describe "new/1" do
    test "builds a storeless run from a reactor module alone" do
      assert %ReactorRun{reactor: CountsReactor, metadata: %{}} =
               ReactorRun.new(%{reactor: CountsReactor})
    end

    test "carries the dispatch metadata it is given" do
      assert %ReactorRun{metadata: %{"tenant_id" => "acme"}} =
               ReactorRun.new(%{reactor: CountsReactor, metadata: %{"tenant_id" => "acme"}})
    end
  end

  describe "sync?/1" do
    test "reads the sync intent off the run's reactor" do
      assert ReactorRun.sync?(run(SyncReactor))
      refute ReactorRun.sync?(run(CountsReactor))
    end
  end

  describe "name/1" do
    test "reads the checkpoint name off the run's reactor" do
      assert ReactorRun.name(run(CountsReactor)) == "counts"
    end
  end

  describe "dump/1 and load/1" do
    test "dumps a run to a store-free, string-keyed payload and loads it back" do
      reactor_run = run(CountsReactor, %{metadata: %{"tenant_id" => "acme"}})

      assert %{
               "reactor" => "Elixir.Ariadne.Flow.ReactorRunTest.CountsReactor",
               "metadata" => %{"tenant_id" => "acme"}
             } = payload = ReactorRun.dump(reactor_run)

      refute Map.has_key?(payload, "store")
      assert ReactorRun.load(payload) == reactor_run
    end

    # Where a run resumes is the reactor's checkpoint, written before the run was ever
    # handed anywhere — so a worker needs nothing from the dispatch but which reactor to run.
    test "carries no resume position, the checkpoint being the only one there is" do
      payload = ReactorRun.dump(run(SyncReactor))

      assert Map.keys(payload) == ["metadata", "reactor"]
    end

    test "loads a payload carrying extra keys, so a worker can pass its whole job args" do
      payload =
        CountsReactor
        |> run()
        |> ReactorRun.dump()
        |> Map.merge(%{"store" => %{"module" => "x"}, "sync" => false, "tenant_id" => "acme"})

      assert %ReactorRun{reactor: CountsReactor} = ReactorRun.load(payload)
    end

    test "loads a metadata-less payload with empty metadata" do
      payload =
        CountsReactor
        |> run()
        |> ReactorRun.dump()
        |> Map.delete("metadata")

      assert %ReactorRun{reactor: CountsReactor, metadata: %{}} = ReactorRun.load(payload)
    end
  end

  describe "execute/2" do
    test "drives the reactor against the store supplied at execution time" do
      store = inbox_store()
      Store.append(store, [count_store_event(1)])

      assert :ok = ReactorRun.execute(run(CountsReactor), store)

      assert_received {:got, "counts", %CountEvent{count: 1}, _}
    end

    test "delivers deserialized events to the reactor handler in order" do
      store = inbox_store()
      Store.append(store, [count_store_event(1), count_store_event(2)])

      assert :ok = ReactorRun.execute(run(CountsReactor), store)

      assert_received {:got, "counts", %CountEvent{count: 1},
                       %{created_at: %DateTime{}, position: first_position}}

      assert_received {:got, "counts", %CountEvent{count: 2},
                       %{created_at: %DateTime{}, position: second_position}}

      assert first_position < second_position
    end

    test "skips events that do not match the reactor filter" do
      store = inbox_store()

      Store.append(store, [
        unrelated_store_event(),
        count_store_event(7),
        unrelated_store_event()
      ])

      assert :ok = ReactorRun.execute(run(CountsReactor), store)

      assert_received {:got, "counts", %CountEvent{count: 7}, _}
      refute_received {:got, "counts", %UnrelatedEvent{}, _}
    end

    test "processes newly appended events on a subsequent run" do
      store = inbox_store()
      Store.append(store, [count_store_event(1)])

      assert :ok = ReactorRun.execute(run(CountsReactor), store)
      assert_received {:got, "counts", %CountEvent{count: 1}, _}

      Store.append(store, [count_store_event(2)])

      assert :ok = ReactorRun.execute(run(CountsReactor), store)
      assert_received {:got, "counts", %CountEvent{count: 2}, _}
    end

    test "does not reprocess events after draining" do
      store = inbox_store()
      Store.append(store, [count_store_event(1)])

      assert :ok = ReactorRun.execute(run(CountsReactor), store)
      assert_received {:got, "counts", %CountEvent{count: 1}, _}

      assert :ok = ReactorRun.execute(run(CountsReactor), store)
      refute_received {:got, "counts", _, _}
    end

    test "isolates positions across reactor names" do
      store = inbox_store()
      Store.append(store, [count_store_event(1)])

      assert :ok = ReactorRun.execute(run(AlphaReactor), store)
      assert :ok = ReactorRun.execute(run(BetaReactor), store)

      assert_received {:got, "alpha", %CountEvent{count: 1}, _}
      assert_received {:got, "beta", %CountEvent{count: 1}, _}
    end

    test "halts at the first handler error and resumes once the failure is fixed" do
      store = inbox_store()

      Store.append(store, [
        count_store_event(1),
        count_store_event(0),
        count_store_event(2)
      ])

      assert {:error,
              %ReactorError{
                failures: [%{name: "rejects-zero", position: position, reason: :zero_not_allowed}]
              }} =
               ReactorRun.execute(run(RejectsZeroReactor), store)

      assert is_integer(position)

      assert :ok = ReactorRun.execute(run(AcceptsAllReactor), store)
    end

    test "resumes from the reactor's checkpoint, skipping the events before it" do
      store = inbox_store()

      Store.append(store, [
        count_store_event(1),
        count_store_event(2),
        count_store_event(3)
      ])

      Store.init_checkpoints(store, [%{name: "counts", position: 2}])

      assert :ok = ReactorRun.execute(run(CountsReactor), store)

      assert_received {:got, "counts", %CountEvent{count: 3}, _}
      refute_received {:got, "counts", _, _}
    end

    # The run says which reactor to advance and nothing about where from, so a run kept
    # around and executed twice cannot drag a checkpoint back to where it was built.
    test "picks up where the last run left off, however old the run is" do
      store = inbox_store()
      Store.append(store, [count_store_event(1), count_store_event(2)])
      Store.init_checkpoints(store, [%{name: "counts", position: 1}])

      reactor_run = run(CountsReactor)

      assert :ok = ReactorRun.execute(reactor_run, store)
      assert_received {:got, "counts", %CountEvent{count: 2}, _}
      refute_received {:got, "counts", %CountEvent{count: 1}, _}

      Store.append(store, [count_store_event(3)])

      assert :ok = ReactorRun.execute(reactor_run, store)
      assert_received {:got, "counts", %CountEvent{count: 3}, _}
      refute_received {:got, "counts", %CountEvent{count: 2}, _}
    end

    test "drives across batch boundaries until fully drained" do
      store = inbox_store()
      total = 105
      Store.append(store, for(n <- 1..total, do: count_store_event(n)))

      assert :ok = ReactorRun.execute(run(CountsReactor), store)

      Enum.each(1..total, fn _ -> assert_received {:got, "counts", _, _} end)
      refute_received {:got, "counts", _, _}
    end

    test "executes a run rebuilt from its payload" do
      store = inbox_store()
      Store.append(store, [count_store_event(1), count_store_event(2)])

      reactor_run =
        CountsReactor
        |> run()
        |> ReactorRun.dump()
        |> ReactorRun.load()

      assert :ok = ReactorRun.execute(reactor_run, store)

      assert_received {:got, "counts", %CountEvent{count: 1}, _}
      assert_received {:got, "counts", %CountEvent{count: 2}, _}
    end
  end

  describe "execute/3 with :when_busy" do
    test "returns busy without handling an event when asked to and another run holds the reactor" do
      store = inbox_store()
      Store.append(store, [count_store_event(1)])
      test_pid = self()
      holder = Task.async(fn -> gated_run(store, test_pid) end)
      assert_receive {:gated, gated_pid}

      assert :busy = ReactorRun.execute(run(GatedReactor), store, when_busy: :return)
      refute_received {:got, "gated", _, _}

      send(gated_pid, :open)
      assert :ok = Task.await(holder)
    end

    test "waits for another run holding the reactor by default" do
      store = inbox_store()
      Store.append(store, [count_store_event(1)])
      test_pid = self()
      holder = Task.async(fn -> gated_run(store, test_pid) end)
      assert_receive {:gated, gated_pid}

      waiter = Task.async(fn -> ReactorRun.execute(run(GatedReactor), store) end)
      assert Task.yield(waiter, 50) == nil

      send(gated_pid, :open)
      assert :ok = Task.await(holder)
      assert :ok = Task.await(waiter)
    end

    test "ends a run that lost the reactor after committing an event as ok, reporting that event to the hook" do
      store = inbox_store()

      {:ok, %{events: events}} = Store.append(store, Enum.map(1..3, &count_store_event/1))
      [first, second, third] = Enum.map(events, & &1.position)
      test_pid = self()

      gated =
        Task.async(fn ->
          Process.put(:inbox, test_pid)
          Process.put(:gate, test_pid)

          ReactorRun.execute(run(GatedReactor), store,
            when_busy: :return,
            after_reactor_run: report_after_run_to(test_pid)
          )
        end)

      assert_receive {:gated, gated_pid}

      waiting =
        Task.async(fn ->
          Process.put(:inbox, test_pid)
          ReactorRun.execute(run(GatedReactor), store)
        end)

      refute_receive {:got, "gated", _, _}, 50
      send(gated_pid, :open)

      assert :ok = Task.await(gated)
      assert :ok = Task.await(waiting)

      assert_received {:after_run, GatedReactor,
                       %{checkpoint: ^first, results: [%{position: ^first}]}}

      refute_received {:after_run, _, _}

      assert [first, second, third] == received_positions("gated")
      assert Store.checkpoint(store, "gated") == third
    end

    test "refuses a when_busy that is neither :wait nor :return" do
      store = inbox_store()

      assert_raise ArgumentError, ~r/:when_busy/, fn ->
        ReactorRun.execute(run(CountsReactor), store, when_busy: :skip)
      end
    end
  end

  describe "execute/3 with :around_event" do
    test "handles each event inside around_event, which is handed that event's envelope" do
      store = inbox_store()
      Store.append(store, [count_store_event(1)], metadata: %{"trace_id" => "first"})
      Store.append(store, [count_store_event(2)], metadata: %{"trace_id" => "second"})

      assert :ok =
               ReactorRun.execute(run(ScopeReactor), store, around_event: &scope_from_trace_id/2)

      assert_received {:handled_under, "first", %CountEvent{count: 1}}
      assert_received {:handled_under, "second", %CountEvent{count: 2}}
    end

    test "reports the failure of a handler it ran inside around_event" do
      store = inbox_store()
      Store.append(store, [count_store_event(1), count_store_event(0)])

      assert {:error,
              %ReactorError{failures: [%{name: "rejects-zero", reason: :zero_not_allowed}]}} =
               ReactorRun.execute(run(RejectsZeroReactor), store,
                 around_event: fn _envelope, handle -> handle.() end
               )
    end

    test "refuses an around_event that is not a function of the envelope and the handling" do
      store = inbox_store()

      assert_raise ArgumentError, ~r/:around_event/, fn ->
        ReactorRun.execute(run(CountsReactor), store, around_event: fn -> :ok end)
      end
    end
  end

  describe "execute/3 with :after_reactor_run" do
    test "hands the hook the reactor, its saved checkpoint and each event's envelope, position and result in order" do
      store = inbox_store()
      {:ok, %{events: events}} = Store.append(store, Enum.map(1..3, &count_store_event/1))
      [first, second, third] = Enum.map(events, & &1.position)

      assert :ok =
               ReactorRun.execute(run(ResultReactor), store,
                 after_reactor_run: report_after_run()
               )

      assert_received {:after_run, ResultReactor, %{checkpoint: ^third, results: results}}

      assert [
               %{
                 envelope: %Envelope{event: %CountEvent{count: 1}},
                 position: ^first,
                 result: {:odd, 1}
               },
               %{
                 envelope: %Envelope{event: %CountEvent{count: 2}},
                 position: ^second,
                 result: nil
               },
               %{
                 envelope: %Envelope{event: %CountEvent{count: 3}},
                 position: ^third,
                 result: {:odd, 3}
               }
             ] = results

      refute_received {:after_run, _, _}
    end

    test "hands the hook the same results Gwt hands an ok case's then" do
      store = inbox_store()

      Store.append(store, [
        count_store_event(1),
        unrelated_store_event(),
        count_store_event(2),
        count_store_event(3)
      ])

      ReactorRun.execute(run(ResultReactor), store, after_reactor_run: report_after_run())
      assert_received {:after_run, ResultReactor, %{results: run_results}}

      Helpers.run_ok(
        ResultReactor.reactor(),
        Helpers.given([
          %CountEvent{count: 1},
          %UnrelatedEvent{},
          %CountEvent{count: 2},
          %CountEvent{count: 3}
        ]),
        fn %{results: gwt_results} -> send(self(), {:gwt_results, gwt_results}) end
      )

      assert_received {:gwt_results, gwt_results}
      assert event_results(gwt_results) == event_results(run_results)
    end

    test "calls the hook once per consumed batch with that batch's checkpoint" do
      store = inbox_store()
      {:ok, %{events: events}} = Store.append(store, Enum.map(1..101, &count_store_event/1))
      positions = Enum.map(events, & &1.position)

      assert :ok =
               ReactorRun.execute(run(ResultReactor), store,
                 after_reactor_run: report_after_run()
               )

      first_checkpoint = Enum.at(positions, 99)
      last_checkpoint = List.last(positions)

      assert_received {:after_run, ResultReactor,
                       %{checkpoint: ^first_checkpoint, results: first_results}}

      assert_received {:after_run, ResultReactor,
                       %{
                         checkpoint: ^last_checkpoint,
                         results: [%{position: ^last_checkpoint, result: {:odd, 101}}]
                       }}

      assert Enum.map(first_results, & &1.position) == Enum.take(positions, 100)
    end

    test "does not call the hook when the run processed no event" do
      store = inbox_store()
      Store.append(store, [unrelated_store_event()])

      assert :ok =
               ReactorRun.execute(run(ResultReactor), store,
                 after_reactor_run: report_after_run()
               )

      refute_received {:after_run, _, _}
    end

    test "hands the hook the events committed before a failing one" do
      store = inbox_store()

      {:ok, %{events: [first, second, _failing, _after]}} =
        Store.append(store, Enum.map([1, 2, 0, 3], &count_store_event/1))

      first_position = first.position
      second_position = second.position

      assert {:error, %ReactorError{}} =
               ReactorRun.execute(run(ResultReactor), store,
                 after_reactor_run: report_after_run()
               )

      assert_received {:after_run, ResultReactor,
                       %{
                         checkpoint: ^second_position,
                         results: [
                           %{position: ^first_position, result: {:odd, 1}},
                           %{position: ^second_position, result: nil}
                         ]
                       }}
    end

    test "hands the hook the events committed before a raising one, then raises the handler's own exception" do
      store = inbox_store()

      {:ok, %{events: [first, second, _raising, _after]}} =
        Store.append(store, Enum.map([1, 2, 0, 3], &count_store_event/1))

      first_position = first.position
      second_position = second.position

      stacktrace =
        raised_stacktrace(fn ->
          ReactorRun.execute(run(RaisesAtZeroReactor), store,
            after_reactor_run: report_after_run()
          )
        end)

      assert Enum.any?(stacktrace, &match?({RaisesAtZeroReactor, _, _, _}, &1))

      assert_received {:after_run, RaisesAtZeroReactor,
                       %{
                         checkpoint: ^second_position,
                         results: [%{position: ^first_position}, %{position: ^second_position}]
                       }}

      assert Store.checkpoint(store, "raises-at-zero") == second_position
    end

    test "does not call the hook when the handler raises at the first event" do
      store = inbox_store()
      Store.append(store, Enum.map([0, 1], &count_store_event/1))

      assert_raise RuntimeError, "zero", fn ->
        ReactorRun.execute(run(RaisesAtZeroReactor), store, after_reactor_run: report_after_run())
      end

      refute_received {:after_run, _, _}
    end

    test "does not call the hook for a run raising inside a caller's transaction, whose events roll back with it" do
      store = inbox_store()
      Store.append(store, Enum.map([1, 0], &count_store_event/1))

      assert_raise RuntimeError, "zero", fn ->
        Store.transaction(store, fn ->
          ReactorRun.execute(run(RaisesAtZeroReactor), store,
            after_reactor_run: report_after_run()
          )
        end)
      end

      refute_received {:after_run, _, _}
      assert Store.checkpoint(store, "raises-at-zero") == nil
    end

    test "reports a raising hook and carries on, the batch it reported on checkpointed" do
      store = inbox_store()
      {:ok, %{events: events}} = Store.append(store, Enum.map(1..2, &count_store_event/1))
      last_position = List.last(events).position
      raising_hook = fn _reactor_module, _run -> raise "hook broke" end
      attach_after_run_failure()

      log =
        capture_log(fn ->
          assert :ok =
                   ReactorRun.execute(run(ResultReactor), store, after_reactor_run: raising_hook)
        end)

      assert log =~ "hook broke"

      assert_received {:after_run_failure, %{system_time: _},
                       %{
                         reactor: ResultReactor,
                         position: ^last_position,
                         kind: :error,
                         reason: %RuntimeError{message: "hook broke"}
                       }}

      assert Store.checkpoint(store, "results") == last_position
    end

    test "refuses an after_reactor_run that is not a function of two arguments" do
      store = inbox_store()

      for after_reactor_run <- [fn _run -> :ok end, fn _module, _position, _results -> :ok end] do
        assert_raise ArgumentError, ~r/:after_reactor_run/, fn ->
          ReactorRun.execute(run(CountsReactor), store, after_reactor_run: after_reactor_run)
        end
      end
    end
  end

  defp attach_after_run_failure do
    handler = "after-run-failure-test-#{inspect(self())}"
    test_pid = self()

    :ok =
      :telemetry.attach(
        handler,
        [:ariadne, :flow, :reactor, :after_run_failure],
        fn _event, measurements, metadata, _ ->
          send(test_pid, {:after_run_failure, measurements, metadata})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  defp raised_stacktrace(fun) do
    fun.()
    flunk("expected a raise")
  rescue
    error in RuntimeError ->
      assert error.message == "zero"
      __STACKTRACE__
  end

  defp report_after_run, do: report_after_run_to(self())

  defp report_after_run_to(inbox) do
    fn reactor_module, run -> send(inbox, {:after_run, reactor_module, run}) end
  end

  defp gated_run(store, gate) do
    Process.put(:inbox, self())
    Process.put(:gate, gate)
    ReactorRun.execute(run(GatedReactor), store)
  end

  defp received_positions(name) do
    receive do
      {:got, ^name, _event, %{position: position}} -> [position | received_positions(name)]
    after
      0 -> []
    end
  end

  defp event_results(results),
    do: Enum.map(results, &{&1.envelope.event, &1.result})

  defp scope_from_trace_id(%Envelope{metadata: metadata}, handle) do
    Process.put(:event_scope, metadata["trace_id"])
    handle.()
  end

  defp count_store_event(count) do
    %Store.Record{
      type: "Ariadne.Flow.ReactorRunTest.CountEvent",
      data: %{"count" => count},
      tags: ["count:#{count}"]
    }
  end

  defp unrelated_store_event do
    %Store.Record{
      type: "Ariadne.Flow.ReactorRunTest.UnrelatedEvent",
      data: %{},
      tags: []
    }
  end
end
