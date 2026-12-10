defmodule Ariadne.Flow.Store.InMemoryTest do
  use ExUnit.Case, async: true

  alias Ariadne.Flow.ConsumeResult
  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.InMemory
  alias Ariadne.Flow.Store.Record
  alias Ariadne.Flow.Store.StoredEventReactor

  @item_added [%{types: ["ItemAdded"]}]

  # The handler runs in the calling process, so what the Postgres backend gets from its
  # per-reactor advisory lock has to come from the lock the agent's state holds.
  describe "consume/2 serialises a reactor" do
    test "makes a consume wait for the one already running under the same name" do
      store = InMemory.init()
      position = append!(store)
      test_pid = self()

      holder =
        Task.async(fn ->
          consume(store, "echo", fn events ->
            send(test_pid, :holding)

            receive do
              :release -> {:ok, Enum.map(events, & &1.position)}
            end
          end)
        end)

      assert_receive :holding

      waiter =
        Task.async(fn ->
          consume(store, "echo", fn events ->
            send(test_pid, {:waiter_saw, Enum.map(events, & &1.position)})
            {:ok, Enum.map(events, & &1.position)}
          end)
        end)

      refute_receive {:waiter_saw, _}, 50
      send(holder.pid, :release)

      assert %ConsumeResult{processed: 1, last_position: ^position} = Task.await(holder)
      assert %ConsumeResult{processed: 0} = Task.await(waiter)
      refute_received {:waiter_saw, _}
    end

    test "hands the reactor to the consume waiting for it between two events" do
      store = InMemory.init()
      [first, second, third] = Enum.map(1..3, fn _ -> append!(store) end)
      test_pid = self()

      gated =
        Task.async(fn ->
          consume(store, "echo", fn [event] ->
            if event.position == first, do: hold_until_released(test_pid)
            handled(test_pid, :gated, [event])
          end)
        end)

      assert_receive :holding

      waiting =
        Task.async(fn -> consume(store, "echo", &handled(test_pid, :waiting, &1)) end)

      refute_receive {:handled, _, _}, 50
      send(gated.pid, :release)

      assert %ConsumeResult{status: :busy, processed: 1, last_position: ^first} =
               Task.await(gated)

      assert %ConsumeResult{status: :ok, processed: 2, last_position: ^third} =
               Task.await(waiting)

      assert_received {:handled, :gated, [^first]}
      assert_received {:handled, :waiting, [^second]}
      assert_received {:handled, :waiting, [^third]}
      refute_received {:handled, _, _}
    end

    test "returns busy rather than waiting for a reactor another consume holds" do
      store = InMemory.init()
      append!(store)
      test_pid = self()

      holder =
        Task.async(fn ->
          consume(store, "echo", fn events ->
            hold_until_released(test_pid)
            handled(test_pid, :holder, events)
          end)
        end)

      assert_receive :holding

      assert %ConsumeResult{status: :busy, processed: 0} =
               consume(store, "echo", &handled(test_pid, :busy, &1), :return)

      send(holder.pid, :release)
      assert %ConsumeResult{processed: 1} = Task.await(holder)
      refute_received {:handled, :busy, _}
    end

    test "takes over from a dead holder rather than returning busy" do
      store = InMemory.init()
      position = append!(store)
      test_pid = self()

      holder =
        spawn(fn ->
          consume(store, "echo", fn _events ->
            send(test_pid, :holding)
            Process.sleep(:infinity)
          end)
        end)

      assert_receive :holding
      Process.exit(holder, :kill)

      assert %ConsumeResult{status: :ok, processed: 1, last_position: ^position} =
               consume(store, "echo", &handled(test_pid, :taker, &1), :return)
    end

    test "takes the reactor over from a consumer that died holding it" do
      store = InMemory.init()
      position = append!(store)
      test_pid = self()

      holder =
        spawn(fn ->
          consume(store, "echo", fn _events ->
            send(test_pid, :holding)
            Process.sleep(:infinity)
          end)
        end)

      assert_receive :holding

      waiter =
        Task.async(fn ->
          consume(store, "echo", &{:ok, Enum.map(&1, fn event -> event.position end)})
        end)

      Process.exit(holder, :kill)

      assert %ConsumeResult{processed: 1, last_position: ^position} = Task.await(waiter)
    end

    test "lets a handler consume its own reactor again rather than wait on itself" do
      store = InMemory.init()
      append!(store)
      test_pid = self()

      nesting_handler = fn events ->
        if Process.put(:nested, true) == nil do
          send(
            test_pid,
            {:nested,
             consume(store, "echo", &{:ok, Enum.map(&1, fn event -> event.position end)})}
          )
        end

        {:ok, Enum.map(events, & &1.position)}
      end

      assert %ConsumeResult{processed: 1} = consume(store, "echo", nesting_handler)
      assert_received {:nested, %ConsumeResult{}}
    end
  end

  defp append!(store) do
    {:ok, %{events: [%{position: position}]}} =
      Store.append(store, [%Record{type: "ItemAdded", data: %{}, tags: []}])

    position
  end

  defp consume(store, name, handler, when_busy \\ :wait) do
    Store.consume(
      store,
      StoredEventReactor.new(%{
        name: name,
        query: @item_added,
        handler: handler,
        when_busy: when_busy
      })
    )
  end

  defp hold_until_released(test_pid) do
    send(test_pid, :holding)

    receive do
      :release -> :ok
    after
      5_000 -> flunk("never released")
    end
  end

  defp handled(test_pid, consumer, events) do
    positions = Enum.map(events, & &1.position)
    send(test_pid, {:handled, consumer, positions})
    {:ok, positions}
  end
end
