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
    test "takes over from a dead holder rather than returning busy" do
      store = InMemory.init()
      position = append!(store)
      test_pid = self()

      holder =
        spawn(fn ->
          consume(store, "echo", fn _event ->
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
          consume(store, "echo", fn _event ->
            send(test_pid, :holding)
            Process.sleep(:infinity)
          end)
        end)

      assert_receive :holding

      waiter =
        Task.async(fn ->
          consume(store, "echo", &{:ok, &1.position})
        end)

      Process.exit(holder, :kill)

      assert %ConsumeResult{processed: 1, last_position: ^position} = Task.await(waiter)
    end

    test "lets a handler consume its own reactor again rather than wait on itself" do
      store = InMemory.init()
      append!(store)
      test_pid = self()

      nesting_handler = fn event ->
        if Process.put(:nested, true) == nil do
          send(
            test_pid,
            {:nested, consume(store, "echo", &{:ok, &1.position})}
          )
        end

        {:ok, event.position}
      end

      assert %ConsumeResult{processed: 1} = consume(store, "echo", nesting_handler)
      assert_received {:nested, %ConsumeResult{}}
    end
  end

  describe "init/1" do
    test "labels the store \"default\" without a :context" do
      assert %Store{config: %InMemory{context: "default"}} = InMemory.init()
    end

    test "hands back the terms it was given without :json" do
      store = InMemory.init()
      data = %{title: "Page 1", published_at: ~U[2025-09-10 11:09:49.647209Z]}

      Store.append(store, [%Record{type: "ItemAdded", data: data, tags: []}],
        metadata: %{user_id: "user-123"}
      )

      assert %{events: [%{record: %Record{data: ^data}, metadata: %{user_id: "user-123"}}]} =
               Store.read(store)
    end

    test "keeps two stores with the same context apart" do
      store = InMemory.init(context: "shared")
      other = InMemory.init(context: "shared")

      append!(store)

      assert %{events: []} = Store.read(other)
    end
  end

  describe "dump/1 and load/1" do
    test "keep the :json setting across a JSON round trip" do
      for json <- [true, false] do
        %Store{config: config} = InMemory.init(json: json)

        dumped = Jason.encode!(InMemory.dump(config))

        assert %InMemory{json: ^json} = InMemory.load(Jason.decode!(dumped))
      end
    end

    test "refuse to load the key of a store that has stopped" do
      %Store{config: %InMemory{agent: agent} = config} = InMemory.init()
      %{"key" => key} = dumped = InMemory.dump(config)
      Agent.stop(agent)

      assert_raise ArgumentError, ~r/#{key}/, fn -> InMemory.load(dumped) end
    end

    test "refuse to dump without the registry, naming what to start" do
      peer = start_bare_peer()
      config = :peer.call(peer, InMemory, :init, []).config

      assert_raise ArgumentError,
                   ~r/start Ariadne\.Flow\.Store\.InMemory under a supervisor/,
                   fn ->
                     :peer.call(peer, InMemory, :dump, [config])
                   end
    end
  end

  defp start_bare_peer do
    code_path_args = Enum.flat_map(:code.get_path(), &[~c"-pa", &1])
    {:ok, peer, _node} = :peer.start_link(%{connection: :standard_io, args: code_path_args})
    {:ok, _apps} = :peer.call(peer, Application, :ensure_all_started, [:elixir])
    peer
  end

  defp append!(store) do
    {:ok, %{events: [%{position: position}]}} =
      Store.append(store, [%Record{type: "ItemAdded", data: %{}, tags: []}])

    position
  end

  defp consume(store, name, handler, when_busy \\ :wait) do
    Store.consume(
      store,
      StoredEventReactor.new(%{name: name, query: @item_added, handler: handler}),
      when_busy: when_busy
    )
  end

  defp handled(test_pid, consumer, event) do
    send(test_pid, {:handled, consumer, event.position})
    {:ok, event.position}
  end
end
