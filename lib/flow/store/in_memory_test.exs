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

  defp handled(test_pid, consumer, events) do
    positions = Enum.map(events, & &1.position)
    send(test_pid, {:handled, consumer, positions})
    {:ok, positions}
  end
end
