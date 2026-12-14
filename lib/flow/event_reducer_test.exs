defmodule Ariadne.Flow.EventReducerTest do
  use ExUnit.Case, async: true
  alias Ariadne.Flow.Composite
  alias Ariadne.Flow.EventReducer
  alias Ariadne.Flow.Projection
  alias Ariadne.Flow.Store

  defmodule CountEvent do
    @derive Ariadne.Flow.Event
    defstruct count: 1

    def tags(%{count: count}), do: ["count:#{count}"]
  end

  defmodule ResetEvent do
    @derive Ariadne.Flow.Event
    defstruct []
  end

  defp num_counts_projection do
    Projection.new(
      %{initial_state: 0, filter: %{types: [CountEvent]}},
      fn state, %CountEvent{}, _ -> state + 1 end
    )
  end

  defp last_count_projection do
    Projection.new(
      %{initial_state: 0, filter: %{types: [CountEvent], only_last_event: true}},
      fn _state, %CountEvent{count: count}, _ -> count end
    )
  end

  defp num_resets_projection do
    Projection.new(
      %{initial_state: 0, filter: %{types: [ResetEvent]}},
      fn state, %ResetEvent{}, _ -> state + 1 end
    )
  end

  defp counts_and_resets_composite do
    Composite.new(
      %{counts: num_counts_projection(), resets: num_resets_projection()},
      & &1
    )
  end

  defp count_event(count) do
    %Store.Record{
      type: "Ariadne.Flow.EventReducerTest.CountEvent",
      data: %{"count" => count},
      tags: []
    }
  end

  defp append(store, count) do
    {:ok, _} = Store.append(store, [count_event(count)])
  end

  defp append_reset(store) do
    reset = %Store.Record{type: "Ariadne.Flow.EventReducerTest.ResetEvent", data: %{}, tags: []}
    {:ok, _} = Store.append(store, [reset])
  end

  describe "evaluate/2" do
    test "folds the query's matching events into the reducer's result" do
      store = Store.InMemory.init()
      append(store, 1)
      append(store, 2)

      assert %{result: 2} = EventReducer.evaluate(num_counts_projection(), store)
    end

    test "returns the read it reduced, carrying the normalised query" do
      store = Store.InMemory.init()
      append(store, 1)

      assert %{
               read: %Store.Read{
                 query: %{filters: [%{types: ["Ariadne.Flow.EventReducerTest.CountEvent"]}]},
                 events: [%Store.SequencedRecord{position: 1}],
                 last_position: 1
               }
             } = EventReducer.evaluate(num_counts_projection(), store)
    end

    test "reads the last matching event only when the reducer's query asks for it" do
      store = Store.InMemory.init()
      append(store, 1)
      append(store, 2)

      assert %{
               result: 2,
               read: %Store.Read{
                 query: %{filters: [%{only_last_event: true}]},
                 events: [%Store.SequencedRecord{position: 2}]
               }
             } = EventReducer.evaluate(last_count_projection(), store)
    end

    test "returns the result of an empty event stream" do
      store = Store.InMemory.init()

      assert %{result: 0, read: %Store.Read{events: [], last_position: 0}} =
               EventReducer.evaluate(num_counts_projection(), store)
    end
  end

  describe "evaluate/3" do
    test "folds only the events after the given position" do
      store = Store.InMemory.init()
      append(store, 1)
      append(store, 2)
      append(store, 3)

      assert %{
               result: 2,
               read: %Store.Read{
                 events: [
                   %Store.SequencedRecord{position: 2},
                   %Store.SequencedRecord{position: 3}
                 ],
                 last_position: 3
               }
             } = EventReducer.evaluate(num_counts_projection(), store, after: 1)
    end

    test "folds the initial state when nothing follows the given position" do
      store = Store.InMemory.init()
      append(store, 1)

      assert %{result: 0, read: %Store.Read{events: [], last_position: 0}} =
               EventReducer.evaluate(num_counts_projection(), store, after: 1)
    end
  end

  describe "last_position/2" do
    test "answers each reducer of a composite its own last matching position" do
      store = Store.InMemory.init()
      append(store, 1)
      append_reset(store)
      append(store, 2)

      %{read: read} = EventReducer.evaluate(counts_and_resets_composite(), store)

      assert read.last_position == 3
      assert EventReducer.last_position(num_counts_projection(), read.events) == 3
      assert EventReducer.last_position(num_resets_projection(), read.events) == 2
      assert EventReducer.last_position(counts_and_resets_composite(), read.events) == 3
    end

    test "answers 0 when no event matches the reducer" do
      store = Store.InMemory.init()
      append(store, 1)

      %{read: read} = EventReducer.evaluate(num_counts_projection(), store)

      assert EventReducer.last_position(num_resets_projection(), read.events) == 0
      assert EventReducer.last_position(num_counts_projection(), []) == 0
    end

    test "answers the last matching position of a reducer reading only the last event" do
      store = Store.InMemory.init()
      append(store, 1)
      append(store, 2)
      append_reset(store)

      %{read: read} = EventReducer.evaluate(counts_and_resets_composite(), store)

      assert EventReducer.last_position(last_count_projection(), read.events) == 2
    end
  end
end
