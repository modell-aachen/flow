defmodule Ariadne.Flow.StoreTest do
  use ExUnit.Case,
    async: true,
    parameterize:
      Enum.map([Ariadne.Flow.Store.InMemory, Ariadne.Flow.Store.Postgres], &%{store_module: &1})

  alias Ariadne.Flow.ConsumeResult
  alias Ariadne.Flow.Filter
  alias Ariadne.Flow.Query
  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.Record
  alias Ariadne.Flow.Store.SequencedRecord
  alias Ariadne.Flow.Store.StoredEventReactor
  alias Ariadne.Flow.Test.UnboxedStore
  alias Ecto.Adapters.SQL.Sandbox
  @created_at ~U[2025-09-10 11:09:49.647209Z]

  setup %{store_module: store_module} do
    store =
      case store_module do
        Ariadne.Flow.Store.InMemory ->
          store_module.init()

        Ariadne.Flow.Store.Postgres ->
          repo = Ariadne.Flow.Test.Repo
          :ok = Sandbox.checkout(repo)
          store_module.init(repo: repo, prefix: "postgres_store_test_schema")
      end

    %{store: store}
  end

  describe "The event store" do
    test "starts with no events", %{store: store} do
      assert %{events: []} = Store.read(store)
    end

    test "counts the events it holds", %{store: store} do
      assert 0 == Store.count(store)

      Store.append(store, [
        %Record{type: "PageCreated", data: %{"title" => "Page 1"}, tags: []},
        %Record{type: "PageCreated", data: %{"title" => "Page 2"}, tags: []}
      ])

      assert 2 == Store.count(store)
    end

    test "appends events and reads all", %{store: store} do
      Store.append(
        store,
        [
          %Record{type: "PageCreated", data: %{"title" => "Page 1"}, tags: []},
          %Record{type: "PageCreated", data: %{"title" => "Page 2"}, tags: []}
        ],
        created_at: @created_at
      )

      assert %{
               events: [
                 %Ariadne.Flow.Store.SequencedRecord{
                   record: %Record{type: "PageCreated", data: %{"title" => "Page 1"}, tags: []},
                   created_at: @created_at,
                   position: position_1,
                   metadata: %{}
                 },
                 %Ariadne.Flow.Store.SequencedRecord{
                   record: %Record{type: "PageCreated", data: %{"title" => "Page 2"}, tags: []},
                   created_at: @created_at,
                   position: position_2,
                   metadata: %{}
                 }
               ]
             } = Store.read(store)

      assert position_1 < position_2

      Store.append(store, %Record{type: "PageCreated", data: %{"title" => "Page 3"}, tags: []})

      assert %{
               events: [
                 %{record: %Record{type: "PageCreated", data: %{"title" => "Page 1"}}},
                 %{
                   record: %Record{type: "PageCreated", data: %{"title" => "Page 2"}},
                   position: position_2
                 },
                 %{
                   record: %Record{type: "PageCreated", data: %{"title" => "Page 3"}},
                   position: position_3,
                   created_at: %DateTime{}
                 }
               ]
             } = Store.read(store)

      assert position_2 < position_3
    end

    test "appends events with additional metadata", %{store: store} do
      Store.append(
        store,
        [
          %Record{type: "PageCreated", data: %{}, tags: []},
          %Record{type: "PageDeleted", data: %{}, tags: []}
        ],
        metadata: %{"user_id" => "user-123", "trace_id" => "trace-456"}
      )

      assert %{
               events: [
                 %{
                   record: %Record{type: "PageCreated"},
                   metadata: %{"user_id" => "user-123", "trace_id" => "trace-456"}
                 },
                 %{
                   record: %Record{type: "PageDeleted"},
                   metadata: %{"user_id" => "user-123", "trace_id" => "trace-456"}
                 }
               ]
             } = Store.read(store)
    end

    test "reads into a Read carrying the normalised query and the last position seen",
         %{store: store} do
      Store.append(store, [
        %Record{type: "PageCreated", data: %{}, tags: []},
        %Record{type: "PageCreated", data: %{}, tags: []}
      ])

      assert %Store.Read{
               query: %Query{filters: [%Filter{types: ["PageCreated"]}]},
               events: [_, %{position: last_position}],
               last_position: last_position
             } = Store.read(store, [%{types: ["PageCreated"]}, %{types: ["PageCreated"]}])

      assert %Store.Read{query: %Query{filters: :all}, events: [_, _]} = Store.read(store)

      assert %Store.Read{query: %Query{filters: []}, events: [], last_position: 0} =
               Store.read(store, [])
    end

    test "queries events without filters", %{store: store} do
      Store.append(store, [
        %Record{type: "PageCreated", data: %{}, tags: []},
        %Record{type: "PageDeleted", data: %{}, tags: []}
      ])

      assert %{events: []} = Store.read(store, [])
    end

    test "queries events by type", %{store: store} do
      Store.append(store, [
        %Record{type: "PageCreated", data: %{}, tags: []},
        %Record{type: "PageDeleted", data: %{}, tags: []}
      ])

      assert %{events: [%{record: %Record{type: "PageCreated"}}]} =
               Store.read(store, [%{types: ["PageCreated"]}])

      assert %{
               events: [
                 %{record: %Record{type: "PageCreated"}},
                 %{record: %Record{type: "PageDeleted"}}
               ]
             } = Store.read(store, [%{types: ["PageCreated", "PageDeleted"]}])

      assert %{
               events: [
                 %{record: %Record{type: "PageCreated"}},
                 %{record: %Record{type: "PageDeleted"}}
               ]
             } = Store.read(store, [%{types: ["PageCreated"]}, %{types: ["PageDeleted"]}])

      assert_raise(ArgumentError, fn ->
        Store.read(store, [%{types: []}])
      end)
    end

    test "does not support queries only by tags", %{store: store} do
      Store.append(store, [
        %Record{type: "PageCreated", data: %{}, tags: ["page:Page 1", "type:page"]}
      ])

      assert_raise(ArgumentError, fn ->
        Store.read(store, [%{tags: ["page:Page 1"]}])
      end)
    end

    test "queries by types and tags", %{store: store} do
      Store.append(store, [
        %Record{
          type: "PageCreated",
          data: %{"title" => "Page 1"},
          tags: ["page:Page 1", "type:page"]
        },
        %Record{type: "PageDeleted", data: %{}, tags: ["page:deleted", "type:page"]},
        %Record{
          type: "PageCreated",
          data: %{"title" => "Page 2"},
          tags: ["page:Page 2", "type:page"]
        }
      ])

      assert %{
               events: [
                 %{record: %Record{type: "PageCreated", data: %{"title" => "Page 2"}}}
               ]
             } = Store.read(store, [%{types: ["PageCreated"], tags: ["page:Page 2"]}])
    end

    test "queries by types and every tag a filter asks for", %{store: store} do
      Store.append(store, [
        %Record{
          type: "PageCreated",
          data: %{"title" => "Both"},
          tags: ["type:page", "team:core"]
        },
        %Record{type: "PageCreated", data: %{"title" => "One"}, tags: ["type:page"]},
        %Record{
          type: "PageCreated",
          data: %{"title" => "Extra"},
          tags: ["type:page", "team:core", "env:prod"]
        }
      ])

      assert %{
               events: [
                 %{record: %Record{data: %{"title" => "Both"}}},
                 %{record: %Record{data: %{"title" => "Extra"}}}
               ]
             } = Store.read(store, [%{types: ["PageCreated"], tags: ["type:page", "team:core"]}])
    end

    test "refuses a tag constraint that cannot constrain", %{store: store} do
      assert_raise ArgumentError, ~r/omitted rather than empty/, fn ->
        Store.read(store, [%{types: ["PageCreated"], tags: []}])
      end

      assert_raise ArgumentError, ~r/must not repeat/, fn ->
        Store.read(store, [%{types: ["PageCreated"], tags: ["type:page", "type:page"]}])
      end
    end

    test "reads only the last event matching a filter that asks for it", %{store: store} do
      append!(store, "ItemAdded")

      {:ok, %{events: [%SequencedRecord{position: last_added}]}} =
        Store.append(
          store,
          %Record{type: "ItemAdded", data: %{"title" => "Item 2"}, tags: ["item:2"]},
          created_at: @created_at,
          metadata: %{"user_id" => "user-123"}
        )

      removed = append_position!(store, "ItemRemoved")

      assert %{
               events: [
                 %SequencedRecord{
                   record: %Record{
                     type: "ItemAdded",
                     data: %{"title" => "Item 2"},
                     tags: ["item:2"]
                   },
                   position: ^last_added,
                   created_at: @created_at,
                   metadata: %{"user_id" => "user-123"}
                 }
               ]
             } = Store.read(store, [%{types: ["ItemAdded"], only_last_event: true}])

      assert %{events: []} =
               Store.read(store, [%{types: ["ItemRenamed"], only_last_event: true}])

      assert %{events: [%{position: ^last_added}, %{position: ^removed}]} =
               Store.read(store, [
                 %{types: ["ItemAdded"], only_last_event: true},
                 %{types: ["ItemRemoved"], only_last_event: true}
               ])
    end

    test "reads the last event of each filter, not of the query", %{store: store} do
      tagged = append_position!(store, "ItemAdded", ["item:1"])
      untagged = append_position!(store, "ItemAdded")

      assert %{events: [%{position: ^tagged}, %{position: ^untagged}]} =
               Store.read(store, [
                 %{types: ["ItemAdded"], tags: ["item:1"], only_last_event: true},
                 %{types: ["ItemAdded"], only_last_event: true}
               ])
    end

    test "reads every match of the filters beside one that asks for its last event only",
         %{store: store} do
      first_added = append_position!(store, "ItemAdded")
      second_added = append_position!(store, "ItemAdded")
      append!(store, "ItemRemoved")
      last_removed = append_position!(store, "ItemRemoved")

      assert %{
               events: [
                 %{position: ^first_added},
                 %{position: ^second_added},
                 %{position: ^last_removed}
               ]
             } =
               Store.read(store, [
                 %{types: ["ItemAdded"]},
                 %{types: ["ItemRemoved"], only_last_event: true}
               ])
    end

    test "reads the last event after the position read after", %{store: store} do
      first = append_position!(store, "ItemAdded")
      second = append_position!(store, "ItemAdded")

      only_last = [%{types: ["ItemAdded"], only_last_event: true}]

      assert %{events: [%{position: ^second}]} = Store.read(store, only_last, after: first)
      assert %{events: []} = Store.read(store, only_last, after: second)
    end

    test "fails an append condition on a filter that asks for its last event only",
         %{store: store} do
      condition = %{fail_if_events_match: [%{types: ["ItemAdded"], only_last_event: true}]}
      first = append_position!(store, "ItemAdded")

      assert {:error, :append_condition_failed} ==
               Store.append(store, %Record{type: "ItemAdded", data: %{}, tags: []},
                 condition: condition
               )

      assert {:ok, _} =
               Store.append(store, %Record{type: "ItemAdded", data: %{}, tags: []},
                 condition: Map.put(condition, :after, first)
               )
    end

    test "skips events up to the position read after", %{store: store} do
      first = append_position!(store, "ItemAdded")
      second = append_position!(store, "ItemAdded")

      assert %{events: [%{position: ^second}]} = Store.read(store, :all, after: first)

      assert %{events: [%{position: ^second}]} =
               Store.read(store, [%{types: ["ItemAdded"]}], after: first)

      assert %{events: []} = Store.read(store, :all, after: second)
    end

    test "reads at most as many events as the limit", %{store: store} do
      first = append_position!(store, "ItemAdded")
      append_position!(store, "ItemAdded")

      assert %{events: [%{position: ^first}]} = Store.read(store, :all, limit: 1)

      assert %{events: [%{position: ^first}]} =
               Store.read(store, [%{types: ["ItemAdded"]}], limit: 1)
    end

    test "reads a hundred filters, returning each matching event once in position order",
         %{store: store} do
      single_tag = append_position!(store, "SeatTaken", ["seat:1"])
      append!(store, "SeatTaken", ["seat:unrelated"])
      both_shapes = append_position!(store, "SeatTaken", ["seat:50", "person:51", "role:51"])
      two_tags = append_position!(store, "SeatTaken", ["person:100", "role:100"])
      append!(store, "SeatTaken", ["person:99"])

      assert length(Query.new(hundred_filters()).filters) == 100

      assert %{events: events} = Store.read(store, hundred_filters())
      assert Enum.map(events, & &1.position) == [single_tag, both_shapes, two_tags]
    end

    test "checks an append condition holding a hundred filters", %{store: store} do
      append!(store, "SeatTaken", ["seat:unrelated"])
      condition = %{fail_if_events_match: hundred_filters()}
      seat = %Record{type: "SeatTaken", data: %{}, tags: ["person:100", "role:100"]}

      assert {:ok, _} = Store.append(store, seat, condition: condition)
      assert {:error, :append_condition_failed} == Store.append(store, seat, condition: condition)
    end

    test "appends events with an append condition", %{store: store} do
      {:ok, %{events: [%SequencedRecord{position: position, created_at: created_at}]}} =
        result =
        Store.append(store, %Record{type: "PageCreated", data: %{}, tags: ["page:Page 1"]},
          created_at: @created_at
        )

      assert result ==
               {:ok,
                %{
                  events: [
                    %SequencedRecord{
                      record: %Record{type: "PageCreated", data: %{}, tags: ["page:Page 1"]},
                      position: position,
                      created_at: created_at,
                      metadata: %{}
                    }
                  ]
                }}

      assert {:error, :append_condition_failed} ==
               Store.append(store, %Record{type: "PageCreated", data: %{}, tags: []},
                 condition: %{
                   fail_if_events_match: [%{types: ["PageCreated"], tags: ["page:Page 1"]}]
                 }
               )

      assert {:ok, _} =
               Store.append(store, %Record{type: "PageCreated", data: %{}, tags: ["page:Page 2"]},
                 condition: %{
                   fail_if_events_match: [%{types: ["PageCreated"], tags: ["page:Page 2"]}]
                 }
               )

      assert {:error, :append_condition_failed} ==
               Store.append(store, %Record{type: "PageCreated", data: %{}, tags: []},
                 condition: %{
                   fail_if_events_match: [%{types: ["PageCreated"], tags: ["page:Page 2"]}],
                   after: 1
                 }
               )

      assert {:ok, _} =
               Store.append(
                 store,
                 %Record{type: "PageCreated", data: %{}, tags: []},
                 condition: %{
                   fail_if_events_match: [%{types: ["PageCreated"], tags: ["page:Page 2"]}],
                   after: 1000
                 }
               )

      assert_raise ArgumentError, fn ->
        Store.append(store, %Record{type: "PageCreated", data: %{}, tags: []},
          condition: %{after: 1}
        )
      end
    end

    test "emits telemetry spans on read and append", %{store: store, store_module: backend} do
      attach_telemetry([
        [:ariadne, :flow, :store, :read, :start],
        [:ariadne, :flow, :store, :read, :stop],
        [:ariadne, :flow, :store, :append, :start],
        [:ariadne, :flow, :store, :append, :stop]
      ])

      Store.append(store, [
        %Record{type: "PageCreated", data: %{}, tags: []},
        %Record{type: "PageDeleted", data: %{}, tags: []}
      ])

      assert_receive {:telemetry, [:ariadne, :flow, :store, :append, :start], _,
                      %{backend: ^backend} = append_start_meta}

      assert_receive {:telemetry, [:ariadne, :flow, :store, :append, :stop],
                      %{duration: duration, event_count: 2}, %{backend: ^backend, result: :ok}}

      assert is_integer(duration) and duration >= 0

      Store.read(store)

      assert_receive {:telemetry, [:ariadne, :flow, :store, :read, :start], _,
                      %{backend: ^backend}}

      assert_receive {:telemetry, [:ariadne, :flow, :store, :read, :stop], %{event_count: 2},
                      %{backend: ^backend}}

      assert_backend_metadata(backend, append_start_meta)
    end

    test "emits telemetry stop with result :error on append condition conflict",
         %{store: store, store_module: backend} do
      Store.append(store, %Record{type: "PageCreated", data: %{}, tags: ["page:Page 1"]})

      attach_telemetry([[:ariadne, :flow, :store, :append, :stop]])

      assert {:error, :append_condition_failed} =
               Store.append(store, %Record{type: "PageCreated", data: %{}, tags: []},
                 condition: %{
                   fail_if_events_match: [%{types: ["PageCreated"], tags: ["page:Page 1"]}]
                 }
               )

      assert_receive {:telemetry, [:ariadne, :flow, :store, :append, :stop], _,
                      %{backend: ^backend, result: :error, error: :append_condition_failed}}
    end
  end

  describe "consume" do
    @item_added [%{types: ["ItemAdded"]}]

    test "returns empty result when there are no matching events", %{store: store} do
      handler = fn _event -> {:ok, nil} end

      assert %ConsumeResult{
               status: :ok,
               processed: 0,
               results: [],
               last_position: 0,
               more?: false,
               failure: nil
             } =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )
    end

    test "delivers all matching events to the handler in order", %{store: store} do
      append!(store, "ItemAdded")
      append!(store, "ItemAdded")
      append!(store, "ItemAdded")

      handler = recording_handler(self(), "echo")

      assert %ConsumeResult{
               status: :ok,
               processed: 3,
               last_position: last_position,
               more?: false
             } =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )

      assert last_position > 0

      assert_received {:got, "echo", %SequencedRecord{position: p1}}
      assert_received {:got, "echo", %SequencedRecord{position: p2}}
      assert_received {:got, "echo", %SequencedRecord{position: p3}}
      assert p1 < p2
      assert p2 < p3
    end

    test "reports the handler's result for each event it got through", %{store: store} do
      first = append_position!(store, "ItemAdded")
      second = append_position!(store, "ItemAdded")

      handler = fn event -> {:ok, {:handled, event.position}} end

      assert %ConsumeResult{processed: 2, results: [{:handled, ^first}, {:handled, ^second}]} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )
    end

    test "normalises the reactor's query before dispatching to the backend", %{store: store} do
      append!(store, "ItemAdded")

      handler = recording_handler(self(), "echo")

      raw_query_reactor = %StoredEventReactor{
        name: "echo",
        query: [%{types: ["ItemAdded"]}],
        handler: handler
      }

      assert %ConsumeResult{status: :ok, processed: 1} = Store.consume(store, raw_query_reactor)

      assert_received {:got, "echo", %SequencedRecord{record: %Record{type: "ItemAdded"}}}
    end

    test "skips events that do not match the query", %{store: store} do
      append!(store, "ItemAdded")
      append!(store, "ItemRemoved")
      append!(store, "ItemAdded")

      handler = recording_handler(self(), "echo")

      assert %ConsumeResult{status: :ok, processed: 2, more?: false} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )

      assert_received {:got, "echo", %SequencedRecord{record: %Record{type: "ItemAdded"}}}
      assert_received {:got, "echo", %SequencedRecord{record: %Record{type: "ItemAdded"}}}
      refute_received {:got, "echo", %SequencedRecord{record: %Record{type: "ItemRemoved"}}}
    end

    test "resumes from the last position on subsequent advances", %{store: store} do
      append!(store, "ItemAdded")
      append!(store, "ItemAdded")

      handler = recording_handler(self(), "echo")

      assert %ConsumeResult{processed: 2, last_position: first_last} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )

      append!(store, "ItemAdded")

      assert %ConsumeResult{processed: 1, last_position: second_last} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )

      assert second_last > first_last
    end

    test "consuming again after draining returns nothing", %{store: store} do
      append!(store, "ItemAdded")

      handler = recording_handler(self(), "echo")

      assert %ConsumeResult{processed: 1} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )

      assert %ConsumeResult{status: :ok, processed: 0, more?: false} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )
    end

    test "starts after the reactor's initialized checkpoint", %{store: store} do
      append_position!(store, "ItemAdded")
      second = append_position!(store, "ItemAdded")
      third = append_position!(store, "ItemAdded")

      Store.init_checkpoints(store, [%{name: "echo", position: second}])

      handler = recording_handler(self(), "echo")

      assert %ConsumeResult{status: :ok, processed: 1, more?: false} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )

      assert_received {:got, "echo", %SequencedRecord{position: ^third}}
      refute_received {:got, "echo", %SequencedRecord{position: ^second}}
    end

    test "starts at the origin for a reactor nobody ever initialized", %{store: store} do
      first = append_position!(store, "ItemAdded")

      handler = recording_handler(self(), "echo")

      assert %ConsumeResult{processed: 1} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "echo", query: @item_added, handler: handler})
               )

      assert_received {:got, "echo", %SequencedRecord{position: ^first}}
    end

    test "isolates positions across reactor names", %{store: store} do
      append!(store, "ItemAdded")
      append!(store, "ItemAdded")

      handler = recording_handler(self(), "any")

      assert %ConsumeResult{processed: 2} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "alpha", query: @item_added, handler: handler})
               )

      assert %ConsumeResult{processed: 2} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "beta", query: @item_added, handler: handler})
               )
    end

    test "halts at the first error and persists position up to the last successful event",
         %{store: store} do
      append!(store, "ItemAdded", ["id:1"])
      append!(store, "ItemAdded", ["id:0"])
      append!(store, "ItemAdded", ["id:2"])

      failing_handler = fn event ->
        if "id:0" in event.record.tags,
          do: {:error, %{event: event, reason: :zero_not_allowed}},
          else: {:ok, event.position}
      end

      assert %ConsumeResult{
               status: :error,
               processed: 1,
               results: [first_position],
               last_position: last_position,
               more?: false,
               failure: %{
                 event: %SequencedRecord{record: %Record{tags: ["id:0"]}},
                 reason: :zero_not_allowed
               }
             } =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{
                   name: "rejects-zero",
                   query: @item_added,
                   handler: failing_handler
                 })
               )

      assert last_position == first_position

      success_handler = fn event -> {:ok, event.position} end

      assert %ConsumeResult{status: :ok, processed: 2, more?: false} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{
                   name: "rejects-zero",
                   query: @item_added,
                   handler: success_handler
                 })
               )
    end

    test "consumes in batches and reports more? when the batch is full", %{store: store} do
      batch_size = 100
      Enum.each(1..(batch_size + 5), fn _ -> append!(store, "ItemAdded") end)

      handler = fn event -> {:ok, event.position} end

      assert %ConsumeResult{status: :ok, processed: ^batch_size, more?: true} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "batched", query: @item_added, handler: handler})
               )

      assert %ConsumeResult{status: :ok, processed: 5, more?: false} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "batched", query: @item_added, handler: handler})
               )
    end

    test "passes the matching events to the handler only", %{store: store} do
      append!(store, "ItemRemoved")
      append!(store, "ItemAdded")
      append!(store, "ItemRemoved")
      append!(store, "ItemAdded")

      capturing_handler = fn event ->
        send(self(), {:saw, event.record.type})
        {:ok, event.position}
      end

      assert %ConsumeResult{processed: 2} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{
                   name: "filtered",
                   query: @item_added,
                   handler: capturing_handler
                 })
               )

      refute_received {:saw, "ItemRemoved"}
    end

    test "runs the handler where it can reach the store it is consuming from",
         %{store: store} do
      position = append_position!(store, "ItemAdded")
      test_pid = self()

      reaching_handler = fn event ->
        send(test_pid, {:read, Store.read(store, @item_added)})
        send(test_pid, {:checkpoint, Store.checkpoint(store, "reaching")})
        send(test_pid, {:in_transaction?, Store.in_transaction?(store)})
        append!(store, "ItemAdded")

        {:ok, event.position}
      end

      assert %ConsumeResult{status: :ok, processed: 1, last_position: ^position} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{
                   name: "reaching",
                   query: @item_added,
                   handler: reaching_handler
                 })
               )

      assert_received {:read, %{events: [%SequencedRecord{position: ^position}]}}
      assert_received {:checkpoint, nil}
      assert_received {:in_transaction?, true}
      assert Store.checkpoint(store, "reaching") == position
    end

    test "leaves the reactor and everything the handler wrote behind when it raises",
         %{store: store} do
      append!(store, "ItemAdded")

      raising_handler = fn _event ->
        append!(store, "ItemAdded")
        raise "boom"
      end

      reactor =
        StoredEventReactor.new(%{
          name: "raising",
          query: @item_added,
          handler: raising_handler
        })

      assert %ConsumeResult{
               status: :raised,
               processed: 0,
               results: [],
               last_position: 0,
               failure: %{
                 kind: :error,
                 reason: %RuntimeError{message: "boom"},
                 stacktrace: [_ | _]
               }
             } = Store.consume(store, reactor)

      assert Store.checkpoint(store, "raising") == nil
      assert %{events: [%SequencedRecord{}]} = Store.read(store, @item_added)
    end

    test "commits each event with its checkpoint, keeping those before one that raises",
         %{store: store} do
      append!(store, "ItemAdded")
      second = append_position!(store, "ItemAdded")
      append!(store, "ItemAdded")

      raising_after_second = fn event ->
        if event.position > second, do: raise("boom")
        {:ok, event.position}
      end

      reactor =
        StoredEventReactor.new(%{
          name: "raising-third",
          query: @item_added,
          handler: raising_after_second
        })

      assert %ConsumeResult{
               status: :raised,
               processed: 2,
               results: [first, ^second],
               last_position: ^second,
               failure: %{kind: :error, reason: %RuntimeError{message: "boom"}}
             } = Store.consume(store, reactor)

      assert first < second

      assert Store.checkpoint(store, "raising-third") == second
    end

    test "hands the handler nothing and writes no checkpoint when nothing is left",
         %{store: store} do
      append!(store, "ItemRemoved")
      handler = recording_handler(self(), "drained")

      assert %ConsumeResult{status: :ok, processed: 0, last_position: 0} =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{name: "drained", query: @item_added, handler: handler})
               )

      refute_received {:got, "drained", _}
      assert Store.checkpoint(store, "drained") == nil
    end

    test "reports a reactor another consume holds as busy when asked to return",
         %{store: store} do
      name = unique_name("busy")
      append!(store, "ItemAdded")
      holder = hold_reactor(store, name)

      assert %ConsumeResult{
               status: :busy,
               processed: 0,
               results: [],
               last_position: 0,
               more?: false
             } =
               Store.consume(
                 store,
                 StoredEventReactor.new(%{
                   name: name,
                   query: @item_added,
                   handler: recording_handler(self(), name)
                 }),
                 when_busy: :return
               )

      refute_received {:got, ^name, _}
      release(holder)
    end

    test "waits for a reactor another consume holds by default", %{store: store} do
      name = unique_name("waiting")
      position = append_position!(store, "ItemAdded")
      holder = hold_reactor(store, name)

      waiter =
        async_on_store(store, fn ->
          Store.consume(
            store,
            StoredEventReactor.new(%{
              name: name,
              query: @item_added,
              handler: fn event -> {:ok, event.position} end
            })
          )
        end)

      assert Task.yield(waiter, 100) == nil
      release(holder)

      assert %ConsumeResult{status: :ok} = Task.await(waiter)
      assert Store.checkpoint(store, name) == position
    end

    test "hands the reactor to the consume waiting for it between two events",
         %{store: store} do
      shared = shared_store(store)
      name = unique_name("handover")
      test_pid = self()

      [first, second, third] =
        on_shared_store(shared, fn ->
          Enum.map(1..3, fn _ -> append_position!(shared, "ItemAdded") end)
        end)

      gated =
        async_on_shared_store(shared, fn ->
          Store.consume(
            shared,
            StoredEventReactor.new(%{
              name: name,
              query: @item_added,
              handler: holding_at(test_pid, first, recording_handler(test_pid, :gated))
            })
          )
        end)

      assert_receive :holding

      waiting =
        async_on_shared_store(shared, fn ->
          Store.consume(
            shared,
            StoredEventReactor.new(%{
              name: name,
              query: @item_added,
              handler: recording_handler(test_pid, :waiting)
            })
          )
        end)

      refute_receive {:got, _, _}, 100
      send(gated.pid, :release)

      assert %ConsumeResult{status: :busy, processed: 1, last_position: ^first} =
               Task.await(gated)

      assert %ConsumeResult{status: :ok, processed: 2, last_position: ^third} =
               Task.await(waiting)

      assert_received {:got, :gated, %{position: ^first}}
      assert_received {:got, :waiting, %{position: ^second}}
      assert_received {:got, :waiting, %{position: ^third}}
      refute_received {:got, _, _}
    end
  end

  describe "checkpoint/2" do
    @checkpoint_query [%{types: ["ItemAdded"]}]

    test "is nil for a reactor that has never run", %{store: store} do
      assert Store.checkpoint(store, "echo") == nil
    end

    test "is the position the reactor last consumed up to", %{store: store} do
      append!(store, "ItemAdded")
      position = append_position!(store, "ItemAdded")

      consume!(store, "echo", @checkpoint_query)

      assert Store.checkpoint(store, "echo") == position
    end

    test "advances as the reactor consumes newly appended events", %{store: store} do
      first = append_position!(store, "ItemAdded")
      consume!(store, "echo", @checkpoint_query)
      assert Store.checkpoint(store, "echo") == first

      second = append_position!(store, "ItemAdded")
      consume!(store, "echo", @checkpoint_query)

      assert Store.checkpoint(store, "echo") == second
    end

    test "stays put on events the reactor's query does not match", %{store: store} do
      position = append_position!(store, "ItemAdded")
      consume!(store, "echo", @checkpoint_query)

      append!(store, "ItemRemoved")
      consume!(store, "echo", @checkpoint_query)

      assert Store.checkpoint(store, "echo") == position
    end

    test "is kept per reactor name", %{store: store} do
      append!(store, "ItemAdded")
      consume!(store, "echo", @checkpoint_query)

      assert Store.checkpoint(store, "other") == nil
    end

    test "is not written by a run that consumed nothing", %{store: store} do
      consume!(store, "echo", @checkpoint_query)

      assert Store.checkpoint(store, "echo") == nil
    end
  end

  describe "init_checkpoints/2" do
    @checkpoint_query [%{types: ["ItemAdded"]}]

    test "gives a reactor that has none the checkpoint it was declared at", %{store: store} do
      assert ["echo"] = Store.init_checkpoints(store, [%{name: "echo", position: 7}])

      assert Store.checkpoint(store, "echo") == 7
    end

    test "initializes every reactor of the set in one call", %{store: store} do
      assert ["echo", "other"] =
               store
               |> Store.init_checkpoints([
                 %{name: "echo", position: 7},
                 %{name: "other", position: 0}
               ])
               |> Enum.sort()

      assert Store.checkpoint(store, "echo") == 7
      assert Store.checkpoint(store, "other") == 0
    end

    test "accepts an empty set without touching the store", %{store: store} do
      assert [] = Store.init_checkpoints(store, [])
    end

    test "reports nothing created when every checkpoint already exists", %{store: store} do
      Store.init_checkpoints(store, [%{name: "echo", position: 7}, %{name: "other", position: 0}])

      assert [] =
               Store.init_checkpoints(store, [
                 %{name: "echo", position: 7},
                 %{name: "other", position: 0}
               ])
    end

    test "reports only the checkpoints that were missing", %{store: store} do
      Store.init_checkpoints(store, [%{name: "echo", position: 7}])

      assert ["other"] =
               Store.init_checkpoints(store, [
                 %{name: "echo", position: 0},
                 %{name: "other", position: 3}
               ])

      assert Store.checkpoint(store, "echo") == 7
      assert Store.checkpoint(store, "other") == 3
    end

    # The declaration only ever says where a reactor that never ran begins, so an init
    # arriving after the reactor has moved on must not drag it back.
    test "leaves a reactor that already has a checkpoint where it stands", %{store: store} do
      position = append_position!(store, "ItemAdded")
      consume!(store, "echo", @checkpoint_query)

      assert [] = Store.init_checkpoints(store, [%{name: "echo", position: 0}])

      assert Store.checkpoint(store, "echo") == position
    end

    test "rolls back with the transaction it was made in", %{store: store} do
      assert_raise RuntimeError, "boom", fn ->
        Store.transaction(store, fn ->
          Store.init_checkpoints(store, [%{name: "echo", position: 7}])
          raise "boom"
        end)
      end

      assert Store.checkpoint(store, "echo") == nil
    end
  end

  describe "in_transaction?/1" do
    test "is false outside a transaction", %{store: store} do
      refute Store.in_transaction?(store)
    end

    test "is true inside one", %{store: store} do
      assert :ok =
               Store.transaction(store, fn ->
                 assert Store.in_transaction?(store)
                 :ok
               end)
    end

    test "is true inside a transaction nested in another", %{store: store} do
      assert :ok =
               Store.transaction(store, fn ->
                 Store.transaction(store, fn ->
                   assert Store.in_transaction?(store)
                   :ok
                 end)
               end)
    end

    test "is false again after the transaction returns", %{store: store} do
      assert :ok = Store.transaction(store, fn -> :ok end)

      refute Store.in_transaction?(store)
    end

    test "is false again after the transaction raises", %{store: store} do
      assert_raise RuntimeError, "boom", fn ->
        Store.transaction(store, fn -> raise "boom" end)
      end

      refute Store.in_transaction?(store)
    end
  end

  describe "transaction/2" do
    @item_added_query [%{types: ["ItemAdded"]}]

    test "returns the function's value", %{store: store} do
      assert {:ok, :done} = Store.transaction(store, fn -> {:ok, :done} end)
      assert :ok = Store.transaction(store, fn -> :ok end)
    end

    test "keeps events appended inside a successful transaction", %{store: store} do
      assert :ok =
               Store.transaction(store, fn ->
                 append!(store, "ItemAdded")
                 :ok
               end)

      assert %{events: [%SequencedRecord{}]} = Store.read(store, @item_added_query)
    end

    test "keeps events appended before the function returns an error", %{store: store} do
      assert {:error, :nope} =
               Store.transaction(store, fn ->
                 append!(store, "ItemAdded")
                 {:error, :nope}
               end)

      assert %{events: [%SequencedRecord{}]} = Store.read(store, @item_added_query)
    end

    test "rolls back events appended before the function raises", %{store: store} do
      assert_raise RuntimeError, "boom", fn ->
        Store.transaction(store, fn ->
          append!(store, "ItemAdded")
          raise "boom"
        end)
      end

      assert %{events: []} = Store.read(store, @item_added_query)
    end

    test "rolls back a reactor checkpoint advanced before the function raises", %{store: store} do
      append!(store, "ItemAdded")
      handler = recording_handler(self(), "echo")

      reactor =
        StoredEventReactor.new(%{name: "echo", query: @item_added_query, handler: handler})

      assert_raise RuntimeError, "boom", fn ->
        Store.transaction(store, fn ->
          %ConsumeResult{processed: 1} = Store.consume(store, reactor)
          raise "boom"
        end)
      end

      assert %ConsumeResult{processed: 1} = Store.consume(store, reactor)
    end

    test "joins an ambient transaction instead of committing on its own", %{store: store} do
      assert_raise RuntimeError, "boom", fn ->
        Store.transaction(store, fn ->
          :ok =
            Store.transaction(store, fn ->
              append!(store, "ItemAdded")
              :ok
            end)

          raise "boom"
        end)
      end

      assert %{events: []} = Store.read(store, @item_added_query)
    end
  end

  defp append!(store, type, tags \\ []) do
    Store.append(store, [%Record{type: type, data: %{}, tags: tags}])
  end

  defp append_position!(store, type, tags \\ []) do
    {:ok, %{events: [%SequencedRecord{position: position}]}} = append!(store, type, tags)
    position
  end

  defp hundred_filters do
    Enum.map(1..50, &%{types: ["SeatTaken"], tags: ["seat:#{&1}"]}) ++
      Enum.map(51..100, &%{types: ["SeatTaken"], tags: ["person:#{&1}", "role:#{&1}"]})
  end

  defp consume!(store, name, query) do
    %ConsumeResult{} =
      Store.consume(
        store,
        StoredEventReactor.new(%{
          name: name,
          query: query,
          handler: fn event -> {:ok, event.position} end
        })
      )
  end

  defp recording_handler(target_pid, name) do
    fn event ->
      send(target_pid, {:got, name, event})
      {:ok, event.position}
    end
  end

  defp unique_name(prefix), do: "#{prefix}-#{System.unique_integer([:positive])}"

  defp hold_reactor(%Store{module: Store.InMemory} = store, name) do
    test_pid = self()

    holder =
      Task.async(fn ->
        Store.consume(
          store,
          StoredEventReactor.new(%{
            name: name,
            query: @item_added,
            handler: fn event ->
              send(test_pid, :holding)
              await_release()
              {:ok, event.position}
            end
          })
        )
      end)

    assert_receive :holding
    holder
  end

  defp hold_reactor(%Store{module: Store.Postgres, config: config}, name) do
    test_pid = self()

    key =
      Store.Postgres.advisory_lock_key([
        "modac_flow_reactor_checkpoint_lock",
        config.prefix,
        config.context,
        name
      ])

    holder =
      Task.async(fn ->
        Sandbox.unboxed_run(config.repo, fn -> hold_lock(config.repo, key, test_pid) end)
      end)

    assert_receive :holding
    holder
  end

  defp hold_lock(repo, key, test_pid) do
    repo.transaction(fn ->
      repo.query!("SELECT pg_advisory_xact_lock($1)", [key])
      send(test_pid, :holding)
      await_release()
    end)
  end

  defp async_on_store(%Store{module: Store.Postgres, config: %{repo: repo}}, fun) do
    owner = self()

    Task.async(fn ->
      Sandbox.allow(repo, owner, self())
      fun.()
    end)
  end

  defp async_on_store(%Store{}, fun), do: Task.async(fun)

  defp shared_store(%Store{module: Store.Postgres}), do: UnboxedStore.unique("shared")
  defp shared_store(%Store{} = store), do: store

  defp on_shared_store(%Store{module: Store.Postgres}, fun), do: UnboxedStore.unboxed(fun)
  defp on_shared_store(%Store{}, fun), do: fun.()

  defp async_on_shared_store(store, fun), do: Task.async(fn -> on_shared_store(store, fun) end)

  defp holding_at(test_pid, position, handler) do
    fn event ->
      if event.position == position, do: hold(test_pid)
      handler.(event)
    end
  end

  defp hold(test_pid) do
    send(test_pid, :holding)
    await_release()
  end

  defp await_release do
    receive do
      :release -> :ok
    after
      5_000 -> flunk("never released")
    end
  end

  defp release(holder) do
    send(holder.pid, :release)
    Task.await(holder)
  end

  describe "dump/1 and load/1" do
    test "round-trip a store back to one that reads the same events", %{store: store} do
      Store.append(store, [
        %Record{type: "PageCreated", data: %{"title" => "Page 1"}, tags: []},
        %Record{type: "PageCreated", data: %{"title" => "Page 2"}, tags: []}
      ])

      reloaded =
        store
        |> Store.dump()
        |> Store.load()

      assert Store.read(reloaded) == Store.read(store)
    end

    test "dump the backend module name", %{store: store} do
      %{"module" => module} = Store.dump(store)

      assert module == "Elixir.Ariadne.Flow.Store." <> module_suffix(store)
    end
  end

  defp module_suffix(%Store{module: module}) do
    module
    |> Module.split()
    |> List.last()
  end

  defp attach_telemetry(events) do
    parent = self()
    handler_id = "store-telemetry-test-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      handler_id,
      events,
      fn name, measurements, metadata, _ ->
        send(parent, {:telemetry, name, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)
  end

  defp assert_backend_metadata(Ariadne.Flow.Store.Postgres, metadata) do
    assert %{prefix: "postgres_store_test_schema", context: "default"} = metadata
  end

  defp assert_backend_metadata(_backend, _metadata), do: :ok
end
