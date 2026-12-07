# Introduction

Flow is an event-sourcing library for Elixir. Instead of storing state directly, a Flow-based service stores the sequence of events that produced it. Any value you need — the current capacity of a course, whether it is full, whether a subscription is allowed — is derived by reading the relevant events and folding them into a result.

Flow is built on the concept of **Dynamic Consistency Boundaries** (DCB). Rather than committing to static aggregates that fix the transactional scope up front, each read or write declares which events it depends on, and that declaration *becomes* its consistency boundary. Two operations touching disjoint sets of events never conflict; two touching the same events are ordered by optimistic concurrency. The boundary is shaped by the code that needs it, not by a pre-committed data model.

## Main concepts

Flow is built from a small number of pieces. This section walks through all of them with one running example, a course that students subscribe to; each piece has its own page with the details.

### Event

An event is a fact that happened, stored forever. It is a struct deriving `Ariadne.Flow.Event`, with a stored type and a `tags/1` function:

```elixir
defmodule StudentSubscribedToCourse do
  @derive {Ariadne.Flow.Event, type: "student-subscribed-to-course"}
  defstruct [:student_id, :course_id]

  def tags(e), do: ["student:#{e.student_id}", "course:#{e.course_id}"]
end
```

Tags are how events are found again. There are no streams or aggregates: an event carries every tag a later decision may select it by, here both the student and the course. See [Events](events.md).

### Store

The store is the append-only log of events. `Ariadne.Flow.Store.Postgres` keeps it in PostgreSQL; a `:context` separates independent logs in one schema. See [Store](store.md).

```elixir
store = Ariadne.Flow.Store.Postgres.init(repo: MyApp.Repo)
```

### Event reducer: projection and composite

State is never stored. An **event reducer** declares which events it needs and folds them into a value. A **projection** is one filter (event types and tags), an initial state and a handler:

```elixir
def course_subscriptions(course_id) do
  Projection.new(
    %{filter: %{types: [StudentSubscribedToCourse], tags: ["course:#{course_id}"]}, initial_state: 0},
    fn count, %StudentSubscribedToCourse{}, _metadata -> count + 1 end
  )
end
```

A **composite** combines several reducers and maps their results into one value. Reducers are plain data, so they are built by functions and nest freely. See [Event Reducer](event_reducer.md).

### Command

A command is a reducer whose result is `{:ok, events}` or `{:error, reason}`. It reads exactly the state it needs to decide, and nothing else:

```elixir
def subscribe_student(course_id, student_id) do
  Composite.new(
    %{capacity: course_capacity(course_id), subscriptions: course_subscriptions(course_id)},
    fn
      %{capacity: capacity, subscriptions: count} when count >= capacity -> {:error, :course_full}
      _ -> {:ok, [%StudentSubscribedToCourse{course_id: course_id, student_id: student_id}]}
    end
  )
end
```

### Application: query and dispatch

An `Ariadne.Flow.Application` ties a store to its reactors and runs reducers against it. `query/2` reads and returns the reduced value. `dispatch/3` runs a command and appends its events. See [Application](application.md).

```elixir
application = Ariadne.Flow.Application.new(%{store: store})

Ariadne.Flow.Application.query(application, course_subscriptions(42))
#=> 29

Ariadne.Flow.Application.dispatch(application, subscribe_student(42, 7))
#=> {:ok, %{events: [%Ariadne.Flow.Envelope{...}]}}
```

### Consistency boundary

This is the dynamic consistency boundary in practice. A dispatch appends only if no event matching the command's own query was appended since it read. Two students subscribing to the same course conflict, and the dispatch decides again from the new events. Subscriptions to different courses never touch each other's events, so they never conflict. See [Concurrency](application.md#concurrency).

### Reactor

A reactor handles events after they are committed: it updates a read model, sends a notification, or dispatches a follow-up command. Each reactor keeps a checkpoint and continues from it, either right after a dispatch or through a scheduler that enqueues the run in a job system. See [Reactors](application.md#reactors).

### Testing

Reducers are pure, so they are tested without a store: given some events, when a reducer or command runs, then expect a value, events or an error. See [Testing with GWT](testing.md).

## Examples

Complete, tested examples of commands and projections are described in [Examples](examples.md).
