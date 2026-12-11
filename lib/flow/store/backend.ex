defmodule Ariadne.Flow.Store.Backend do
  @moduledoc false
  alias Ariadne.Flow.ConsumeResult
  alias Ariadne.Flow.Query
  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.AppendCondition
  alias Ariadne.Flow.Store.Record
  alias Ariadne.Flow.Store.SequencedRecord
  alias Ariadne.Flow.Store.StoredEventReactor

  @typedoc "Whatever a backend needs to reach its storage. Carried in `t:Ariadne.Flow.Store.t/0`."
  @type config :: term()

  @typedoc """
  Options for `c:read/3`:

  * `:after` — skip events at or below this position (default `0`)
  * `:limit` — return at most this many events (default: all of them)
  """
  @type read_opts :: [after: non_neg_integer(), limit: pos_integer()]

  @typedoc """
  Options for `c:append/3`:

  * `:condition` — the append fails unless the store still satisfies it
  * `:created_at` — timestamp written to every event of the append (default: now)
  * `:metadata` — metadata written to every event of the append (default `%{}`)
  """
  @type append_opts :: [
          condition: AppendCondition.t(),
          created_at: DateTime.t(),
          metadata: map()
        ]

  @type consume_opts :: [when_busy: :wait | :return]

  @typedoc "What a read and a successful append return: the events, in position order."
  @type read_result :: %{events: [SequencedRecord.t()]}

  @typedoc """
  Where a reactor that has no checkpoint yet is to resume from: the name the checkpoint is
  keyed on, and the position the reactor starts after.
  """
  @type checkpoint_init :: %{name: String.t(), position: non_neg_integer()}

  @doc """
  Builds a store backed by this module.

  The options are the backend's own — `Ariadne.Flow.Store.Postgres.init/1` takes
  `:repo`, `:prefix` and `:context`. The returned struct carries this module and the
  config the other callbacks receive.
  """
  @callback init(opts :: keyword()) :: Store.t()

  @doc """
  Returns the events matching `query`, in ascending position order.

  A query is the union of its filters, each filter contributing its own matches. A
  filter with `only_last_event: true` contributes one event at most — the highest-positioned
  one matching it, of those the read covers, so `:after` narrows what "last" means and
  `:limit` cuts the union that selection is part of.

  Both options in `t:read_opts/0` apply to every query, `:all` included.
  """
  @callback read(config(), Query.t(), read_opts()) :: read_result()

  @doc """
  Appends events and returns them with the positions they were written at.

  A single event and a list of events are both accepted. The whole append is atomic:
  either every event lands or none does. `{:error, :append_condition_failed}` means the
  `:condition` no longer held and nothing was written.
  """
  @callback append(config(), Record.t() | [Record.t()], append_opts()) ::
              {:ok, read_result()} | {:error, :append_condition_failed}

  @doc """
  Returns how many events the store holds.

  Counted over the same scope a `:all` read covers — the config's isolation scope, not
  the whole storage.
  """
  @callback count(config()) :: non_neg_integer()

  @doc """
  Hands the reactor its unconsumed events one at a time, committing each together with
  the checkpoint it moves the reactor to, and reports what it committed.

  Where it starts is the reactor's stored checkpoint, or the store's origin when it has
  none — a reactor is given a checkpoint by `c:init_checkpoints/2` before anything runs
  it, so the origin is the resume point of a reactor nobody ever declared. Each event
  gets a transaction of its own: take the reactor's name, read the checkpoint, read the
  next event, hand it to the handler, write the checkpoint, commit. A handler that fails
  at an event leaves that event and the rest to be delivered again, and the events before
  it stay committed; a call that finds nothing left writes no checkpoint. How many events
  one call works through is `Ariadne.Flow.Store.Consumption`'s choice, and `more?` says
  whether it stopped with more left.

  Every event's handler runs in the calling process, inside that event's transaction, with
  the reactor's name held against every other consume of it — so a handler may read from,
  append to and dispatch into the store it is consuming from. A handler that raises takes
  that event's checkpoint and everything it wrote down with it, and the call returns
  `status: :raised` with the events committed before it and the raise's `kind`, `reason`
  and `stacktrace` as its `failure`, for the caller to report them and raise again. The
  first event's lock waits for another consume of the reactor when the `:when_busy` option
  is `:wait`, the default, and gives up at once when it is `:return`, returning
  `status: :busy` with nothing processed. Every later event's lock gives up at once either
  way: the consume that took the name took it after this one's last commit and continues
  from its checkpoint, so this call returns `status: :busy` with the events it committed.
  Inside a caller's transaction the events commit with that transaction instead, and the
  name stays held until it ends — so a `:raised` result there has committed nothing, since
  the raise has doomed that transaction.
  """
  @callback consume(config(), StoredEventReactor.t(), consume_opts()) :: ConsumeResult.t()

  @doc """
  Creates the checkpoints of the reactors that have none, leaving every existing one where
  it stands, and returns the names of the checkpoints this call created.

  A reactor is new to a store until its checkpoint is created there, so the return is what
  tells a caller that it is the one starting the reactor. Exactly one caller may ever be
  told so for a given name: of two calls racing to create the same checkpoint, the one
  that finds it already there reports nothing for it.

  This is what decides where a reactor starts, and it is called with the events of the
  append it belongs to still uncommitted, so a reactor starting *from now* is pinned to
  the first events it is meant to see. The write therefore has to be atomic against
  concurrent appends: a backend that serialises appends on a lock held for the whole
  transaction already is, and one that does not has to make "insert the ones that are
  missing" a single atomic step.

  Moving an existing checkpoint is never right here — it is where a reactor stands, and
  the declaration only ever says where a reactor that has never run begins.
  """
  @callback init_checkpoints(config(), [checkpoint_init()]) :: [String.t()]

  @doc """
  Returns the position the reactor's stored checkpoint stands at, `nil` when it has none.

  It is what makes a reactor's progress observable without consuming: a caller that needs
  to know whether a reactor has caught up to an appended event compares this to its
  position. `nil` says the reactor has never been declared to this store, which is the
  only thing that separates it from one parked at the origin.
  """
  @callback checkpoint(config(), name :: String.t()) :: non_neg_integer() | nil

  @doc """
  Runs `fun` inside a store transaction and returns whatever it returned.

  Everything `fun` wrote — appended events, advanced checkpoints — is rolled back if it
  raises, and the raise propagates unchanged. An error *return* is not a rollback. A
  call made inside another transaction on the same store joins it instead of committing
  on its own.
  """
  @callback transaction(config(), (-> result)) :: result when result: var

  @doc """
  Whether the calling process is already inside a transaction on this store.

  True inside `c:transaction/2` — including a transaction the caller never opened
  through this store, any transaction on the Postgres backend's repo — and false
  outside one. It answers whether a write made now would still be invisible to other
  processes, which is what a caller asking another process to observe its writes needs
  to know before it waits on them.
  """
  @callback in_transaction?(config()) :: boolean()

  @doc """
  Returns the metadata this backend adds to the store's telemetry events.

  It is merged under the `:backend` key `Ariadne.Flow.Store` sets, so keys identifying
  the storage — the Postgres backend's `:prefix` and `:context` — belong here.
  """
  @callback telemetry_metadata(config()) :: map()

  @doc """
  Serialises the config so `c:load/1` can rebuild it.

  What comes back has to reach the same storage rather than a copy of it: events
  appended through the loaded store are visible to the original, and the other way
  round.

  How far the dumped form travels is the backend's own property, not something this
  contract fixes. `Ariadne.Flow.Store.Postgres` dumps a map of strings and survives
  whatever a job system stores it in. `Ariadne.Flow.Store.InMemory` dumps a map of
  strings, its context and a key, that survives JSON but loads back only on the node
  that built it, and dumping needs its registry started: `Ariadne.Flow.Store.InMemory`
  under a supervisor. A scheduler that hands a store to another node is the one that
  needs a backend whose dumped form survives the trip.
  """
  @callback dump(config()) :: term()

  @doc "Rebuilds a config from `c:dump/1`."
  @callback load(dumped :: term()) :: config()
end
