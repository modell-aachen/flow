defmodule Ariadne.Flow.Store.InMemory do
  @moduledoc false
  @behaviour Ariadne.Flow.Store.Backend

  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.Backend
  alias Ariadne.Flow.Store.Consumption
  alias Ariadne.Flow.Store.InMemory.State
  alias Ariadne.Flow.Store.Record
  alias Ariadne.Flow.Store.StoredEventReactor

  @enforce_keys [:agent, :context, :json]
  defstruct [:agent, :context, :json]

  @unlocked :"$ariadne_flow_consume_unlocked"
  @registry Ariadne.Flow.Store.InMemory.Registry

  def child_spec(_opts), do: Registry.child_spec(keys: :unique, name: @registry)

  @doc """
  Starts an empty store, linked to the calling process.

  `:context` labels the store in its telemetry metadata and defaults to `"default"`. It
  isolates nothing: every store is its own scope, whatever its context.

  `json: true` runs event data and metadata through Postgrex's JSON library on append, so
  they come back with string keys and JSON values, as the Postgres store's jsonb returns
  them. It defaults to `false`, handing back the terms that were appended.
  """
  @impl Backend
  def init(opts \\ []) do
    {:ok, agent} = Agent.start_link(fn -> State.init(opts) end)

    config = %__MODULE__{
      agent: agent,
      context: Keyword.get(opts, :context, "default"),
      json: Keyword.get(opts, :json, false)
    }

    %Store{module: __MODULE__, config: config}
  end

  @impl Backend
  def read(%__MODULE__{agent: agent}, query, opts) do
    Agent.get(agent, &State.read(&1, query, opts))
  end

  @impl Backend
  def append(%__MODULE__{agent: agent, json: json}, events, opts) do
    {events, opts} = stored_shape(json, events, opts)

    Agent.get_and_update(agent, fn state ->
      case State.append(state, events, opts) do
        {:ok, new_state, appended_events} ->
          {{:ok, %{events: appended_events}}, new_state}

        {:error, reason} ->
          {{:error, reason}, state}
      end
    end)
  end

  @impl Backend
  def count(%__MODULE__{agent: agent}) do
    Agent.get(agent, &State.count/1)
  end

  # The handler runs in the calling process rather than in the agent callback, so it can
  # reach the store it is consuming from — read it, append to it, dispatch into it.
  @impl Backend
  def consume(%__MODULE__{} = config, %StoredEventReactor{} = reactor, opts) do
    Consumption.run(Keyword.get(opts, :when_busy, :wait), &consume_next(config, reactor, &1))
  end

  @impl Backend
  def checkpoint(%__MODULE__{agent: agent}, name) do
    Agent.get(agent, &State.checkpoint(&1, name))
  end

  @impl Backend
  def init_checkpoints(%__MODULE__{agent: agent}, checkpoints) do
    Agent.get_and_update(agent, &State.init_checkpoints(&1, checkpoints))
  end

  @impl Backend
  def transaction(%__MODULE__{agent: agent} = config, fun) when is_function(fun, 0) do
    if in_transaction?(config), do: fun.(), else: rolling_back_on_raise(agent, fun)
  end

  # The transaction is the calling process's, so whether one is open is process-local
  # state — the agent holds the events, not who is currently writing them.
  @impl Backend
  def in_transaction?(%__MODULE__{agent: agent}), do: Process.get(transaction_key(agent), false)

  @impl Backend
  def telemetry_metadata(%__MODULE__{context: context}), do: %{context: context}

  @impl Backend
  def dump(%__MODULE__{agent: agent, context: context, json: json}) do
    case Agent.get(agent, fn _state -> own_key() end) do
      {:ok, key} ->
        %{"key" => key, "context" => context, "json" => json}

      :no_registry ->
        raise ArgumentError,
              "dumping an in-memory store needs its registry: " <>
                "start Ariadne.Flow.Store.InMemory under a supervisor"
    end
  end

  @impl Backend
  def load(%{"key" => key, "context" => context, "json" => json}) when is_binary(key) do
    with [{agent, _value}] <- Registry.lookup(@registry, key),
         true <- Process.alive?(agent) do
      %__MODULE__{agent: agent, context: context, json: json}
    else
      _gone ->
        raise ArgumentError,
              "no in-memory store is registered under #{inspect(key)} on this node"
    end
  end

  defp stored_shape(false, events, opts), do: {events, opts}

  defp stored_shape(true, events, opts) do
    records = Enum.map(List.wrap(events), &record_through_json/1)
    {records, Keyword.update(opts, :metadata, %{}, &through_json/1)}
  end

  defp record_through_json(%Record{data: data} = record),
    do: %Record{record | data: through_json(data)}

  defp through_json(term) do
    json_library = Application.get_env(:postgrex, :json_library, Jason)
    json_library.decode!(json_library.encode!(term))
  end

  defp own_key do
    if Process.whereis(@registry), do: {:ok, existing_or_new_key()}, else: :no_registry
  end

  defp existing_or_new_key do
    case Registry.keys(@registry, self()) do
      [key] -> key
      [] -> register_new_key()
    end
  end

  defp register_new_key do
    key = Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
    {:ok, _owner} = Registry.register(@registry, key, nil)
    key
  end

  defp rolling_back_on_raise(agent, fun) do
    snapshot = Agent.get(agent, & &1)
    Process.put(transaction_key(agent), true)

    try do
      fun.()
    catch
      kind, reason ->
        Agent.update(agent, &State.restore(snapshot, &1))
        :erlang.raise(kind, reason, __STACKTRACE__)
    after
      Process.delete(transaction_key(agent))
    end
  end

  defp consume_next(
         %__MODULE__{agent: agent} = config,
         %StoredEventReactor{name: name} = reactor,
         when_busy
       ) do
    case holding_consume_lock(agent, name, when_busy, fn -> consume_locked(config, reactor) end) do
      :busy -> Consumption.busy_outcome(__MODULE__, config, reactor)
      outcome -> outcome
    end
  end

  defp consume_locked(
         %__MODULE__{agent: agent} = config,
         %StoredEventReactor{name: name} = reactor
       ) do
    transaction(config, fn ->
      Consumption.step(__MODULE__, config, reactor, &put_checkpoint(agent, name, &1))
    end)
  end

  defp put_checkpoint(agent, name, position),
    do: Agent.update(agent, &State.put_checkpoint(&1, name, position))

  # Held per reactor name, and re-entered rather than waited on by the process already
  # holding it — a handler consuming its own reactor again would otherwise wait forever.
  defp holding_consume_lock(agent, name, when_busy, fun) do
    key = consume_lock_key(agent, name)

    cond do
      Process.get(key, false) -> fun.()
      lock_consume(agent, name, when_busy) == :busy -> :busy
      true -> holding_acquired_lock(agent, name, key, fun)
    end
  end

  defp holding_acquired_lock(agent, name, key, fun) do
    Process.put(key, true)

    try do
      fun.()
    after
      Process.delete(key)
      unlock_consume(agent, name)
    end
  end

  defp lock_consume(agent, name, when_busy) do
    # The callback runs in the agent, so the process taking the lock has to be named here.
    caller = self()

    case Agent.get_and_update(agent, &State.lock_consume(&1, name, caller, when_busy)) do
      :ok -> :ok
      :busy -> :busy
      {:wait, holder} -> await_lock(agent, name, Process.monitor(holder))
    end
  end

  defp await_lock(agent, name, monitor_ref) do
    receive do
      {@unlocked, ^agent, ^name} ->
        Process.demonitor(monitor_ref, [:flush])
        lock_consume(agent, name, :wait)

      {:DOWN, ^monitor_ref, :process, _holder, _reason} ->
        lock_consume(agent, name, :wait)
    end
  end

  defp unlock_consume(agent, name) do
    agent
    |> Agent.get_and_update(&State.unlock_consume(&1, name))
    |> Enum.each(&send(&1, {@unlocked, agent, name}))
  end

  defp consume_lock_key(agent, name), do: {__MODULE__, :consume, agent, name}

  defp transaction_key(agent), do: {__MODULE__, :transaction, agent}
end
