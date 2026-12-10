defmodule Ariadne.Flow.Store.InMemory do
  @moduledoc false
  @behaviour Ariadne.Flow.Store.Backend

  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.Backend
  alias Ariadne.Flow.Store.Consumption
  alias Ariadne.Flow.Store.InMemory.State
  alias Ariadne.Flow.Store.StoredEventReactor

  @batch_size 100
  @unlocked :"$ariadne_flow_consume_unlocked"

  @doc """
  Starts an empty store, linked to the calling process. It takes no options.
  """
  @impl Backend
  def init(opts \\ []) do
    {:ok, agent} = Agent.start_link(fn -> State.init(opts) end)
    %Store{module: __MODULE__, config: agent}
  end

  @impl Backend
  def read(agent, query, opts) do
    Agent.get(agent, &State.read(&1, query, opts))
  end

  @impl Backend
  def append(agent, events, opts) do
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
  def count(agent) do
    Agent.get(agent, &State.count/1)
  end

  # The handler runs in the calling process rather than in the agent callback, so it can
  # reach the store it is consuming from — read it, append to it, dispatch into it.
  @impl Backend
  def consume(agent, %StoredEventReactor{when_busy: when_busy} = reactor) do
    Consumption.run(@batch_size, when_busy, &consume_next(agent, reactor, &1))
  end

  @impl Backend
  def checkpoint(agent, name) do
    Agent.get(agent, &State.checkpoint(&1, name))
  end

  @impl Backend
  def init_checkpoints(agent, checkpoints) do
    Agent.get_and_update(agent, &State.init_checkpoints(&1, checkpoints))
  end

  @impl Backend
  def transaction(agent, fun) when is_function(fun, 0) do
    if in_transaction?(agent), do: fun.(), else: rolling_back_on_raise(agent, fun)
  end

  # The transaction is the calling process's, so whether one is open is process-local
  # state — the agent holds the events, not who is currently writing them.
  @impl Backend
  def in_transaction?(agent), do: Process.get(transaction_key(agent), false)

  @impl Backend
  def telemetry_metadata(_agent), do: %{}

  # The store's serialized form is the agent itself, so it round-trips only within
  # the same node — for in-process schedulers, not for handing a store to another node.
  @impl Backend
  def dump(agent), do: agent

  @impl Backend
  def load(agent), do: agent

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

  defp consume_next(agent, %StoredEventReactor{name: name} = reactor, when_busy) do
    case holding_consume_lock(agent, name, when_busy, fn -> consume_locked(agent, reactor) end) do
      :busy -> {:busy, checkpoint(agent, name) || 0}
      outcome -> outcome
    end
  end

  defp consume_locked(agent, %StoredEventReactor{name: name, handler: handler} = reactor) do
    transaction(agent, fn ->
      {prior_position, events} =
        Agent.get(agent, &State.unconsumed(&1, reactor, Consumption.lookahead()))

      Consumption.next(events, prior_position, handler, &put_checkpoint(agent, name, &1))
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
