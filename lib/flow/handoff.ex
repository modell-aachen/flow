defmodule Ariadne.Flow.Handoff do
  @moduledoc false
  alias Ariadne.Flow.Reactor
  alias Ariadne.Flow.ReactorError
  alias Ariadne.Flow.ReactorRun
  alias Ariadne.Flow.Scheduler
  alias Ariadne.Flow.Store

  require Logger

  @enforce_keys [:reactors]
  defstruct [:reactors, scheduler: nil, metadata: %{}, nested: false]

  def new(%{reactors: reactors} = attrs) do
    %__MODULE__{
      reactors: reactors,
      scheduler: Scheduler.normalize(Map.get(attrs, :scheduler)),
      metadata: Map.get(attrs, :metadata, %{}),
      nested: Map.get(attrs, :nested, false)
    }
  end

  def hand_off(%__MODULE__{}, %Store{}, []), do: []
  def hand_off(%__MODULE__{reactors: []}, %Store{}, _events), do: []

  def hand_off(%__MODULE__{nested: true} = handoff, %Store{} = store, events) do
    {awaited, deferrable} =
      handoff
      |> dispatch_runs(store, events)
      |> Enum.split_with(&ReactorRun.sync?/1)

    _dropped = unscheduled(deferrable, handoff, store)

    awaited
  end

  def hand_off(%__MODULE__{} = handoff, %Store{} = store, events) do
    handoff
    |> dispatch_runs(store, events)
    |> unscheduled(handoff, store)
  end

  def catch_up(%__MODULE__{reactors: []}, %Store{}), do: []

  def catch_up(%__MODULE__{reactors: reactors} = handoff, %Store{} = store) do
    Store.init_checkpoints(store, declared_checkpoints(reactors))

    reactors
    |> Enum.filter(&checkpointed?(&1, store))
    |> runs(handoff.metadata)
    |> unscheduled(handoff, store)
  end

  def bootstrap_reactors(%__MODULE__{reactors: reactors} = handoff, %Store{} = store) do
    created = Store.init_checkpoints(store, declared_checkpoints(reactors))

    reactors
    |> Enum.filter(&(&1.reactor().name in created))
    |> runs(handoff.metadata)
    |> unscheduled(handoff, store)
  end

  def execute(reactor_runs, %Store{} = store, opts \\ []) when is_list(reactor_runs) do
    Enum.flat_map(reactor_runs, &report(failures(&1, store, opts)))
  end

  def summarize(failures), do: Enum.map(failures, &Map.take(&1, [:name, :position, :reason]))

  defp failures(reactor_run, store, opts) do
    case ReactorRun.execute(reactor_run, store, opts) do
      :ok ->
        []

      {:error, %ReactorError{failures: failures}} ->
        Enum.map(failures, &Map.merge(&1, %{run: reactor_run, kind: nil, stacktrace: nil}))
    end
  catch
    kind, value -> [caught(reactor_run, kind, value, __STACKTRACE__)]
  end

  defp caught(reactor_run, kind, value, stacktrace) do
    %{
      run: reactor_run,
      name: ReactorRun.name(reactor_run),
      position: nil,
      reason: Exception.normalize(kind, value, stacktrace),
      kind: kind,
      stacktrace: stacktrace
    }
  end

  defp report(failures) do
    Enum.each(failures, fn failure ->
      :telemetry.execute(
        [:ariadne, :flow, :reactor, :failure],
        %{system_time: System.system_time()},
        Map.take(failure, [:name, :position, :reason])
      )

      log(failure)
    end)

    failures
  end

  defp log(%{name: name, position: position} = failure) do
    Logger.error(fn ->
      "[ariadne.flow] reactor #{inspect(name)} failed#{at(position)}: #{describe(failure)}\n" <>
        "Its checkpoint stayed put, so the next dispatch it matches or catch_up runs it again."
    end)
  end

  defp at(nil), do: ""
  defp at(position), do: " at position #{position}"

  defp describe(%{kind: nil, reason: reason}), do: inspect(reason)

  defp describe(%{kind: kind, reason: reason, stacktrace: stacktrace}),
    do: Exception.format(kind, reason, stacktrace)

  defp unscheduled([], %__MODULE__{}, %Store{}), do: []
  defp unscheduled(reactor_runs, %__MODULE__{scheduler: nil}, %Store{}), do: reactor_runs

  defp unscheduled(reactor_runs, %__MODULE__{scheduler: {scheduler, opts}}, %Store{} = store) do
    scheduled =
      reactor_runs
      |> scheduler.schedule(store, opts)
      |> MapSet.new(&ReactorRun.name/1)

    Enum.reject(reactor_runs, &MapSet.member?(scheduled, ReactorRun.name(&1)))
  end

  defp dispatch_runs(%__MODULE__{reactors: reactors, metadata: metadata} = handoff, store, events) do
    started = init_checkpoints(handoff, store, events)

    reactors
    |> Enum.filter(&concerned?(&1.reactor(), started, events))
    |> runs(metadata)
  end

  defp concerned?(%Reactor{} = reactor, started, events) do
    starts_with_history?(reactor, started) or Enum.any?(events, &Reactor.matches?(reactor, &1))
  end

  defp starts_with_history?(%Reactor{start_after_position: :head}, _started), do: false
  defp starts_with_history?(%Reactor{name: name}, started), do: name in started

  defp runs(reactors, metadata) do
    Enum.map(reactors, &ReactorRun.new(%{reactor: &1, metadata: metadata}))
  end

  defp init_checkpoints(%__MODULE__{reactors: reactors}, store, events) do
    before_events = lowest_position(events) - 1

    Store.init_checkpoints(store, Enum.map(reactors, &dispatch_checkpoint(&1, before_events)))
  end

  defp dispatch_checkpoint(reactor_module, before_events) do
    reactor = reactor_module.reactor()

    %{name: reactor.name, position: dispatch_start(reactor, before_events)}
  end

  defp declared_checkpoints(reactors) do
    Enum.flat_map(reactors, fn reactor_module ->
      case reactor_module.reactor() do
        %Reactor{start_after_position: :head} ->
          []

        %Reactor{start_after_position: position, name: name} ->
          [%{name: name, position: position}]
      end
    end)
  end

  defp checkpointed?(reactor_module, store) do
    store
    |> Store.checkpoint(reactor_module.reactor().name)
    |> is_integer()
  end

  defp dispatch_start(%Reactor{start_after_position: :head}, before_events), do: before_events
  defp dispatch_start(%Reactor{start_after_position: position}, _before_events), do: position

  defp lowest_position(events) do
    events
    |> Enum.map(& &1.metadata.position)
    |> Enum.min()
  end
end
