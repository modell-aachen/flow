defmodule Ariadne.Flow.Application do
  @moduledoc false
  alias Ariadne.Flow.AppendConditionError
  alias Ariadne.Flow.Attempts
  alias Ariadne.Flow.CommandError
  alias Ariadne.Flow.CommandHandler
  alias Ariadne.Flow.Consistency
  alias Ariadne.Flow.EventReducer
  alias Ariadne.Flow.Handoff
  alias Ariadne.Flow.PostCommitError
  alias Ariadne.Flow.Reactor
  alias Ariadne.Flow.ReactorError
  alias Ariadne.Flow.ReactorRun
  alias Ariadne.Flow.Scheduler
  alias Ariadne.Flow.Store

  defstruct [:store, :around_event, :after_reactor_run, reactors: [], scheduler: nil]

  def new(%{store: %Store{} = store} = attrs) do
    %__MODULE__{
      store: store,
      reactors: distinctly_named(Map.get(attrs, :reactors, [])),
      scheduler: Scheduler.normalize(Map.get(attrs, :scheduler)),
      around_event: ReactorRun.around_event!(Map.get(attrs, :around_event)),
      after_reactor_run: ReactorRun.after_reactor_run!(Map.get(attrs, :after_reactor_run))
    }
  end

  def dispatch(
        %__MODULE__{store: store, reactors: reactors, scheduler: scheduler} = application,
        command,
        opts \\ []
      ) do
    nested = Store.in_transaction?(store)
    metadata = Keyword.get(opts, :metadata, %{})

    command_handler =
      CommandHandler.new(%{
        command: command,
        metadata: metadata,
        created_at: Keyword.get(opts, :created_at)
      })

    handoff =
      Handoff.new(%{reactors: reactors, scheduler: scheduler, metadata: metadata, nested: nested})

    consistency =
      Consistency.new(%{
        reactors: reactors,
        nested: nested,
        await_timeout: Keyword.get(opts, :await_timeout)
      })

    attempts = Attempts.new(%{attempts: Keyword.get(opts, :attempts), nested: nested})

    :telemetry.span([:ariadne, :flow, :dispatch], %{}, fn ->
      {committed, attempted} =
        Attempts.run(attempts, fn -> append_and_hand_off(store, command_handler, handoff) end)

      result = react(committed, application, consistency, nested)

      {result, %{attempts: attempted}, %{result: outcome(result)}}
    end)
  end

  def dispatch!(%__MODULE__{} = application, command, opts \\ []) do
    case dispatch(application, command, opts) do
      {:error, %AppendConditionError{} = error} -> raise error
      {:error, reason} -> raise CommandError, reason: reason
      result -> result
    end
  end

  def catch_up(%__MODULE__{store: store} = application, opts \\ []) do
    application
    |> out_of_band_handoff(opts)
    |> Handoff.catch_up(store)
    |> execute(application)
    |> reactor_error()
  end

  def bootstrap_reactors(%__MODULE__{store: store} = application, opts \\ []) do
    application
    |> out_of_band_handoff(opts)
    |> Handoff.bootstrap_reactors(store)
    |> execute(application)
    |> reactor_error()
  end

  def first_unhandled_position(%__MODULE__{store: store}, reactor_modules) do
    reactor_modules
    |> Enum.map(&first_unhandled(store, &1.reactor()))
    |> Enum.reject(&is_nil/1)
    |> Enum.min(fn -> nil end)
  end

  def caught_up?(%__MODULE__{} = application, reactor_modules, position) do
    application
    |> first_unhandled_position(reactor_modules)
    |> beyond?(position)
  end

  def query(%__MODULE__{store: store}, event_reducer) do
    EventReducer.evaluate(event_reducer, store).result
  end

  defp distinctly_named(reactors) do
    case reactors
         |> Enum.frequencies_by(& &1.reactor().name)
         |> Enum.filter(&(elem(&1, 1) > 1)) do
      [] ->
        reactors

      repeated ->
        raise ArgumentError,
              "reactors must be distinctly named, a name being what a checkpoint is keyed " <>
                "on — repeated: #{Enum.map_join(repeated, ", ", &inspect(elem(&1, 0)))}"
    end
  end

  defp first_unhandled(store, %Reactor{name: name} = reactor) do
    checkpoint = Store.checkpoint(store, name) || 0

    case Store.read(store, Reactor.query(reactor), after: checkpoint, limit: 1).events do
      [%{position: position}] -> position
      [] -> nil
    end
  end

  defp beyond?(nil, _position), do: true
  defp beyond?(first_unhandled, position), do: first_unhandled > position

  defp out_of_band_handoff(%__MODULE__{reactors: reactors, scheduler: scheduler}, opts) do
    Handoff.new(%{
      reactors: reactors,
      scheduler: scheduler,
      metadata: Keyword.get(opts, :metadata, %{})
    })
  end

  defp append_and_hand_off(store, command_handler, handoff) do
    Store.transaction(store, fn ->
      with {:ok, %{events: events} = result} <- CommandHandler.handle(command_handler, store) do
        {:ok, result, Handoff.hand_off(handoff, store, events)}
      end
    end)
  end

  defp react({:ok, result, reactor_runs}, application, consistency, nested) do
    reactor_runs
    |> execute(application)
    |> surface(nested)

    await({:ok, result}, consistency, application.store)
  end

  defp react(result, _application, _consistency, _nested), do: result

  defp execute(reactor_runs, %__MODULE__{store: store} = application) do
    Handoff.execute(reactor_runs, store,
      around_event: application.around_event,
      after_reactor_run: application.after_reactor_run
    )
  end

  defp surface(failures, nested) do
    case Enum.filter(failures, &ReactorRun.sync?(&1.run)) do
      [] -> :ok
      awaited -> raise PostCommitError.failure(Handoff.summarize(awaited), nested)
    end
  end

  defp reactor_error([]), do: :ok
  defp reactor_error(failures), do: {:error, %ReactorError{failures: Handoff.summarize(failures)}}

  defp outcome({:ok, _result}), do: :ok
  defp outcome({:error, %AppendConditionError{}}), do: :conflict
  defp outcome({:error, _reason}), do: :error

  defp await({:ok, %{events: events}} = result, consistency, store) do
    case Consistency.await(consistency, store, events) do
      :ok -> result
      {:error, %PostCommitError{} = error} -> raise error
    end
  end
end
