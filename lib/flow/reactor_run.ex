defmodule Ariadne.Flow.ReactorRun do
  @moduledoc false
  alias Ariadne.Flow.ConsumeResult
  alias Ariadne.Flow.Event.Codec
  alias Ariadne.Flow.Reactor
  alias Ariadne.Flow.ReactorError
  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.StoredEventReactor
  require Logger

  @enforce_keys [:reactor]
  defstruct [:reactor, metadata: %{}]

  @around_event_hint ":around_event must be a function of the event's envelope and a zero-arity function handling it, got: "
  @when_busy_hint ":when_busy must be :wait or :return, got: "
  @after_reactor_run_hint ":after_reactor_run must be a function of the reactor module and a map of the checkpoint its run saved and the results of the events it committed, got: "

  def new(%{reactor: reactor_module} = attrs) do
    %__MODULE__{reactor: reactor_module, metadata: Map.get(attrs, :metadata, %{})}
  end

  def sync?(%__MODULE__{reactor: reactor_module}), do: reactor_module.reactor().sync

  def name(%__MODULE__{reactor: reactor_module}), do: reactor_module.reactor().name

  def dump(%__MODULE__{reactor: reactor, metadata: metadata}) do
    %{"reactor" => Atom.to_string(reactor), "metadata" => metadata}
  end

  def load(%{"reactor" => reactor} = payload) do
    new(%{
      reactor: String.to_existing_atom(reactor),
      metadata: Map.get(payload, "metadata", %{})
    })
  end

  def execute(%__MODULE__{reactor: reactor_module}, %Store{} = store, opts \\ []) do
    reactor = reactor_module.reactor()
    around_event = around_event!(Keyword.get(opts, :around_event))
    when_busy = when_busy!(Keyword.get(opts, :when_busy, :wait))

    after_run =
      after_run(
        reactor_module,
        Keyword.get(opts, :after_reactor_run),
        Store.in_transaction?(store)
      )

    stored_event_reactor =
      StoredEventReactor.new(%{
        name: reactor.name,
        query: Reactor.query(reactor),
        handler: fn event -> run_handler(reactor, event, around_event) end
      })

    case consume(store, stored_event_reactor, after_run, when_busy) do
      %ConsumeResult{status: :busy, processed: 0} -> :busy
      result -> catch_up(store, stored_event_reactor, after_run, result)
    end
  end

  def around_event!(nil), do: &handle_directly/2
  def around_event!(around_event) when is_function(around_event, 2), do: around_event

  def around_event!(around_event),
    do: raise(ArgumentError, @around_event_hint <> inspect(around_event))

  def when_busy!(when_busy) when when_busy in [:wait, :return], do: when_busy
  def when_busy!(when_busy), do: raise(ArgumentError, @when_busy_hint <> inspect(when_busy))

  def after_reactor_run!(nil), do: nil

  def after_reactor_run!(after_reactor_run) when is_function(after_reactor_run, 2),
    do: after_reactor_run

  def after_reactor_run!(after_reactor_run),
    do: raise(ArgumentError, @after_reactor_run_hint <> inspect(after_reactor_run))

  defp after_run(reactor_module, after_reactor_run, nested?) do
    case after_reactor_run!(after_reactor_run) do
      nil -> fn _consume_result -> :ok end
      hook -> &report_run(reactor_module, hook, nested?, &1)
    end
  end

  defp report_run(_reactor_module, _hook, _nested?, %ConsumeResult{processed: 0}), do: :ok
  defp report_run(_reactor_module, _hook, true, %ConsumeResult{status: :raised}), do: :ok

  defp report_run(reactor_module, hook, _nested?, %ConsumeResult{} = result),
    do: report_run(reactor_module, hook, result)

  defp report_run(reactor_module, hook, %ConsumeResult{last_position: position, results: results}) do
    hook.(reactor_module, %{checkpoint: position, results: results})
  catch
    kind, value -> report_hook_failure(reactor_module, position, kind, value, __STACKTRACE__)
  end

  defp report_hook_failure(reactor_module, position, kind, value, stacktrace) do
    :telemetry.execute(
      [:ariadne, :flow, :reactor, :after_run_failure],
      %{system_time: System.system_time()},
      %{
        reactor: reactor_module,
        position: position,
        kind: kind,
        reason: Exception.normalize(kind, value, stacktrace)
      }
    )

    Logger.error(fn ->
      "[ariadne.flow] after_reactor_run for #{inspect(reactor_module)} at position " <>
        "#{position} failed: #{Exception.format(kind, value, stacktrace)}\n" <>
        "The run's events are committed and stay checkpointed."
    end)
  end

  defp catch_up(store, %StoredEventReactor{name: name} = stored_event_reactor, after_run, result) do
    case result do
      %ConsumeResult{
        status: :raised,
        failure: %{kind: kind, reason: reason, stacktrace: stacktrace}
      } ->
        :erlang.raise(kind, reason, stacktrace)

      %ConsumeResult{status: :error, last_position: position, failure: %{reason: reason}} ->
        {:error, %ReactorError{failures: [%{name: name, position: position, reason: reason}]}}

      %ConsumeResult{more?: true} ->
        next = consume(store, stored_event_reactor, after_run, :return)
        catch_up(store, stored_event_reactor, after_run, next)

      %ConsumeResult{} ->
        :ok
    end
  end

  defp consume(store, stored_event_reactor, after_run, when_busy) do
    result = Store.consume(store, stored_event_reactor, when_busy: when_busy)
    after_run.(result)
    result
  end

  defp handle_directly(_envelope, handle), do: handle.()

  defp run_handler(reactor, seq, around_event) do
    envelope = Codec.deserialize(seq)

    case handle(reactor, envelope, around_event) do
      :ok -> {:ok, committed(envelope, seq, nil)}
      {:ok, result} -> {:ok, committed(envelope, seq, result)}
      {:error, reason} -> {:error, %{event: seq, reason: reason}}
    end
  end

  defp committed(envelope, seq, result),
    do: %{envelope: envelope, position: seq.position, result: result}

  defp handle(reactor, envelope, around_event) do
    around_event.(envelope, fn -> Reactor.handle(reactor, envelope) end)
  end
end
