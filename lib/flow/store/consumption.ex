defmodule Ariadne.Flow.Store.Consumption do
  @moduledoc false
  alias Ariadne.Flow.ConsumeResult
  alias Ariadne.Flow.Store.StoredEventReactor

  @lookahead 2
  @batch_size 100

  def run(when_busy, step) when when_busy in [:wait, :return] and is_function(step, 1) do
    nothing_consumed()
    |> continue(@batch_size, when_busy, step)
    |> in_position_order()
  end

  def step(
        module,
        config,
        %StoredEventReactor{name: name, query: query, handler: handler},
        save_checkpoint
      )
      when is_atom(module) and is_function(save_checkpoint, 1) do
    prior_position = module.checkpoint(config, name) || 0
    %{events: events} = module.read(config, query, after: prior_position, limit: @lookahead)

    next(events, prior_position, handler, save_checkpoint)
  end

  def busy_outcome(module, config, %StoredEventReactor{name: name}),
    do: {:busy, module.checkpoint(config, name) || 0}

  defp next([], prior_position, _handler, _save_checkpoint), do: {:drained, prior_position}

  defp next([event | following], prior_position, handler, save_checkpoint)
       when is_function(handler, 1) and is_function(save_checkpoint, 1) do
    case handler.(event) do
      {:ok, result} ->
        save_checkpoint.(event.position)
        {:handled, result, event.position, following != []}

      {:error, failure} ->
        {:failed, failure, prior_position}
    end
  end

  defp continue(%ConsumeResult{} = consumed, remaining, when_busy, step) do
    case guarded(step, when_busy) do
      {:raised, failure} ->
        %ConsumeResult{consumed | status: :raised, failure: failure}

      {:busy, position} ->
        busy(consumed, position)

      {:drained, position} ->
        %ConsumeResult{consumed | last_position: position}

      {:failed, failure, position} ->
        %ConsumeResult{consumed | status: :error, failure: failure, last_position: position}

      {:handled, result, position, more?} ->
        consumed
        |> handled(result, position)
        |> continue_while(more? and remaining > 1, more?, remaining, step)
    end
  end

  defp guarded(step, when_busy) do
    step.(when_busy)
  catch
    kind, reason -> {:raised, %{kind: kind, reason: reason, stacktrace: __STACKTRACE__}}
  end

  defp continue_while(%ConsumeResult{} = consumed, true, _more?, remaining, step),
    do: continue(consumed, remaining - 1, :return, step)

  defp continue_while(%ConsumeResult{} = consumed, false, more?, _remaining, _step),
    do: %ConsumeResult{consumed | more?: more?}

  defp handled(%ConsumeResult{} = consumed, result, position) do
    %ConsumeResult{
      consumed
      | processed: consumed.processed + 1,
        results: [result | consumed.results],
        last_position: position
    }
  end

  defp busy(%ConsumeResult{processed: 0} = consumed, position),
    do: %ConsumeResult{consumed | status: :busy, last_position: position}

  defp busy(%ConsumeResult{} = consumed, _position),
    do: %ConsumeResult{consumed | status: :busy}

  defp in_position_order(%ConsumeResult{results: results} = consumed),
    do: %ConsumeResult{consumed | results: Enum.reverse(results)}

  defp nothing_consumed,
    do: %ConsumeResult{status: :ok, processed: 0, results: [], last_position: 0, more?: false}
end
