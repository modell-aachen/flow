defmodule Ariadne.Flow.Store.Consumption do
  @moduledoc false
  alias Ariadne.Flow.ConsumeResult
  alias Ariadne.Flow.Store.StoredEventReactor

  @lookahead 2

  def run(batch_size, when_busy, step)
      when is_integer(batch_size) and batch_size > 0 and when_busy in [:wait, :return] and
             is_function(step, 1) do
    continue(nothing_consumed(), batch_size, when_busy, step)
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
    case handler.([event]) do
      {:ok, results} ->
        save_checkpoint.(event.position)
        {:handled, results, event.position, following != []}

      {:error, _uncommitted, failure} ->
        {:failed, failure, prior_position}
    end
  end

  defp continue(%ConsumeResult{} = consumed, remaining, when_busy, step) do
    case step.(when_busy) do
      {:busy, position} ->
        busy(consumed, position)

      {:drained, position} ->
        %ConsumeResult{consumed | last_position: position}

      {:failed, failure, position} ->
        %ConsumeResult{consumed | status: :error, failure: failure, last_position: position}

      {:handled, results, position, more?} ->
        consumed
        |> handled(results, position)
        |> continue_while(more? and remaining > 1, more?, remaining, step)
    end
  end

  defp continue_while(%ConsumeResult{} = consumed, true, _more?, remaining, step),
    do: continue(consumed, remaining - 1, :return, step)

  defp continue_while(%ConsumeResult{} = consumed, false, more?, _remaining, _step),
    do: %ConsumeResult{consumed | more?: more?}

  defp handled(%ConsumeResult{} = consumed, results, position) do
    %ConsumeResult{
      consumed
      | processed: consumed.processed + length(results),
        results: consumed.results ++ results,
        last_position: position
    }
  end

  defp busy(%ConsumeResult{processed: 0} = consumed, position),
    do: %ConsumeResult{consumed | status: :busy, last_position: position}

  defp busy(%ConsumeResult{} = consumed, _position),
    do: %ConsumeResult{consumed | status: :busy}

  defp nothing_consumed,
    do: %ConsumeResult{status: :ok, processed: 0, results: [], last_position: 0, more?: false}
end
