defmodule Ariadne.Flow.EventReducer do
  alias Ariadne.Flow.Envelope
  alias Ariadne.Flow.Event.Codec
  alias Ariadne.Flow.Filter
  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.SequencedRecord

  @callback reduce(reducer :: struct(), events :: [Envelope.t()]) :: any()

  @callback query(reducer :: struct()) :: list()

  def evaluate(%module{} = event_reducer, %Store{} = store, opts \\ []) do
    read = Store.read(store, module.query(event_reducer), Keyword.take(opts, [:after]))
    result = module.reduce(event_reducer, Enum.map(read.events, &Codec.deserialize/1))

    %{result: result, read: read}
  end

  def last_position(%module{} = event_reducer, events) when is_list(events) do
    filters = Enum.map(module.query(event_reducer), &Filter.new/1)

    events
    |> Enum.reverse()
    |> Enum.find_value(0, &matching_position(&1, filters))
  end

  defp matching_position(%SequencedRecord{record: record, position: position}, filters) do
    if Enum.any?(filters, &Filter.matches?(&1, record)), do: position
  end
end
