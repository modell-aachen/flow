defmodule Ariadne.Flow.Store.StoredEventReactor do
  @moduledoc false
  alias Ariadne.Flow.Query
  alias Ariadne.Flow.Store.SequencedRecord

  @enforce_keys [:name, :query, :handler]
  defstruct [:name, :query, :handler, when_busy: :wait]

  @query_hint_only_last_event "A reactor's query cannot ask for only_last_event — every event it leaves out is checkpointed past and never delivered"

  @type handler ::
          ([SequencedRecord.t()] -> {:ok, [term()]} | {:error, [term()], term()})

  @type when_busy :: :wait | :return

  @type t :: %__MODULE__{
          name: String.t(),
          query: Query.t(),
          handler: handler(),
          when_busy: when_busy()
        }

  def new(%{name: name, query: query, handler: handler} = attrs)
      when is_binary(name) and is_list(query) and is_function(handler, 1) do
    %__MODULE__{
      name: name,
      query: new_query(query),
      handler: handler,
      when_busy: Map.get(attrs, :when_busy, :wait)
    }
  end

  defp new_query(query) do
    %Query{filters: filters} = normalised = Query.new(query)

    if Enum.any?(filters, & &1.only_last_event),
      do: raise(ArgumentError, @query_hint_only_last_event),
      else: normalised
  end
end
