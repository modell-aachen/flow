defmodule Ariadne.Flow.ConsumeResult do
  alias Ariadne.Flow.Envelope

  @enforce_keys [:status, :processed, :last_position, :more?]
  defstruct [
    :status,
    :processed,
    :last_position,
    :more?,
    results: [],
    failure: nil
  ]

  @type t :: %__MODULE__{
          status: :ok | :error | :busy | :raised,
          processed: non_neg_integer(),
          results: [%{envelope: Envelope.t(), position: pos_integer(), result: term()}],
          last_position: non_neg_integer(),
          more?: boolean(),
          failure: term()
        }
end
