defmodule Ariadne.Flow.Json do
  @moduledoc false

  def round_trip(term) do
    library = Application.get_env(:ariadne_flow, :json_library, JSON)
    library.decode!(library.encode!(term))
  end
end
