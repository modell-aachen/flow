defmodule Ariadne.Flow.Test.BarePeer do
  @moduledoc false

  def start_link do
    code_path_args = Enum.flat_map(:code.get_path(), &[~c"-pa", &1])
    {:ok, peer, _node} = :peer.start_link(%{connection: :standard_io, args: code_path_args})
    {:ok, _apps} = :peer.call(peer, Application, :ensure_all_started, [:elixir])
    peer
  end
end
