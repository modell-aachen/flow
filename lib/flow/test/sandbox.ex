defmodule Ariadne.Flow.Test.Sandbox do
  @moduledoc false

  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.InMemory

  def checkout(opts \\ []) do
    registry = InMemory.registry()
    owner = List.last([self() | Process.get(:"$callers", [])])
    prefix = Keyword.get(opts, :prefix, "public")
    context = Keyword.get(opts, :context, "default")
    name = {__MODULE__, owner, {prefix, context}}

    case Registry.lookup(registry, name) do
      [{_agent, store}] -> store
      [] -> start(registry, name, owner, context)
    end
  end

  defp start(registry, name, owner, context) do
    %Store{config: %InMemory{agent: agent}} = store = InMemory.init(context: context)
    Process.unlink(agent)

    case Agent.get(agent, fn _state -> register(registry, name, store, owner) end) do
      {:ok, _agent} ->
        store

      {:error, {:already_registered, _winner}} ->
        Agent.stop(agent)
        [{_winner, winning_store}] = Registry.lookup(registry, name)
        winning_store
    end
  end

  defp register(registry, name, store, owner) do
    with {:ok, _agent} = registered <- Registry.register(registry, name, store) do
      Process.link(owner)
      registered
    end
  end
end
