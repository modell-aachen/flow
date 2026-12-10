defmodule Ariadne.Flow.Test.UnboxedStore do
  @moduledoc false
  import Ecto.Query

  alias Ariadne.Flow.Store.Postgres
  alias Ariadne.Flow.Test.Repo
  alias Ecto.Adapters.SQL.Sandbox

  @prefix "postgres_store_test_schema"

  def unique(name) do
    context = "#{name}_#{System.unique_integer([:positive])}"
    ExUnit.Callbacks.on_exit(fn -> unboxed(fn -> purge(context) end) end)
    store(context)
  end

  def store(context), do: Postgres.init(repo: Repo, prefix: @prefix, context: context)

  def unboxed(fun), do: Sandbox.unboxed_run(Repo, fun)

  def purge(context) do
    positions =
      Repo.all(from(e in "ariadne_flow_store", where: e.context == ^context, select: e.position),
        prefix: @prefix
      )

    delete_all(from(t in "ariadne_flow_store_tags", where: t.position in ^positions))
    delete_all(from(e in "ariadne_flow_store", where: e.context == ^context))

    delete_all(from(c in "ariadne_flow_store_reactor_checkpoints", where: c.context == ^context))
  end

  defp delete_all(query), do: Repo.delete_all(query, prefix: @prefix)
end
