defmodule Ariadne.Flow.Test.SandboxTest do
  use ExUnit.Case, async: true

  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.InMemory
  alias Ariadne.Flow.Test.BarePeer
  alias Ariadne.Flow.Test.Sandbox

  test "gives a test the same store for the same key and another for another key" do
    store = Sandbox.checkout(:tenant_a)

    assert Sandbox.checkout(:tenant_a) == store
    refute Sandbox.checkout(:tenant_b) == store
  end

  test "creates the store with the given options" do
    assert %Store{config: %InMemory{context: "billing"}} =
             Sandbox.checkout(:tenant_a, context: "billing")
  end

  test "gives a task started by the test the test's store" do
    store = Sandbox.checkout(:tenant_a)

    assert store == Task.await(Task.async(fn -> Sandbox.checkout(:tenant_a) end))
  end

  test "keeps a store a task created first alive after the task exits" do
    store = Task.await(Task.async(fn -> Sandbox.checkout(:tenant_a) end))

    assert Process.alive?(agent(store))
    assert Sandbox.checkout(:tenant_a) == store
  end

  test "stops a store and drops its key when its owner exits" do
    {owner, store} = start_stand_in_owner(:tenant_a)
    monitor = Process.monitor(agent(store))

    Process.exit(owner, :shutdown)

    assert_receive {:DOWN, ^monitor, :process, _agent, _reason}
    assert key_dropped?({Sandbox, owner, :tenant_a})
  end

  test "ends concurrent first calls with one store" do
    test_pid = self()

    tasks =
      for _caller <- 1..20 do
        Task.async(fn ->
          receive do: (:go -> Sandbox.checkout(:tenant_a))
        end)
      end

    Enum.each(tasks, &send(&1.pid, :go))
    stores = Task.await_many(tasks)

    assert [_one] = Enum.uniq(stores)

    assert [{_agent, _store}] =
             Registry.lookup(InMemory.registry(), {Sandbox, test_pid, :tenant_a})
  end

  test "refuses without the registry, naming what to start" do
    peer = BarePeer.start_link()

    assert_raise ArgumentError, ~r/start Ariadne\.Flow\.Store\.InMemory under a supervisor/, fn ->
      :peer.call(peer, Sandbox, :checkout, [:tenant_a])
    end
  end

  defp start_stand_in_owner(key) do
    test_pid = self()

    owner =
      spawn(fn ->
        send(test_pid, {:store, Sandbox.checkout(key)})
        Process.sleep(:infinity)
      end)

    assert_receive {:store, store}
    {owner, store}
  end

  defp key_dropped?(name, attempts \\ 100)

  defp key_dropped?(_name, 0), do: false

  defp key_dropped?(name, attempts) do
    Registry.lookup(InMemory.registry(), name) == [] or
      (Process.sleep(1) && key_dropped?(name, attempts - 1))
  end

  defp agent(%Store{config: %InMemory{agent: agent}}), do: agent
end
