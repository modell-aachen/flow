defmodule Ariadne.Flow.Test.SandboxTest do
  use ExUnit.Case, async: true

  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.InMemory
  alias Ariadne.Flow.Test.BarePeer
  alias Ariadne.Flow.Test.Sandbox

  @courses [prefix: "public", context: "courses"]

  test "gives a test the same store for the same prefix and context" do
    assert Sandbox.checkout(@courses) == Sandbox.checkout(@courses)
  end

  test "gives a test another store for another prefix or context" do
    store = Sandbox.checkout(@courses)

    refute Sandbox.checkout(prefix: "other", context: "courses") == store
    refute Sandbox.checkout(prefix: "public", context: "billing") == store
  end

  test "labels the store with its context" do
    assert %Store{config: %InMemory{context: "courses"}} = Sandbox.checkout(@courses)
  end

  test "defaults prefix and context the way the Postgres store does" do
    assert %Store{config: %InMemory{context: "default"}} = store = Sandbox.checkout()
    assert Sandbox.checkout(prefix: "public", context: "default") == store
  end

  test "gives a task started by the test the test's store" do
    store = Sandbox.checkout(@courses)

    assert store == Task.await(Task.async(fn -> Sandbox.checkout(@courses) end))
  end

  test "keeps a store a task created first alive after the task exits" do
    store = Task.await(Task.async(fn -> Sandbox.checkout(@courses) end))

    assert Process.alive?(agent(store))
    assert Sandbox.checkout(@courses) == store
  end

  test "stops a store and drops its key when its owner exits" do
    {owner, store} = start_stand_in_owner(@courses)
    monitor = Process.monitor(agent(store))

    Process.exit(owner, :shutdown)

    assert_receive {:DOWN, ^monitor, :process, _agent, _reason}
    assert key_dropped?({Sandbox, owner, {"public", "courses"}})
  end

  test "ends concurrent first calls with one store" do
    test_pid = self()

    tasks =
      for _caller <- 1..20 do
        Task.async(fn ->
          receive do: (:go -> Sandbox.checkout(@courses))
        end)
      end

    Enum.each(tasks, &send(&1.pid, :go))
    stores = Task.await_many(tasks)

    assert [_one] = Enum.uniq(stores)

    assert [{_agent, _store}] =
             Registry.lookup(InMemory.registry(), {Sandbox, test_pid, {"public", "courses"}})
  end

  test "refuses without the registry, naming what to start" do
    peer = BarePeer.start_link()

    assert_raise ArgumentError, ~r/start Ariadne\.Flow\.Store\.InMemory under a supervisor/, fn ->
      :peer.call(peer, Sandbox, :checkout, [@courses])
    end
  end

  defp start_stand_in_owner(opts) do
    test_pid = self()

    owner =
      spawn(fn ->
        send(test_pid, {:store, Sandbox.checkout(opts)})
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
