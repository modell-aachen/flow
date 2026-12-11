{:ok, _supervisor} = Supervisor.start_link([Ariadne.Flow.Store.InMemory], strategy: :one_for_one)
ExUnit.start()
