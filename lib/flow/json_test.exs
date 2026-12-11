defmodule Ariadne.Flow.JsonTest do
  use ExUnit.Case, async: false

  alias Ariadne.Flow.Envelope
  alias Ariadne.Flow.Json
  alias Ariadne.Flow.Store
  alias Ariadne.Flow.Store.InMemory
  alias Ariadne.Flow.Store.Record
  alias Ariadne.Flow.Store.SequencedRecord
  alias Ariadne.Flow.Test.Gwt.Helpers

  defmodule JasonOnlyValue do
    @derive Jason.Encoder
    defstruct [:amount, :currency]
  end

  defmodule PricedEncoder do
    def encode(%{price: price}), do: %{data: %{"price" => price}, tags: []}
    def decode(event, %{"price" => price}, _metadata), do: %{event | price: price}
  end

  defmodule PriceSet do
    @derive {Ariadne.Flow.Event, type: "price-set", to: PricedEncoder}
    defstruct [:price]
  end

  @encoded_price %{"amount" => 12, "currency" => "EUR"}

  setup do
    previous = Application.fetch_env(:ariadne_flow, :json_library)
    on_exit(fn -> restore_json_library(previous) end)
  end

  describe "round_trip/1 with the default library" do
    setup do
      Application.delete_env(:ariadne_flow, :json_library)
    end

    test "hands back string keys and JSON values" do
      assert %{"at" => "2026-12-11T12:00:00Z", "nested" => %{"count" => 1}} =
               Json.round_trip(%{at: ~U[2026-12-11 12:00:00Z], nested: %{count: 1}})
    end

    test "cannot encode a struct that implements only Jason.Encoder" do
      assert_raise Protocol.UndefinedError, fn -> Json.round_trip(%{price: price()}) end
    end
  end

  describe "with json_library: Jason" do
    setup do
      Application.put_env(:ariadne_flow, :json_library, Jason)
    end

    test "round_trip/1 encodes a Jason.Encoder struct" do
      assert %{"price" => @encoded_price} = Json.round_trip(%{price: price()})
    end

    test "the in-memory store appends and reads back a Jason.Encoder struct" do
      store = InMemory.init()

      {:ok, _appended} =
        Store.append(store, [%Record{type: "price-set", data: %{price: price()}, tags: []}],
          metadata: %{price: price()}
        )

      assert %Store.Read{
               events: [
                 %SequencedRecord{
                   record: %Record{data: %{"price" => @encoded_price}},
                   metadata: %{"price" => @encoded_price}
                 }
               ]
             } = Store.read(store)
    end

    test "Gwt.given builds an envelope around a Jason.Encoder struct" do
      assert [%Envelope{event: %PriceSet{price: @encoded_price}}] =
               Helpers.given([%PriceSet{price: price()}])
    end
  end

  defp price, do: %JasonOnlyValue{amount: 12, currency: "EUR"}

  defp restore_json_library({:ok, library}),
    do: Application.put_env(:ariadne_flow, :json_library, library)

  defp restore_json_library(:error), do: Application.delete_env(:ariadne_flow, :json_library)
end
