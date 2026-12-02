defmodule Decree.EventStore.QuerySubscriptionTest do
  use Decree.PostgresCase

  # `Decree.EventStore.subscribe_to/6` takes a query source, `{:query, items}`
  # (sparkle-space/sparklespace#9636): the store's `$all` subscription under the same name,
  # reading only the items' types and every upcaster's source type.
  #
  # decree's own test build does not consolidate protocols (`consolidate_protocols:` in
  # `mix.exs`), so `Decree.Event.Upcaster.__protocol__(:impls)` answers `:not_consolidated`
  # here, and a query source subscribes unfiltered. A test of the filtered read runs under a
  # consolidated protocol, loaded for it by `Decree.ConsolidatedUpcasters`; the fallback is
  # tested without it.

  import ExUnit.CaptureLog

  alias Decree.{DefaultApp, EventStore, Query}
  alias Decree.Event.Mapper
  alias Decree.EventStore.RecordedEvent
  alias Decree.UUID

  defmodule A do
    @derive Jason.Encoder
    defstruct [:n]
  end

  defmodule B do
    @derive Jason.Encoder
    defstruct [:n]
  end

  defmodule C do
    @derive Jason.Encoder
    defstruct [:n]
  end

  # An event with an upcaster: a query source reads its type beside the items' types.
  defmodule U do
    @derive Jason.Encoder
    defstruct [:n]
  end

  defimpl Decree.Event.Upcaster, for: U do
    def upcast(event, _metadata), do: event
  end

  defmodule NamingProvider do
    @behaviour Decree.EventStore.TypeProvider

    @impl true
    def to_string(%module{}), do: Atom.to_string(module)

    @impl true
    def to_struct(type), do: struct(String.to_existing_atom(type))
  end

  setup do
    start_supervised!(DefaultApp)

    [name: "query-" <> UUID.uuid4()]
  end

  describe "a query source" do
    setup do
      Decree.ConsolidatedUpcasters.consolidate!()
    end

    test "delivers only its types, on catch-up and live", %{name: name} do
      append([%A{n: 1}, %B{n: 2}, %A{n: 3}])

      subscription = subscribe(name, {:query, [Query.types([A])]})

      assert [%A{n: 1}, %A{n: 3}] = receive_data(subscription, 2)

      append([%B{n: 4}, %C{n: 5}, %A{n: 6}])

      assert [%A{n: 6}] = receive_data(subscription, 1)
      refute_receive {:events, _events}
    end

    test "delivers the source type of every upcaster beside its own", %{name: name} do
      assert {:consolidated, impls} = Decree.Event.Upcaster.__protocol__(:impls)
      assert U in impls

      append([%A{n: 1}, %U{n: 2}, %C{n: 3}])

      subscription = subscribe(name, {:query, [Query.types([A])]})

      assert [%A{n: 1}, %U{n: 2}] = receive_data(subscription, 2)
      refute_receive {:events, _events}
    end

    test "takes items written by hand, as keyword lists and maps", %{name: name} do
      append([%A{n: 1}, %B{n: 2}, %C{n: 3}])

      items = [[types: [Atom.to_string(A)]], %{types: [Atom.to_string(C)]}]
      subscription = subscribe(name, {:query, items})

      assert [%A{n: 1}, %C{n: 3}] = receive_data(subscription, 2)
      refute_receive {:events, _events}
    end

    test "with no items delivers nothing", %{name: name} do
      append([%A{n: 1}, %B{n: 2}])

      _subscription = subscribe(name, {:query, []})

      refute_receive {:events, _events}
    end
  end

  describe "a query source, when upcasters are not consolidated" do
    test "subscribes unfiltered, and says so once, when upcasters are not consolidated", %{
      name: name
    } do
      # The premise: decree's test build leaves the protocol unconsolidated, so this is the
      # real lookup, with no seam.
      assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated

      append([%A{n: 1}, %B{n: 2}, %C{n: 3}])

      log =
        capture_log(fn ->
          subscription = subscribe(name, {:query, [Query.types([A])]})

          assert [%A{n: 1}, %B{n: 2}, %C{n: 3}] = receive_data(subscription, 3)
        end)

      assert length(String.split(log, "not consolidated")) == 2
    end

    test "takes no answer for the upcaster lookup from its caller", %{name: name} do
      # The lookup is the only source of the upcasters' types: an option naming an answer is
      # not one, so here, unconsolidated, the subscription still reads every event.
      append([%A{n: 1}, %B{n: 2}])

      log =
        capture_log(fn ->
          subscription =
            subscribe(name, {:query, [Query.types([A])]}, upcaster_impls: {:consolidated, [Any]})

          assert [%A{n: 1}, %B{n: 2}] = receive_data(subscription, 2)
        end)

      assert log =~ "not consolidated"
    end

    test "refuses an item with tags, a key or replay, or not a types-only item", %{name: name} do
      type = Atom.to_string(A)

      for items <- [
            [[types: [type], tags: ["account:1"]]],
            [[types: [type], key: :account]],
            [[types: [type], replay: true]],
            [[tags: ["account:1"]]],
            [[types: [:not_a_string]]],
            [[types: type]],
            [:not_an_item],
            # One item, not wrapped in the list of items a source takes.
            Query.types([A]),
            :not_a_list
          ] do
        assert {:error, :invalid_query} =
                 EventStore.subscribe_to(DefaultApp, {:query, items}, name, self(), :origin),
               "accepted #{inspect(items)}"
      end
    end

    test "refuses a type provider other than the module-name one", %{name: name} do
      previous = Application.fetch_env(:decree, :type_provider)
      Application.put_env(:decree, :type_provider, NamingProvider)

      on_exit(fn ->
        case previous do
          {:ok, provider} -> Application.put_env(:decree, :type_provider, provider)
          :error -> Application.delete_env(:decree, :type_provider)
        end
      end)

      assert {:error, :unsupported_type_provider} =
               EventStore.subscribe_to(
                 DefaultApp,
                 {:query, [[types: [Atom.to_string(A)]]]},
                 name,
                 self(),
                 :origin
               )
    end
  end

  describe "the subscription a query source names" do
    setup do
      Decree.ConsolidatedUpcasters.consolidate!()
    end

    test "is the `$all` subscription of that name, at the position it reached", %{name: name} do
      append([%A{n: 1}, %B{n: 2}])

      all = subscribe(name, :all)
      assert [%A{n: 1}, %B{n: 2}] = receive_data(all, 2)
      :ok = EventStore.unsubscribe(DefaultApp, all)

      append([%A{n: 3}, %B{n: 4}])

      query = subscribe(name, {:query, [Query.types([A])]})

      assert [%A{n: 3}] = receive_data(query, 1)
      refute_receive {:events, _events}
    end

    test "is deleted by `delete_subscription/3` with the same source", %{name: name} do
      source = {:query, [Query.types([A])]}
      append([%A{n: 1}])

      subscription = subscribe(name, source)
      assert [%A{n: 1}] = receive_data(subscription, 1)
      :ok = EventStore.unsubscribe(DefaultApp, subscription)

      assert :ok = EventStore.delete_subscription(DefaultApp, source, name)

      subscription = subscribe(name, :all)
      assert [%A{n: 1}] = receive_data(subscription, 1)
    end
  end

  defp append(events) do
    :ok =
      EventStore.append_to_stream(
        DefaultApp,
        UUID.uuid4(),
        :any_version,
        Mapper.map_to_event_data(events)
      )
  end

  defp subscribe(name, source, opts \\ []) do
    {:ok, subscription} =
      EventStore.subscribe_to(DefaultApp, source, name, self(), :origin, opts)

    assert_receive {:subscribed, ^subscription}

    subscription
  end

  # The data of the next `count` events delivered, each acked.
  defp receive_data(subscription, count, acc \\ [])

  defp receive_data(_subscription, count, acc) when count <= 0,
    do: acc |> Enum.reverse() |> Enum.map(& &1.data)

  defp receive_data(subscription, count, acc) do
    assert_receive {:events, events}

    for %RecordedEvent{} = event <- events do
      :ok = EventStore.ack_event(DefaultApp, subscription, event)
    end

    receive_data(subscription, count - length(events), Enum.reverse(events, acc))
  end
end
