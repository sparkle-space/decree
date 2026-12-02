defmodule Decree.Store.Subscriptions.SubscriptionQueryTest do
  use Decree.Store.StorageCase

  # A `$all` subscription with `query:`, a list of stored event types, reads on catch-up only
  # the events of those types (sparkle-space/sparklespace#9636). It is stored and locked as
  # any `$all` subscription: the same row, name and lock, and `$all` positions.

  import Decree.Store.SubscriptionHelpers, only: [wait_for_lock_pool: 1]

  alias Decree.Store.{
    EventData,
    EventFactory,
    NewReleaseEvent,
    RecordedEvent,
    Storage,
    UUID,
    Wait
  }

  alias Decree.Store.Storage.Appender
  alias Decree.Store.Subscriptions.{Subscription, SubscriptionFsm}

  @consumed "Elixir.Decree.Store.EventFactory.Event"
  @unconsumed "Elixir.Decree.Store.NewReleaseEvent"
  @held_undecodable [:decree, :store, :subscription, :held_undecodable]

  setup do
    test = self()
    handler_id = {__MODULE__, make_ref()}

    :ok =
      :telemetry.attach(
        handler_id,
        @held_undecodable,
        fn _event, _measurements, metadata, _config ->
          send(test, {:held_undecodable, metadata})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    wait_for_lock_pool(TestEventStore)

    [subscription_name: UUID.uuid4()]
  end

  describe "the catch-up read of a query subscription" do
    # An unfiltered read deserializes every event, so a corrupt event of any type holds it
    # (sparkle-space/sparklespace#8357). A filtered read never reads an event of a type it
    # does not consume, so it delivers past one (founder Decision 3, 2026-12-02).
    test "does not hold on a corrupt event of a type it does not consume", %{
      conn: conn,
      schema: schema,
      subscription_name: name
    } do
      plant(conn, schema, [{@consumed, :ok}, {@unconsumed, :corrupt}, {@consumed, :ok}])

      subscription = subscribe(name, query: [@consumed])

      assert receive_and_ack(subscription, 2) == [1, 3]

      Wait.until(5_000, fn -> assert %Storage.Subscription{last_seen: 3} = row(conn, name) end)
      refute_received {:held_undecodable, %{subscription_name: ^name}}
    end

    test "an unfiltered subscription still holds on the same event", %{
      conn: conn,
      schema: schema,
      subscription_name: name
    } do
      plant(conn, schema, [{@consumed, :ok}, {@unconsumed, :corrupt}, {@consumed, :ok}])

      subscription = subscribe(name)

      assert receive_and_ack(subscription, 1) == [1]
      assert_receive {:held_undecodable, %{subscription_name: ^name, event_number: 2}}, 5_000
    end

    test "is stored as an $all subscription under its name", %{
      conn: conn,
      schema: schema,
      subscription_name: name
    } do
      plant(conn, schema, [{@unconsumed, :ok}, {@consumed, :ok}])

      subscription = subscribe(name, query: [@consumed])

      assert receive_and_ack(subscription, 1) == [2]

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{stream_uuid: "$all", last_seen: 2} = row(conn, name)
      end)
    end
  end

  # Live, the publisher sends every event of `$all` once per pod. A query subscription filters
  # each batch by its types, as a selector filters it, and records an event it does not
  # consume as filtered (acknowledged), so its checkpoint passes it.
  describe "the live delivery of a query subscription" do
    test "sends only the events of its types", %{conn: conn, subscription_name: name} do
      subscription = subscribe(name, query: [@consumed])
      wait_until_subscribed(subscription)

      :ok =
        TestEventStore.append_to_stream(UUID.uuid4(), 0, [
          EventFactory.create_event(nil, 1),
          unconsumed_event(2),
          EventFactory.create_event(nil, 3),
          unconsumed_event(4)
        ])

      assert receive_and_ack(subscription, 2) == [1, 3]
      refute_receive {:events, _events}, 200

      Wait.until(5_000, fn -> assert %Storage.Subscription{last_seen: 4} = row(conn, name) end)
    end

    test "sends an event only when its query and its selector both select it", %{
      subscription_name: name
    } do
      subscription =
        subscribe(name,
          query: [@consumed],
          selector: fn %RecordedEvent{event_number: number} -> number != 3 end
        )

      wait_until_subscribed(subscription)

      :ok =
        TestEventStore.append_to_stream(UUID.uuid4(), 0, [
          EventFactory.create_event(nil, 1),
          unconsumed_event(2),
          EventFactory.create_event(nil, 3),
          EventFactory.create_event(nil, 4)
        ])

      assert receive_and_ack(subscription, 2) == [1, 4]
      refute_receive {:events, _events}, 200
    end
  end

  describe "the query option" do
    test "reads a type it lists twice once", %{
      conn: conn,
      schema: schema,
      subscription_name: name
    } do
      plant(conn, schema, [{@consumed, :ok}, {@unconsumed, :ok}])

      subscription = subscribe(name, query: [@consumed, @consumed])

      assert receive_and_ack(subscription, 1) == [1]
      refute_receive {:events, _events}, 200
    end

    test "is refused on a stream subscription", %{subscription_name: name} do
      assert {:error, :invalid_query} =
               TestEventStore.subscribe_to_stream(UUID.uuid4(), name, self(), query: [@consumed])
    end

    for invalid <- [:all, "Elixir.Foo", [:foo], [nil], %{}] do
      @invalid invalid

      test "#{inspect(invalid)} is refused", %{subscription_name: name} do
        assert {:error, :invalid_query} =
                 TestEventStore.subscribe_to_all_streams(name, self(), query: @invalid)
      end
    end
  end

  defp subscribe(name, opts \\ []) do
    {:ok, subscription} =
      TestEventStore.subscribe_to_all_streams(
        name,
        self(),
        Keyword.merge([buffer_size: 10], opts)
      )

    assert_receive {:subscribed, ^subscription}

    subscription
  end

  # One append of `{type, :ok | :corrupt}` events to a new stream, before any subscription,
  # so a subscription reads them on catch-up. A corrupt event's data is not JSON, so the
  # serializer raises on it (as `subscription_undecodable_event_test.exs` plants one).
  defp plant(conn, schema, specs) do
    events =
      specs
      |> length()
      |> EventFactory.create_recorded_events(UUID.uuid4())
      |> Enum.zip(specs)
      |> Enum.map(fn
        {%RecordedEvent{} = event, {type, :ok}} ->
          %RecordedEvent{event | event_type: type}

        {%RecordedEvent{} = event, {type, :corrupt}} ->
          %RecordedEvent{event | event_type: type, data: "corrupt"}
      end)

    :ok = Appender.append(conn, nil, events, schema: schema)
  end

  defp wait_until_subscribed(subscription) do
    Wait.until(5_000, fn ->
      assert %Subscription{subscription: %SubscriptionFsm{state: :subscribed}} =
               :sys.get_state(subscription)
    end)
  end

  defp unconsumed_event(number) do
    %EventData{event_type: @unconsumed, data: %NewReleaseEvent{event: number}, metadata: %{}}
  end

  defp receive_and_ack(subscription, count, acc \\ [])

  defp receive_and_ack(_subscription, count, acc) when count <= 0, do: Enum.reverse(acc)

  defp receive_and_ack(subscription, count, acc) do
    assert_receive {:events, events}, 5_000

    numbers = Enum.map(events, & &1.event_number)

    :ok = Subscription.ack(subscription, List.last(numbers), self())

    receive_and_ack(subscription, count - length(numbers), Enum.reverse(numbers, acc))
  end

  defp row(conn, name) do
    {:ok, row} = Storage.Subscription.subscription(conn, "$all", name, schema: "public")

    row
  end
end
