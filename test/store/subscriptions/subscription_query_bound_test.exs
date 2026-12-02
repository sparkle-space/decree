defmodule Decree.Store.Subscriptions.SubscriptionQueryBoundTest do
  use Decree.Store.StorageCase

  # A query subscription's catch-up read returns the position it scanned to, its bound, with
  # its rows (sparkle-space/sparklespace#9636). The subscription records the bound as one
  # filtered event, as it records an event its selector filters out, so its checkpoint still
  # means "every event at or below is handled, or not mine", however sparse its types are.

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
  alias Decree.Store.Subscriptions.{Subscription, SubscriptionFsm, SubscriptionState}

  @consumed "Elixir.Decree.Store.EventFactory.Event"
  @unconsumed "Elixir.Decree.Store.NewReleaseEvent"

  setup do
    wait_for_lock_pool(TestEventStore)

    [subscription_name: UUID.uuid4()]
  end

  describe "the bound of a query subscription's catch-up read" do
    # The design's section 4.4: a handler gating on this subscription's `last_seen`, and the
    # lag metric, read the checkpoint. Without the bound it stops at the last consumed event.
    test "moves the checkpoint past the events it does not consume, to the head", %{
      conn: conn,
      subscription_name: name
    } do
      :ok =
        TestEventStore.append_to_stream(UUID.uuid4(), 0, [
          known_event(1),
          unconsumed_event(2),
          unconsumed_event(3),
          unconsumed_event(4),
          unconsumed_event(5)
        ])

      subscription = subscribe(name, query: [@consumed])

      assert_receive {:events, [%RecordedEvent{event_number: 1}]}, 5_000
      :ok = Subscription.ack(subscription, 1, self())

      Wait.until(5_000, fn -> assert %Storage.Subscription{last_seen: 5} = row(conn, name) end)
      refute_receive {:events, _events}, 200
    end

    test "is persisted by a read that finds no event of its types", %{
      conn: conn,
      subscription_name: name
    } do
      :ok =
        TestEventStore.append_to_stream(
          UUID.uuid4(),
          0,
          Enum.map(1..5, &unconsumed_event/1)
        )

      _subscription = subscribe(name, query: [@consumed])

      Wait.until(5_000, fn -> assert %Storage.Subscription{last_seen: 5} = row(conn, name) end)
      refute_receive {:events, _events}, 200
    end

    # The design's sections 4.2 and 4.3: while catching up, the publisher's batches raise
    # `last_received`, and a read that finds no event of its types would leave `last_sent`
    # below it and ask to catch up again, forever. The bound raises both, so after one more
    # read the subscription is subscribed.
    test "ends a catch-up while batches raise the last event received", %{
      conn: conn,
      schema: schema,
      serializer: serializer,
      subscription_name: name
    } do
      :ok =
        TestEventStore.append_to_stream(
          UUID.uuid4(),
          0,
          Enum.map(1..5, &unconsumed_event/1)
        )

      {:ok, batch} = TestEventStore.read_all_streams_forward(0, 5)

      fsm =
        "$all"
        |> SubscriptionFsm.new(name,
          conn: conn,
          event_store: TestEventStore,
          schema: schema,
          serializer: serializer,
          buffer_size: 10,
          query: [@consumed]
        )
        |> SubscriptionFsm.connect_subscriber(self(), [])
        |> SubscriptionFsm.subscribe()
        |> SubscriptionFsm.notify_events(batch)

      assert %SubscriptionFsm{state: :request_catch_up, data: %{last_received: 5}} = fsm

      fsm = catch_up(fsm, 3)

      assert %SubscriptionFsm{state: :subscribed, data: %SubscriptionState{} = data} = fsm
      assert {data.last_sent, data.last_received, data.last_ack} == {5, 5, 5}
      assert %Storage.Subscription{last_seen: 5} = row(conn, name)
      refute_received {:events, _events}
    end

    # A bound is applied once the read's rows are all sent. Only a sent event is in flight,
    # where the checkpoint waits for its ack, so a bound tracked while rows are still queued
    # (no subscriber connected) would let the checkpoint pass them. Driven through
    # `SubscriptionFsm` directly, as no `Subscription` reads with no subscriber connected.
    test "waits for the read's rows to be sent", %{
      conn: conn,
      schema: schema,
      serializer: serializer,
      subscription_name: name
    } do
      :ok =
        TestEventStore.append_to_stream(UUID.uuid4(), 0, [
          known_event(1),
          known_event(2),
          unconsumed_event(3),
          unconsumed_event(4)
        ])

      fsm =
        "$all"
        |> SubscriptionFsm.new(name,
          conn: conn,
          event_store: TestEventStore,
          schema: schema,
          serializer: serializer,
          buffer_size: 10,
          query: [@consumed]
        )
        |> SubscriptionFsm.subscribe()
        |> SubscriptionFsm.catch_up()

      # Both rows queued, none sent: the checkpoint has not moved.
      assert %SubscriptionFsm{data: %SubscriptionState{queue_size: 2, last_ack: 0}} = fsm
      assert %Storage.Subscription{last_seen: last_seen} = row(conn, name)
      assert last_seen in [nil, 0]

      fsm = SubscriptionFsm.connect_subscriber(fsm, self(), [])

      assert_receive {:events, [%RecordedEvent{event_number: 1}, %RecordedEvent{event_number: 2}]}
      assert %SubscriptionFsm{data: %SubscriptionState{queue_size: 0, last_ack: 0}} = fsm

      fsm = ack(fsm, 2)

      assert %SubscriptionFsm{data: %SubscriptionState{last_ack: 4}} = fsm
      assert %Storage.Subscription{last_seen: 4} = row(conn, name)
    end

    # The bound is applied once the rows are sent, not acknowledged: it waits behind every
    # row still in flight, so the checkpoint never passes an unacknowledged row, even with
    # events it skips between them.
    test "never passes a sent row not yet acknowledged", %{
      conn: conn,
      schema: schema,
      serializer: serializer,
      subscription_name: name
    } do
      :ok =
        TestEventStore.append_to_stream(UUID.uuid4(), 0, [
          known_event(1),
          unconsumed_event(2),
          known_event(3),
          unconsumed_event(4)
        ])

      fsm =
        "$all"
        |> SubscriptionFsm.new(name,
          conn: conn,
          event_store: TestEventStore,
          schema: schema,
          serializer: serializer,
          buffer_size: 10,
          query: [@consumed]
        )
        |> SubscriptionFsm.subscribe()
        |> SubscriptionFsm.catch_up()
        |> SubscriptionFsm.connect_subscriber(self(), [])

      assert_receive {:events, [%RecordedEvent{event_number: 1}, %RecordedEvent{event_number: 3}]}
      assert %SubscriptionFsm{data: %SubscriptionState{queue_size: 0, last_ack: 0}} = fsm
      assert %Storage.Subscription{last_seen: last_seen} = row(conn, name)
      assert last_seen in [nil, 0]

      fsm = ack(fsm, 1)

      assert %SubscriptionFsm{data: %SubscriptionState{last_ack: 1}} = fsm
      assert %Storage.Subscription{last_seen: last_seen} = row(conn, name)
      assert last_seen in [nil, 0, 1]

      fsm = ack(fsm, 3)

      assert %SubscriptionFsm{data: %SubscriptionState{last_ack: 4}} = fsm
      assert %Storage.Subscription{last_seen: 4} = row(conn, name)
    end
  end

  describe "the bound of a read that holds on one of its own rows" do
    # Docs-QA F1 of the design: rows 10, 20 and 30 are of its types, 20 is corrupt, and the
    # head is 1,000. The read delivers 10 and holds before 20. A bound at the head would be
    # checkpointed with 10's ack and written by the hold, past 20 and 30, and the next owner
    # would start above them. The bound is capped below the held event.
    test "never passes the held event", %{conn: conn, schema: schema, subscription_name: name} do
      test = self()
      handler_id = {__MODULE__, make_ref()}

      :ok =
        :telemetry.attach(
          handler_id,
          [:decree, :store, :subscription, :held_undecodable],
          fn _event, _measurements, metadata, _config -> send(test, {:held, metadata}) end,
          nil
        )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      events =
        1000
        |> EventFactory.create_recorded_events(UUID.uuid4())
        |> Enum.map(fn %RecordedEvent{event_number: number} = event ->
          case number do
            20 -> %RecordedEvent{event | data: "corrupt"}
            number when number in [10, 30] -> event
            _number -> %RecordedEvent{event | event_type: @unconsumed}
          end
        end)

      :ok = Appender.append(conn, nil, events, schema: schema)

      subscription = subscribe(name, query: [@consumed])

      assert_receive {:events, [%RecordedEvent{event_number: 10}]}, 5_000
      :ok = Subscription.ack(subscription, 10, self())

      assert_receive {:held, %{subscription_name: ^name, event_number: 20}}, 5_000
      assert_receive {:subscription_lock_lost, ^subscription}

      assert %Storage.Subscription{last_seen: 19} = row(conn, name)
      refute_received {:events, _events}
    end
  end

  defp ack(fsm, number) do
    case SubscriptionFsm.ack(fsm, number, self()) do
      {_reply, %SubscriptionFsm{} = fsm} -> fsm
      %SubscriptionFsm{} = fsm -> fsm
    end
  end

  defp catch_up(%SubscriptionFsm{state: :subscribed} = fsm, _reads), do: fsm
  defp catch_up(%SubscriptionFsm{} = fsm, 0), do: fsm

  defp catch_up(%SubscriptionFsm{} = fsm, reads),
    do: fsm |> SubscriptionFsm.catch_up() |> catch_up(reads - 1)

  defp subscribe(name, opts) do
    {:ok, subscription} =
      TestEventStore.subscribe_to_all_streams(
        name,
        self(),
        Keyword.merge([buffer_size: 10], opts)
      )

    assert_receive {:subscribed, ^subscription}

    subscription
  end

  defp known_event(number), do: EventFactory.create_event(nil, number)

  defp unconsumed_event(number) do
    %EventData{event_type: @unconsumed, data: %NewReleaseEvent{event: number}, metadata: %{}}
  end

  defp row(conn, name) do
    {:ok, row} = Storage.Subscription.subscription(conn, "$all", name, schema: "public")

    row
  end
end
