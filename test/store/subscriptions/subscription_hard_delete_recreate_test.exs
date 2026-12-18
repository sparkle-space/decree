defmodule Decree.Store.Subscriptions.SubscriptionHardDeleteRecreateTest do
  use Decree.Store.StorageCase

  # A hard delete removes a stream's events and its `streams` row. An append to the same
  # stream uuid afterwards creates the stream again, from version 1. A persistent
  # subscription to that one stream must deliver the recreated events, so a hard delete
  # resets the cursor of every subscription to the stream to 0, in place: the row keeps
  # its `subscription_id`, the key of its advisory lock (sparkle-space/sparklespace#8386).
  #
  # A subscription that is running when its stream is hard deleted follows the stream: it
  # drops its position and the events it has not sent, never acknowledges an event of the
  # deleted stream as one of the recreated stream, and delivers the recreated stream from
  # its first event. A `$all` subscription is never reset.

  import Decree.Store.SubscriptionHelpers, only: [wait_for_lock_pool: 1]

  alias Decree.Store.{
    DenyListSerializer,
    EventData,
    EventFactory,
    NewReleaseEvent,
    RecordedEvent,
    Storage,
    StoreRows,
    TcpProxy,
    UUID,
    Wait
  }

  alias Decree.Store.Sql.Statements

  alias Decree.Store.Streams.Stream
  alias Decree.Store.Subscriptions.{Subscription, SubscriptionFsm, SubscriptionState}
  alias TestEventStore, as: EventStore

  @old :old_store
  @new_type "Elixir.Decree.Store.NewReleaseEvent"
  @head_check_interval 400
  @stream_recreated [:decree, :store, :subscription, :stream_recreated]

  setup do
    [subscription_name: UUID.uuid4(), stream_uuid: UUID.uuid4()]
  end

  describe "case 1: a subscription stopped across the hard delete" do
    test "delivers the recreated stream's events when it subscribes again", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      subscription = subscribe(stream_uuid, name)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      assert [1, 2, 3] = numbers(receive_and_ack(subscription, 3, 5_000))

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 3} = row(conn, schema, stream_uuid, name)
      end)

      %Storage.Subscription{subscription_id: subscription_id} =
        row(conn, schema, stream_uuid, name)

      :ok = EventStore.unsubscribe_from_stream(stream_uuid, name)
      refute Process.alive?(subscription)

      # The row stays after the subscription stops.
      assert %Storage.Subscription{subscription_id: ^subscription_id, last_seen: 3} =
               row(conn, schema, stream_uuid, name)

      recreated = hard_delete_and_recreate(context)

      subscription = subscribe(stream_uuid, name)
      received = receive_and_ack(subscription, 2, 2_000)

      assert data(received) == data(recreated),
             "case 1 (stopped, then resubscribed): expected the recreated events " <>
               "#{inspect(data(recreated))}, received #{inspect(data(received))}; " <>
               "row #{inspect(row(conn, schema, stream_uuid, name))}, " <>
               "cursor #{inspect(cursor(subscription))}"
    end
  end

  describe "case 2: a subscription held across the hard delete" do
    setup do
      DenyListSerializer.deny([@new_type])
      on_exit(fn -> DenyListSerializer.allow_all() end)

      start_supervised!({TestEventStore, name: @old, serializer: DenyListSerializer},
        id: :old_store
      )

      wait_for_lock_pool(@old)
      wait_for_lock_pool(TestEventStore)

      :ok
    end

    test "delivers the recreated stream's events once its probe resubscribes, and settles",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      # The first probe comes within a second.
      {:ok, subscription} =
        EventStore.subscribe_to_stream(stream_uuid, name, self(),
          name: @old,
          buffer_size: 10,
          retry_interval: 5_000
        )

      assert_receive {:subscribed, ^subscription}

      # Appended through the instance that knows the new type; the old one holds before E3.
      :ok =
        EventStore.append_to_stream(stream_uuid, 0, [
          EventFactory.create_event(nil, 1),
          EventFactory.create_event(nil, 2),
          new_event(3)
        ])

      assert [1, 2] = numbers(receive_and_ack(subscription, 2, 5_000))

      Wait.until(5_000, fn -> assert fsm(subscription).state == :held end)

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 2} = row(conn, schema, stream_uuid, name)
      end)

      # The probe waits until the stream is recreated: both recreated versions are at or
      # below the row's position of 2.
      :ok = :sys.suspend(subscription)
      assert fsm(subscription).state == :held

      recreated = hard_delete_and_recreate(context)

      :ok = :sys.resume(subscription)

      received = receive_and_ack(subscription, 2, 5_000)

      assert data(received) == data(recreated),
             "case 2 (held, then probe resubscribes): expected the recreated events " <>
               "#{inspect(data(recreated))}, received #{inspect(data(received))}; " <>
               "state #{inspect(fsm(subscription).state)}, " <>
               "row #{inspect(row(conn, schema, stream_uuid, name))}, " <>
               "cursor #{inspect(cursor(subscription))}"

      # It settles in `subscribed` at the recreated stream's position, and stays there: no
      # catch-up read loops on a `last_received` above what the recreated stream holds.
      assert_settled(subscription, 2, "case 2 (held, then probe resubscribes)")

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 2} = row(conn, schema, stream_uuid, name)
      end)
    end
  end

  describe "case 3: a subscription subscribed throughout the hard delete" do
    test "delivers the recreated stream's events", context do
      assert_live_delivery(context, [], 2_000, "case 3a (live, default head check)")
    end

    test "delivers the recreated stream's events with a short head check", context do
      assert_live_delivery(
        context,
        [head_check_interval: @head_check_interval],
        3 * @head_check_interval + 500,
        "case 3b (live, head_check_interval #{@head_check_interval})"
      )
    end
  end

  describe "case 4: the subscriptions rows after a hard delete" do
    setup context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      other_stream_uuid = UUID.uuid4()

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      :ok = EventStore.append_to_stream(other_stream_uuid, 0, EventFactory.create_events(3))

      rows = %{
        deleted_a: create_row(conn, schema, stream_uuid, 3),
        deleted_b: create_row(conn, schema, stream_uuid, 1),
        other: create_row(conn, schema, other_stream_uuid, 3),
        all: create_row(conn, schema, "$all", 6)
      }

      :ok = hard_delete(conn, schema, stream_uuid)

      [rows: rows]
    end

    test "the deleted stream's rows are reset to 0 in place", context do
      %{conn: conn, schema: schema, rows: rows} = context

      for key <- [:deleted_a, :deleted_b] do
        %Storage.Subscription{subscription_id: subscription_id} = Map.fetch!(rows, key)

        assert [[_last_seen]] = last_seen(conn, schema, subscription_id),
               "case 4 (rows): the #{key} row #{subscription_id} is gone"
      end

      for key <- [:deleted_a, :deleted_b] do
        %Storage.Subscription{subscription_id: subscription_id, last_seen: before} =
          Map.fetch!(rows, key)

        assert last_seen(conn, schema, subscription_id) == [[0]],
               "case 4 (rows): the #{key} row #{subscription_id} was at #{before} and is at " <>
                 "#{inspect(last_seen(conn, schema, subscription_id))} after the hard " <>
                 "delete, expected [[0]]"
      end
    end

    test "rows of another stream and of $all keep their positions", context do
      %{conn: conn, schema: schema, rows: rows} = context

      for key <- [:other, :all] do
        %Storage.Subscription{subscription_id: subscription_id, last_seen: before} =
          Map.fetch!(rows, key)

        assert last_seen(conn, schema, subscription_id) == [[before]],
               "case 4 (rows, control): the #{key} row #{subscription_id} moved from " <>
                 "#{before} to #{inspect(last_seen(conn, schema, subscription_id))}"
      end
    end
  end

  describe "case 5: the recreated stream outgrows the old position before any head check" do
    test "delivers every recreated event, in order, from one append", context do
      assert_outgrown_delivery(context, [5], "case 5a (one append of 5)")
    end

    test "delivers every recreated event, in order, from two appends", context do
      assert_outgrown_delivery(context, [3, 2], "case 5b (appends of 3, then 2)")
    end
  end

  describe "case 6: a hard delete, a head check, and a recreate later" do
    test "delivers the recreated stream's events", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      subscription = subscribe(stream_uuid, name, head_check_interval: @head_check_interval)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      assert [1, 2, 3] = numbers(receive_and_ack(subscription, 3, 5_000))

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 3} = row(conn, schema, stream_uuid, name)
      end)

      :ok = hard_delete(conn, schema, stream_uuid)

      # At least two head checks run (each comes a quarter to half an interval after the
      # last) while the stream is gone. Nothing is delivered.
      refute_receive {:events, _events}, 3 * @head_check_interval
      assert fsm(subscription).state == :subscribed

      recreated = EventFactory.create_events(2, 100)
      :ok = EventStore.append_to_stream(stream_uuid, 0, recreated)

      received = receive_and_ack(subscription, 2, 2_000)

      assert data(received) == data(recreated),
             "case 6 (hard delete, head check, recreate later): expected the recreated " <>
               "events #{inspect(data(recreated))}, received #{inspect(data(received))}; " <>
               "state #{inspect(fsm(subscription).state)}, " <>
               "row #{inspect(row(conn, schema, stream_uuid, name))}, " <>
               "cursor #{inspect(cursor(subscription))}"

      assert_settled(subscription, 2, "case 6")
    end
  end

  describe "case 7: a stream recreated before the first head check after subscribe" do
    # The stream exists before the subscription starts, so the stream it follows is the one
    # its subscribe found: the recreated stream's first batch, which arrives as events at
    # or below its position, is told apart from a late notification of the deleted one.
    test "delivers the recreated stream's events", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))

      subscription = subscribe(stream_uuid, name)
      assert [1, 2, 3] = numbers(receive_and_ack(subscription, 3, 5_000))

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 3} = row(conn, schema, stream_uuid, name)
      end)

      recreated = hard_delete_and_recreate(context, 3)

      received = receive_and_ack(subscription, 3, 2_000)

      assert data(received) == data(recreated),
             "case 7 (recreated before the first head check): expected the recreated " <>
               "events #{inspect(data(recreated))}, received #{inspect(data(received))}; " <>
               "state #{inspect(fsm(subscription).state)}, " <>
               "row #{inspect(row(conn, schema, stream_uuid, name))}, " <>
               "cursor #{inspect(cursor(subscription))}"

      assert_settled(subscription, 3, "case 7")
    end
  end

  describe "case 8: an event of the deleted stream acknowledged after the hard delete" do
    test "writes no position, and the recreated events are delivered", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      subscription = in_flight_at_hard_delete(context)

      # The subscriber acknowledges the last event it was sent, of the deleted stream.
      assert :ok = Subscription.ack(subscription, 3)

      assert last_seen(conn, schema, row_id(context)) == [[0]],
             "case 8a (stale ack, live): the ack of a deleted event moved the row to " <>
               "#{inspect(last_seen(conn, schema, row_id(context)))}, expected [[0]]; " <>
               "cursor #{inspect(cursor(subscription))}"

      recreated = EventFactory.create_events(2, 100)
      :ok = EventStore.append_to_stream(stream_uuid, 0, recreated)

      received = receive_and_ack(subscription, 2, 2_000)

      assert data(received) == data(recreated),
             "case 8a (stale ack, live): expected the recreated events " <>
               "#{inspect(data(recreated))}, received #{inspect(data(received))}; " <>
               "row #{inspect(row(conn, schema, stream_uuid, name))}, " <>
               "cursor #{inspect(cursor(subscription))}"

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 2} = row(conn, schema, stream_uuid, name)
      end)
    end

    test "writes no position, so a restart delivers the recreated events", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      subscription = in_flight_at_hard_delete(context)

      assert :ok = Subscription.ack(subscription, 3)

      :ok = EventStore.unsubscribe_from_stream(stream_uuid, name)
      refute Process.alive?(subscription)

      assert last_seen(conn, schema, row_id(context)) == [[0]],
             "case 8b (stale ack, restart): the ack of a deleted event and the stop left " <>
               "the row at #{inspect(last_seen(conn, schema, row_id(context)))}, " <>
               "expected [[0]]"

      recreated = EventFactory.create_events(2, 100)
      :ok = EventStore.append_to_stream(stream_uuid, 0, recreated)

      subscription = subscribe(stream_uuid, name)
      received = receive_and_ack(subscription, 2, 2_000)

      assert data(received) == data(recreated),
             "case 8b (stale ack, restart): expected the recreated events " <>
               "#{inspect(data(recreated))}, received #{inspect(data(received))}; " <>
               "row #{inspect(row(conn, schema, stream_uuid, name))}, " <>
               "cursor #{inspect(cursor(subscription))}"
    end

    # The checkpoint write races the hard delete's commit: the delete has removed the
    # stream's row and reset the subscription rows, and has not committed, when the write
    # starts. The write waits for the commit and then writes nothing.
    test "a checkpoint write that meets the uncommitted hard delete writes nothing", context do
      %{
        conn: conn,
        schema: schema,
        stream_uuid: stream_uuid,
        postgrex_config: postgrex_config
      } = context

      subscription = in_flight_at_hard_delete(context, delete: false)

      stream_id = StoreRows.stream_id(%{observer: conn, schema: schema}, stream_uuid)
      deleter = start_supervised!({Postgrex, postgrex_config}, id: :deleter)
      test = self()

      delete =
        Task.async(fn ->
          Postgrex.transaction(deleter, fn transaction ->
            Postgrex.query!(transaction, "SET LOCAL eventstore.enable_hard_deletes TO 'on'", [])
            :ok = Storage.hard_delete_stream(transaction, stream_id, schema: schema)

            send(test, :deleted)

            receive do
              :commit -> :ok
            end
          end)
        end)

      assert_receive :deleted, 5_000

      ack = Task.async(fn -> Subscription.ack(subscription, 3, test) end)

      # Commit once the ack waits on a lock, or has already answered.
      answered = await_lock_wait_or_reply(ack, conn, 2_000)

      send(delete.pid, :commit)
      assert {:ok, :ok} = Task.await(delete)

      assert :ok =
               (case answered do
                  {:ok, reply} -> reply
                  nil -> Task.await(ack)
                end)

      assert last_seen(conn, schema, row_id(context)) == [[0]],
             "case 8c (stale ack racing the commit): the row is at " <>
               "#{inspect(last_seen(conn, schema, row_id(context)))}, expected [[0]]"
    end
  end

  describe "case 9: an event of the deleted stream acknowledged after the subscription follows" do
    # The deleted stream's events 1 to 3 are in flight, unacknowledged, when the stream is
    # recreated with events 1 to 3. The late ack of the deleted event 3 must not
    # acknowledge the recreated event 3.
    test "acknowledges no recreated event of the same number", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      attach_stream_recreated(name)

      subscription = subscribe(stream_uuid, name)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      assert_receive {:events, events}, 5_000
      assert [1, 2, 3] = numbers(events)

      recreated = hard_delete_and_recreate(context, 3)

      assert_receive {:stream_recreated, %{subscription_name: ^name}},
                     2_000,
                     "case 9 (stale ack after the follow): the subscription did not follow " <>
                       "the recreated stream; cursor #{inspect(cursor(subscription))}"

      # Nothing of the recreated stream is sent while the deleted events are unacknowledged.
      refute_receive {:events, _events}, 200

      assert :ok = Subscription.ack(subscription, 3)

      assert %{last_ack: 0} = cursor(subscription),
             "case 9 (stale ack after the follow): the ack of the deleted event 3 " <>
               "acknowledged a recreated event; cursor #{inspect(cursor(subscription))}"

      received = receive_and_ack(subscription, 3, 2_000)

      assert data(received) == data(recreated),
             "case 9 (stale ack after the follow): expected the recreated events " <>
               "#{inspect(data(recreated))}, received #{inspect(data(received))}; " <>
               "cursor #{inspect(cursor(subscription))}"

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 3} = row(conn, schema, stream_uuid, name)
      end)
    end
  end

  describe "case 10: a subscriber that leaves holding events of the deleted stream" do
    test "its unacknowledged events are not sent to another subscriber", context do
      %{stream_uuid: stream_uuid, subscription_name: name} = context

      first = forwarder(:first)
      second = forwarder(:second)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))

      {:ok, subscription} =
        EventStore.subscribe_to_stream(stream_uuid, name, first,
          buffer_size: 10,
          concurrency_limit: 2
        )

      assert_receive {:first, {:subscribed, ^subscription}}
      assert_receive {:first, {:events, events}}, 5_000
      assert [1, 2, 3] = numbers(events)

      {:ok, ^subscription} =
        EventStore.subscribe_to_stream(stream_uuid, name, second,
          buffer_size: 10,
          concurrency_limit: 2
        )

      assert_receive {:second, {:subscribed, ^subscription}}

      recreated = hard_delete_and_recreate(context)

      received = receive_tagged(:second, 2, 2_000)

      assert data(received) == data(recreated),
             "case 10 (subscriber leaves): expected the second subscriber to be sent the " <>
               "recreated events #{inspect(data(recreated))}, it was sent " <>
               "#{inspect(data(received))}; cursor #{inspect(cursor(subscription))}"

      Process.exit(first, :kill)

      refute_receive {:second, {:events, _events}}, 500
    end
  end

  describe "case 11: a transient subscription subscribed throughout the hard delete" do
    test "delivers the recreated stream's events", context do
      %{stream_uuid: stream_uuid, subscription_name: name} = context

      subscription = subscribe(stream_uuid, name, transient: true)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      assert [1, 2, 3] = numbers(receive_and_ack(subscription, 3, 5_000))

      recreated = hard_delete_and_recreate(context)

      received = receive_and_ack(subscription, 2, 2_000)

      assert data(received) == data(recreated),
             "case 11 (transient, live): expected the recreated events " <>
               "#{inspect(data(recreated))}, received #{inspect(data(received))}; " <>
               "state #{inspect(fsm(subscription).state)}, " <>
               "cursor #{inspect(cursor(subscription))}"

      assert_settled(subscription, 2, "case 11")
    end
  end

  describe "case 12: controls" do
    test "a stream subscription with no hard delete delivers each event once", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      attach_stream_recreated(name)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))

      subscription = subscribe(stream_uuid, name, head_check_interval: @head_check_interval)
      assert [1, 2, 3] = numbers(receive_and_ack(subscription, 3, 5_000))

      :ok = EventStore.append_to_stream(stream_uuid, 3, EventFactory.create_events(2, 3))
      assert [4, 5] = numbers(receive_and_ack(subscription, 2, 5_000))

      # Several head checks pass: nothing more is delivered and nothing is reset.
      refute_receive {:events, _events}, 3 * @head_check_interval
      refute_received {:stream_recreated, _metadata}

      assert_settled(subscription, 5, "case 12a (no hard delete)")

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 5} = row(conn, schema, stream_uuid, name)
      end)
    end

    test "a stream subscription to a stream created later delivers each event once",
         context do
      %{stream_uuid: stream_uuid, subscription_name: name} = context

      attach_stream_recreated(name)

      subscription = subscribe(stream_uuid, name, head_check_interval: @head_check_interval)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      :ok = EventStore.append_to_stream(stream_uuid, 3, EventFactory.create_events(2, 3))

      assert [1, 2, 3, 4, 5] = numbers(receive_and_ack(subscription, 5, 5_000))

      refute_receive {:events, _events}, 3 * @head_check_interval
      refute_received {:stream_recreated, _metadata}

      assert_settled(subscription, 5, "case 12b (stream created after subscribe)")
    end

    test "a $all subscription keeps its position across a member's hard delete", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      attach_stream_recreated(name)

      other_stream_uuid = UUID.uuid4()

      subscription = subscribe("$all", name, head_check_interval: @head_check_interval)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      :ok = EventStore.append_to_stream(other_stream_uuid, 0, EventFactory.create_events(2))
      assert [1, 2, 3, 4, 5] = numbers(receive_and_ack(subscription, 5, 5_000))

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 5} = row(conn, schema, "$all", name)
      end)

      :ok = hard_delete(conn, schema, stream_uuid)

      refute_receive {:events, _events}, 3 * @head_check_interval
      refute_received {:stream_recreated, _metadata}
      assert %Storage.Subscription{last_seen: 5} = row(conn, schema, "$all", name)
      assert %{last_ack: 5} = cursor(subscription)

      :ok = EventStore.append_to_stream(other_stream_uuid, 2, EventFactory.create_events(1))
      assert [6] = numbers(receive_and_ack(subscription, 1, 5_000))

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(2, 100))
      assert [7, 8] = numbers(receive_and_ack(subscription, 2, 5_000))

      refute_receive {:events, _events}, 200
      refute_received {:stream_recreated, _metadata}

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 8} = row(conn, schema, "$all", name)
      end)
    end
  end

  # Every statement the follow added is gated off for `$all`, which is never hard deleted:
  # its `stream_id` is never set, so no read of it, no follow and no fenced checkpoint. Driven
  # through `SubscriptionFsm` directly on a connection through a tapped proxy, so each signal's
  # statements are read off the wire, a query's text being in its Parse message.
  describe "case 13: a $all subscription across a hard delete of a member stream" do
    test "runs none of the statements a stream subscription runs to follow its stream",
         context do
      %{
        config: config,
        conn: conn,
        postgrex_config: postgrex_config,
        schema: schema,
        serializer: serializer,
        stream_uuid: stream_uuid,
        subscription_name: name
      } = context

      attach_stream_recreated(name)
      wait_for_lock_pool(TestEventStore)

      proxy =
        start_supervised!(
          {TcpProxy,
           upstream: {Keyword.fetch!(config, :hostname), Keyword.fetch!(config, :port)},
           tap: self()}
        )

      tapped =
        start_supervised!(
          {Postgrex,
           Keyword.merge(postgrex_config,
             hostname: "127.0.0.1",
             port: TcpProxy.port(proxy),
             pool_size: 1
           )},
          id: :tapped
        )

      Postgrex.query!(tapped, "SELECT 1", [])
      _bootstrap = sent()

      texts = %{
        stream_info: text(Statements.query_stream_info(schema)),
        ack_by_id: text(Statements.subscription_ack_by_id(schema)),
        ack_in_stream: text(Statements.subscription_ack_by_id_in_stream(schema)),
        reset_by_id: text(Statements.subscription_reset_by_id(schema))
      }

      other_stream_uuid = UUID.uuid4()
      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      :ok = EventStore.append_to_stream(other_stream_uuid, 0, EventFactory.create_events(2))

      subscriber = forwarder(:all)

      fsm =
        "$all"
        |> SubscriptionFsm.new(name,
          conn: tapped,
          event_store: TestEventStore,
          schema: schema,
          serializer: serializer,
          buffer_size: 10
        )
        |> SubscriptionFsm.connect_subscriber(subscriber, [])
        |> SubscriptionFsm.subscribe()

      assert %SubscriptionFsm{state: :request_catch_up} = fsm
      # The subscribe reads its row; it reads no stream id.
      assert_statements(sent(), texts, %{stream_info: 0}, "$all subscribe")

      fsm = catch_up_until_subscribed(fsm)

      # Two catch-up reads (the events, then none), each reading `$all`'s row as before.
      assert_statements(
        sent(),
        texts,
        %{stream_info: 2, ack_in_stream: 0, reset_by_id: 0},
        "$all catch-up"
      )

      assert_receive {:all, {:events, events}}, 5_000
      assert [1, 2, 3, 4, 5] = numbers(events)

      fsm = fsm |> ack(5, subscriber) |> SubscriptionFsm.check_stream()

      # The checkpoint is the by-id write, never the stream-fenced one or the reset.
      assert_statements(
        sent(),
        texts,
        %{ack_by_id: 1, ack_in_stream: 0, reset_by_id: 0, stream_info: 0},
        "$all checkpoint"
      )

      :ok = hard_delete(conn, schema, stream_uuid)

      # A batch at or below its position: ignored, nothing read.
      fsm = fsm |> SubscriptionFsm.notify_events(Enum.take(events, 3))
      assert %SubscriptionFsm{state: :subscribed} = fsm
      assert sent() == "", "$all past batch: a statement was sent"

      # The next batch: enqueued, no stream id read.
      :ok = EventStore.append_to_stream(other_stream_uuid, 2, EventFactory.create_events(1))
      {:ok, [next]} = EventStore.read_all_streams_forward(6, 1)

      fsm = fsm |> SubscriptionFsm.notify_events([next])
      assert sent() == "", "$all expected batch: a statement was sent"
      assert_receive {:all, {:events, [%RecordedEvent{event_number: 6}]}}, 5_000

      fsm = fsm |> ack(6, subscriber) |> SubscriptionFsm.check_stream()

      assert_statements(
        sent(),
        texts,
        %{ack_by_id: 1, ack_in_stream: 0, reset_by_id: 0, stream_info: 0},
        "$all checkpoint after the hard delete"
      )

      # The head check reads the head, as before: one `streams` read, and no follow.
      fsm = SubscriptionFsm.check_head(fsm)
      assert %SubscriptionFsm{state: :subscribed} = fsm
      assert_statements(sent(), texts, %{stream_info: 1, reset_by_id: 0}, "$all head check")

      # A resubscribe after a lost lock reads its row, and no stream id.
      %SubscriptionFsm{data: %SubscriptionState{lock_ref: lock_ref}} = fsm
      fsm = fsm |> SubscriptionFsm.disconnect(lock_ref) |> SubscriptionFsm.subscribe()
      assert_statements(sent(), texts, %{stream_info: 0, reset_by_id: 0}, "$all resubscribe")

      refute_received {:stream_recreated, _metadata}
      assert Map.get(fsm.data, :stream_id) == nil
      assert %{last_ack: 6} = Map.take(fsm.data, [:last_ack])
    end
  end

  # The recreated stream's first events append with no wake-up (one lost: the notifications
  # connection reconnecting, for one), and the next one is notified. Its number is the one
  # after the subscription's position in the deleted stream, so it arrives as the expected
  # next event. It must not be delivered ahead of the recreated events before it: the batch's
  # stream is told apart from the deleted one before it is enqueued. The head check, a minute
  # away, plays no part.
  describe "case 14: an expected batch of a recreated stream after a lost wake-up" do
    test "delivers every recreated event once, in order, before any head check", context do
      %{
        conn: conn,
        postgrex_config: postgrex_config,
        schema: schema,
        stream_uuid: stream_uuid,
        subscription_name: name
      } = context

      subscription = subscribe(stream_uuid, name, head_check_interval: 60_000)

      :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
      assert [1, 2, 3] = numbers(receive_and_ack(subscription, 3, 5_000))

      Wait.until(5_000, fn ->
        assert %Storage.Subscription{last_seen: 3} = row(conn, schema, stream_uuid, name)
      end)

      :ok = hard_delete(conn, schema, stream_uuid)

      # Versions 1 to 3 of the recreated stream, with their wake-up lost; then version 4,
      # notified: the number after the subscription's position of 3.
      unnotified = EventFactory.create_events(3, 100)
      append_unnotified(postgrex_config, stream_uuid, 0, unnotified)

      notified = EventFactory.create_events(1, 103)
      :ok = EventStore.append_to_stream(stream_uuid, 3, notified)

      recreated = unnotified ++ notified

      # Everything delivered until a second passes without a delivery.
      received = receive_and_ack(subscription, 100, 1_000)

      assert numbers(received) == [1, 2, 3, 4] and data(received) == data(recreated),
             "case 14 (expected batch after a lost wake-up): expected the recreated events " <>
               "1..4 once each, in order, received numbers #{inspect(numbers(received))}, " <>
               "data #{inspect(data(received))}; state #{inspect(fsm(subscription).state)}, " <>
               "cursor #{inspect(cursor(subscription))}"
    end
  end

  # A stream subscription that subscribed before its stream existed knows no `stream_id`. The
  # publisher reads a batch by the stream's id when it is notified, and broadcasts it after:
  # the batch of a stream hard deleted in between still arrives, and the subscription cannot
  # tell it from the stream's first batch. It must deliver only the stream as it is now: after
  # a hard delete and a recreate, the recreated events once each, with its row at the recreated
  # stream's position (sparkle-space/sparklespace#9657).
  #
  # Driven through `SubscriptionFsm` directly, each batch notified by hand as the publisher
  # would send it, and every other signal as `Subscription` sends it (`pump/2`). The test
  # process is also subscribed to the publisher's broadcasts; variants (a) to (f) read only
  # the forwarder's tagged messages, and (g) to (j) also take the publisher's own.
  describe "case 15: a stream subscription that learns its stream's id after a hard delete" do
    setup do
      wait_for_lock_pool(TestEventStore)

      :ok
    end

    test "(a) the deleted stream's batch arrives after the hard delete", context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      {fsm, subscriber} = subscribed_without_stream(context)

      deleted = append_and_read(stream_uuid, 0, EventFactory.create_events(3))
      :ok = hard_delete(conn, schema, stream_uuid)

      {fsm, received} = fsm |> SubscriptionFsm.notify_events(deleted) |> deliver(subscriber)

      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))

      {fsm, more} = fsm |> SubscriptionFsm.notify_events(recreated) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15a")
    end

    test "(b) the deleted stream's batch arrives after the hard delete and the recreate",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      {fsm, subscriber} = subscribed_without_stream(context)

      deleted = append_and_read(stream_uuid, 0, EventFactory.create_events(3))
      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))

      {fsm, received} = fsm |> SubscriptionFsm.notify_events(deleted) |> deliver(subscriber)
      {fsm, more} = fsm |> SubscriptionFsm.notify_events(recreated) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15b")
    end

    test "(c1) the deleted stream's batch arrives before the first catch-up read, which runs " <>
           "after the hard delete",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      {fsm, subscriber} = subscribing(context)

      deleted = append_and_read(stream_uuid, 0, EventFactory.create_events(3))
      fsm = SubscriptionFsm.notify_events(fsm, deleted)
      :ok = hard_delete(conn, schema, stream_uuid)

      {fsm, received} = deliver(fsm, subscriber)

      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))

      {fsm, more} = fsm |> SubscriptionFsm.notify_events(recreated) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15c1")
    end

    test "(c2) the deleted stream's batch arrives before the first catch-up read, which runs " <>
           "after the hard delete and the recreate",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      {fsm, subscriber} = subscribing(context)

      deleted = append_and_read(stream_uuid, 0, EventFactory.create_events(3))
      fsm = SubscriptionFsm.notify_events(fsm, deleted)
      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))

      {fsm, received} = deliver(fsm, subscriber)
      {fsm, more} = fsm |> SubscriptionFsm.notify_events(recreated) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15c2")
    end

    # A head check between the recreate and the deleted stream's batch reads the recreated
    # stream's id, with none of its events.
    test "(d) a head check reads the recreated stream before the deleted stream's batch " <>
           "arrives",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      {fsm, subscriber} = subscribed_without_stream(context)

      deleted = append_and_read(stream_uuid, 0, EventFactory.create_events(3))
      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))

      {fsm, received} = fsm |> SubscriptionFsm.check_head() |> deliver(subscriber)
      {fsm, more} = fsm |> SubscriptionFsm.notify_events(deleted) |> deliver(subscriber)
      {fsm, later} = fsm |> SubscriptionFsm.notify_events(recreated) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(
        context,
        fsm,
        received ++ more ++ later ++ late,
        recreated,
        "case 15d"
      )
    end

    # A subscription that knew its stream's id follows it after a hard delete, and knows no id
    # again until its catch-up read; a batch of the deleted stream is still on its way.
    test "(e) the deleted stream's batch arrives after the subscription followed the stream",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      append_and_read(stream_uuid, 0, EventFactory.create_events(3))

      {fsm, subscriber} = subscribing(context)
      {fsm, first} = deliver(fsm, subscriber)

      assert numbers(first) == [1, 2, 3],
             "case 15e: expected the first events [1, 2, 3], received " <>
               "#{inspect(numbers(first))}; " <> describe_fsm(context, fsm)

      deleted = append_and_read(stream_uuid, 3, EventFactory.create_events(3, 3), 4)
      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))

      # The head check finds another stream and follows it; the catch-up read it asks for runs
      # after the deleted stream's batch.
      fsm = SubscriptionFsm.check_head(fsm)
      fsm = SubscriptionFsm.notify_events(fsm, deleted)

      {fsm, received} = deliver(fsm, subscriber)
      {fsm, more} = fsm |> SubscriptionFsm.notify_events(recreated) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15e")
    end

    # A subscription that lost its lock before it knew its stream's id takes the deleted
    # stream's batch while parked, then subscribes again after the recreate.
    test "(f) the deleted stream's batch arrives while the lock is lost, before the id is known",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      {fsm, subscriber} = subscribed_without_stream(context)

      %SubscriptionFsm{data: %SubscriptionState{lock_ref: lock_ref}} = fsm
      fsm = SubscriptionFsm.disconnect(fsm, lock_ref)

      deleted = append_and_read(stream_uuid, 0, EventFactory.create_events(3))
      fsm = SubscriptionFsm.notify_events(fsm, deleted)
      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))

      {fsm, received} = fsm |> SubscriptionFsm.subscribe() |> deliver(subscriber)
      {fsm, more} = fsm |> SubscriptionFsm.notify_events(recreated) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15f")
    end

    # A batch of the deleted stream that arrives after the subscription took the recreated
    # stream's id: nothing in the batch says which stream it was read from, so the
    # subscription takes it for the stream it follows now (sparkle-space/sparklespace#9811).
    #
    # Each test takes the publisher's own message for the deleted stream's batch: the test
    # process is the subscription process here, registered with the publisher by
    # `SubscriptionFsm.subscribe/1` with the subscription's own options, so its mailbox
    # holds what a `Subscription` would be sent. The message is awaited before the hard
    # delete, as the publisher's read by the deleted stream's id finds nothing after it, and
    # held until the subscription knows the recreated id: the batch outlasting the delete.
    # It is then handled as `Subscription` handles it (`notify_published/2`).

    # Fences a stale batch tracked into `last_received` in a catch-up state, after the
    # catch-up read took the recreated id: the catch-up never settles.
    test "(g) the deleted stream's batch arrives between the two catch-up reads after the " <>
           "subscription followed the stream",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      append_and_read(stream_uuid, 0, EventFactory.create_events(3))

      {fsm, subscriber} = subscribing(context)
      {fsm, first} = deliver(fsm, subscriber)

      assert numbers(first) == [1, 2, 3],
             "case 15g: expected the first events [1, 2, 3], received " <>
               "#{inspect(numbers(first))}; " <> describe_fsm(context, fsm)

      append_and_read(stream_uuid, 3, EventFactory.create_events(3, 3), 4)
      stale = await_published(stream_uuid, 4)

      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))
      recreated_id = StoreRows.stream_id(%{observer: conn, schema: schema}, stream_uuid)

      # The head check follows the stream. The first catch-up read takes the recreated id and
      # sends events 1 and 2; with the queue empty it asks for the next read, which the
      # subscription process runs after the messages already in its mailbox.
      fsm = fsm |> SubscriptionFsm.check_head() |> pump(1)

      assert %SubscriptionFsm{
               state: :request_catch_up,
               data: %SubscriptionState{stream_id: ^recreated_id, last_sent: 2, last_ack: 0}
             } = fsm,
             "case 15g: expected the recreated id taken between two catch-up reads; " <>
               describe_fsm(context, fsm)

      fsm = notify_published(fsm, stale)

      {fsm, received} = deliver(fsm, subscriber)

      fsm = notify_published(fsm, await_published_events(recreated))

      {fsm, more} = deliver(fsm, subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15g")
    end

    # Fences a stale batch numbered `last_received + 1` enqueued while subscribed, after the
    # subscription caught up with the recreated stream: the deleted event is delivered.
    test "(h) the deleted stream's batch, numbered next, arrives after the subscription caught " <>
           "up with the recreated stream",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      append_and_read(stream_uuid, 0, EventFactory.create_events(3))

      {fsm, subscriber} = subscribing(context)
      {fsm, first} = deliver(fsm, subscriber)

      assert numbers(first) == [1, 2, 3],
             "case 15h: expected the first events [1, 2, 3], received " <>
               "#{inspect(numbers(first))}; " <> describe_fsm(context, fsm)

      append_and_read(stream_uuid, 3, EventFactory.create_events(1, 3), 4)
      stale = await_published(stream_uuid, 4)

      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(3, 100))
      recreated_id = StoreRows.stream_id(%{observer: conn, schema: schema}, stream_uuid)

      {fsm, received} = fsm |> SubscriptionFsm.check_head() |> deliver(subscriber)

      assert %SubscriptionFsm{
               state: :subscribed,
               data: %SubscriptionState{
                 stream_id: ^recreated_id,
                 last_received: 3,
                 last_sent: 3,
                 last_ack: 3
               }
             } = fsm,
             "case 15h: expected to be caught up with the recreated stream at 3; " <>
               describe_fsm(context, fsm)

      {fsm, more} = fsm |> notify_published(stale) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15h")
    end

    # Fences a stale batch tracked into `last_received` in a catch-up state, after a
    # resubscribe took the recreated id: the catch-up never settles. The subscription knew no
    # id when it lost its lock, so its resubscribe takes the id it reads, the recreated one
    # (`resubscribe/1`); `initial`'s subscribe would register with the publisher only after
    # the deleted stream's batch was sent.
    test "(i) the deleted stream's batch arrives after a resubscribe took the recreated " <>
           "stream's id",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context

      {fsm, subscriber} = subscribed_without_stream(context)

      %SubscriptionFsm{data: %SubscriptionState{lock_ref: lock_ref}} = fsm
      fsm = SubscriptionFsm.disconnect(fsm, lock_ref)

      append_and_read(stream_uuid, 0, EventFactory.create_events(3))
      stale = await_published(stream_uuid, 1)

      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(2, 100))
      recreated_id = StoreRows.stream_id(%{observer: conn, schema: schema}, stream_uuid)

      fsm = SubscriptionFsm.subscribe(fsm)

      assert %SubscriptionFsm{
               state: :request_catch_up,
               data: %SubscriptionState{stream_id: ^recreated_id, last_received: 0}
             } = fsm,
             "case 15i: expected the resubscribe to take the recreated id; " <>
               describe_fsm(context, fsm)

      fsm = notify_published(fsm, stale)

      {fsm, received} = deliver(fsm, subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ late, recreated, "case 15i")
    end

    # Fences a stale position notice raising `last_received` while subscribed, after the
    # subscription caught up with the recreated stream: the catch-up it asks for never
    # settles. An instance that does not know the deleted stream's event 4 sends a notice for
    # it, and no events.
    test "(j) the deleted stream's position notice arrives after the subscription caught up " <>
           "with the recreated stream",
         context do
      %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} =
        context

      DenyListSerializer.deny([@new_type])
      on_exit(fn -> DenyListSerializer.allow_all() end)

      start_supervised!({TestEventStore, name: @old, serializer: DenyListSerializer},
        id: :old_store
      )

      wait_for_lock_pool(@old)

      append_and_read(stream_uuid, 0, EventFactory.create_events(3))

      subscriber = forwarder(:fsm)

      fsm =
        stream_uuid
        |> SubscriptionFsm.new(name,
          conn: conn,
          event_store: @old,
          schema: schema,
          serializer: DenyListSerializer,
          buffer_size: 10
        )
        |> SubscriptionFsm.connect_subscriber(subscriber, [])
        |> SubscriptionFsm.subscribe()

      {fsm, first} = deliver(fsm, subscriber)

      assert numbers(first) == [1, 2, 3],
             "case 15j: expected the first events [1, 2, 3], received " <>
               "#{inspect(numbers(first))}; " <> describe_fsm(context, fsm)

      :ok = EventStore.append_to_stream(stream_uuid, 3, [new_event(4)])
      stale = await_published_pending(4)

      :ok = hard_delete(conn, schema, stream_uuid)
      recreated = append_and_read(stream_uuid, 0, EventFactory.create_events(3, 100))
      recreated_id = StoreRows.stream_id(%{observer: conn, schema: schema}, stream_uuid)

      {fsm, received} = fsm |> SubscriptionFsm.check_head() |> deliver(subscriber)

      assert %SubscriptionFsm{
               state: :subscribed,
               data: %SubscriptionState{
                 stream_id: ^recreated_id,
                 last_received: 3,
                 last_sent: 3,
                 last_ack: 3
               }
             } = fsm,
             "case 15j: expected to be caught up with the recreated stream at 3; " <>
               describe_fsm(context, fsm)

      {fsm, more} = fsm |> notify_published(stale) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(context, fsm, received ++ more ++ late, recreated, "case 15j")
    end

    test "(control) a stream created after subscribe, with no hard delete, delivers each " <>
           "event once",
         context do
      %{stream_uuid: stream_uuid} = context

      {fsm, subscriber} = subscribed_without_stream(context)

      first = append_and_read(stream_uuid, 0, EventFactory.create_events(3))
      {fsm, received} = fsm |> SubscriptionFsm.notify_events(first) |> deliver(subscriber)

      next = append_and_read(stream_uuid, 3, EventFactory.create_events(2, 3), 4)
      {fsm, more} = fsm |> SubscriptionFsm.notify_events(next) |> deliver(subscriber)
      {fsm, late} = head_checks(fsm, subscriber)

      assert_only_recreated(
        context,
        fsm,
        received ++ more ++ late,
        first ++ next,
        "case 15 control"
      )
    end
  end

  # A subscription FSM to the context's stream, with a forwarder subscriber: subscribed
  # (`request_catch_up`), before its first catch-up read.
  defp subscribing(context) do
    %{conn: conn, schema: schema, serializer: serializer} = context
    %{stream_uuid: stream_uuid, subscription_name: name} = context

    subscriber = forwarder(:fsm)

    fsm =
      stream_uuid
      |> SubscriptionFsm.new(name,
        conn: conn,
        event_store: TestEventStore,
        schema: schema,
        serializer: serializer,
        buffer_size: 10
      )
      |> SubscriptionFsm.connect_subscriber(subscriber, [])
      |> SubscriptionFsm.subscribe()

    assert %SubscriptionFsm{state: :request_catch_up} = fsm

    {fsm, subscriber}
  end

  # As `subscribing/1`, to a stream that does not exist, caught up: `subscribed`, knowing no
  # stream id.
  defp subscribed_without_stream(context) do
    {fsm, subscriber} = subscribing(context)
    fsm = pump(fsm)

    assert %SubscriptionFsm{state: :subscribed, data: %SubscriptionState{stream_id: nil}} = fsm,
           "case 15 setup: expected to be subscribed with no stream id; " <>
             describe_fsm(context, fsm)

    {fsm, subscriber}
  end

  # Appends `events` and reads them back from `from_version`, as the publisher reads them.
  defp append_and_read(stream_uuid, expected_version, events, from_version \\ 0) do
    :ok = EventStore.append_to_stream(stream_uuid, expected_version, events)
    {:ok, recorded} = EventStore.read_stream_forward(stream_uuid, from_version)

    recorded
  end

  # What `Subscription` does after every event: the `hold` and `check_stream` checks, then
  # the catch-up read a `request_catch_up` state asks for, at most `reads` times. Answers the
  # FSM where it stopped, never raising, so a catch-up that never ends shows in its state.
  defp pump(fsm, reads \\ 10) do
    fsm = fsm |> SubscriptionFsm.hold() |> SubscriptionFsm.check_stream()

    case fsm do
      %SubscriptionFsm{state: :request_catch_up} when reads > 0 ->
        fsm |> SubscriptionFsm.catch_up() |> pump(reads - 1)

      %SubscriptionFsm{} = fsm ->
        fsm
    end
  end

  # Pumps `fsm`, then acknowledges every batch the subscriber is sent (whatever it is, so a
  # wrong event's checkpoint shows in the row) until none arrives. Answers the FSM and the
  # events the subscriber received.
  defp deliver(fsm, subscriber, acc \\ []) do
    fsm = pump(fsm)

    receive do
      {:fsm, {:events, events}} ->
        %RecordedEvent{event_number: last} = List.last(events)

        fsm |> ack(last, subscriber) |> deliver(subscriber, acc ++ events)
    after
      200 -> {fsm, acc}
    end
  end

  # Two head checks, as the timer sends them, delivering whatever they lead to.
  defp head_checks(fsm, subscriber) do
    {fsm, first} = fsm |> SubscriptionFsm.check_head() |> deliver(subscriber)
    {fsm, second} = fsm |> SubscriptionFsm.check_head() |> deliver(subscriber)

    {fsm, first ++ second}
  end

  # The next message the publisher sent the test process with a batch of `stream_uuid` that
  # starts at `first_event_number`, of whatever shape the publisher sends it in: bare
  # (`{:events, events}`) or tagged with its stream id (`{:stream_batch, events, stream_id}`),
  # sparkle-space/sparklespace#9811. Other messages stay in the mailbox.
  defp await_published(stream_uuid, first_event_number) do
    receive do
      message
      when is_tuple(message) and tuple_size(message) >= 2 and
             elem(message, 0) in [:events, :stream_batch] and
             is_list(elem(message, 1)) and elem(message, 1) != [] and
             :erlang.map_get(:stream_uuid, hd(elem(message, 1))) == stream_uuid and
             :erlang.map_get(:event_number, hd(elem(message, 1))) == first_event_number ->
        message
    after
      5_000 ->
        flunk(
          "no published batch of #{inspect(stream_uuid)} starting at #{first_event_number} " <>
            "arrived within 5s"
        )
    end
  end

  # As `await_published/2`, for the batch that starts with the first of `events` itself,
  # told from another stream's batch of the same number by its event id.
  defp await_published_events([%RecordedEvent{} = first | _events]) do
    %RecordedEvent{stream_uuid: stream_uuid, event_number: number, event_id: event_id} = first

    receive do
      message
      when is_tuple(message) and tuple_size(message) >= 2 and
             elem(message, 0) in [:events, :stream_batch] and
             is_list(elem(message, 1)) and elem(message, 1) != [] and
             :erlang.map_get(:stream_uuid, hd(elem(message, 1))) == stream_uuid and
             :erlang.map_get(:event_number, hd(elem(message, 1))) == number and
             :erlang.map_get(:event_id, hd(elem(message, 1))) == event_id ->
        message
    after
      5_000 ->
        flunk(
          "no published batch of #{inspect(stream_uuid)} starting at event #{number} " <>
            "#{inspect(event_id)} arrived within 5s"
        )
    end
  end

  # The next position notice the publisher sent the test process for `event_number`, of
  # whatever shape the publisher sends it in: bare (`{:events_pending, n}`) or tagged with
  # its stream id (`{:stream_pending, n, stream_id}`), sparkle-space/sparklespace#9811.
  defp await_published_pending(event_number) do
    receive do
      message
      when is_tuple(message) and tuple_size(message) >= 2 and
             elem(message, 0) in [:events_pending, :stream_pending] and
             elem(message, 1) == event_number ->
        message
    after
      5_000 -> flunk("no published position notice for event #{event_number} within 5s")
    end
  end

  # What the subscription process does with a message from the publisher: its
  # `handle_info/2`, with the FSM as its state. Answers the FSM. A cast to catch up and a
  # head-check timer it may send itself land in the test process's mailbox, where nothing
  # reads them.
  defp notify_published(%SubscriptionFsm{data: data} = fsm, message) do
    %SubscriptionState{stream_uuid: stream_uuid, subscription_name: name} = data

    state = %Subscription{stream_uuid: stream_uuid, subscription_name: name, subscription: fsm}

    assert {:noreply, %Subscription{subscription: %SubscriptionFsm{} = fsm}} =
             Subscription.handle_info(message, state)

    fsm
  end

  defp assert_only_recreated(context, fsm, received, expected, label) do
    count = length(expected)

    assert numbers(received) == Enum.to_list(1..count) and data(received) == data(expected),
           "#{label}: expected only the events #{inspect(numbers(expected))} with data " <>
             "#{inspect(data(expected))}, received #{inspect(numbers(received))} with data " <>
             "#{inspect(data(received))}; " <> describe_fsm(context, fsm)

    assert match?(
             %SubscriptionFsm{
               state: :subscribed,
               data: %SubscriptionState{
                 last_received: ^count,
                 last_sent: ^count,
                 last_ack: ^count
               }
             },
             fsm
           ),
           "#{label}: expected to settle in `subscribed` at #{count}; " <>
             describe_fsm(context, fsm)

    %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} = context

    assert match?(%Storage.Subscription{last_seen: ^count}, row(conn, schema, stream_uuid, name)),
           "#{label}: expected the row at #{count}; " <> describe_fsm(context, fsm)
  end

  defp describe_fsm(context, %SubscriptionFsm{state: state, data: data}) do
    %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} = context
    %Storage.Subscription{last_seen: last_seen} = row(conn, schema, stream_uuid, name)

    cursor = Map.take(data, [:last_received, :last_sent, :last_ack, :stream_id])

    "state #{inspect(state)}, cursor #{inspect(cursor)}, row last_seen #{inspect(last_seen)}"
  end

  # Appends `events` with the store's notification trigger off for the transaction
  # (`session_replication_role = replica`), so no subscription is woken by it: a lost wake-up.
  defp append_unnotified(postgrex_config, stream_uuid, expected_version, events) do
    {:ok, conn} = Postgrex.start_link(postgrex_config)

    {:ok, :ok} =
      Postgrex.transaction(conn, fn transaction ->
        Postgrex.query!(transaction, "SET LOCAL session_replication_role = replica", [])

        EventStore.append_to_stream(stream_uuid, expected_version, events, conn: transaction)
      end)

    :ok = GenServer.stop(conn)
  end

  def forward_telemetry(_event, _measurements, %{subscription_name: name} = metadata, config) do
    %{test: test, subscription_name: subscription_name} = config

    if name == subscription_name, do: send(test, {:stream_recreated, metadata})
  end

  defp attach_stream_recreated(name) do
    handler = "stream-recreated-#{name}"

    :ok =
      :telemetry.attach(handler, @stream_recreated, &__MODULE__.forward_telemetry/4, %{
        test: self(),
        subscription_name: name
      })

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  defp assert_live_delivery(context, opts, timeout, label) do
    %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} = context

    subscription = subscribe(stream_uuid, name, opts)

    :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
    assert [1, 2, 3] = numbers(receive_and_ack(subscription, 3, 5_000))

    Wait.until(5_000, fn ->
      assert %Storage.Subscription{last_seen: 3} = row(conn, schema, stream_uuid, name)
    end)

    assert fsm(subscription).state == :subscribed

    if interval = opts[:head_check_interval] do
      assert Map.get(fsm(subscription).data, :head_check_interval) == interval
    end

    recreated = hard_delete_and_recreate(context)

    received = receive_and_ack(subscription, 2, timeout)

    assert Process.alive?(subscription)

    assert data(received) == data(recreated),
           "#{label}: expected the recreated events #{inspect(data(recreated))} within " <>
             "#{timeout}ms, received #{inspect(data(received))}; " <>
             "state #{inspect(fsm(subscription).state)}, " <>
             "row #{inspect(row(conn, schema, stream_uuid, name))}, " <>
             "cursor #{inspect(cursor(subscription))}"
  end

  # The old stream has 3 events, delivered and acknowledged. The recreated stream gets
  # more events than that, in the given appends, before any head check.
  defp assert_outgrown_delivery(context, appends, label) do
    %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} = context

    subscription = subscribe(stream_uuid, name)

    :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
    assert [1, 2, 3] = numbers(receive_and_ack(subscription, 3, 5_000))

    Wait.until(5_000, fn ->
      assert %Storage.Subscription{last_seen: 3} = row(conn, schema, stream_uuid, name)
    end)

    :ok = hard_delete(conn, schema, stream_uuid)

    {recreated, total} =
      Enum.reduce(appends, {[], 0}, fn count, {recreated, version} ->
        events = EventFactory.create_events(count, 100 + version)
        :ok = EventStore.append_to_stream(stream_uuid, version, events)

        {recreated ++ events, version + count}
      end)

    received = receive_and_ack(subscription, total, 2_000)

    assert data(received) == data(recreated) and numbers(received) == Enum.to_list(1..total),
           "#{label}: expected the recreated events #{inspect(data(recreated))} as " <>
             "1..#{total}, received #{inspect(data(received))} as " <>
             "#{inspect(numbers(received))}; state #{inspect(fsm(subscription).state)}, " <>
             "row #{inspect(row(conn, schema, stream_uuid, name))}, " <>
             "cursor #{inspect(cursor(subscription))}"

    assert_settled(subscription, total, label)
  end

  # A subscription with the old stream's events 1 to 3 sent to its subscriber, 1 and 2
  # acknowledged (the row at 2) and 3 in flight; then the stream is hard deleted, unless
  # `delete: false`. Nothing is recreated, and no head check runs (the default interval).
  defp in_flight_at_hard_delete(context, opts \\ []) do
    %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} = context

    subscription = subscribe(stream_uuid, name)

    :ok = EventStore.append_to_stream(stream_uuid, 0, EventFactory.create_events(3))
    assert_receive {:events, events}, 5_000
    assert [1, 2, 3] = numbers(events)

    :ok = Subscription.ack(subscription, 2)

    Wait.until(5_000, fn ->
      assert %Storage.Subscription{last_seen: 2} = row(conn, schema, stream_uuid, name)
    end)

    if Keyword.get(opts, :delete, true) do
      :ok = hard_delete(conn, schema, stream_uuid)
    end

    subscription
  end

  # Settled in `subscribed` at `position`, sampled a few times: no catch-up read is
  # running or asked for, and nothing more is delivered.
  defp assert_settled(subscription, position, label) do
    Wait.until(2_000, fn ->
      assert %SubscriptionFsm{state: :subscribed} = fsm(subscription)

      assert %{last_received: ^position, last_sent: ^position, last_ack: ^position} =
               cursor(subscription)
    end)

    for _sample <- 1..5 do
      refute_receive {:events, _events}, 50

      assert %SubscriptionFsm{state: :subscribed} = fsm(subscription),
             "#{label}: left `subscribed` after settling; cursor #{inspect(cursor(subscription))}"

      assert %{last_received: ^position, last_sent: ^position, last_ack: ^position} =
               cursor(subscription),
             "#{label}: the cursor moved after settling at #{position}: " <>
               inspect(cursor(subscription))
    end
  end

  defp subscribe(stream_uuid, name, opts \\ []) do
    {:ok, subscription} =
      EventStore.subscribe_to_stream(
        stream_uuid,
        name,
        self(),
        Keyword.merge([buffer_size: 10], opts)
      )

    assert_receive {:subscribed, ^subscription}

    subscription
  end

  # Hard deletes the stream and appends `count` events to its uuid again, which recreates
  # it at versions 1 to `count`. Answers the recreated events.
  defp hard_delete_and_recreate(context, count \\ 2) do
    %{conn: conn, schema: schema, stream_uuid: stream_uuid} = context
    rows = %{observer: conn, schema: schema}

    old_stream_id = StoreRows.stream_id(rows, stream_uuid)
    assert is_integer(old_stream_id)

    :ok = hard_delete(conn, schema, stream_uuid)
    assert StoreRows.stream_id(rows, stream_uuid) == nil

    recreated = EventFactory.create_events(count, 100)
    :ok = EventStore.append_to_stream(stream_uuid, 0, recreated)

    assert StoreRows.stream_version(rows, stream_uuid) == count
    refute StoreRows.stream_id(rows, stream_uuid) == old_stream_id

    recreated
  end

  defp hard_delete(conn, schema, stream_uuid) do
    Stream.delete(conn, stream_uuid, :any_version, :hard,
      schema: schema,
      enable_hard_deletes: true
    )
  end

  # Receives events until `count` arrived or `timeout` passed without one, acking each
  # batch. Answers what arrived.
  defp receive_and_ack(subscription, count, timeout, acc \\ [])

  defp receive_and_ack(_subscription, count, _timeout, acc) when count <= 0,
    do: Enum.reverse(acc)

  defp receive_and_ack(subscription, count, timeout, acc) do
    receive do
      {:events, events} ->
        :ok = Subscription.ack(subscription, events)

        receive_and_ack(subscription, count - length(events), timeout, Enum.reverse(events, acc))
    after
      timeout -> Enum.reverse(acc)
    end
  end

  # Receives the events forwarded under `tag` until `count` arrived or `timeout` passed
  # without one. Answers what arrived.
  defp receive_tagged(tag, count, timeout, acc \\ [])

  defp receive_tagged(_tag, count, _timeout, acc) when count <= 0, do: Enum.reverse(acc)

  defp receive_tagged(tag, count, timeout, acc) do
    receive do
      {^tag, {:events, events}} ->
        receive_tagged(tag, count - length(events), timeout, Enum.reverse(events, acc))
    after
      timeout -> Enum.reverse(acc)
    end
  end

  # A subscriber process that forwards every message to the test, tagged. Not linked, so
  # the test can kill it.
  defp forwarder(tag) do
    test = self()

    pid =
      spawn(fn ->
        loop = fn loop ->
          receive do
            message -> send(test, {tag, message})
          end

          loop.(loop)
        end

        loop.(loop)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)

    pid
  end

  # Everything the tapped connection sent since the last call.
  defp sent(acc \\ "") do
    receive do
      {:tcp_proxy_sent, data} -> sent(acc <> data)
    after
      0 -> acc
    end
  end

  defp text(iodata), do: IO.iodata_to_binary(iodata)

  defp assert_statements(sql, texts, expected, label) do
    for {statement, count} <- expected do
      found = length(:binary.matches(sql, Map.fetch!(texts, statement)))

      assert found == count,
             "#{label}: expected #{count} #{statement} statement(s), found #{found}"
    end
  end

  defp catch_up_until_subscribed(fsm, reads \\ 5)

  defp catch_up_until_subscribed(%SubscriptionFsm{state: :subscribed} = fsm, _reads), do: fsm

  defp catch_up_until_subscribed(%SubscriptionFsm{} = fsm, reads) when reads > 0,
    do: fsm |> SubscriptionFsm.catch_up() |> catch_up_until_subscribed(reads - 1)

  defp ack(fsm, ack, subscriber) do
    case SubscriptionFsm.ack(fsm, ack, subscriber) do
      {_reply, %SubscriptionFsm{} = fsm} -> fsm
      %SubscriptionFsm{} = fsm -> fsm
    end
  end

  defp numbers(events), do: Enum.map(events, fn %RecordedEvent{event_number: n} -> n end)

  defp data(events), do: Enum.map(events, & &1.data)

  defp new_event(number) do
    %EventData{
      event_type: @new_type,
      data: %NewReleaseEvent{event: number},
      metadata: %{}
    }
  end

  defp create_row(conn, schema, stream_uuid, last_seen) do
    {:ok, %Storage.Subscription{subscription_id: subscription_id}} =
      Storage.Subscription.subscribe_to_stream(conn, stream_uuid, UUID.uuid4(), 0, schema: schema)

    :ok =
      Storage.Subscription.ack_last_seen_event_by_id(conn, subscription_id, last_seen,
        schema: schema
      )

    assert last_seen(conn, schema, subscription_id) == [[last_seen]]

    %Storage.Subscription{subscription_id: subscription_id, last_seen: last_seen}
  end

  defp last_seen(conn, schema, subscription_id) do
    %Postgrex.Result{rows: rows} =
      Postgrex.query!(
        conn,
        ~s(SELECT last_seen FROM "#{schema}".subscriptions WHERE subscription_id = $1),
        [subscription_id]
      )

    rows
  end

  defp row_id(context) do
    %{conn: conn, schema: schema, stream_uuid: stream_uuid, subscription_name: name} = context

    %Storage.Subscription{subscription_id: subscription_id} =
      row(conn, schema, stream_uuid, name)

    subscription_id
  end

  # `{:ok, reply}` once the task has answered, or `nil` once a lock wait shows in `pg_locks`
  # (or `timeout` passed), with the task still running.
  defp await_lock_wait_or_reply(task, conn, timeout) do
    case Task.yield(task, 10) do
      {:ok, reply} ->
        {:ok, reply}

      nil ->
        if waiting_locks(conn) > 0 or timeout <= 0,
          do: nil,
          else: await_lock_wait_or_reply(task, conn, timeout - 10)
    end
  end

  # The lock waits of backends connected to the test's own database. `pg_locks` lists the
  # whole cluster's, so a run beside this one on the same server (another
  # `MIX_TEST_PARTITION`, another suite) would otherwise count its own, and the commit would
  # go before the ack waits. The waiter's database is read from `pg_stat_activity`, not
  # `pg_locks.database`: the ack waits on the deleter's `transactionid` lock, whose
  # `database` is NULL (sparklespace/sparklespace#11074).
  defp waiting_locks(conn) do
    %Postgrex.Result{rows: [[count]]} =
      Postgrex.query!(
        conn,
        """
        SELECT count(*) FROM pg_locks l
        JOIN pg_stat_activity a ON a.pid = l.pid
        WHERE NOT l.granted
          AND a.datname = current_database()
        """,
        []
      )

    count
  end

  defp row(conn, schema, stream_uuid, name) do
    {:ok, row} = Storage.Subscription.subscription(conn, stream_uuid, name, schema: schema)

    row
  end

  defp fsm(subscription) do
    %Subscription{subscription: %SubscriptionFsm{data: %SubscriptionState{}} = fsm} =
      :sys.get_state(subscription)

    fsm
  end

  defp cursor(subscription) do
    %SubscriptionFsm{data: data} = fsm(subscription)

    Map.take(data, [:last_received, :last_sent, :last_ack, :subscription_id])
  end
end
