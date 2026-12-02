defmodule Decree.Store.Subscriptions.SubscriptionStandbyHandoverTest do
  # A subscription delivers only while its instance holds the subscription's advisory lock;
  # the same subscription on another instance is a standby, whose attempts find the lock
  # taken and wait the full retry interval between them. When the owner releases the lock,
  # the standby takes it within seconds, not after the rest of that interval
  # (sparkle-space/sparklespace#9037).
  #
  # Two event store instances run on the same database and schema: `TestEventStore` owns
  # the subscription, `@standby` waits for it. Both subscribe with the default one-minute
  # interval (the suite's configuration shortens it to a second), so a standby that waits
  # it does not take the lock within the assertions here.
  use Decree.Store.StorageCase

  import Decree.Store.SubscriptionHelpers, only: [wait_for_lock_pool: 1]

  alias Decree.Store.{EventFactory, MonitoredServer, RecordedEvent, Storage, UUID}
  alias Decree.Store.Subscriptions.{Subscription, SubscriptionFsm, SubscriptionState}

  @standby :standby_store

  # The default `subscription_retry_interval`: what a standby waits between attempts.
  @full_interval 60_000

  # Well inside the full interval, and far above the hand-over's own time.
  @handover 2_000

  setup do
    start_supervised!({TestEventStore, name: @standby, schema: "public"}, id: @standby)

    # The standby's first attempt must reach the lock and find it taken, not fail on a lock
    # pool still connecting (which retries after a second).
    wait_for_lock_pool(TestEventStore)
    wait_for_lock_pool(@standby)

    [subscription_name: UUID.uuid4()]
  end

  describe "an owner that stops" do
    test "hands the subscription to the standby, which delivers", %{subscription_name: name} do
      owner_subscriber = forwarder(:owner)
      owner = subscribe(TestEventStore, name, owner_subscriber)
      assert_receive {:owner, {:subscribed, ^owner}}

      standby_subscriber = forwarder(:standby)
      standby = subscribe(@standby, name, standby_subscriber)
      assert_refused(standby)

      ref = Process.monitor(owner)
      Process.exit(owner_subscriber, :shutdown)
      assert_receive {:DOWN, ^ref, :process, ^owner, _reason}

      assert_receive {:standby, {:subscribed, ^standby}}, @handover

      :ok = TestEventStore.append_to_stream(UUID.uuid4(), 0, EventFactory.create_events(1))

      assert_receive {:standby, {:events, [%RecordedEvent{event_number: 1}]}}

      # Subscribed, it is no longer registered as a standby.
      assert %Subscription{standby: nil} = :sys.get_state(standby)
      assert [] = Registry.select(registry(@standby), [{{{:standby, :_}, :_, :_}, [], [true]}])
    end

    test "hands it over when the owner's subscription is stopped", %{subscription_name: name} do
      owner_subscriber = forwarder(:owner)
      owner = subscribe(TestEventStore, name, owner_subscriber)
      assert_receive {:owner, {:subscribed, ^owner}}

      standby_subscriber = forwarder(:standby)
      standby = subscribe(@standby, name, standby_subscriber)
      assert_refused(standby)

      :ok = TestEventStore.stop_subscription(owner)

      assert_receive {:standby, {:subscribed, ^standby}}, @handover
    end

    # A pod's shutdown stops its event store as a whole: the store's supervisor stops its
    # subscriptions, then the lock process. The owner's release must be announced whether
    # the lock process handles the subscription's `:DOWN` before it is stopped or not, so
    # the stop is repeated: a race lost one time in three is lost in one of ten.
    test "hands it over when the owner's whole instance stops" do
      for round <- 1..10 do
        owner_store = :"owner_store_#{round}"
        name = UUID.uuid4()

        start_supervised!({TestEventStore, name: owner_store, schema: "public"}, id: owner_store)
        wait_for_lock_pool(owner_store)

        owner_subscriber = forwarder(:owner)
        owner = subscribe(owner_store, name, owner_subscriber)
        assert_receive {:owner, {:subscribed, ^owner}}

        standby = subscribe(@standby, name, forwarder(:standby))
        assert_refused(standby)

        :ok = stop_supervised(owner_store)

        assert_receive {:standby, {:subscribed, ^standby}},
                       @handover,
                       "round #{round}: the standby was not subscribed within #{@handover} ms"
      end
    end
  end

  describe "the announcement" do
    test "wakes only a standby whose last attempt found the lock taken", %{
      subscription_name: name
    } do
      start_supervised!({TestEventStore, name: :failing_store, schema: "public"},
        id: :failing_store
      )

      wait_for_lock_pool(:failing_store)

      owner_subscriber = forwarder(:owner)
      owner = subscribe(TestEventStore, name, owner_subscriber)
      assert_receive {:owner, {:subscribed, ^owner}}

      standby = subscribe(@standby, name, forwarder(:standby))
      assert_refused(standby)

      failing = subscribe(:failing_store, name, forwarder(:failing))

      assert %Subscription{standby: id} = :sys.get_state(failing)
      assert is_integer(id)

      # Its lock pool goes down for the store's restart delay, so its next attempt fails
      # otherwise, and it waits the backoff that attempt drew.
      [:failing_store, Decree.Store.AdvisoryLocks, Postgrex]
      |> Module.concat()
      |> MonitoredServer.whereis()
      |> Process.exit(:kill)

      :ok = Decree.Store.SubscriptionHelpers.attempt_subscribe(failing)

      assert %Subscription{
               standby: nil,
               subscribe_timer: {_ref, backoff_due_at, _token},
               subscription: %SubscriptionFsm{
                 data: %SubscriptionState{subscribe_failures: 1, standby_id: nil}
               }
             } = :sys.get_state(failing)

      :erlang.trace(failing, true, [:receive])

      Process.exit(owner_subscriber, :shutdown)

      # The announcement went out: the healthy standby took the lock.
      assert_receive {:standby, {:subscribed, ^standby}}, @handover

      # It did not reach the one in backoff, which is not registered as a standby.
      refute_received {:trace, ^failing, :receive, {:standby_released, _id}}
      refute_received {:failing, {:subscribed, _subscription}}

      # Nor would it shorten its wait: a timer that fired since was re-armed later.
      send(failing, {:standby_released, id})

      assert %Subscription{subscribe_timer: {_ref, due_at, _token}} = :sys.get_state(failing)
      assert due_at >= backoff_due_at
    end

    test "for an id with no standby, or a payload that is no id, is harmless", %{
      conn: conn,
      subscription_name: name
    } do
      connection = Module.concat([TestEventStore, Postgrex, Notifications])
      before = GenServer.whereis(connection)

      channel = Storage.Lock.released_channel("public")

      for payload <- ["999999999", "-1", "", "garbage", "1,2,3"] do
        Postgrex.query!(conn, "SELECT pg_notify($1, $2)", [channel, payload])
      end

      # A notification on the events channel is still delivered, after them.
      subscriber = forwarder(:owner)
      owner = subscribe(TestEventStore, name, subscriber)
      assert_receive {:owner, {:subscribed, ^owner}}

      :ok = TestEventStore.append_to_stream(UUID.uuid4(), 0, EventFactory.create_events(1))

      assert_receive {:owner, {:events, [%RecordedEvent{event_number: 1}]}}
      assert GenServer.whereis(connection) == before
    end

    test "names the released key, on the store's schema-qualified channel", %{
      postgrex_config: postgrex_config
    } do
      listener = start_supervised!({Postgrex.Notifications, postgrex_config})
      ref = Postgrex.Notifications.listen!(listener, "public.subscription_released")

      locks = Module.concat(TestEventStore, Decree.Store.AdvisoryLocks)
      test = self()

      owner =
        spawn(fn ->
          send(test, {:locked, Decree.Store.AdvisoryLocks.try_advisory_lock(locks, 4_242)})
          Process.sleep(:infinity)
        end)

      assert_receive {:locked, {:ok, _lock_ref}}

      refute_receive {:notification, _pid, ^ref, _channel, _payload}

      Process.exit(owner, :kill)

      assert_receive {:notification, _pid, ^ref, "public.subscription_released", "4242"},
                     @handover
    end
  end

  defp subscribe(event_store, name, subscriber) do
    {:ok, subscription} =
      TestEventStore.subscribe_to_all_streams(name, subscriber,
        name: event_store,
        retry_interval: @full_interval
      )

    subscription
  end

  # The standby's first attempt found the lock taken: it is parked, silently, on the full
  # interval.
  defp assert_refused(standby) do
    assert %Subscription{
             subscription: %SubscriptionFsm{
               state: :initial,
               data: %SubscriptionState{subscribe_failures: 0, subscribe_wait: nil}
             }
           } = :sys.get_state(standby)

    refute_received {:standby, {:subscribed, ^standby}}
  end

  defp registry(event_store),
    do: Module.concat([event_store, Decree.Store.Subscriptions.Registry])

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
end
