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

  alias Decree.Store.{EventFactory, RecordedEvent, UUID}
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
