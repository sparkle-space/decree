defmodule Decree.Store.ResetSubscriptionTest do
  use Decree.Store.StorageCase

  # `reset_subscription/3`, which `use Decree.Store` generates: it replaces a persistent
  # subscription's row with a fresh one at 0, fenced by the subscription's advisory lock,
  # so no session that held the old row's lock still delivers when the caller's
  # `:while_fenced` runs. Locks are read from a session of the test's own, never from timing.
  #
  # Also the store's other public entry this file pins: the migration target
  # `Decree.Store.Tasks.Migrations.available_migrations/0`.

  alias Decree.Store.{Config, EventFactory, LockSession, UUID, Wait}
  alias Decree.Store.Sql.Statements
  alias Decree.Store.Storage.{Initializer, Lock}
  alias Decree.Store.Tasks.Migrations

  @all "$all"

  describe "the public API" do
    test "Decree.Store documents the reset_subscription/3 callback, with a spec" do
      assert {:docs_v1, _anno, _lang, _format, _moduledoc, _meta, docs} =
               Code.fetch_docs(Decree.Store)

      assert {_key, _anno, _signature, %{"en" => text}, _meta} =
               Enum.find(docs, &match?({{:callback, :reset_subscription, 3}, _, _, _, _}, &1)),
             "reset_subscription/3 is not a documented callback"

      assert String.trim(text) != ""

      assert {:ok, callbacks} = Code.Typespec.fetch_callbacks(Decree.Store)
      assert List.keymember?(callbacks, {:reset_subscription, 3}, 0)
    end

    test "an event store module defines reset_subscription/2,3" do
      Code.ensure_loaded!(TestEventStore)

      assert function_exported?(TestEventStore, :reset_subscription, 2)
      assert function_exported?(TestEventStore, :reset_subscription, 3)
    end

    test "Decree.Store.Tasks.Migrations.available_migrations/0 is documented, with a spec" do
      assert {:docs_v1, _anno, _lang, _format, moduledoc, _meta, docs} =
               Code.fetch_docs(Migrations)

      refute moduledoc in [:hidden, :none]

      assert {_key, _anno, _signature, %{"en" => text}, _meta} =
               Enum.find(docs, &match?({{:function, :available_migrations, 0}, _, _, _, _}, &1)),
             "available_migrations/0 is not documented"

      assert String.trim(text) != ""

      assert {:ok, specs} = Code.Typespec.fetch_specs(Migrations)
      assert List.keymember?(specs, {:available_migrations, 0}, 0)
    end

    test "available_migrations/0 lists the shipped versions, oldest first" do
      versions = Migrations.available_migrations()

      assert [_ | _] = versions
      assert Enum.all?(versions, &match?({:ok, _version}, Version.parse(&1)))
      assert Enum.sort(versions, &(Version.compare(&1, &2) != :gt)) == versions
      assert Enum.uniq(versions) == versions
    end
  end

  setup_all do
    config = SchemaEventStore.config()
    conn = start_supervised!({Postgrex, Config.default_postgrex_opts(config)}, id: :schema_conn)

    [schema_conn: conn, schema_config: config]
  end

  for {label, store, schema} <- [
        {"the public schema", TestEventStore, "public"},
        {"a named schema", SchemaEventStore, "example"}
      ] do
    describe "reset_subscription/3 under #{label}" do
      setup context do
        store = unquote(store)
        schema = unquote(schema)

        start_store(store, context)

        config = store.config()
        # A session of the test's own: it observes and holds advisory locks.
        observer =
          start_supervised!(
            {Postgrex, Keyword.put(Config.default_postgrex_opts(config), :pool_size, 1)},
            id: :observer
          )

        [store: store, schema: schema, observer: observer, config: config]
      end

      test "creates a row at 0 when there is none, and holds no lock after", context do
        %{store: store, schema: schema, observer: observer} = context
        name = UUID.uuid4()

        assert {:ok, %{old_subscription_id: nil, new_subscription_id: new_id}} =
                 store.reset_subscription(@all, name)

        assert row(observer, schema, @all, name) == {new_id, 0}
        assert lock_free?(observer, schema, new_id)
      end

      test "replaces an existing row with a fresh one at 0, so a subscriber replays from origin",
           context do
        %{store: store, schema: schema, observer: observer} = context
        name = UUID.uuid4()

        :ok = store.append_to_stream(UUID.uuid4(), 0, EventFactory.create_events(3))

        {:ok, subscription} = store.subscribe_to_all_streams(name, self(), buffer_size: 3)
        assert_receive {:subscribed, ^subscription}
        assert_receive {:events, events}
        :ok = store.ack(subscription, events)

        Wait.until(fn -> assert {_id, 3} = row(observer, schema, @all, name) end)
        {old_id, 3} = row(observer, schema, @all, name)

        :ok = store.unsubscribe_from_all_streams(name)
        Wait.until(fn -> assert lock_free?(observer, schema, old_id) end)

        assert {:ok, %{old_subscription_id: ^old_id, new_subscription_id: new_id}} =
                 store.reset_subscription(@all, name)

        assert new_id != old_id
        assert row(observer, schema, @all, name) == {new_id, 0}

        {:ok, again} = store.subscribe_to_all_streams(name, self(), buffer_size: 3)
        assert_receive {:subscribed, ^again}
        assert_receive {:events, replayed}
        assert Enum.map(replayed, & &1.event_number) == [1, 2, 3]
      end

      test "runs :while_fenced while it holds both the old and the fresh row's locks", context do
        %{store: store, schema: schema, observer: observer} = context
        name = UUID.uuid4()

        {:ok, %{new_subscription_id: old_id}} = store.reset_subscription(@all, name)
        test = self()

        assert {:ok, %{old_subscription_id: ^old_id, new_subscription_id: new_id}} =
                 store.reset_subscription(@all, name,
                   while_fenced: fn ->
                     {new_id, 0} = row(observer, schema, @all, name)

                     send(
                       test,
                       {:fenced, new_id, locked?(observer, schema, old_id),
                        locked?(observer, schema, new_id)}
                     )
                   end
                 )

        assert_received {:fenced, ^new_id, true, true}
        assert lock_free?(observer, schema, old_id)
        assert lock_free?(observer, schema, new_id)
      end

      test "waits for the old row's lock, then completes once its holder lets go", context do
        %{store: store, schema: schema, observer: observer} = context
        name = UUID.uuid4()

        {:ok, %{new_subscription_id: old_id}} = store.reset_subscription(@all, name)
        :ok = Lock.try_acquire_exclusive_lock(observer, old_id, schema: schema)

        reset =
          Task.async(fn ->
            store.reset_subscription(@all, name, wait_timeout_ms: 10_000, poll_interval_ms: 10)
          end)

        # The fresh row is committed before the wait starts.
        Wait.until(2_000, fn ->
          assert {new_id, 0} = row(observer, schema, @all, name)
          assert new_id != old_id
        end)

        refute Task.yield(reset, 100)

        :ok = Lock.unlock(observer, old_id, schema: schema)

        assert {:ok, %{old_subscription_id: ^old_id, new_subscription_id: new_id}} =
                 Task.await(reset, 5_000)

        assert row(observer, schema, @all, name) == {new_id, 0}
      end

      test "answers {:error, {:subscription_locked, old_id}} when the wait times out, " <>
             "keeping the fresh row and releasing its lock",
           context do
        %{store: store, schema: schema, observer: observer} = context
        name = UUID.uuid4()

        {:ok, %{new_subscription_id: old_id}} = store.reset_subscription(@all, name)
        :ok = Lock.try_acquire_exclusive_lock(observer, old_id, schema: schema)

        test = self()

        assert {:error, {:subscription_locked, ^old_id}} =
                 store.reset_subscription(@all, name,
                   wait_timeout_ms: 50,
                   poll_interval_ms: 10,
                   while_fenced: fn -> send(test, :fenced) end
                 )

        refute_received :fenced

        assert {new_id, 0} = row(observer, schema, @all, name)
        assert new_id != old_id

        :ok = Lock.unlock(observer, old_id, schema: schema)
        assert lock_free?(observer, schema, new_id)
      end

      test "does not stop a local subscription that holds the old row's lock", context do
        %{store: store} = context
        name = UUID.uuid4()

        {:ok, subscription} = store.subscribe_to_all_streams(name, self())
        assert_receive {:subscribed, ^subscription}

        assert {:error, {:subscription_locked, _old_id}} =
                 store.reset_subscription(@all, name, wait_timeout_ms: 50, poll_interval_ms: 10)

        assert Process.alive?(subscription)
      end

      test "releases both locks when :while_fenced raises, and lets the raise through",
           context do
        %{store: store, schema: schema, observer: observer} = context
        name = UUID.uuid4()

        {:ok, %{new_subscription_id: old_id}} = store.reset_subscription(@all, name)

        assert_raise RuntimeError, "fenced", fn ->
          store.reset_subscription(@all, name, while_fenced: fn -> raise "fenced" end)
        end

        {new_id, 0} = row(observer, schema, @all, name)
        assert lock_free?(observer, schema, old_id)
        assert lock_free?(observer, schema, new_id)
      end

      test "does not announce the release on the released channel", context do
        %{store: store, schema: schema, config: config} = context
        name = UUID.uuid4()

        {:ok, %{new_subscription_id: _old_id}} = store.reset_subscription(@all, name)

        listener =
          start_supervised!({Postgrex.Notifications, Config.default_postgrex_opts(config)},
            id: :listener
          )

        {:ok, _ref} = Postgrex.Notifications.listen(listener, Lock.released_channel(schema))

        {:ok, %{}} = store.reset_subscription(@all, name)

        refute_receive {:notification, ^listener, _ref, _channel, _payload}, 300

        # The listener does hear an announcement on the channel.
        :ok = Lock.notify_released(context.observer, 1, schema: schema)
        assert_receive {:notification, ^listener, _ref, _channel, "1"}, 1_000
      end

      test "does not run :while_fenced once its lock session is lost", context do
        %{store: store, schema: schema, observer: observer} = context
        name = UUID.uuid4()

        {:ok, %{new_subscription_id: old_id}} = store.reset_subscription(@all, name)
        :ok = Lock.try_acquire_exclusive_lock(observer, old_id, schema: schema)

        test = self()

        reset =
          Task.async(fn ->
            store.reset_subscription(@all, name,
              wait_timeout_ms: 20_000,
              poll_interval_ms: 3_000,
              while_fenced: fn -> send(test, :fenced) end
            )
          end)

        # The reset holds the fresh row's lock and waits for the old one.
        new_id =
          Wait.until(2_000, fn ->
            assert {new_id, 0} = row(observer, schema, @all, name)
            assert new_id != old_id
            assert is_integer(lock_holder(observer, schema, new_id))
            new_id
          end)

        terminate_backend(observer, lock_holder(observer, schema, new_id))

        # Its pool connects again, on a session that holds neither lock.
        Process.sleep(1_500)
        :ok = Lock.unlock(observer, old_id, schema: schema)

        assert {:error, _reason} = Task.await(reset, 10_000)
        refute_received :fenced
      end

      for {state, settle_ms} <- [
            {"before its connection connects again", 0},
            {"once it has connected again", 1_500}
          ] do
        test "answers :lock_lost_while_fenced when its session is lost during :while_fenced, #{state}",
             context do
          %{store: store, schema: schema, observer: observer} = context
          name = UUID.uuid4()
          settle_ms = unquote(settle_ms)

          {:ok, %{new_subscription_id: old_id}} = store.reset_subscription(@all, name)

          # The fenced work loses the reset's session: its locks go with it, and a subscriber
          # could take the fresh row's lock before the work is done.
          lose_session = fn ->
            {new_id, 0} = row(observer, schema, @all, name)
            assert new_id != old_id
            terminate_backend(observer, lock_holder(observer, schema, new_id))
            Wait.until(2_000, fn -> assert lock_free?(observer, schema, new_id) end)
            Process.sleep(settle_ms)
          end

          assert {:error, :lock_lost_while_fenced} =
                   store.reset_subscription(@all, name, while_fenced: lose_session)

          # The fresh row is kept.
          assert {new_id, 0} = row(observer, schema, @all, name)
          assert new_id != old_id
        end
      end

      test "waits for a reset that replaced the row while it was blocked on the row", context do
        %{store: store, schema: schema, observer: observer, config: config} = context
        name = UUID.uuid4()

        {:ok, %{new_subscription_id: _old_id}} = store.reset_subscription(@all, name)

        # A first reset, held open in its transaction: it has deleted the row, inserted a
        # fresh one and locked it, on a session that keeps the lock after its commit.
        first = LockSession.start(Config.default_postgrex_opts(config))

        first_id =
          LockSession.run(first, fn tx ->
            Postgrex.query!(tx, Statements.delete_subscription(schema), [@all, name])

            %Postgrex.Result{rows: [[id | _rest]]} =
              Postgrex.query!(tx, Statements.insert_subscription(schema), [@all, name, 0])

            :ok = Lock.try_acquire_exclusive_lock(tx, id, schema: schema)
            id
          end)

        test = self()

        reset =
          Task.async(fn ->
            store.reset_subscription(@all, name,
              wait_timeout_ms: 10_000,
              poll_interval_ms: 10,
              while_fenced: fn -> send(test, :fenced) end
            )
          end)

        # The second reset is blocked on the row the first deleted.
        LockSession.wait_until_waiting(observer, first.backend, 1)
        {:ok, :ok} = LockSession.commit(first)

        # It finds the first's fresh row and waits for its lock, which the first still holds.
        refute Task.yield(reset, 300)
        refute_received :fenced

        :ok = Lock.unlock(first.conn, first_id, schema: schema)

        assert {:ok, %{old_subscription_id: ^first_id, new_subscription_id: new_id}} =
                 Task.await(reset, 5_000)

        assert_received :fenced
        assert row(observer, schema, @all, name) == {new_id, 0}
      end

      test "refuses an invalid option before it changes anything", context do
        %{store: store, schema: schema, observer: observer} = context
        name = UUID.uuid4()

        {:ok, %{new_subscription_id: id}} = store.reset_subscription(@all, name)

        for opts <- [
              [wait_timeout_ms: -1],
              [poll_interval_ms: 0],
              [while_fenced: :not_a_function],
              [while_fenced: fn _arg -> :ok end],
              # An unknown key, such as a misspelt one, is refused rather than ignored.
              [wait_timout_ms: 0],
              # The reset runs on a connection of its own, never a caller's.
              [conn: observer],
              [:not_a_keyword]
            ] do
          assert_raise ArgumentError, fn -> store.reset_subscription(@all, name, opts) end
        end

        # The row is the one the first reset left.
        assert row(observer, schema, @all, name) == {id, 0}
      end
    end
  end

  describe "reset_subscription/3 with :name" do
    test "uses the named instance's configuration" do
      start_supervised!({TestEventStore, name: :other_instance, schema: "public"},
        id: :other_instance
      )

      name = UUID.uuid4()

      assert {:ok, %{old_subscription_id: nil, new_subscription_id: id}} =
               TestEventStore.reset_subscription(@all, name, name: :other_instance)

      assert {:ok, %{old_subscription_id: ^id}} =
               TestEventStore.reset_subscription(@all, name, name: :other_instance)

      assert_raise RuntimeError, fn ->
        TestEventStore.reset_subscription(@all, name, name: :no_such_instance)
      end
    end
  end

  # TestEventStore is started and reset by `StorageCase`; the named schema's store is not.
  defp start_store(SchemaEventStore, context) do
    Initializer.reset!(context.schema_conn, context.schema_config)
    start_supervised!(SchemaEventStore)
  end

  defp start_store(_store, _context), do: :ok

  defp row(conn, schema, stream_uuid, name) do
    %Postgrex.Result{rows: rows} =
      Postgrex.query!(
        conn,
        ~s(SELECT subscription_id, last_seen FROM "#{schema}".subscriptions ) <>
          "WHERE stream_uuid = $1 AND subscription_name = $2",
        [stream_uuid, name]
      )

    case rows do
      [[id, last_seen]] -> {id, last_seen}
      [] -> nil
    end
  end

  # Whether another session holds `id`'s lock: the observer cannot take it.
  defp locked?(conn, schema, id) do
    case Lock.try_acquire_exclusive_lock(conn, id, schema: schema) do
      :ok ->
        :ok = Lock.unlock(conn, id, schema: schema)
        false

      {:error, :lock_already_taken} ->
        true
    end
  end

  defp lock_free?(conn, schema, id), do: not locked?(conn, schema, id)

  # The backend that holds `id`'s subscription lock, or nil.
  defp lock_holder(conn, schema, id) do
    %Postgrex.Result{rows: rows} =
      Postgrex.query!(
        conn,
        """
        SELECT pid FROM pg_locks
        WHERE locktype = 'advisory'
          AND granted
          AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
          AND classid = '"#{schema}".subscriptions'::regclass::oid
          AND objid::bigint = $1::bigint
          AND objsubid = 2
        """,
        [id]
      )

    case rows do
      [[pid]] -> pid
      [] -> nil
    end
  end

  defp terminate_backend(conn, backend_pid) when is_integer(backend_pid) do
    %Postgrex.Result{rows: [[true]]} =
      Postgrex.query!(conn, "SELECT pg_terminate_backend($1)", [backend_pid])

    :ok
  end
end
