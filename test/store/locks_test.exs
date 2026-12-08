defmodule Decree.Store.LocksTest do
  use Decree.Store.StorageCase

  # `Decree.Store.Locks`: the store's advisory locks taken and released on a session of the
  # caller's own, so that a caller can hold a lock the store itself would take (a persistent
  # subscription's, or the migration lock) while the store runs. Whether a lock is held is
  # read with the store's own lock statement from another session, never from timing.

  import ExUnit.CaptureIO
  import Decree.Store.SubscriptionHelpers, only: [wait_for_lock_pool: 1]

  alias Decree.Store.{Config, Locks, Storage, UUID}
  alias Decree.Store.Storage.Lock
  alias Decree.Store.Subscriptions.{Subscription, SubscriptionFsm, SubscriptionState}
  alias Decree.Store.Tasks.Migrate

  # The default `subscription_retry_interval`: what a standby waits between attempts.
  @full_interval 60_000

  # Well inside the full interval, and far above a hand-over's own time.
  @handover 2_000

  describe "the public API" do
    for {name, arity} <- [try_lock: 3, unlock: 3] do
      test "Decree.Store.Locks.#{name}/#{arity} is documented, with a spec" do
        name = unquote(name)
        arity = unquote(arity)

        assert {:docs_v1, _anno, _lang, _format, moduledoc, _meta, docs} =
                 Code.fetch_docs(Locks)

        refute moduledoc in [:hidden, :none]

        assert {_key, _anno, _signature, %{"en" => text}, _meta} =
                 Enum.find(docs, &match?({{:function, ^name, ^arity}, _, _, _, _}, &1)),
               "#{name}/#{arity} is not documented"

        assert String.trim(text) != ""

        assert {:ok, specs} = Code.Typespec.fetch_specs(Locks)
        assert List.keymember?(specs, {name, arity}, 0), "no @spec for #{name}/#{arity}"
      end
    end

    test "Decree.Store.Config.default_postgrex_opts/1 is documented, with a spec" do
      assert {:docs_v1, _anno, _lang, _format, _moduledoc, _meta, docs} =
               Code.fetch_docs(Config)

      assert {_key, _anno, _signature, %{"en" => text}, _meta} =
               Enum.find(docs, &match?({{:function, :default_postgrex_opts, 1}, _, _, _, _}, &1))

      assert String.trim(text) != ""

      assert {:ok, specs} = Code.Typespec.fetch_specs(Config)
      assert List.keymember?(specs, {:default_postgrex_opts, 1}, 0)
    end
  end

  describe "the lock session" do
    test "Decree.Store.Config.advisory_locks_postgrex_opts/1 is documented, with a spec" do
      assert {:docs_v1, _anno, _lang, _format, _moduledoc, _meta, docs} =
               Code.fetch_docs(Config)

      assert {_key, _anno, _signature, %{"en" => text}, _meta} =
               Enum.find(
                 docs,
                 &match?({{:function, :advisory_locks_postgrex_opts, 1}, _, _, _, _}, &1)
               )

      assert text =~ "Decree.Store.Locks"

      assert {:ok, specs} = Code.Typespec.fetch_specs(Config)
      assert List.keymember?(specs, {:advisory_locks_postgrex_opts, 1}, 0)
    end

    test "Decree.Store.Locks opens its session as the store opens its own lock session" do
      assert {:docs_v1, _anno, _lang, _format, %{"en" => moduledoc}, _meta, _docs} =
               Code.fetch_docs(Locks)

      assert moduledoc =~ "Decree.Store.Config.advisory_locks_postgrex_opts()"
      refute moduledoc =~ "default_postgrex_opts"
    end

    test "is a single session on the session-mode endpoint, when the config names one", %{
      config: config
    } do
      config =
        Keyword.merge(config,
          hostname: "transaction-pooler.invalid",
          port: 6432,
          session_mode_pool: [hostname: "127.0.0.1", port: 5433]
        )

      opts = Config.advisory_locks_postgrex_opts(config)

      assert opts[:hostname] == "127.0.0.1"
      assert opts[:port] == 5433
      assert opts[:pool_size] == 1
    end
  end

  for {label, schema} <- [{"the public schema", "public"}, {"a named schema", "example"}] do
    describe "under #{label}" do
      setup %{postgrex_config: postgrex_config} do
        schema = unquote(schema)

        [
          schema: schema,
          holder: session(postgrex_config),
          other: session(postgrex_config)
        ]
      end

      test "a subscription's lock held is the lock the store's subscription takes", ctx do
        %{holder: holder, other: other, schema: schema} = ctx
        id = random_id()

        assert :ok = Locks.try_lock(holder, {:subscription, id}, schema: schema)

        # Taken again by its own session, as Postgres advisory locks are.
        assert :ok = Locks.try_lock(holder, {:subscription, id}, schema: schema)

        assert {:error, :lock_already_taken} =
                 Locks.try_lock(other, {:subscription, id}, schema: schema)

        assert {:error, :lock_already_taken} =
                 Lock.try_acquire_exclusive_lock(other, id, schema: schema)

        assert :ok = Locks.unlock(holder, {:subscription, id}, schema: schema)
        assert :ok = Locks.unlock(holder, {:subscription, id}, schema: schema)

        assert :ok = Lock.try_acquire_exclusive_lock(other, id, schema: schema)
      end

      test "unlock answers :ok on a session that does not hold the lock", ctx do
        %{holder: holder, other: other, schema: schema} = ctx
        id = random_id()

        assert :ok = Locks.try_lock(holder, {:subscription, id}, schema: schema)
        assert :ok = Locks.unlock(other, {:subscription, id}, schema: schema)

        # The holder still holds it.
        assert {:error, :lock_already_taken} =
                 Lock.try_acquire_exclusive_lock(other, id, schema: schema)
      end

      test "the migration lock held keeps a migration of this store from running", ctx do
        %{config: config, holder: holder, schema: schema} = ctx
        config = Keyword.put(config, :schema, schema)

        assert :ok = Locks.try_lock(holder, :migrations, schema: schema)

        assert capture_io(fn -> Migrate.exec(config) end) =~ "migration already in progress"

        assert :ok = Locks.unlock(holder, :migrations, schema: schema)

        output = capture_io(fn -> Migrate.exec(config) end)
        refute output =~ "migration already in progress"
        assert output =~ "already migrated"
      end
    end
  end

  describe "a subscription's lock released with unlock/3" do
    # The store announces the release of a subscription's lock, so that a standby instance
    # of the subscription, which found the lock taken, takes it at once rather than after
    # its retry interval. An unlock through this module is announced the same way.
    setup %{conn: conn, postgrex_config: postgrex_config} do
      name = UUID.uuid4()

      {:ok, %Storage.Subscription{subscription_id: id}} =
        Storage.Subscription.subscribe_to_stream(conn, "$all", name, 0, schema: "public")

      wait_for_lock_pool(TestEventStore)

      [name: name, id: id, holder: session(postgrex_config)]
    end

    test "wakes a standby of the subscription at once", %{name: name, id: id, holder: holder} do
      assert :ok = Locks.try_lock(holder, {:subscription, id}, schema: "public")

      standby = standby(name)

      assert :ok = Locks.unlock(holder, {:subscription, id}, schema: "public")

      assert_receive {:subscribed, ^standby}, @handover
    end

    test "is announced only when the session held it", %{
      name: name,
      id: id,
      holder: holder,
      postgrex_config: postgrex_config
    } do
      assert :ok = Locks.try_lock(holder, {:subscription, id}, schema: "public")

      standby = standby(name)

      # Another session's unlock releases nothing, and announces nothing.
      assert :ok = Locks.unlock(session(postgrex_config), {:subscription, id}, schema: "public")

      refute_receive {:subscribed, ^standby}, 1_000
      assert_parked(standby)
    end
  end

  test "a lock is the schema's own: the same lock under another schema is free", %{
    postgrex_config: postgrex_config
  } do
    holder = session(postgrex_config)
    other = session(postgrex_config)
    id = random_id()

    assert :ok = Locks.try_lock(holder, {:subscription, id}, schema: "example")
    assert :ok = Locks.try_lock(other, {:subscription, id}, schema: "public")

    assert {:error, :lock_already_taken} =
             Locks.try_lock(other, {:subscription, id}, schema: "example")
  end

  test "a missing :schema or an unknown option raises an ArgumentError", %{
    postgrex_config: postgrex_config
  } do
    conn = session(postgrex_config)

    for opts <- [[], [timeout: 1_000], [schema: "public", scheme: "public"]] do
      assert_raise ArgumentError, fn -> Locks.try_lock(conn, :migrations, opts) end
      assert_raise ArgumentError, fn -> Locks.unlock(conn, :migrations, opts) end
    end

    assert :ok = Locks.try_lock(conn, :migrations, schema: "public", timeout: 1_000)
    assert :ok = Locks.unlock(conn, :migrations, schema: "public", timeout: 1_000)
  end

  test "a session that is gone answers {:error, reason}, and does not exit", %{
    postgrex_config: postgrex_config
  } do
    {:ok, conn} = Postgrex.start_link(Keyword.put(postgrex_config, :pool_size, 1))
    Process.unlink(conn)
    :ok = GenServer.stop(conn)

    for lock <- [{:subscription, random_id()}, :migrations] do
      assert {:error, _reason} = Locks.try_lock(conn, lock, schema: "public")
      assert {:error, _reason} = Locks.unlock(conn, lock, schema: "public")
    end
  end

  test "a lock other than {:subscription, id} or :migrations raises", %{
    postgrex_config: postgrex_config
  } do
    conn = session(postgrex_config)

    for lock <- [-1, {:subscription, "1"}, {:subscription, -1}, :subscription, {:other, 1}] do
      assert_raise FunctionClauseError, fn -> Locks.try_lock(conn, lock, schema: "public") end
      assert_raise FunctionClauseError, fn -> Locks.unlock(conn, lock, schema: "public") end
    end
  end

  # A subscription to all streams whose first attempt found its lock taken: parked, silently,
  # on the full retry interval.
  defp standby(name) do
    {:ok, standby} =
      TestEventStore.subscribe_to_all_streams(name, self(), retry_interval: @full_interval)

    assert_parked(standby)
    standby
  end

  defp assert_parked(standby) do
    assert %Subscription{
             subscription: %SubscriptionFsm{
               state: :initial,
               data: %SubscriptionState{subscribe_failures: 0, subscribe_wait: nil}
             }
           } = :sys.get_state(standby)

    refute_received {:subscribed, ^standby}
  end

  # One database session, so that an unlock reaches the session that locked.
  defp session(postgrex_config) do
    start_supervised!({Postgrex, Keyword.put(postgrex_config, :pool_size, 1)},
      id: make_ref()
    )
  end

  defp random_id, do: :rand.uniform(1_000_000_000)
end
