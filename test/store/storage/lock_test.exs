defmodule Decree.Store.Storage.LockTest do
  use Decree.Store.StorageCase

  alias Decree.Store.ProcessHelper
  alias Decree.Store.Storage.Lock
  alias Decree.Store.Wait

  test "acquire exclusive subscription lock", %{postgrex_config: postgrex_config, schema: schema} do
    conn = start_supervised!({Postgrex, postgrex_config})

    assert :ok = Lock.try_acquire_exclusive_lock(conn, random_key(), schema: schema)
  end

  test "acquire and release lock by connection", %{
    postgrex_config: postgrex_config,
    schema: schema
  } do
    {:ok, conn1} = Postgrex.start_link(postgrex_config)
    {:ok, conn2} = Postgrex.start_link(postgrex_config)

    key = random_key()

    # conn1 acquire lock
    assert :ok = Lock.try_acquire_exclusive_lock(conn1, key, schema: schema)

    # conn2 cannot acquire lock
    assert {:error, :lock_already_taken} =
             Lock.try_acquire_exclusive_lock(conn2, key, schema: schema)

    # conn1 can acquire same lock multiple times
    assert :ok = Lock.try_acquire_exclusive_lock(conn1, key, schema: schema)

    # shutdown conn1 process should release its locks
    ProcessHelper.shutdown(conn1)

    # conn2 can now acquire lock
    Wait.until(fn ->
      assert :ok = Lock.try_acquire_exclusive_lock(conn2, key, schema: schema)
    end)

    ProcessHelper.shutdown(conn2)
  end

  # The release of a subscription lock is announced with `pg_notify`, which a function of
  # the same name in a schema searched before `pg_catalog` would answer instead: the
  # statement calls it qualified (sparkle-space/sparklespace#9037).
  test "announces a release whatever the search path", %{
    conn: conn,
    postgrex_config: postgrex_config,
    schema: schema
  } do
    Postgrex.query!(conn, "DROP SCHEMA IF EXISTS notify_shadow CASCADE", [])
    Postgrex.query!(conn, "CREATE SCHEMA notify_shadow", [])

    Postgrex.query!(
      conn,
      """
      CREATE FUNCTION notify_shadow.pg_notify(text, text) RETURNS void
      LANGUAGE plpgsql AS $$ BEGIN END $$
      """,
      []
    )

    on_exit(fn ->
      {:ok, cleanup} = Postgrex.start_link(postgrex_config)
      Postgrex.query!(cleanup, "DROP SCHEMA IF EXISTS notify_shadow CASCADE", [])
      GenServer.stop(cleanup)
    end)

    listener = start_supervised!({Postgrex.Notifications, postgrex_config})
    ref = Postgrex.Notifications.listen!(listener, Lock.released_channel(schema))

    shadowed =
      start_supervised!(
        {Postgrex,
         Keyword.put(postgrex_config, :parameters,
           search_path: "notify_shadow, pg_catalog, public"
         )},
        id: :shadowed
      )

    key = random_key()

    assert :ok = Lock.notify_released(shadowed, key, schema: schema)

    payload = Integer.to_string(key)
    channel = Lock.released_channel(schema)

    assert_receive {:notification, _pid, ^ref, ^channel, ^payload}
  end

  def random_key, do: :rand.uniform(2_147_483_647)
end
