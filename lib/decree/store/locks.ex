defmodule Decree.Store.Locks do
  @moduledoc """
  Take and release the store's advisory locks on a database session of the caller's own.

  The store takes Postgres session advisory locks of its own:

    - `{:subscription, subscription_id}` - a persistent subscription delivers only while its
      instance holds the lock keyed by its subscription row's id, so that one instance
      delivers at a time. A session that holds it keeps every instance of that subscription
      from delivering.

    - `:migrations` - a migration of the store holds it while it runs, and a second
      migration that finds it taken does not run.

  These functions take and release the same locks, so a caller can hold one while the store
  runs: to keep a subscription or a migration off, or to stand in for a holder in a test.
  Each lock is keyed within its store's schema: a lock taken under one schema does not take
  the lock of the same name under another.

  A session advisory lock belongs to the database session that took it, and is released
  when that session releases it or ends. Pass a connection with a single session, so that
  `unlock/3` reaches the session that locked, and stop the connection to release every lock
  it holds:

      {:ok, conn} =
        MyApp.EventStore.config()
        |> Decree.Store.Config.default_postgrex_opts()
        |> Keyword.put(:pool_size, 1)
        |> Postgrex.start_link()

      :ok = Decree.Store.Locks.try_lock(conn, :migrations, schema: "public")
      # ...
      :ok = Decree.Store.Locks.unlock(conn, :migrations, schema: "public")

  The session may take a lock it holds again; Postgres then needs as many unlocks to release
  it.
  """

  alias Decree.Store.Storage

  # The key the store's migration takes its lock under (`Decree.Store.Tasks.Migrate`). A
  # subscription row's id is never negative.
  @migration_key -1

  @typedoc """
  One of the store's advisory locks: a persistent subscription's, keyed by its subscription
  row's id, or the migration lock.
  """
  @type lock :: {:subscription, non_neg_integer()} | :migrations

  @typedoc """
  - `:schema` (required) - the schema of the store, as its config names it.
  - `:timeout` - the query's timeout, in milliseconds, as `Postgrex.query/4` takes it.
  """
  @type option :: {:schema, String.t()} | {:timeout, timeout()}

  @doc """
  Try to take `lock` on the session `conn`, without waiting.

  Answers `:ok` when the session holds the lock, also when it held it already,
  `{:error, :lock_already_taken}` when another session holds it, or `{:error, reason}` when
  the query fails. Raises an `ArgumentError` when `:schema` is missing or an option is
  unknown.
  """
  @spec try_lock(Postgrex.conn(), lock(), [option()]) ::
          :ok | {:error, :lock_already_taken} | {:error, term()}
  def try_lock(conn, lock, opts) when is_list(opts) do
    Storage.Lock.try_acquire_exclusive_lock(conn, key(lock), query_opts(opts, :try_lock))
  end

  @doc """
  Release `lock` on the session `conn`, once.

  Answers `:ok` whether or not the session held it: an unlock from a session that does not
  hold the lock releases nothing, and Postgres logs a warning. Answers `{:error, reason}`
  when the query fails. Raises an `ArgumentError` when `:schema` is missing or an option is
  unknown.
  """
  @spec unlock(Postgrex.conn(), lock(), [option()]) :: :ok | {:error, term()}
  def unlock(conn, lock, opts) when is_list(opts) do
    Storage.Lock.unlock(conn, key(lock), query_opts(opts, :unlock))
  end

  defp key({:subscription, subscription_id})
       when is_integer(subscription_id) and subscription_id >= 0,
       do: subscription_id

  defp key(:migrations), do: @migration_key

  defp query_opts(opts, function) do
    case Keyword.split(opts, [:schema, :timeout]) do
      {known, []} ->
        case Keyword.fetch(known, :schema) do
          {:ok, schema} when is_binary(schema) and schema != "" ->
            known

          _missing ->
            raise ArgumentError,
                  "#{inspect(__MODULE__)}.#{function}/3 needs the store's :schema, a string"
        end

      {_known, unknown} ->
        raise ArgumentError,
              "#{inspect(__MODULE__)}.#{function}/3 got unknown options: " <>
                inspect(Keyword.keys(unknown))
    end
  end
end
