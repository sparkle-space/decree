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
  `unlock/3` reaches the session that locked, opened as the store opens its own lock session:
  on the session-mode endpoint when the store's config names one. Stop the connection to
  release every lock it holds:

      {:ok, conn} =
        MyApp.EventStore.config()
        |> Decree.Store.Config.advisory_locks_postgrex_opts()
        |> Postgrex.start_link()

      :ok = Decree.Store.Locks.try_lock(conn, :migrations, schema: "public")
      # ...
      :ok = Decree.Store.Locks.unlock(conn, :migrations, schema: "public")

  The session may take a lock it holds again; Postgres then needs as many unlocks to release
  it.
  """

  require Logger

  alias Decree.Store.{LogTerms, Storage}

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
  the query fails, also when the connection is gone. Raises an `ArgumentError` when `:schema` is missing or an option is
  unknown.
  """
  @spec try_lock(Postgrex.conn(), lock(), [option()]) ::
          :ok | {:error, :lock_already_taken} | {:error, term()}
  def try_lock(conn, lock, opts) when is_list(opts) do
    key = key(lock)
    opts = query_opts(opts, :try_lock)

    query(fn -> Storage.Lock.try_acquire_exclusive_lock(conn, key, opts) end)
  end

  @doc """
  Release `lock` on the session `conn`, once.

  Answers `:ok` whether or not the session held it: an unlock from a session that does not
  hold the lock releases nothing, and Postgres logs a warning. Answers `{:error, reason}`
  when the query fails, also when the connection is gone. Raises an `ArgumentError` when `:schema` is missing or an option is
  unknown.

  A subscription's lock that the session held is then announced, as the store announces its
  own releases, so that a standby instance of the subscription, which found the lock taken,
  tries to take it at once rather than after its retry interval. The announcement is best
  effort: when it fails, the lock is still released, a warning is logged, and a standby takes
  the lock after its retry interval.
  """
  @spec unlock(Postgrex.conn(), lock(), [option()]) :: :ok | {:error, term()}
  def unlock(conn, lock, opts) when is_list(opts) do
    key = key(lock)
    opts = query_opts(opts, :unlock)

    case query(fn -> Storage.Lock.release(conn, key, opts) end) do
      {:ok, true} -> announce_release(conn, lock, key, opts)
      {:ok, false} -> :ok
      {:error, _error} = reply -> reply
    end
  end

  # On the session that just unlocked the key, so a standby can only hear of it after the
  # unlock.
  defp announce_release(conn, {:subscription, _id}, key, opts) do
    case query(fn -> Storage.Lock.notify_released(conn, key, opts) end) do
      :ok ->
        :ok

      {:error, error} ->
        Logger.warning(
          "Advisory lock released, but its release was not announced to standbys, due to: " <>
            inspect(LogTerms.reduce(error))
        )

        :ok
    end
  end

  defp announce_release(_conn, :migrations, _key, _opts), do: :ok

  # A query on a connection whose pool is gone exits, as `Postgrex.query/4` does: answered as
  # the failed query it is, as the store's own lock calls answer it.
  defp query(fun) do
    fun.()
  catch
    :exit, reason -> {:error, reason}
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
