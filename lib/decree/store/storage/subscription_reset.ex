defmodule Decree.Store.Storage.SubscriptionReset do
  @moduledoc false

  # `c:Decree.Store.reset_subscription/3`: replaces a persistent subscription's row with a
  # fresh one at 0, fenced by the old and the fresh row's advisory locks, on a connection of
  # its own. The callback's docs describe the steps and the answers.

  alias Decree.Store.Config
  alias Decree.Store.Sql.Statements
  alias Decree.Store.Storage.{Lock, Subscription}

  @default_wait_timeout_ms 30_000
  @default_poll_interval_ms 100
  @options [:name, :timeout, :while_fenced, :wait_timeout_ms, :poll_interval_ms]
  # A concurrent reset or subscriber can insert the row between this reset's delete and its
  # insert; the replacement then starts again, and finds that row to delete and wait for.
  @replace_attempts 3

  def execute(config, stream_uuid, subscription_name, opts) do
    validate_keys!(opts)

    while_fenced = Keyword.get(opts, :while_fenced)
    wait_timeout_ms = Keyword.get(opts, :wait_timeout_ms, @default_wait_timeout_ms)
    poll_interval_ms = Keyword.get(opts, :poll_interval_ms, @default_poll_interval_ms)

    validate!(while_fenced, wait_timeout_ms, poll_interval_ms)

    schema = Keyword.fetch!(config, :schema)
    query_opts = [schema: schema, timeout: Keyword.fetch!(opts, :timeout)]

    # A session of its own, in session mode, as the store's lock connection: its advisory
    # locks are the fence. A lost session takes its locks with it, and the pool may connect
    # again on a new one, so the locks are read back before `:while_fenced` runs, and again
    # after it returns.
    {:ok, conn} = Postgrex.start_link(Config.advisory_locks_postgrex_opts(config))

    try do
      with {:ok, {old_id, new_id}} <-
             replace(conn, stream_uuid, subscription_name, query_opts, @replace_attempts) do
        try do
          deadline = System.monotonic_time(:millisecond) + wait_timeout_ms

          with :ok <- take_old_lock(conn, old_id, deadline, poll_interval_ms, query_opts),
               :ok <- still_held(conn, [old_id, new_id], query_opts) do
            with :ok <- run_fenced(conn, while_fenced, [old_id, new_id], query_opts) do
              {:ok, %{old_subscription_id: old_id, new_subscription_id: new_id}}
            end
          end
        after
          release(conn, [old_id, new_id], query_opts)
        end
      end
    after
      close(conn)
    end
  end

  # Before anything reads `opts`: an unknown key, a misspelt option, is refused, not ignored.
  def validate_keys!(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError, "expected options to be a keyword list, got: " <> inspect(opts)
    end

    case Keyword.keys(opts) -- @options do
      [] ->
        :ok

      unknown ->
        raise ArgumentError,
              "unknown options #{inspect(Enum.uniq(unknown))}, expected any of " <>
                inspect(@options)
    end
  end

  defp validate!(while_fenced, wait_timeout_ms, poll_interval_ms) do
    unless is_nil(while_fenced) or is_function(while_fenced, 0) do
      raise ArgumentError,
            "expected :while_fenced to be a zero-arity function, got: " <> inspect(while_fenced)
    end

    unless is_integer(wait_timeout_ms) and wait_timeout_ms >= 0 do
      raise ArgumentError,
            "expected :wait_timeout_ms to be a non-negative integer, got: " <>
              inspect(wait_timeout_ms)
    end

    unless is_integer(poll_interval_ms) and poll_interval_ms > 0 do
      raise ArgumentError,
            "expected :poll_interval_ms to be a positive integer, got: " <>
              inspect(poll_interval_ms)
    end

    :ok
  end

  # One transaction: delete the row, insert the fresh row at 0 and take its lock. The old id
  # is the row the delete removed, so a row a concurrent reset inserted is waited for like any
  # other. Answers `{:ok, {old_id | nil, new_id}}`, or `{:error, reason}` with nothing changed.
  defp replace(conn, stream_uuid, subscription_name, query_opts, attempts) do
    {schema, opts} = Keyword.pop(query_opts, :schema)

    reply =
      Postgrex.transaction(
        conn,
        fn tx ->
          old_id =
            case Postgrex.query(
                   tx,
                   Statements.delete_subscription_returning(schema),
                   [stream_uuid, subscription_name],
                   opts
                 ) do
              {:ok, %Postgrex.Result{rows: [[id]]}} -> id
              {:ok, %Postgrex.Result{rows: []}} -> nil
              {:error, error} -> Postgrex.rollback(tx, error)
            end

          with {:ok, %Subscription{subscription_id: new_id}} <-
                 Subscription.CreateSubscription.execute(
                   tx,
                   stream_uuid,
                   subscription_name,
                   0,
                   query_opts
                 ),
               :ok <- Lock.try_acquire_exclusive_lock(tx, new_id, query_opts) do
            {old_id, new_id}
          else
            {:error, error} -> Postgrex.rollback(tx, error)
          end
        end,
        opts
      )

    case reply do
      {:error, :subscription_already_exists} when attempts > 1 ->
        replace(conn, stream_uuid, subscription_name, query_opts, attempts - 1)

      reply ->
        reply
    end
  end

  defp take_old_lock(_conn, nil, _deadline, _poll_interval_ms, _query_opts), do: :ok

  defp take_old_lock(conn, old_id, deadline, poll_interval_ms, query_opts) do
    case Lock.try_acquire_exclusive_lock(conn, old_id, query_opts) do
      :ok ->
        :ok

      {:error, :lock_already_taken} ->
        remaining = deadline - System.monotonic_time(:millisecond)

        if remaining > 0 do
          Process.sleep(min(poll_interval_ms, remaining))
          take_old_lock(conn, old_id, deadline, poll_interval_ms, query_opts)
        else
          {:error, {:subscription_locked, old_id}}
        end

      {:error, _error} = reply ->
        reply
    end
  end

  # `:ok` when this session holds every key, or `{:error, :lock_lost}` when it does not: the
  # session that took them was lost, and the pool's new one holds none.
  defp still_held(conn, ids, query_opts) do
    ids = Enum.filter(ids, &is_integer/1)

    case Lock.held_keys(conn, ids, query_opts) do
      {:ok, held} ->
        if Enum.all?(ids, &MapSet.member?(held, &1)), do: :ok, else: {:error, :lock_lost}

      {:error, _error} = reply ->
        reply
    end
  end

  # Runs the callback, then reads the locks back: a session lost while it ran (the locks gone,
  # or not readable on a dead socket) means the work may not have been fenced throughout.
  defp run_fenced(_conn, nil, _ids, _query_opts), do: :ok

  defp run_fenced(conn, while_fenced, ids, query_opts) do
    while_fenced.()

    case still_held(conn, ids, query_opts) do
      :ok -> :ok
      {:error, _reason} -> {:error, :lock_lost_while_fenced}
    end
  end

  # Unlinked first, so a caller that traps exits gets no exit message from it.
  defp close(conn) do
    Process.unlink(conn)
    GenServer.stop(conn)
  catch
    :exit, _reason -> :ok
  end

  # Unlocks each key the session may hold, without announcing it. Closing the connection
  # releases every session lock anyway, so a failure here changes nothing.
  defp release(conn, ids, query_opts) do
    for id <- ids, is_integer(id) do
      try do
        Lock.unlock(conn, id, query_opts)
      catch
        :exit, _reason -> :ok
      end
    end

    :ok
  end
end
