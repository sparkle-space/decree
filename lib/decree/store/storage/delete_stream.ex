defmodule Decree.Store.Storage.DeleteStream do
  @moduledoc false

  require Logger

  alias Decree.Store.LogTerms
  alias Decree.Store.Sql.Statements
  alias Decree.Store.Storage.Stream, as: StreamStorage
  alias Decree.Store.TagIndex

  @all_stream_id 0

  def soft_delete(conn, stream_id, opts) do
    {schema, opts} = Keyword.pop(opts, :schema)

    query = Statements.soft_delete_stream(schema)

    case Postgrex.query(conn, query, [stream_id], opts) do
      {:ok, %Postgrex.Result{num_rows: 1}} ->
        Logger.debug("Soft deleted stream #{inspect(stream_id)}")

        :ok

      {:ok, %Postgrex.Result{num_rows: 0}} ->
        Logger.warning(
          "Failed to soft delete stream #{inspect(stream_id)} due to: stream not found"
        )

        {:error, :stream_not_found}

      {:error, error} = reply ->
        Logger.warning(
          "Failed to soft delete stream #{inspect(stream_id)} due to: " <>
            inspect(LogTerms.reduce(error))
        )

        reply
    end
  end

  # Six statements in the caller's transaction, each with a snapshot of its own.
  #
  # The stream's row comes first and alone, so everything after it sees what an append
  # committed while holding the row. NO KEY UPDATE, as an append takes it, serialises against
  # appends into this stream. The expected version is checked again here: `Stream.delete/5`
  # read it before this transaction, and an append that landed in between would otherwise be
  # erased unseen. No link exists or can be made, so nothing but an append into this stream
  # adds a `stream_events` row for one of its events, and with the row held the stream's
  # events are fixed for the rest of the delete.
  #
  # Second, the deletion counter goes up by one (`bump_deletion_counter/3`), before any row
  # the delete removes is locked. A tag deletion takes it at the same point, after its own
  # stream's row, so every delete holds at most its own stream's row while it waits for the
  # counter, and the holder of the counter never waits for a row a waiter holds: a hard delete
  # of a stream linking the subject's events and a tag deletion of the subject meet on tag
  # rows only after one of them holds the counter. A hard delete takes no `$all`, so nothing
  # waits for the counter while holding the append lock. A refusal after it (an index fact,
  # a missing stream row) rolls the transaction back, and the increment with it.
  #
  # Then the check for a tag index fact the stream holds, which refuses the delete: a disable
  # it removed would leave an earlier enable standing. There is no window. The stream's row
  # holds off any append into this stream, and the check's snapshot starts after that wait, so
  # it sees every one that committed.
  #
  # The delete takes the stream's events from every stream, `$all` included, with their tag
  # and type rows. A store can still hold link rows written before links were removed, and an
  # event's goes with it. Two hard deletes that meet on such an event, one of the stream it was
  # appended to and one of a stream linking it, both hold the deletion counter before they
  # touch an event's rows, so the second waits for the first to commit. Inside a caller's
  # transaction that already holds other locks, a delete can still deadlock: the victim rolls
  # back whole, answers the raw `deadlock_detected` error and can be retried.
  #
  # The stream's row goes fifth, on its own because the order of a statement's CTEs is
  # undocumented, and finds nothing still referencing it but the stream's `versioned_snapshots`
  # rows. The KEY SHARE it can still wait on is a versioned snapshot write's, or a stream
  # subscription's checkpoint write's.
  #
  # Those rows go with the stream's row: their foreign key to `streams` cascades its DELETE.
  # A versioned write holds the stream's row FOR KEY SHARE, the lock its foreign key's check
  # also takes, and the row's DELETE conflicts with it. So a write that holds the row commits
  # before the DELETE goes on, and the cascade deletes its row; a write that comes to the row
  # after the DELETE waits for this transaction and then finds no stream
  # (`Snapshot.record_snapshot/3`).
  #
  # Sixth and last, every subscription row of the stream goes back to 0, in place, so a stream created
  # again under the same uuid is delivered from its first event
  # (sparkle-space/sparklespace#8386); `$all`'s rows never. A row is updated, never deleted:
  # its `subscription_id` keys its holder's advisory lock, and a row deleted and created again
  # under a live holder would give the subscription a second owner. It is a statement of its
  # own, after the stream's row: a stream subscription's checkpoint write takes the stream's
  # row FOR KEY SHARE and then its subscription row
  # (`Storage.Subscription.ack_last_seen_event_in_stream/5`), so this delete takes them in the
  # same order and the two cannot deadlock. A checkpoint that holds the stream's row commits
  # before the DELETE goes on, and this statement resets it; a checkpoint that comes after the
  # DELETE waits for this transaction, finds no stream and writes nothing. A store with no
  # subscription row for the stream updates nothing.
  def hard_delete(conn, stream_id, opts) do
    {schema, opts} = Keyword.pop(opts, :schema)
    {expected_version, opts} = Keyword.pop(opts, :expected_version, :any_version)

    with :ok <- StreamStorage.lock_at_version(conn, stream_id, expected_version, schema, opts),
         :ok <- bump_deletion_counter(conn, schema, opts),
         :ok <- no_index_facts(conn, stream_id, schema, opts),
         {:ok, %Postgrex.Result{}} <-
           Postgrex.query(conn, Statements.hard_delete_stream(schema), [stream_id], opts),
         {:ok, %Postgrex.Result{num_rows: 1, rows: [[^stream_id, stream_uuid]]}} <-
           Postgrex.query(conn, Statements.delete_stream_row(schema), [stream_id], opts),
         {:ok, %Postgrex.Result{}} <-
           Postgrex.query(
             conn,
             Statements.reset_stream_subscriptions(schema),
             [stream_uuid],
             opts
           ) do
      Logger.debug("Hard deleted stream #{inspect(stream_id)}")

      :ok
    else
      {:error, %Postgrex.Error{postgres: %{code: :feature_not_supported}} = error} ->
        log_failed_hard_delete(stream_id, inspect(LogTerms.reduce(error)))

        {:error, :not_supported}

      {:ok, %Postgrex.Result{num_rows: 0}} ->
        log_failed_hard_delete(stream_id, "stream not found")

        {:error, :stream_not_found}

      {:error, error} = reply ->
        log_failed_hard_delete(stream_id, inspect(LogTerms.reduce(error)))

        reply
    end
  end

  defp no_index_facts(conn, stream_id, schema, opts) do
    query = Statements.query_index_facts(schema)

    case Postgrex.query(conn, query, [stream_id, TagIndex.fact_tag()], opts) do
      {:ok, %Postgrex.Result{num_rows: 0}} -> :ok
      {:ok, %Postgrex.Result{}} -> {:error, :hard_delete_of_index_fact}
      {:error, _error} = reply -> reply
    end
  end

  # Two locks and the delete, each a statement of its own, so the delete's snapshot starts
  # after both. This is an append's lock order, the stream's row and then `$all`, and a holder
  # of `$all` never waits on a stream's row, so neither lock can cycle with an append.
  #
  # The subject's row is there so this and a hard delete of the same stream serialise. A hard
  # delete of a stream holding link rows of the subject's events, written before links were
  # removed, takes no such row and meets this on tag rows. Both take the deletion counter
  # before any tag row, so the second waits there for the first to commit, and the shared
  # `position, tag` lock order would keep them from a cycle even without it. `$all` is the append lock (TM-6): with it held, a
  # conditional append either saw these rows before this began, or starts after the commit and
  # cannot see them. It is a lock and never an UPDATE, because `event_notification` fires on
  # UPDATE and would broadcast a phantom `$all` notification.
  #
  # The deletion counter goes up between the two locks, even when no row is deleted, at the
  # point a hard delete takes it: after the delete's own stream's row and before anything else.
  # Taken after `$all`, a tag deletion waiting for another delete's counter row would hold the
  # append lock and stall every append behind it; taken before, it waits holding the subject's
  # row alone, and no append takes the counter.
  def delete_tags(conn, stream_id, tag_kinds, opts) do
    {schema, opts} = Keyword.pop(opts, :schema)

    lock = Statements.lock_stream(schema)
    delete = Statements.delete_stream_tags(schema)

    with {:ok, %Postgrex.Result{num_rows: 1}} <- Postgrex.query(conn, lock, [stream_id], opts),
         :ok <- bump_deletion_counter(conn, schema, opts),
         {:ok, %Postgrex.Result{num_rows: 1}} <-
           Postgrex.query(conn, lock, [@all_stream_id], opts),
         {:ok, %Postgrex.Result{num_rows: count}} <-
           Postgrex.query(conn, delete, [stream_id, tag_kinds], opts) do
      Logger.debug("Deleted #{count} tag row(s) of stream #{inspect(stream_id)}")

      {:ok, count}
    else
      {:ok, %Postgrex.Result{num_rows: 0}} ->
        {:error, :stream_not_found}

      {:error, %Postgrex.Error{postgres: %{code: :feature_not_supported}}} ->
        {:error, :not_supported}

      {:error, error} = reply ->
        Logger.warning(
          "Failed to delete tags of stream #{inspect(stream_id)} due to: " <>
            inspect(LogTerms.reduce(error))
        )

        reply
    end
  end

  # The deletion counter, raised by one in the delete's own transaction, so it and the rows the
  # delete removed become visible together. Within a store's life its value never goes back:
  # every hard delete, every tag deletion and every reset raises it, and nothing lowers it. Its
  # row lock is held to the commit, so deletes serialise on it from here. Each delete takes it
  # right after its own stream's row (`hard_delete/3`, `delete_tags/4`). A store without the
  # table answers `undefined_table`, which fails the delete and rolls it back whole: a delete
  # the counter misses is never allowed.
  defp bump_deletion_counter(conn, schema, opts) do
    case Postgrex.query(conn, Statements.bump_deletion_counter(schema), [], opts) do
      {:ok, %Postgrex.Result{num_rows: 1}} -> :ok
      {:ok, %Postgrex.Result{num_rows: 0}} -> {:error, :deletion_counter_missing}
      {:error, _error} = reply -> reply
    end
  end

  defp log_failed_hard_delete(stream_id, reason) do
    Logger.warning("Failed to hard delete stream #{inspect(stream_id)} due to: " <> reason)
  end
end
