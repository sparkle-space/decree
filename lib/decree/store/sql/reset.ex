defmodule Decree.Store.Sql.Reset do
  @moduledoc false

  # PostgreSQL statements to reset an event store schema.

  def statements(config) do
    schema = Keyword.fetch!(config, :schema)

    [
      ~s(SET LOCAL search_path TO "#{schema}";),
      ~s(SET LOCAL eventstore.reset TO 'on';),
      truncate_tables(),
      seed_all_stream(),
      bump_deletion_counter()
    ]
  end

  defp truncate_tables do
    """
    TRUNCATE TABLE versioned_snapshots, subscriptions, stream_events, streams, events, event_tags, event_types
    RESTART IDENTITY;
    """
  end

  # A reset removes every event, so it raises the deletion counter as a delete does, and never
  # truncates it: within a store's life the counter's value never goes back. Like a delete, it
  # fails closed: a store without the table fails with `undefined_table`, and one without the
  # row raises `no_data_found`, so the reset rolls back whole rather than go uncounted.
  defp bump_deletion_counter do
    """
    DO $$
    BEGIN
      UPDATE deletion_counter SET value = value + 1;

      IF NOT FOUND THEN
        RAISE EXCEPTION 'EventStore: the deletion counter has no row'
          USING ERRCODE = 'no_data_found';
      END IF;
    END
    $$;
    """
  end

  # Create `$all` stream
  defp seed_all_stream do
    """
    INSERT INTO streams (stream_id, stream_uuid, stream_version) VALUES (0, '$all', 0);
    """
  end
end
