DO $migration$
BEGIN
  -- Backfills the `event_types` row of every `$all` event that has none
  -- (sparkle-space/sparklespace#9636). Store migration 1.5.0 created the table and made the
  -- append write one row per event, but backfilled nothing, so a store migrated from an older
  -- schema holds events with no row; `append_events_v1`, which a migrated store keeps for an
  -- old pod, writes none either. A types-only read cannot see such an event, and a query
  -- subscription's catch-up read is one. After this migration every event has its row, as
  -- long as every appender runs decree 0.1.0 or later: every decree release appends through
  -- `append_events_v5`, which writes the row in the append's own transaction.
  --
  -- It only inserts, so an old pod lives with it, and `ON CONFLICT DO NOTHING` keeps every
  -- row an append already wrote, so it can run again. A position is the event's `$all`
  -- `stream_version`, the type the event's own. It changes no schema.
  --
  -- `Migrate` sends a file as one statement, so this is one block. The tables resolve through
  -- the `SET LOCAL search_path` Migrate runs, which names the store's schema only.
  INSERT INTO event_types (event_type, position)
  SELECT e.event_type, se.stream_version
  FROM stream_events se
  INNER JOIN events e ON e.event_id = se.event_id
  WHERE se.stream_id = 0
  ON CONFLICT DO NOTHING;

  -- Record schema migration
  INSERT INTO schema_migrations (major_version, minor_version, patch_version) VALUES (1, 12, 0);
END;
$migration$ LANGUAGE plpgsql;
