DO $migration$
BEGIN
  -- The deletion counter: one row whose `value` every hard delete, every tag deletion and
  -- every reset raises by one, in its own transaction. Within a store's life the value never
  -- goes back, so a value read earlier and equal to the current one proves that no hard
  -- delete, tag deletion or reset has committed since it was read. Nothing reads it yet.
  --
  -- It can run again: the table and its row are created only where missing, and a value
  -- already counted stays.
  --
  -- Expand only: a pod of the previous release deletes without raising it, which is harmless
  -- while nothing reads it. A pod of this release refuses a delete on a store without the
  -- table, so this migration runs before any such pod deletes.
  --
  -- `Migrate` sends a file as one statement, so this is one block. The table resolves through
  -- the `SET LOCAL search_path` Migrate runs, which names the store's schema only.
  CREATE TABLE IF NOT EXISTS deletion_counter
  (
      id boolean DEFAULT true NOT NULL,
      value bigint DEFAULT 0 NOT NULL,
      CONSTRAINT deletion_counter_pkey PRIMARY KEY (id),
      CONSTRAINT deletion_counter_one_row CHECK (id)
  );

  INSERT INTO deletion_counter (id, value) VALUES (true, 0) ON CONFLICT (id) DO NOTHING;

  -- Record schema migration
  INSERT INTO schema_migrations (major_version, minor_version, patch_version) VALUES (1, 13, 0);
END;
$migration$ LANGUAGE plpgsql;
