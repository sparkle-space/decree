defmodule Decree.Store.Sql.Statements do
  @moduledoc false

  require EEx

  alias Decree.Store.Sql.{Init, Reset}

  defdelegate initializers(config), to: Init, as: :statements
  defdelegate reset(config), to: Reset, as: :statements

  for {fun, args} <- [
        {:append_events, [:schema]},
        {:soft_delete_stream, [:schema]},
        {:lock_stream, [:schema]},
        {:query_index_facts, [:schema]},
        {:hard_delete_stream, [:schema]},
        {:delete_stream_row, [:schema]},
        {:reset_stream_subscriptions, [:schema]},
        {:delete_stream_tags, [:schema]},
        {:bump_deletion_counter, [:schema]},
        {:insert_subscription, [:schema]},
        {:delete_subscription, [:schema]},
        {:delete_subscription_returning, [:schema]},
        {:try_advisory_lock, [:schema]},
        {:advisory_unlock, [:schema]},
        {:notify_subscription_released, []},
        {:try_session_advisory_lock, [:schema]},
        {:query_held_advisory_locks, [:schema]},
        {:query_subscription_locks, [:schema]},
        {:subscription_ack, [:schema]},
        {:subscription_ack_by_id, [:schema]},
        {:subscription_ack_by_id_in_stream, [:schema]},
        {:subscription_reset_by_id, [:schema]},
        {:insert_versioned_snapshot, [:schema]},
        {:lock_snapshot_stream, [:schema]},
        {:delete_snapshot, [:schema]},
        {:prune_snapshots, [:schema]},
        {:query_all_subscriptions, [:schema]},
        {:query_positions,
         [
           :prefix,
           :items,
           :tags,
           :types,
           :rest_items,
           :rest_tags,
           :bound,
           :limit,
           :op,
           :order
         ]},
        {:query_versioned_snapshot, [:schema]},
        {:query_stream_info, [:schema]},
        {:query_stream_events_backward, [:schema]},
        {:query_stream_events_forward, [:schema]},
        {:query_subscription, [:schema]},
        {:read_query,
         [:schema, :positions, :order, :positioned, :counter, :narrow, :wide, :bounded]},
        {:read_query_subscription, [:schema]},
        {:read_positions, [:schema, :positions, :order, :counter]},
        {:read_bodies, [:schema, :narrow]},
        {:read_tags, [:schema]}
      ] do
    file = Path.expand("statements/#{fun}.sql.eex", __DIR__)

    @external_resource file

    EEx.function_from_file(:def, fun, file, args, engine: Decree.Store.EExIOListEngine)
  end
end
