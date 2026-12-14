defmodule Decree.Store.Storage.DeletionCounterTest do
  # Every hard delete, every tag deletion and every reset raises the deletion counter by one in
  # its own transaction, and nothing lowers it: "Deletable streams" in `Decree.Store`. A delete
  # on a store without it refuses and deletes nothing.
  use Decree.Store.StorageCase

  alias Decree.Store.{EventData, LockSession, Storage}
  alias TestEventStore, as: EventStore

  defmodule UntypedSerializer do
    @behaviour Decree.Store.Serializer

    def serialize(term), do: Jason.encode!(term)
    def deserialize(binary, _config), do: Jason.decode!(binary)
  end

  setup %{conn: conn} do
    stop_supervised!(TestEventStore)
    start_supervised!({TestEventStore, enable_hard_deletes: true, serializer: UntypedSerializer})

    [observer: conn]
  end

  defp counter(conn) do
    %Postgrex.Result{rows: [[value]]} =
      Postgrex.query!(conn, "SELECT value FROM public.deletion_counter", [])

    value
  end

  defp append(stream, tags) do
    :ok =
      EventStore.append_to_stream(stream, :any_version, [
        %EventData{event_type: "noted", data: %{"n" => 1}, metadata: %{}, tags: tags}
      ])
  end

  # The counter's table or row moved aside for one test and put back after it, whatever the
  # test did, so the next test's reset finds them.
  defp put_back_on_exit(postgrex_config, statement) do
    on_exit(fn ->
      {:ok, cleanup} = Postgrex.start_link(postgrex_config)
      Postgrex.query!(cleanup, statement, [])
      GenServer.stop(cleanup)
    end)
  end

  describe "the increment" do
    test "a hard delete raises it by one", %{conn: conn} do
      append("a", ["order:1"])
      append("b", ["order:1"])
      before = counter(conn)

      assert :ok = EventStore.delete_stream("a", :any_version, :hard)
      assert counter(conn) == before + 1

      assert :ok = EventStore.delete_stream("b", :any_version, :hard)
      assert counter(conn) == before + 2
    end

    test "a tag deletion raises it by one, even one deleting nothing", %{conn: conn} do
      append("a", ["email:x", "order:1"])
      before = counter(conn)

      assert {:ok, 1} = EventStore.delete_stream_tags("a", ["email"])
      assert counter(conn) == before + 1

      assert {:ok, 0} = EventStore.delete_stream_tags("a", ["email"])
      assert counter(conn) == before + 2
    end

    test "a soft delete leaves it", %{conn: conn} do
      append("a", ["order:1"])
      before = counter(conn)

      assert :ok = EventStore.delete_stream("a", :any_version, :soft)
      assert counter(conn) == before
    end

    test "a refused delete leaves it", %{conn: conn} do
      before = counter(conn)

      assert {:error, :stream_not_found} =
               EventStore.delete_stream("missing", :any_version, :hard)

      assert {:error, :stream_not_found} = EventStore.delete_stream_tags("missing", ["email"])
      assert counter(conn) == before
    end

    test "a reset raises it, and never puts it back", %{conn: conn, config: config} do
      append("a", ["order:1"])
      :ok = EventStore.delete_stream("a", :any_version, :hard)
      before = counter(conn)

      Storage.Initializer.reset!(conn, config)

      assert counter(conn) == before + 1
    end
  end

  describe "the delete's transaction" do
    test "a hard delete rolled back leaves it, and it is unseen until the commit", %{
      conn: conn,
      observer: observer,
      postgrex_config: postgrex_config
    } do
      append("a", ["order:1"])
      before = counter(conn)

      deleter = LockSession.start(postgrex_config)

      LockSession.run(deleter, fn tx ->
        assert :ok = EventStore.delete_stream("a", :any_version, :hard, conn: tx)
      end)

      assert counter(observer) == before

      LockSession.rollback(deleter)

      assert counter(conn) == before
      assert {:ok, [_event]} = EventStore.read_stream_forward("a")
    end

    test "a hard delete's count and its deleted rows are seen together", %{
      conn: conn,
      postgrex_config: postgrex_config
    } do
      append("a", ["order:1"])
      before = counter(conn)

      deleter = LockSession.start(postgrex_config)

      LockSession.run(deleter, fn tx ->
        assert :ok = EventStore.delete_stream("a", :any_version, :hard, conn: tx)
      end)

      assert {:ok, [_event]} = EventStore.read_stream_forward("a")
      assert counter(conn) == before

      {:ok, :ok} = LockSession.commit(deleter)

      assert {:error, :stream_not_found} = EventStore.read_stream_forward("a")
      assert counter(conn) == before + 1
    end

    test "a tag deletion rolled back leaves it", %{conn: conn, postgrex_config: postgrex_config} do
      append("a", ["email:x"])
      before = counter(conn)

      deleter = LockSession.start(postgrex_config)

      LockSession.run(deleter, fn tx ->
        assert {:ok, 1} = EventStore.delete_stream_tags("a", ["email"], conn: tx)
        assert counter(tx) == before + 1
      end)

      LockSession.rollback(deleter)

      assert counter(conn) == before
    end

    test "a tag deletion waiting on the counter holds no append lock", %{
      conn: conn,
      observer: observer,
      postgrex_config: postgrex_config
    } do
      append("a", ["order:1"])
      append("b", ["email:x"])
      before = counter(conn)

      holder = LockSession.start(postgrex_config)

      LockSession.run(holder, fn tx ->
        assert :ok = EventStore.delete_stream("a", :any_version, :hard, conn: tx)
      end)

      tagger = LockSession.start(postgrex_config)

      tag_deletion =
        LockSession.start_run(tagger, fn tx ->
          EventStore.delete_stream_tags("b", ["email"], conn: tx)
        end)

      LockSession.wait_until_blocked(observer, tagger.backend, holder.backend)

      # `$all` is free: an append to another stream commits while the tag deletion waits.
      appender_conn = LockSession.connect(postgrex_config)

      appender =
        Task.async(fn ->
          EventStore.append_to_stream(
            "c",
            :any_version,
            [
              %EventData{event_type: "noted", data: %{"n" => 1}, metadata: %{}, tags: ["order:2"]}
            ],
            conn: appender_conn
          )
        end)

      assert {:ok, :ok} = Task.yield(appender, 5_000)

      {:ok, :ok} = LockSession.commit(holder)

      assert {:ok, 1} = LockSession.await_run(tag_deletion)
      {:ok, :ok} = LockSession.commit(tagger)

      assert counter(conn) == before + 2
    end

    test "a hard delete waiting on the counter holds only its own stream's row", %{
      conn: conn,
      observer: observer,
      postgrex_config: postgrex_config
    } do
      append("a", ["order:1"])
      before = counter(conn)

      holder = LockSession.start(postgrex_config)

      LockSession.run(holder, fn tx ->
        Postgrex.query!(tx, "UPDATE public.deletion_counter SET value = value + 1", [])
      end)

      deleter = LockSession.start(postgrex_config)

      hard_delete =
        LockSession.start_run(deleter, fn tx ->
          EventStore.delete_stream("a", :any_version, :hard, conn: tx)
        end)

      LockSession.wait_until_blocked(observer, deleter.backend, holder.backend)

      # The event's rows are not yet touched: a delete holding the counter can still take them,
      # so it never waits on a row the waiting delete holds.
      assert %Postgrex.Result{num_rows: 1} =
               Postgrex.query!(
                 observer,
                 "SELECT position FROM public.event_tags WHERE position = 1 FOR UPDATE NOWAIT",
                 []
               )

      _ = LockSession.rollback(holder)

      assert :ok = LockSession.await_run(hard_delete)
      {:ok, :ok} = LockSession.commit(deleter)

      assert counter(conn) == before + 1
    end
  end

  describe "a store without the counter" do
    test "refuses a hard delete and a tag deletion, and deletes nothing", %{
      conn: conn,
      postgrex_config: postgrex_config
    } do
      append("a", ["email:x"])

      put_back_on_exit(
        postgrex_config,
        "ALTER TABLE IF EXISTS public.deletion_counter_aside RENAME TO deletion_counter"
      )

      Postgrex.query!(
        conn,
        "ALTER TABLE public.deletion_counter RENAME TO deletion_counter_aside",
        []
      )

      assert {:error, %Postgrex.Error{postgres: %{code: :undefined_table}}} =
               EventStore.delete_stream("a", :any_version, :hard)

      assert {:error, %Postgrex.Error{postgres: %{code: :undefined_table}}} =
               EventStore.delete_stream_tags("a", ["email"])

      assert {:ok, [_event]} = EventStore.read_stream_forward("a")
      assert {:ok, %{1 => ["email:x"]}} = EventStore.read_tags([1])
    end

    test "fails a reset, which rolls back whole", %{
      conn: conn,
      config: config,
      postgrex_config: postgrex_config
    } do
      append("a", ["email:x"])

      put_back_on_exit(
        postgrex_config,
        "ALTER TABLE IF EXISTS public.deletion_counter_aside RENAME TO deletion_counter"
      )

      Postgrex.query!(
        conn,
        "ALTER TABLE public.deletion_counter RENAME TO deletion_counter_aside",
        []
      )

      assert %Postgrex.Error{postgres: %{code: :undefined_table}} =
               catch_error(Storage.Initializer.reset!(conn, config))

      assert {:ok, [_event]} = EventStore.read_stream_forward("a")
    end

    test "with no row, refuses the delete and deletes nothing", %{
      conn: conn,
      postgrex_config: postgrex_config
    } do
      append("a", ["email:x"])
      before = counter(conn)

      put_back_on_exit(
        postgrex_config,
        "INSERT INTO public.deletion_counter (id, value) VALUES (true, #{before}) " <>
          "ON CONFLICT (id) DO NOTHING"
      )

      Postgrex.query!(conn, "DELETE FROM public.deletion_counter", [])

      assert {:error, :deletion_counter_missing} =
               EventStore.delete_stream("a", :any_version, :hard)

      assert {:error, :deletion_counter_missing} = EventStore.delete_stream_tags("a", ["email"])

      assert {:ok, [_event]} = EventStore.read_stream_forward("a")
    end

    test "with no row, fails a reset, which rolls back whole", %{
      conn: conn,
      config: config,
      postgrex_config: postgrex_config
    } do
      append("a", ["email:x"])
      before = counter(conn)

      put_back_on_exit(
        postgrex_config,
        "INSERT INTO public.deletion_counter (id, value) VALUES (true, #{before}) " <>
          "ON CONFLICT (id) DO NOTHING"
      )

      Postgrex.query!(conn, "DELETE FROM public.deletion_counter", [])

      assert %Postgrex.Error{postgres: %{code: :no_data_found}} =
               catch_error(Storage.Initializer.reset!(conn, config))

      assert {:ok, [_event]} = EventStore.read_stream_forward("a")
    end
  end
end
