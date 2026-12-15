defmodule Decree.Store.Storage.ReadQueryDeletionCounterTest do
  # `read_query/2`'s `deletion_counter: true` reads the deletion counter in the statement that
  # reads the `$all` head, so from the same snapshot as `after`. Without it the statement is
  # the one the read always sent, and the result's `deletion_counter` is nil.
  use Decree.Store.StorageCase

  alias Decree.Store.{Config, EventData, ReadResult, TagIndex}
  alias Decree.Store.Storage.{Initializer, Reader}
  alias TestEventStore, as: EventStore

  @fact TagIndex.fact_tag()
  @command "command:c1"
  @items [[tags: ["order:1"]], [tags: [@command]], [tags: [@fact]]]
  @positioned [command_tag: @command, tag_items: [1, 2], position_items: [2]]
  @plain [command_tag: @command, tag_items: [1, 2]]
  @nothing [[tags: ["nothing:here"]]]

  # The text the counter adds to the statement: in `head`, and in the final select and each
  # of its two arms, the matches' and the empty match's.
  @in_head ~s(,\n    \(SELECT value FROM "public".deletion_counter\) AS deletion_counter)
  @in_select [
    "(SELECT head.deletion_counter FROM head) AS deletion_counter,\n    ",
    "answer.deletion_counter,\n  ",
    "head.deletion_counter,\n    "
  ]

  defmodule UntypedSerializer do
    @behaviour Decree.Store.Serializer

    def serialize(term), do: Jason.encode!(term)
    def deserialize(binary, _config), do: Jason.decode!(binary)
  end

  setup do
    stop_supervised!(TestEventStore)
    start_supervised!({TestEventStore, enable_hard_deletes: true, serializer: UntypedSerializer})

    append("facts", [@fact, "tag_index_state:b:-:enabled"])
    append("one", ["order:1"])
    append("one", [@command, "order:1"])
    append("two", [@command])
    append("other", ["order:2"])

    :ok
  end

  defp append(stream, tags) do
    :ok =
      EventStore.append_to_stream(stream, :any_version, [
        %EventData{event_type: "noted", data: %{"n" => 1}, metadata: %{}, tags: tags}
      ])
  end

  defp counter(conn) do
    %Postgrex.Result{rows: [[value]]} =
      Postgrex.query!(conn, "SELECT value FROM public.deletion_counter", [])

    value
  end

  defp render(direction, positioned, counter) do
    "public"
    |> Reader.Query.read_query_statement(direction, positioned, counter)
    |> IO.iodata_to_binary()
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

  describe "without the option" do
    test "the result's counter is nil" do
      for opts <- [[], @plain, @positioned, [deletion_counter: false] ++ @positioned] do
        assert {:ok, %ReadResult{deletion_counter: nil}} = EventStore.read_query(@items, opts)
      end

      assert {:ok, %ReadResult{deletion_counter: nil}} = EventStore.read_query(@nothing)
    end

    test "the statement is the one the read always sent, in every form" do
      for direction <- [:forward, :backward], positioned <- [false, true] do
        off = render(direction, positioned, false)

        assert off ==
                 "public"
                 |> Reader.Query.read_query_statement(direction, positioned)
                 |> IO.iodata_to_binary()

        refute off =~ "deletion_counter"

        # The counter's form is the same text with the counter added at its four places, and
        # nothing else.
        on = render(direction, positioned, true)
        assert on =~ @in_head

        stripped =
          Enum.reduce(@in_select, String.replace(on, @in_head, ""), fn text, rendered ->
            assert rendered =~ text
            String.replace(rendered, text, "")
          end)

        assert stripped == off
      end
    end
  end

  describe "with `deletion_counter: true`" do
    test "answers the counter beside an otherwise equal result, in every statement form", %{
      conn: conn
    } do
      append("gone", ["order:9"])
      :ok = EventStore.delete_stream("gone", :any_version, :hard)
      value = counter(conn)

      for direction <- [:forward, :backward],
          opts <- [@plain, @positioned],
          items <- [@items, @nothing] do
        opts =
          if items == @items, do: [direction: direction] ++ opts, else: [direction: direction]

        {:ok, %ReadResult{deletion_counter: nil} = off} = EventStore.read_query(items, opts)

        {:ok, %ReadResult{} = on} =
          EventStore.read_query(items, [deletion_counter: true] ++ opts)

        assert on.deletion_counter == value, inspect({direction, opts, items})
        assert %ReadResult{on | deletion_counter: nil, read_at: off.read_at} == off
      end
    end

    test "answers a value a later delete has raised", %{conn: conn} do
      {:ok, %ReadResult{deletion_counter: before}} =
        EventStore.read_query(@items, [deletion_counter: true] ++ @positioned)

      assert before == counter(conn)

      append("gone", ["order:9"])
      :ok = EventStore.delete_stream("gone", :any_version, :hard)

      assert {:ok, %ReadResult{deletion_counter: after_hard}} =
               EventStore.read_query(@items, [deletion_counter: true] ++ @positioned)

      assert after_hard == before + 1

      assert {:ok, 0} = EventStore.delete_stream_tags("one", ["email"])

      assert {:ok, %ReadResult{deletion_counter: after_tags}} =
               EventStore.read_query(@items, [deletion_counter: true] ++ @plain)

      assert after_tags == before + 2
    end

    test "an empty match still answers the head and the counter", %{conn: conn} do
      value = counter(conn)

      for direction <- [:forward, :backward] do
        assert {:ok,
                %ReadResult{
                  events: [],
                  matched_items: matched,
                  after: 5,
                  deletion_counter: ^value
                }} =
                 EventStore.read_query(@nothing, direction: direction, deletion_counter: true)

        assert matched == %{}
      end
    end

    test "with no row, answers nil", %{conn: conn, postgrex_config: postgrex_config} do
      before = counter(conn)

      put_back_on_exit(
        postgrex_config,
        "INSERT INTO public.deletion_counter (id, value) VALUES (true, #{before}) " <>
          "ON CONFLICT (id) DO NOTHING"
      )

      Postgrex.query!(conn, "DELETE FROM public.deletion_counter", [])

      assert {:ok, %ReadResult{deletion_counter: nil, after: 5}} =
               EventStore.read_query(@items, [deletion_counter: true] ++ @positioned)
    end

    test "a store without the counter's table fails the read", %{
      conn: conn,
      postgrex_config: postgrex_config
    } do
      put_back_on_exit(
        postgrex_config,
        "ALTER TABLE IF EXISTS public.deletion_counter_aside RENAME TO deletion_counter"
      )

      Postgrex.query!(
        conn,
        "ALTER TABLE public.deletion_counter RENAME TO deletion_counter_aside",
        []
      )

      assert {:error, message} = EventStore.read_query(@items, deletion_counter: true)
      assert message =~ "deletion_counter"

      # Without the option the read never names the table.
      assert {:ok, %ReadResult{deletion_counter: nil}} = EventStore.read_query(@items)
    end

    test "reads the counter of the store's own schema", %{conn: conn} do
      config = SchemaEventStore.config()
      {:ok, schema_conn} = config |> Config.default_postgrex_opts() |> Postgrex.start_link()

      try do
        Initializer.reset!(schema_conn, config)
        start_supervised!(SchemaEventStore)

        # Raised past `public`'s, so the two cannot agree by chance.
        Postgrex.query!(
          schema_conn,
          "UPDATE example.deletion_counter SET value = value + $1",
          [counter(conn) + 1_000]
        )

        %Postgrex.Result{rows: [[value]]} =
          Postgrex.query!(schema_conn, "SELECT value FROM example.deletion_counter", [])

        assert value != counter(conn)

        assert {:ok, %ReadResult{deletion_counter: ^value}} =
                 SchemaEventStore.read_query(@nothing, deletion_counter: true)
      after
        GenServer.stop(schema_conn)
      end
    end

    test "a value that is not a boolean raises, and sends nothing" do
      for invalid <- [nil, 1, "true", :yes] do
        assert_raise ArgumentError, ~r/`:deletion_counter` to be a boolean/, fn ->
          EventStore.read_query(@items, deletion_counter: invalid)
        end
      end
    end
  end
end
