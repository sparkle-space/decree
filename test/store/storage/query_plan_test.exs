defmodule Decree.Store.Storage.QueryPlanTest do
  use Decree.Store.StorageCase

  alias Decree.Store.{EventData, LockSession, Query, ReadResult, Storage, StoreRows}
  alias Decree.Store.Sql.Statements
  alias Decree.Store.Storage.Reader
  alias TestEventStore, as: EventStore

  @positions 40_000
  @tags 4_000
  @types 20
  @streams 2_000
  @tags_per_event 3
  @count 1_001

  # A plan is the planner's choice, so this asserts what matters: no table a probe touches
  # is read whole, each probe reaches its table through an index condition on the tag or
  # the type, and the live-event check runs per row. CI's default collation is `en_US.utf8`,
  # so this is also what proves the `COLLATE "C"`: without it the comparison cannot use a
  # "C" index at all.
  #
  # `@count` is the size of a real decision read, and large against this seed, so this
  # proves the fragment stays index-bound where the planner would most like to join whole
  # tables. The fetch is a per-hit probe of `stream_events`, `streams` and `events`, after the
  # match is decided. On a tiny store `streams` may still be scanned inside it, on cost.
  describe "the read" do
    setup :seed

    test "is index-bound for each shape of item, in both directions, with or without the counter",
         context do
      tag_and_type = {"ix_event_tags_tag_event_type_position", "tag"}
      tag_and_type_type = {"ix_event_tags_tag_event_type_position", "event_type"}
      tag_only = {"event_tags_pkey", "tag"}
      type_only = {"event_types_pkey", "event_type"}

      for counter <- [false, true],
          direction <- [:forward, :backward],
          {items, indexes} <- [
            {[[types: ["type-1"], tags: ["tag-1"]]], [tag_and_type, tag_and_type_type]},
            {[[types: ["type-1", "type-2"], tags: ["tag-1"]]], [tag_and_type, tag_and_type_type]},
            {[[tags: ["tag-1"]]], [tag_only]},
            {[[tags: ["tag-1", "tag-2"]]], [tag_only]},
            {[[types: ["type-1"]]], [type_only]},
            {[
               [types: ["type-1", "type-2"], tags: ["tag-1", "tag-2"]],
               [tags: ["tag-3"]],
               [types: ["type-3"]]
             ], [tag_and_type, tag_and_type_type, tag_only, type_only]},
            {[[tags: ["broad", "tag-1"]]], [tag_only]},
            {[[types: ["type-1"], tags: ["broad", "tag-1"]]], [tag_and_type, tag_and_type_type]}
          ] do
        plan = explain(context, items, direction, "tag-1", [0], [], counter)

        assert_no_seq_scan(plan, ["event_tags", "event_types", "stream_events"])
        assert_live_event_check(plan)
        # The tags of the hits the tag items matched, reached by position.
        assert_index_on(plan, "ix_event_tags_position", ~s("position"))

        for {index, column} <- indexes do
          assert_index_on(plan, index, column)
        end
      end
    end

    # The `position_items` form (sparkle-space/sparklespace#8313): the same probes, with the
    # position item's uncut, and the same fetch for a bodied hit.
    test "is index-bound with `position_items`, in both directions, with or without the counter",
         context do
      for counter <- [false, true],
          direction <- [:forward, :backward],
          items <- [
            [[types: ["type-1"], tags: ["tag-1"]], [tags: ["tag-2"]]],
            [[tags: ["broad", "tag-1"]], [types: ["type-3"]], [tags: ["tag-2"]]],
            [[types: ["type-1"], tags: ["broad", "tag-1"]], [tags: ["tag-2"]]]
          ] do
        position_items = [length(items) - 1]

        plan =
          explain(context, items, direction, "tag-1", position_items, position_items, counter)

        assert_no_seq_scan(plan, ["event_tags", "event_types", "stream_events"])
        assert_live_event_check(plan)
        assert_index_on(plan, "ix_event_tags_position", ~s("position"))
        assert_index_on(plan, "event_tags_pkey", "tag")
      end
    end

    # A decision's whole read (sparklespace#11193): `bounded` adds one count of the bodied hits,
    # an init plan, and leaves the probes, the grouping and the fetch as the positioned read
    # plans them.
    test "is index-bound when bounded, groups by a sorted aggregate and sorts no wide row",
         context do
      items = [[tags: ["broad"]], [tags: ["tag-2"]]]

      for counter <- [false, true],
          direction <- [:forward, :backward],
          narrow <- [nil, {:with_stream, ["type-1"]}, {:without_stream, ["type-1"]}] do
        plan = explain(context, items, direction, "tag-1", [1], [1], counter, narrow, true, true)

        label = inspect({counter, direction, narrow})

        assert_no_seq_scan(plan, ["event_tags", "event_types", "stream_events"])
        assert_live_event_check(plan)
        assert_sorted_grouping(plan, [1], label)
        assert_no_wide_sort(plan, label)
      end
    end

    # Half the store's events carry `broad`, so the read groups 20,000 positions. Grouped by a
    # hash, positions in their thousands spill at any `work_mem` short of hundreds of MB, as
    # the planner budgets each `array_agg` group at an allocation block; a sorted aggregate
    # holds one group at a time. And the wide rows are fetched in the order of the narrow
    # ones, so the answer is a merge of two ordered arms, and no sort runs over wide rows.
    test "groups by a sorted aggregate and sorts no wide row, in every form", context do
      %{plan_conn: conn} = context
      items = [[tags: ["broad"]], [tags: ["tag-2"]]]

      for counter <- [false, true],
          direction <- [:forward, :backward],
          positioned <- [[], [1]],
          narrow <- [nil, {:with_stream, ["type-1"]}, {:without_stream, ["type-1"]}] do
        plan =
          explain(context, items, direction, "tag-1", [1], positioned, counter, narrow, true)

        label = inspect({counter, direction, positioned, narrow})

        assert %{"Node Type" => "Merge Append"} = plan, label <> "\n" <> summary(plan)
        assert_sorted_grouping(plan, positioned, label)
        assert_no_wide_sort(plan, label)

        # Not a cost: with every sort priced out, the grouping still cannot be hashed.
        {:ok, priced} =
          Postgrex.transaction(conn, fn tx ->
            Postgrex.query!(tx, "SET LOCAL enable_sort = off", [])

            explain(
              Map.put(context, :plan_conn, tx),
              items,
              direction,
              "tag-1",
              [1],
              positioned,
              counter,
              narrow,
              true
            )
          end)

        assert_sorted_grouping(priced, positioned, label)
        assert_no_wide_sort(priced, label)
      end
    end

    # The final select reaches `head` on its first row, after every probe and the grouping,
    # so the grouping reads `read_at` first: `clock_timestamp()` is then taken before the first
    # probe, as when `head` led the final join, and `read_at` does not trail the snapshot by
    # the read's length. The filter is pseudo-constant, so the planner gates the probes with a
    # `Result` whose one-time filter reads `head` through an init plan, and the executor tests
    # a one-time filter before it reads the gated node's input.
    test "reads `head` before any probe, in every form", context do
      %{schema: schema} = context
      gate = "WHERE (SELECT head.read_at FROM head) IS NOT NULL\n  GROUP BY hit_rows.position"
      items = [[tags: ["broad"]], [tags: ["tag-2"]]]

      for counter <- [false, true],
          direction <- [:forward, :backward],
          positioned <- [[], [1]],
          narrow <- [nil, {:with_stream, ["type-1"]}, {:without_stream, ["type-1"]}] do
        fetch = if narrow, do: elem(narrow, 0)

        statement =
          schema
          |> Reader.Query.read_query_statement(direction, positioned != [], counter, fetch)
          |> IO.iodata_to_binary()

        # One grouping of the positions, filtered on `read_at`, and nothing grouped by a hash.
        assert length(String.split(statement, "GROUP BY hit_rows.position")) == 2
        assert length(String.split(statement, gate)) == 2
        assert statement =~ "array_agg(hit_rows.item ORDER BY hit_rows.item)"

        plan = explain(context, items, direction, "tag-1", [1], positioned, counter, narrow)

        assert_head_gates_probes(
          plan,
          positioned,
          inspect({counter, direction, positioned, narrow})
        )
      end
    end

    test "reads the rows it planned", %{plan_conn: conn, schema: schema} do
      query = compile([[tags: ["tag-1"]]])

      assert {:ok, %ReadResult{events: events, after: @positions}} =
               Storage.read_query(conn, query, :forward, 0, 5, nil, [], schema: schema)

      assert length(events) == 5
    end
  end

  # A decision's paged fold: its positions read is the positioned read's text with each fetch
  # swapped for the bare check, so it must plan as that read does, and read no event; each
  # page is the per-hit fetch, one probe per position.
  describe "the paged fold's reads" do
    setup :seed

    test "the positions read groups by a sorted aggregate, gates its probes on `head`, and reads no event, in every form",
         context do
      %{plan_conn: conn} = context
      items = [[tags: ["broad"]], [tags: ["tag-2"]]]

      for counter <- [false, true], direction <- [:forward, :backward] do
        label = inspect({counter, direction})
        plan = explain_positions(context, items, direction, "tag-1", [1], [1], counter)

        assert_sorted_grouping(plan, [1], label)
        assert_head_gates_probes(plan, [1], label)
        assert_no_seq_scan(plan, ["event_tags", "event_types", "stream_events"])
        assert_live_event_check(plan)
        assert_bare_check(plan)
        assert_reads_no_event(plan, label)

        # Not a cost: with every sort priced out, the grouping still cannot be hashed.
        {:ok, priced} =
          Postgrex.transaction(conn, fn tx ->
            Postgrex.query!(tx, "SET LOCAL enable_sort = off", [])

            explain_positions(
              Map.put(context, :plan_conn, tx),
              items,
              direction,
              "tag-1",
              [1],
              [1],
              counter
            )
          end)

        assert_sorted_grouping(priced, [1], label)
        assert_reads_no_event(priced, label)
      end
    end

    test "a page probes `stream_events` per position and sorts no wide row, narrow or wide",
         context do
      for size <- [10, 5_000], narrow <- [nil, :with_stream, :without_stream] do
        label = inspect({size, narrow})
        positions = Enum.to_list(1..@positions//div(@positions, size))
        plan = explain_bodies(context, positions, narrow)

        assert_no_seq_scan(plan, ["stream_events", "events", "event_tags", "event_types"])
        assert_page_probe(plan, label)
        assert_no_wide_sort(plan, label)
      end
    end
  end

  # A gate's store before it grows: a few index facts and a few events per stream, each with
  # its own tags. The planner cannot see how few positions a read hits, so on a store this
  # small it would rather join whole tables than probe per hit. Each read must still probe.
  describe "the read on a small store" do
    setup :seed_small

    for positions <- [400, 2_000, 13_700], read <- [:decision, :rule] do
      @tag positions: positions, read: read
      test "probes per hit for a #{read} at #{positions} events", context do
        {items, command_tag, tag_items} = small_store_read(context.read)

        plan = explain(context, items, :forward, command_tag, tag_items)

        # `streams` is left out: at 400 events it has 200 rows, and a scan is cheaper.
        assert_no_seq_scan(plan, ["stream_events", "events", "event_tags", "event_types"])
        assert_fetch_probe(plan)
      end
    end

    # The `position_items` form, the index item the position item, as a dispatch reads it, on
    # a store with a few facts and on one with 2,000 (sparkle-space/sparklespace#8313).
    for {positions, facts} <- [{400, 8}, {2_000, 8}, {13_700, 8}, {4_000, 2_000}, {13_700, 2_000}],
        read <- [:decision, :rule] do
      @tag positions: positions, facts: facts, read: read
      test "probes per hit for a positioned #{read} at #{positions} events, #{facts} facts",
           context do
        {items, command_tag, tag_items} = small_store_read(context.read)
        position_items = [length(items) - 1]

        plan = explain(context, items, :forward, command_tag, tag_items, position_items)

        assert_no_seq_scan(plan, ["stream_events", "events", "event_tags", "event_types"])
        assert_fetch_probe(plan, :outside_subplans)
        assert_bare_check(plan)
        assert_hit_tags_joined_once(plan)
        # The tags of each hit, by its own position.
        assert_index_on(plan, "ix_event_tags_position", ~s("position"))
      end
    end

    # The narrow fetch, a decision's read when its upcaster types are known: the same per-hit
    # probes, with and without the stream, in both forms.
    for {positions, facts} <- [{400, 8}, {2_000, 8}, {13_700, 8}, {13_700, 2_000}],
        narrow <- [:with_stream, :without_stream] do
      @tag positions: positions, facts: facts, narrow: narrow
      test "probes per hit for a narrow read #{narrow} at #{positions} events, #{facts} facts",
           context do
        {items, command_tag, tag_items} = small_store_read(:decision)
        position_items = [length(items) - 1]

        for positioned <- [[], position_items] do
          plan =
            explain(context, items, :forward, command_tag, tag_items, positioned, false, {
              context.narrow,
              ["Registered"]
            })

          assert_no_seq_scan(plan, ["stream_events", "events", "event_tags", "event_types"])

          if positioned == [] do
            assert_fetch_probe(plan)
          else
            assert_fetch_probe(plan, :outside_subplans)
            assert_bare_check(plan)
            assert_hit_tags_joined_once(plan)
          end
        end
      end
    end

    # The paged fold's positions read, as a decision's paged attempt sends it, and a full page
    # of its events, on the same small stores.
    for {positions, facts} <- [{400, 8}, {2_000, 8}, {13_700, 8}, {13_700, 2_000}] do
      @tag positions: positions, facts: facts
      test "probes per hit for the paged fold's reads at #{positions} events, #{facts} facts",
           context do
        {items, command_tag, tag_items} = small_store_read(:decision)
        position_items = [length(items) - 1]

        for counter <- [false, true] do
          plan =
            explain_positions(
              context,
              items,
              :forward,
              command_tag,
              tag_items,
              position_items,
              counter
            )

          assert_no_seq_scan(plan, ["stream_events", "events", "event_tags", "event_types"])
          assert_bare_check(plan)
          assert_hit_tags_joined_once(plan)
          assert_index_on(plan, "ix_event_tags_position", ~s("position"))
          assert_reads_no_event(plan, inspect(counter))
        end

        page = Enum.to_list(1..min(context.positions, 5_000))

        for narrow <- [nil, :with_stream, :without_stream] do
          plan = explain_bodies(context, page, narrow)

          # `streams` is left out, as above: at 400 events a scan of it is cheaper.
          assert_no_seq_scan(plan, ["stream_events", "events", "event_tags", "event_types"])
          assert_page_probe(plan, inspect(narrow))
          assert_no_wide_sort(plan, inspect(narrow))
        end
      end
    end

    @tag positions: 4_000, facts: 2_000
    test "reads every one of 2,000 facts by position, with their tags", context do
      %{plan_conn: conn, schema: schema} = context
      {items, command_tag, tag_items} = small_store_read(:decision)

      assert {:ok, %ReadResult{} = result} =
               Storage.read_query(
                 conn,
                 compile(items),
                 :forward,
                 0,
                 @count,
                 command_tag,
                 tag_items,
                 schema: schema,
                 position_items: [2]
               )

      facts = Enum.to_list(1..2_000)

      assert result.events == []
      assert result.matched_items == Map.new(facts, &{&1, [2]})
      assert Map.keys(result.tags) |> Enum.sort() == facts
    end

    @tag positions: 400
    test "reads the index facts with their tags", %{plan_conn: conn, schema: schema} do
      {items, command_tag, tag_items} = small_store_read(:decision)

      assert {:ok, %ReadResult{} = result} =
               Storage.read_query(
                 conn,
                 compile(items),
                 :forward,
                 0,
                 @count,
                 command_tag,
                 tag_items,
                 schema: schema
               )

      facts = Enum.to_list(1..8)

      assert result.after == 400
      assert Enum.map(result.events, & &1.event_number) == facts
      assert Enum.all?(result.events, &(&1.event_type == "IndexFact"))
      assert result.command_stamps == %{}
      assert result.matched_items == Map.new(facts, &{&1, [2]})

      assert result.tags ==
               Map.new(facts, &{&1, ["tag_index:fact", "tag_index_state:f#{&1}:-:enabled"]})
    end
  end

  # What the conditional append does: the same text, in a PL/pgSQL body, with a limit of 1.
  describe "the fragment as a condition" do
    setup context do
      %{postgrex_config: postgrex_config} = context

      session = LockSession.connect(postgrex_config)

      Postgrex.query!(session, condition_function(), [])

      [session: session]
    end

    test "fails on a match past `after`, and passes on one at `after`", context do
      %{session: session} = context

      for _ <- 1..3 do
        :ok = EventStore.append_to_stream("other", :any_version, [event("other", ["other"])])
      end

      :ok = EventStore.append_to_stream("stream", 0, [event("typed", ["tag"])])

      query = compile([[types: ["typed"], tags: ["tag"]]])

      assert conflicts?(session, query, 0, context)
      assert conflicts?(session, query, 3, context)
      refute conflicts?(session, query, 4, context)
      refute conflicts?(session, query, 5, context)
    end

    test "answers for each shape of item", context do
      %{session: session} = context

      :ok = EventStore.append_to_stream("stream", 0, [event("typed", ["first", "second"])])

      for items <- [
            [[types: ["typed"], tags: ["first"]]],
            [[tags: ["first"]]],
            [[tags: ["first", "second"]]],
            [[types: ["typed"]]]
          ] do
        query = compile(items)

        assert conflicts?(session, query, 0, context)
        refute conflicts?(session, query, 1, context)
      end

      refute conflicts?(session, compile([[tags: ["first", "absent"]]]), 0, context)
    end

    test "is not tripped by rows with no `$all` row", context do
      %{postgrex_config: postgrex_config, schema: schema, session: session} = context

      :ok = EventStore.append_to_stream("gone", 0, [event("typed", ["tag"])])

      :ok = StoreRows.orphan_stream(LockSession.connect(postgrex_config), schema, "gone")

      refute conflicts?(session, compile([[tags: ["tag"]]]), 0, context)
      refute conflicts?(session, compile([[types: ["typed"]]]), 0, context)
    end
  end

  describe "the fragment on a generic plan" do
    setup :seed

    test "is index-bound", context do
      %{postgrex_config: postgrex_config, schema: schema} = context

      session = LockSession.connect(postgrex_config)

      Postgrex.query!(session, "SET plan_cache_mode = force_generic_plan", [])
      Postgrex.query!(session, ~s(SET search_path = "#{schema}", pg_temp), [])

      Postgrex.query!(
        session,
        """
        PREPARE condition (bigint[], text[], text[], bigint[], text[], bigint) AS
        SELECT EXISTS (#{fragment("$1", "$2", "$3", "$4", "$5", "$6")})
        """,
        []
      )

      for items <- [
            [[types: ["type-1"], tags: ["tag-1"]]],
            [[tags: ["tag-1", "tag-2"]]],
            [[types: ["type-1"]]],
            [[tags: ["broad", "tag-1"]]],
            [[types: ["type-1"], tags: ["tag-1"]], [tags: ["tag-2"]], [types: ["type-2"]]]
          ] do
        %Query{} = query = compile(items)

        execute =
          "EXPLAIN (FORMAT JSON) EXECUTE condition(" <>
            Enum.map_join(
              [
                array(query.probe_items, "bigint"),
                array(query.probe_tags, "text"),
                array(query.probe_types, "text"),
                array(query.rest_items, "bigint"),
                array(query.rest_tags, "text"),
                "0"
              ],
              ", ",
              & &1
            ) <> ")"

        %Postgrex.Result{rows: [[[%{"Plan" => plan}]]]} = Postgrex.query!(session, execute, [])

        # A custom plan would show the bound as a value.
        assert inspect(plan, limit: :infinity) =~ "$6"

        assert_no_seq_scan(plan)
        assert_live_event_check(plan)
        assert_index_on(plan, "ix_event_tags_tag_event_type_position", "tag")
        assert_index_on(plan, "event_tags_pkey", "tag")
        assert_index_on(plan, "event_types_pkey", "event_type")
      end
    end
  end

  defp seed(%{postgrex_config: postgrex_config, schema: schema}) do
    # A running store would read every seeded `$all` bump back through its notifier.
    stop_supervised!(TestEventStore)

    conn = LockSession.connect(postgrex_config)

    run = &Postgrex.query!(conn, &1, [], timeout: 60_000)

    run.(~s(SET search_path = "#{schema}", pg_temp))

    run.("""
    INSERT INTO streams (stream_uuid, stream_version)
    SELECT 'stream-' || n, #{div(@positions, @streams)}
    FROM generate_series(1, #{@streams}) AS n
    """)

    run.("""
    INSERT INTO events (event_id, event_type, data, metadata)
    SELECT
      md5('event-' || n)::uuid,
      'type-' || (n % #{@types}),
      '{}'::text::bytea,
      '{}'::text::bytea
    FROM generate_series(1, #{@positions}) AS n
    """)

    run.("""
    INSERT INTO stream_events
      (event_id, stream_id, stream_version, original_stream_id, original_stream_version)
    SELECT
      md5('event-' || n)::uuid,
      target.stream_id,
      target.stream_version,
      s.stream_id,
      (n - 1) / #{@streams} + 1
    FROM generate_series(1, #{@positions}) AS n
    JOIN streams s ON s.stream_uuid = 'stream-' || (n % #{@streams} + 1)
    CROSS JOIN LATERAL (
      VALUES (s.stream_id, (n - 1) / #{@streams} + 1), (0::bigint, n::bigint)
    ) AS target (stream_id, stream_version)
    """)

    run.("UPDATE streams SET stream_version = #{@positions} WHERE stream_id = 0")

    run.("""
    INSERT INTO event_types (event_type, position)
    SELECT 'type-' || (n % #{@types}), n
    FROM generate_series(1, #{@positions}) AS n
    """)

    run.("""
    INSERT INTO event_tags (position, tag, event_type)
    SELECT n, 'tag-' || ((n * 7 + k * 131) % #{@tags}), 'type-' || (n % #{@types})
    FROM generate_series(1, #{@positions}) AS n
    CROSS JOIN generate_series(1, #{@tags_per_event}) AS k
    """)

    # A tag on half the events, for a query that puts it first.
    run.("""
    INSERT INTO event_tags (position, tag, event_type)
    SELECT n, 'broad', 'type-' || (n % #{@types})
    FROM generate_series(2, #{@positions}, 2) AS n
    """)

    for table <- ["streams", "events", "stream_events", "event_tags", "event_types"] do
      run.("ANALYZE #{table}")
    end

    start_supervised!(TestEventStore)

    [plan_conn: conn]
  end

  # `n` positions on `n / 2` streams of two events each. The first 8, or the test's `facts`,
  # are index facts; every other event has one of three types and three tags almost no other
  # event shares.
  defp seed_small(
         %{positions: positions, postgrex_config: postgrex_config, schema: schema} = context
       ) do
    facts = Map.get(context, :facts, 8)

    stop_supervised!(TestEventStore)

    conn = LockSession.connect(postgrex_config)

    run = &Postgrex.query!(conn, &1, [], timeout: 60_000)

    run.(~s(SET search_path = "#{schema}", pg_temp))

    run.("""
    INSERT INTO streams (stream_uuid, stream_version)
    SELECT 'stream-' || n, 2
    FROM generate_series(1, #{div(positions, 2)}) AS n
    """)

    run.("""
    CREATE TEMPORARY TABLE seeded_types AS
    SELECT
      n AS position,
      CASE
        WHEN n <= #{facts} THEN 'IndexFact'
        ELSE (ARRAY['Registered', 'Released', 'Thing'])[n % 3 + 1]
      END AS event_type
    FROM generate_series(1, #{positions}) AS n
    """)

    run.("""
    INSERT INTO events (event_id, event_type, data, metadata)
    SELECT md5('event-' || position)::uuid, event_type, '{}'::text::bytea, '{}'::text::bytea
    FROM seeded_types
    """)

    run.("""
    INSERT INTO stream_events
      (event_id, stream_id, stream_version, original_stream_id, original_stream_version)
    SELECT
      md5('event-' || n)::uuid,
      target.stream_id,
      target.stream_version,
      s.stream_id,
      (n - 1) % 2 + 1
    FROM generate_series(1, #{positions}) AS n
    JOIN streams s ON s.stream_uuid = 'stream-' || ((n - 1) / 2 + 1)
    CROSS JOIN LATERAL (
      VALUES (s.stream_id, ((n - 1) % 2 + 1)::bigint), (0::bigint, n::bigint)
    ) AS target (stream_id, stream_version)
    """)

    run.("UPDATE streams SET stream_version = #{positions} WHERE stream_id = 0")

    run.(
      "INSERT INTO event_types (event_type, position) SELECT event_type, position FROM seeded_types"
    )

    run.("""
    INSERT INTO event_tags (position, tag, event_type)
    SELECT t.position, tag.tag, t.event_type
    FROM seeded_types t
    CROSS JOIN LATERAL (
      SELECT unnest(
        CASE
          WHEN t.position <= #{facts} THEN
            ARRAY['tag_index:fact', 'tag_index_state:f' || t.position || ':-:enabled']
          ELSE
            ARRAY[
              'command:c' || t.position / 3,
              'email:fp:d' || t.position,
              'user:u' || t.position / 2
            ]
        END
      ) AS tag
    ) AS tag
    """)

    run.("DROP TABLE seeded_types")

    for table <- ["streams", "events", "stream_events", "event_tags", "event_types"] do
      run.("ANALYZE #{table}")
    end

    start_supervised!(TestEventStore)

    [plan_conn: conn]
  end

  # A decision reads its rule, its own command and the index facts; a rule, without a command.
  defp small_store_read(:decision) do
    {[
       [types: ["Registered"], tags: ["email:fp:dnew"]],
       [tags: ["command:cnew"]],
       [tags: ["tag_index:fact"]]
     ], "command:cnew", [1, 2]}
  end

  defp small_store_read(:rule) do
    {[[types: ["Registered"], tags: ["email:fp:dnew"]], [tags: ["tag_index:fact"]]], nil, [1]}
  end

  defp explain(
         context,
         items,
         direction,
         command_tag,
         tag_items,
         positioned \\ [],
         counter \\ false,
         narrow \\ nil,
         verbose \\ false,
         bounded \\ false
       ) do
    %{plan_conn: conn, schema: schema} = context

    %Query{} = query = compile(items)

    {fetch, wide_types} =
      case narrow do
        nil -> {nil, []}
        {fetch, wide_types} -> {fetch, [wide_types]}
      end

    # Through `apply/3` when bounded, so this file compiles against a reader with no bounded
    # form.
    statement =
      if bounded do
        Reader.Query
        |> apply(:read_query_statement, [
          schema,
          direction,
          positioned != [],
          counter,
          fetch,
          true
        ])
        |> IO.iodata_to_binary()
      else
        schema
        |> Reader.Query.read_query_statement(direction, positioned != [], counter, fetch)
        |> IO.iodata_to_binary()
      end

    bound = if direction == :forward, do: 0, else: 9_223_372_036_854_775_807

    params = [
      query.probe_items,
      query.probe_tags,
      query.probe_types,
      query.rest_items,
      query.rest_tags,
      bound,
      @count,
      command_tag,
      tag_items,
      [],
      []
    ]

    params = if positioned == [], do: params, else: params ++ [positioned]
    params = params ++ wide_types

    %Postgrex.Result{rows: [[[%{"Plan" => plan}]]]} =
      Postgrex.query!(conn, explain_prefix(verbose) <> statement, params)

    plan
  end

  # The paged fold's positions read, with the positioned read's parameters: the eleven, then
  # the position items. VERBOSE, so `assert_no_wide_sort/2` and `assert_reads_no_event/2` see
  # each node's output.
  defp explain_positions(
         context,
         items,
         direction,
         command_tag,
         tag_items,
         position_items,
         counter
       ) do
    %{plan_conn: conn, schema: schema} = context

    %Query{} = query = compile(items)

    statement =
      schema
      |> Reader.Query.read_positions_statement(direction, counter)
      |> IO.iodata_to_binary()

    bound = if direction == :forward, do: 0, else: 9_223_372_036_854_775_807

    params = [
      query.probe_items,
      query.probe_tags,
      query.probe_types,
      query.rest_items,
      query.rest_tags,
      bound,
      @count,
      command_tag,
      tag_items,
      [],
      [],
      position_items
    ]

    %Postgrex.Result{rows: [[[%{"Plan" => plan}]]]} =
      Postgrex.query!(conn, explain_prefix(true) <> statement, params)

    plan
  end

  # A paged fold's page of `positions`, fetched in full when `narrow` is nil, or narrow with
  # one wide type.
  defp explain_bodies(%{plan_conn: conn, schema: schema}, positions, narrow) do
    statement = schema |> Statements.read_bodies(narrow) |> IO.iodata_to_binary()
    params = if narrow, do: [positions, ["type-1"]], else: [positions]

    %Postgrex.Result{rows: [[[%{"Plan" => plan}]]]} =
      Postgrex.query!(conn, explain_prefix(true) <> statement, params)

    plan
  end

  defp explain_prefix(true), do: "EXPLAIN (VERBOSE, FORMAT JSON) "
  defp explain_prefix(false), do: "EXPLAIN (FORMAT JSON) "

  defp compile(items) do
    {:ok, %Query{} = query} = Query.compile(items)

    query
  end

  defp nodes(%{"Plans" => plans} = node), do: [node | Enum.flat_map(plans, &nodes/1)]
  defp nodes(node), do: [node]

  defp nodes_outside_subplans(%{"Plans" => plans} = node) do
    [
      node
      | plans
        |> Enum.reject(&(&1["Parent Relationship"] == "SubPlan"))
        |> Enum.flat_map(&nodes_outside_subplans/1)
    ]
  end

  defp nodes_outside_subplans(node), do: [node]

  # `tables` nil means every table.
  defp assert_no_seq_scan(plan, tables \\ nil) do
    scans = for %{"Node Type" => "Seq Scan"} = node <- nodes(plan), do: node["Relation Name"]
    scans = if tables, do: Enum.filter(scans, &(&1 in tables)), else: scans

    assert scans == [], "sequential scans of: #{inspect(scans)}\n#{summary(plan)}"
  end

  # An index scan of `index`, with a condition on `column`, so an index walked end to end
  # for its order does not count.
  defp assert_index_on(plan, index, column) do
    conditions =
      for %{"Index Name" => ^index} = node <- nodes(plan), do: node["Index Cond"] || ""

    assert Enum.any?(conditions, &(&1 =~ "#{column} =")),
           "no condition on #{column} in #{index}: #{inspect(conditions)}\n#{summary(plan)}"
  end

  # The fetch: one probe of `ix_stream_events` per hit, by the hit's position. In the
  # `position_items` form the bare check probes the same index by the same position, in a
  # subplan, so `:outside_subplans` looks only at the fetch's own nodes.
  defp assert_fetch_probe(plan, scope \\ :all) do
    candidates = if scope == :all, do: nodes(plan), else: nodes_outside_subplans(plan)

    conditions =
      for %{"Index Name" => "ix_stream_events"} = node <- candidates,
          do: node["Index Cond"] || ""

    assert Enum.any?(conditions, &(&1 =~ ~r/stream_version = (hits|keyed)(_\d+)?\."position"/)),
           "no per-hit fetch: #{inspect(conditions)}\n#{summary(plan)}"
  end

  # The positions' grouping: `grouped` in the positioned form, `hits` in the plain one. The
  # plain form's `hit_tags` may still hash the positions it reads tags for, for its `IN`; that
  # aggregates no array.
  defp assert_sorted_grouping(plan, positioned, label) do
    cte = if positioned == [], do: "CTE hits", else: "CTE grouped"

    assert [grouping] = for(%{"Subplan Name" => ^cte} = node <- nodes(plan), do: node),
           label <> "\n" <> summary(plan)

    strategies = for %{"Node Type" => "Aggregate"} = node <- nodes(grouping), do: node["Strategy"]

    assert "Sorted" in strategies and "Hashed" not in strategies,
           label <> " " <> inspect(strategies) <> "\n" <> summary(plan)
  end

  # Every probe of the grouping (a scan of `event_tags`, `event_types` or `stream_events`
  # outside an init plan) sits under one `Result` whose one-time filter tests an init plan that
  # scans `head`. So `head` is read, and `read_at` taken, before the first probe.
  defp assert_head_gates_probes(plan, positioned, label) do
    cte = if positioned == [], do: "CTE hits", else: "CTE grouped"

    assert [grouping] = for(%{"Subplan Name" => ^cte} = node <- nodes(plan), do: node),
           label <> "\n" <> summary(plan)

    head_plans =
      for %{"Parent Relationship" => "InitPlan", "Subplan Name" => name} = node <-
            nodes(grouping),
          Enum.any?(nodes(node), &(&1["CTE Name"] == "head")),
          do: name

    gates =
      for %{"One-Time Filter" => filter} = node <- nodes(grouping),
          Enum.any?(head_plans, &String.contains?(filter, "(" <> &1 <> ")")),
          do: node

    assert [gate] = gates, label <> " " <> inspect(head_plans) <> "\n" <> summary(plan)

    # A subplan of the gate itself runs with its filter, maybe before `head` is read, so only
    # the gate's input counts as gated; the grouping's inventory keeps every subplan.
    probes = grouping |> nodes_outside_init_plans() |> Enum.filter(&probe?/1)

    gated =
      for input <- gate["Plans"] || [],
          input["Parent Relationship"] not in ["InitPlan", "SubPlan"],
          node <- nodes_outside_init_plans(input),
          probe?(node),
          do: node

    assert probes != [] and probes == gated, label <> "\n" <> summary(plan)
  end

  defp nodes_outside_init_plans(%{"Plans" => plans} = node) do
    [
      node
      | plans
        |> Enum.reject(&(&1["Parent Relationship"] == "InitPlan"))
        |> Enum.flat_map(&nodes_outside_init_plans/1)
    ]
  end

  defp nodes_outside_init_plans(node), do: [node]

  defp probe?(node),
    do: node["Relation Name"] in ["event_tags", "event_types", "stream_events"]

  # A merge only needs each arm ordered, so a sort over the fetched rows could still feed one.
  # No sort or incremental sort may output an event's body, or read `events` beneath it: the
  # narrow rows are sorted, and the wide ones are fetched in their order. The plan is VERBOSE,
  # so each node lists its output columns.
  defp assert_no_wide_sort(plan, label) do
    wide = ~r/\.(data|metadata|created_at|correlation_id|causation_id)$/

    wide_sorts =
      for %{"Node Type" => type} = node <- nodes(plan),
          type in ["Sort", "Incremental Sort"],
          Enum.any?(node["Output"] || [], &(&1 =~ wide)) or
            Enum.any?(nodes(node), &(&1["Relation Name"] == "events")),
          do: {type, node["Output"]}

    assert wide_sorts == [], label <> " " <> inspect(wide_sorts) <> "\n" <> summary(plan)
  end

  # The positions read fetches no event: no node reads `events`.
  defp assert_reads_no_event(plan, label) do
    reads = for %{"Relation Name" => "events"} = node <- nodes(plan), do: node["Node Type"]

    assert reads == [], label <> " " <> inspect(reads) <> "\n" <> summary(plan)
  end

  # A page's fetch: `stream_events` is read only through `ix_stream_events`, each probe by
  # `$all`'s stream and the position, as an index scan or a bitmap heap scan over one.
  defp assert_page_probe(plan, label) do
    reads =
      for %{"Relation Name" => "stream_events"} = node <- nodes(plan), do: node["Node Type"]

    conditions =
      for %{"Index Name" => "ix_stream_events"} = node <- nodes(plan),
          do: node["Index Cond"] || ""

    assert reads != [] and
             Enum.all?(reads, &(&1 in ["Index Scan", "Index Only Scan", "Bitmap Heap Scan"])) and
             conditions != [] and
             Enum.all?(
               conditions,
               &(&1 =~ "stream_id = 0" and &1 =~ ~r/stream_version = p\."position"/)
             ),
           label <>
             " no per-position fetch: " <>
             inspect({reads, conditions}) <> "\n" <> summary(plan)
  end

  # The tags of 2,000 facts are 2,000 rows. Joined as `hit_tags` by a nested loop on a join
  # filter, they are scanned once per hit, which is quadratic: the positioned form reads them per
  # hit instead, and no join filter names `hit_tags`.
  defp assert_hit_tags_joined_once(plan) do
    filters =
      for %{"Join Filter" => filter} <- nodes(plan), filter =~ "hit_tags", do: filter

    assert filters == [], "hit_tags joined per row: #{inspect(filters)}\n#{summary(plan)}"
  end

  # A bare hit's check, in place of the fetch: a subplan probing `ix_stream_events` per bare
  # hit, by its position.
  defp assert_bare_check(plan) do
    checks =
      for %{"Parent Relationship" => "SubPlan"} = subplan <- nodes(plan),
          %{"Index Name" => "ix_stream_events"} = node <- nodes(subplan),
          do: node["Index Cond"] || ""

    assert Enum.any?(checks, &(&1 =~ ~r/stream_version = (hits|keyed)(_\d+)?\."position"/)),
           "no per-hit bare check: #{inspect(checks)}\n#{summary(plan)}"
  end

  # The fetch stage probes `ix_stream_events` too, by the hit's position. This is the fragment's
  # own check, a subplan probing per row, by the position of the row being tested.
  defp assert_live_event_check(plan) do
    checks =
      for %{"Parent Relationship" => "SubPlan"} = subplan <- nodes(plan),
          %{"Index Name" => "ix_stream_events"} = node <- nodes(subplan),
          do: node["Index Cond"] || ""

    assert Enum.any?(checks, &(&1 =~ ~r/stream_version = [te]1(_\d+)?\."position"/)),
           "no per-row live-event check: #{inspect(checks)}\n#{summary(plan)}"
  end

  defp summary(plan) do
    plan
    |> nodes()
    |> Enum.map_join("\n", fn node ->
      inspect(
        Map.take(node, [
          "Node Type",
          "Parent Relationship",
          "Relation Name",
          "Index Name",
          "Index Cond",
          "Filter"
        ])
      )
    end)
  end

  defp array(values, type) do
    literals = Enum.map_join(values, ", ", &literal/1)

    "ARRAY[#{literals}]::#{type}[]"
  end

  defp literal(nil), do: "NULL"
  defp literal(value) when is_integer(value), do: Integer.to_string(value)
  defp literal(value) when is_binary(value), do: "'#{value}'"

  defp fragment(items, tags, types, rest_items, rest_tags, after_position) do
    IO.iodata_to_binary(
      Statements.query_positions(
        "",
        items,
        tags,
        types,
        rest_items,
        rest_tags,
        "#{after_position} + 1",
        "1",
        ">=",
        "ASC"
      )
    )
  end

  # Built like `append_events_v5`: no schema in its text, and the `search_path` set on entry.
  defp condition_function do
    """
    CREATE FUNCTION pg_temp.conflicts(
      p_schema text,
      p_probe_items bigint[],
      p_probe_tags text[],
      p_probe_types text[],
      p_rest_items bigint[],
      p_rest_tags text[],
      p_after bigint
    ) RETURNS boolean LANGUAGE plpgsql SET search_path TO pg_catalog, pg_temp AS $fn$
    DECLARE
      v_conflict boolean;
    BEGIN
      PERFORM set_config('search_path', quote_ident(p_schema) || ', pg_temp', true);

      SELECT EXISTS (
        #{fragment("p_probe_items", "p_probe_tags", "p_probe_types", "p_rest_items", "p_rest_tags", "p_after")}
      ) INTO v_conflict;

      RETURN v_conflict;
    END;
    $fn$
    """
  end

  defp conflicts?(session, %Query{} = query, after_position, %{schema: schema}) do
    %Postgrex.Result{rows: [[conflict]]} =
      Postgrex.query!(
        session,
        """
        SELECT pg_temp.conflicts(
          $1, $2::bigint[], $3::text[], $4::text[], $5::bigint[], $6::text[], $7
        )
        """,
        [
          schema,
          query.probe_items,
          query.probe_tags,
          query.probe_types,
          query.rest_items,
          query.rest_tags,
          after_position
        ]
      )

    conflict
  end

  defp event(event_type, tags) do
    %EventData{event_type: event_type, data: %{"key" => "value"}, metadata: %{}, tags: tags}
  end
end
