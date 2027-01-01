defmodule Decree.Store.Storage.ReadPositionsTest do
  # A paged fold's store reads. `read_query/2`'s internal `positions_only:` answers the
  # positioned read with no event: its positions, items, stamps and tags, and the bodied
  # positions in order. `read_bodies/2` answers the events at given positions, as the
  # positioned read fetches them. `read_transaction/2` runs them in one `REPEATABLE READ, READ
  # ONLY` transaction on the store's own pool. Each is internal, and called here through
  # `apply/3`, so this file compiles against a store without them.
  use Decree.Store.StorageCase

  alias Decree.Store.{EventData, LockSession, ReadResult, RecordedEvent, TagIndex}
  alias Decree.Store.{UnknownEventTypeError}
  alias Decree.Store.Storage.Reader
  alias Decree.Store.Streams.Stream
  alias Decree.UUID
  alias TestEventStore, as: EventStore

  @deletable [
    stream_prefixes: ["XPost-"],
    event_types: ["captured"],
    tag_kinds: ["content_ref"]
  ]

  @fact TagIndex.fact_tag()
  @command "command:c1"

  # The decision's own item, the command item and the index item, as a dispatch lays them out.
  @items [[tags: ["order:1"]], [tags: [@command]], [tags: [@fact]]]
  @positioned [command_tag: @command, tag_items: [1, 2], position_items: [2]]

  defmodule KnownSerializer do
    @behaviour Decree.Store.Serializer

    def serialize(nil), do: nil
    def serialize(term), do: Jason.encode!(term)

    def deserialize(nil, _config), do: :null_metadata
    def deserialize(binary, _config), do: Jason.decode!(binary)

    def known_type?(type), do: type != "unknown"
  end

  setup %{postgrex_config: postgrex_config} do
    stop_supervised!(TestEventStore)

    start_supervised!(
      {TestEventStore,
       deletable: @deletable, enable_hard_deletes: true, serializer: KnownSerializer}
    )

    # Facts interleaved with business events, command matches, a deletable type and kind and an
    # unrelated event, as `read_query_narrow_test.exs` seeds them.
    append("facts", [fact("a")])
    append("one", [event("placed", ["order:1"]), event("paid", ["order:1", "tenant:a"])])
    append("facts", [event("fact", [@fact, "tag_index_state:b:-:enabled", "order:1"])])

    append("one", [
      event("placed", [@command, "order:1"]),
      event("noted", [@command, "content_ref:z"])
    ])

    append("XPost-1", [event("captured", ["order:1", "content_ref:x", @command])])
    append("facts", [fact("c"), fact("d")])
    append("two", [event("placed", ["order:1", "content_ref:y", "tenant:b"])])
    append("other", [event("placed", ["order:2"])])
    append("two", for(_ <- 1..3, do: event("paid", ["order:1"])))
    append("three", [%EventData{event("paid", ["order:1"]) | metadata: nil}])

    [observer: LockSession.connect(postgrex_config)]
  end

  describe "a positions read" do
    test "answers the positioned read's head, matches, stamps, tags and counter, and no event" do
      for direction <- [:forward, :backward], count <- [100, 3, 0], counter <- [false, true] do
        assert_positions(direction: direction, count: count, deletion_counter: counter)
      end
    end

    test "answers the positioned read from a position" do
      for {direction, from} <- [forward: 4, backward: 12] do
        assert_positions(direction: direction, from: from)
      end
    end

    test "drops a hit whose `$all` row has no original stream, as the positioned read does",
         %{observer: observer, schema: schema} do
      orphan(observer, schema, [2, 4, 8])

      for direction <- [:forward, :backward] do
        positions = assert_positions(direction: direction)

        refute Enum.any?(positions, &(&1 in [2, 4]))
      end
    end

    test "answers the head alone on an empty match" do
      items = [[tags: ["order:none"]], [tags: ["command:none"]], [tags: ["tag_index:none"]]]
      opts = [command_tag: "command:none", tag_items: [1, 2], position_items: [2]]

      {:ok, %ReadResult{} = answer} = EventStore.read_query(items, [positions_only: true] ++ opts)

      assert answer.events == []
      assert Map.fetch!(answer, :positions) == []
      assert answer.after == 15
    end

    test "deserializes nothing, so an unknown type at a bodied position does not raise" do
      append("four", [event("unknown", ["order:1"])])

      assert_raise UnknownEventTypeError, fn -> EventStore.read_query(@items, @positioned) end

      {:ok, %ReadResult{} = answer} =
        EventStore.read_query(@items, [positions_only: true] ++ @positioned)

      assert 16 in Map.fetch!(answer, :positions)
    end

    test "is a statement of the store's schema only" do
      for direction <- [:forward, :backward], counter <- [false, true] do
        rendered =
          Reader.Query
          |> apply(:read_positions_statement, ["custom_schema", direction, counter])
          |> IO.iodata_to_binary()

        assert rendered =~ ~s("custom_schema".stream_events)
        assert rendered =~ ~s("custom_schema".event_tags)
        refute rendered =~ "public"
      end
    end
  end

  # A decision's whole read (sparklespace#11193). `read_query/2`'s internal `bounded:` is the
  # positioned read while its bodied matches stay under `count`, and, in the same statement,
  # the positions read once they reach it.
  describe "a bounded read" do
    test "under its count answers the positioned read" do
      for direction <- [:forward, :backward], counter <- [false, true] do
        opts = [direction: direction, count: 100, deletion_counter: counter] ++ @positioned
        {:ok, %ReadResult{} = released} = EventStore.read_query(@items, opts)
        {:ok, %ReadResult{} = bounded} = EventStore.read_query(@items, [bounded: true] ++ opts)

        assert released.events != []
        assert %ReadResult{bounded | read_at: nil} == %ReadResult{released | read_at: nil}
        assert Map.get(bounded, :positions) == nil

        # One more than its bodied matches is still under it.
        n = length(released.events)
        opts = Keyword.put(opts, :count, n + 1)
        {:ok, %ReadResult{} = one_more} = EventStore.read_query(@items, [bounded: true] ++ opts)

        assert one_more.events == released.events
        assert Map.get(one_more, :positions) == nil
      end
    end

    test "at its count answers the positions read, with no event" do
      {:ok, %ReadResult{events: events}} = EventStore.read_query(@items, @positioned)
      n = length(events)

      for direction <- [:forward, :backward], counter <- [false, true], count <- [n, 3, 1] do
        opts = [direction: direction, count: count, deletion_counter: counter] ++ @positioned
        assert_cut(opts)
      end
    end

    test "at its count deserializes nothing, so an unknown type at a bodied position does not raise" do
      append("four", [event("unknown", ["order:1"])])

      assert_raise UnknownEventTypeError, fn -> EventStore.read_query(@items, @positioned) end

      {:ok, %ReadResult{} = positions} =
        EventStore.read_query(@items, [positions_only: true] ++ @positioned)

      count = length(Map.fetch!(positions, :positions))

      {:ok, %ReadResult{} = cut} =
        EventStore.read_query(@items, [bounded: true, count: count] ++ @positioned)

      assert cut.events == []
      assert 16 in Map.fetch!(cut, :positions)
    end

    test "at its count drops a hit whose `$all` row has no original stream, as the positions read does",
         %{observer: observer, schema: schema} do
      {:ok, %ReadResult{events: events}} = EventStore.read_query(@items, @positioned)
      n = length(events)

      orphan(observer, schema, [2, 4, 8])

      for direction <- [:forward, :backward] do
        positions = assert_cut(direction: direction, count: n)

        refute Enum.any?(positions, &(&1 in [2, 4]))
      end
    end

    test "answers the head alone on an empty match" do
      items = [[tags: ["order:none"]], [tags: ["command:none"]], [tags: ["tag_index:none"]]]
      opts = [command_tag: "command:none", tag_items: [1, 2], position_items: [2]]

      {:ok, %ReadResult{} = answer} = EventStore.read_query(items, [bounded: true] ++ opts)

      assert answer.events == []
      assert Map.get(answer, :positions) == nil
      assert answer.after == 15
    end

    test "is a statement of the store's schema only" do
      for direction <- [:forward, :backward], counter <- [false, true], stream <- [nil, true] do
        narrow = if stream, do: :with_stream

        rendered =
          Reader.Query
          |> apply(:read_query_statement, [
            "custom_schema",
            direction,
            true,
            counter,
            narrow,
            true
          ])
          |> IO.iodata_to_binary()

        assert rendered =~ "cut AS MATERIALIZED"
        assert rendered =~ ~s("custom_schema".stream_events)
        assert rendered =~ ~s("custom_schema".event_tags)
        refute rendered =~ "public"
      end
    end

    test "renders the released statement without `bounded`" do
      for direction <- [:forward, :backward],
          positioned <- [false, true],
          counter <- [false, true] do
        released = Reader.Query.read_query_statement("public", direction, positioned, counter)

        off =
          apply(Reader.Query, :read_query_statement, [
            "public",
            direction,
            positioned,
            counter,
            nil,
            false
          ])

        assert IO.iodata_to_binary(off) == IO.iodata_to_binary(released)
        refute IO.iodata_to_binary(off) =~ "cut"
      end
    end

    test "raises without `position_items`, before any statement" do
      assert_raise ArgumentError, ~r/`:bounded` with `:position_items`/, fn ->
        EventStore.read_query(@items, bounded: true, command_tag: @command, tag_items: [1, 2])
      end
    end
  end

  describe "a store whose configuration names `bounded:`" do
    test "reads every event: only the call's own option bounds the read" do
      opts = [count: 1] ++ @positioned
      {:ok, %ReadResult{} = released} = EventStore.read_query(@items, opts)

      stop_supervised!(TestEventStore)

      start_supervised!(
        {TestEventStore,
         deletable: @deletable,
         enable_hard_deletes: true,
         serializer: KnownSerializer,
         bounded: true}
      )

      {:ok, %ReadResult{} = full} = EventStore.read_query(@items, opts)

      assert %ReadResult{full | read_at: nil} == %ReadResult{released | read_at: nil}
      assert full.events != []
    end
  end

  describe "a store whose configuration names `positions_only:`" do
    test "reads every event: only the call's own option reads positions only" do
      {:ok, %ReadResult{} = released} = EventStore.read_query(@items, @positioned)

      stop_supervised!(TestEventStore)

      start_supervised!(
        {TestEventStore,
         deletable: @deletable,
         enable_hard_deletes: true,
         serializer: KnownSerializer,
         positions_only: true}
      )

      {:ok, %ReadResult{} = full} = EventStore.read_query(@items, @positioned)

      assert %ReadResult{full | read_at: nil} == %ReadResult{released | read_at: nil}
      assert full.events != []
    end
  end

  describe "a body read" do
    test "answers the positioned read's events at the positions asked, in their order" do
      {:ok, %ReadResult{events: events}} = EventStore.read_query(@items, @positioned)
      positions = Enum.map(events, & &1.event_number)

      assert {:ok, ^events} = read_bodies(positions)
      assert {:ok, reversed} = read_bodies(Enum.reverse(positions))
      assert reversed == Enum.reverse(events)

      # A position with no event is absent, and the order of the rest kept.
      assert {:ok, [%RecordedEvent{event_number: 2}, %RecordedEvent{event_number: 7}]} =
               read_bodies([2, 99, 7])

      assert {:ok, []} = read_bodies([])
    end

    test "fetches narrow as the positioned read's narrow fetch does" do
      for stream <- [true, false], wide <- [[], ["paid"], ["placed", "paid", "noted"]] do
        narrow = [stream: stream, wide_types: wide]

        {:ok, %ReadResult{events: events}} =
          EventStore.read_query(@items, [narrow: narrow] ++ @positioned)

        positions = Enum.map(events, & &1.event_number)

        assert {:ok, ^events} = read_bodies(positions, narrow: narrow)
      end
    end

    test "raises on an unknown type, as the positioned read does" do
      append("four", [event("unknown", ["order:1"])])

      released = assert_raise(UnknownEventTypeError, fn -> read_bodies([2, 16]) end)
      assert %UnknownEventTypeError{type: "unknown", event_number: 16} = released
    end

    test "refuses a position that is not a non-negative bigint, and sends nothing" do
      for positions <- [[-1], [:a], [1 | 2], [9_223_372_036_854_775_808]] do
        assert {:error, :invalid_positions} = read_bodies(positions)
      end
    end

    test "takes `narrow:` from the call alone, never from the store's configuration" do
      {:ok, %ReadResult{events: events}} = EventStore.read_query(@items, @positioned)
      positions = Enum.map(events, & &1.event_number)

      stop_supervised!(TestEventStore)

      start_supervised!(
        {TestEventStore,
         deletable: @deletable,
         enable_hard_deletes: true,
         serializer: KnownSerializer,
         narrow: [stream: false, wide_types: []]}
      )

      assert {:ok, ^events} = read_bodies(positions)
    end
  end

  describe "a read transaction" do
    test "runs its function in one REPEATABLE READ, READ ONLY transaction" do
      answer =
        read_transaction(fn opts ->
          conn = Keyword.fetch!(opts, :conn)

          {show(conn, "transaction_isolation"), show(conn, "transaction_read_only"),
           EventStore.read_query(@items, [positions_only: true] ++ @positioned ++ opts)}
        end)

      assert {"repeatable read", "on", {:ok, %ReadResult{}}} = answer
    end

    test "reads every page under the snapshot its first read took", %{observer: observer} do
      answer =
        read_transaction(fn opts ->
          {:ok, %ReadResult{} = read} =
            EventStore.read_query(@items, [positions_only: true] ++ @positioned ++ opts)

          positions = Map.fetch!(read, :positions)

          # Another connection hard deletes a stream whose events the read matched.
          :ok = EventStore.delete_stream("two", :any_version, :hard, conn: observer)

          {positions, read_bodies(positions, opts)}
        end)

      {positions, {:ok, events}} = answer

      assert Enum.map(events, & &1.event_number) == positions
      assert Enum.any?(events, &(&1.stream_uuid == "two"))

      # Outside the transaction, the deleted stream's events are gone.
      assert {:ok, after_delete} = read_bodies(positions)
      refute Enum.any?(after_delete, &(&1.stream_uuid == "two"))
    end

    test "refuses a caller's `conn:` before any statement, so its transaction is left as it was",
         %{observer: observer} do
      test = self()

      {:ok, settings} =
        Postgrex.transaction(observer, fn tx ->
          assert_raise ArgumentError, ~r/`:conn`/, fn ->
            read_transaction(fn _opts -> send(test, :called) end, conn: tx)
          end

          {show(tx, "transaction_isolation"), show(tx, "transaction_read_only")}
        end)

      assert settings == {"read committed", "off"}
      refute_received :called
    end

    test "answers an error, and runs nothing, on a connection already in a transaction that has " <>
           "run a query",
         %{observer: observer} do
      test = self()

      {:error, :rollback} =
        Postgrex.transaction(observer, fn tx ->
          Postgrex.query!(tx, "SELECT 1", [])

          answer =
            apply(Stream, :read_transaction, [
              tx,
              fn _opts -> send(test, :called) end,
              [timeout: 15_000]
            ])

          send(test, {:answer, answer})
        end)

      assert_received {:answer, {:error, message}}
      assert message =~ "SET TRANSACTION ISOLATION LEVEL must be called before any query"
      refute_received :called
    end
  end

  # Reads the items positioned, and positions only, and asserts the second is the first with no
  # event, its bodied positions in order. Answers the positions.
  defp assert_positions(opts) do
    opts = opts ++ @positioned

    {:ok, %ReadResult{} = released} = EventStore.read_query(@items, opts)

    {:ok, %ReadResult{} = answer} = EventStore.read_query(@items, [positions_only: true] ++ opts)

    label = inspect(opts)
    positions = Map.fetch!(answer, :positions)

    assert answer.events == [], label
    assert positions == Enum.map(released.events, & &1.event_number), label

    assert Map.drop(answer, [:read_at, :events, :positions]) ==
             Map.drop(released, [:read_at, :events, :positions]),
           label

    assert Map.get(released, :positions) == nil, label

    positions
  end

  # Reads the items bounded at a count its bodied matches reach, and positions only, and
  # asserts the two answers are the same. Answers the positions.
  defp assert_cut(opts) do
    opts = opts ++ @positioned

    {:ok, %ReadResult{} = cut} = EventStore.read_query(@items, [bounded: true] ++ opts)

    {:ok, %ReadResult{} = positions} =
      EventStore.read_query(@items, [positions_only: true] ++ opts)

    label = inspect(opts)

    assert cut.events == [], label
    assert is_list(Map.fetch!(cut, :positions)), label
    assert %ReadResult{cut | read_at: nil} == %ReadResult{positions | read_at: nil}, label

    Map.fetch!(cut, :positions)
  end

  defp read_bodies(positions, opts \\ []),
    do: apply(EventStore, :read_bodies, [positions, opts])

  defp read_transaction(fun, opts \\ []),
    do: apply(EventStore, :read_transaction, [fun, opts])

  defp show(conn, setting) do
    %Postgrex.Result{rows: [[value]]} = Postgrex.query!(conn, "SHOW #{setting}", [])
    value
  end

  defp orphan(observer, schema, positions) do
    Postgrex.transaction(observer, fn tx ->
      # Replica mode fires no trigger, so the update is let through.
      Postgrex.query!(tx, "SET LOCAL session_replication_role = replica", [])

      Postgrex.query!(
        tx,
        ~s[UPDATE "#{schema}".stream_events SET original_stream_id = NULL ] <>
          "WHERE stream_id = 0 AND stream_version = ANY($1)",
        [positions]
      )
    end)
  end

  defp append(stream_uuid, events) do
    :ok = EventStore.append_to_stream(stream_uuid, :any_version, events)
  end

  defp fact(family), do: event("fact", [@fact, "tag_index_state:#{family}:-:enabled"])

  defp event(event_type, tags) do
    %EventData{
      event_type: event_type,
      data: %{"key" => event_type},
      metadata: %{"m" => "v"},
      correlation_id: UUID.uuid4(),
      causation_id: UUID.uuid4(),
      tags: tags
    }
  end
end
