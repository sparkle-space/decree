defmodule Decree.Store.Storage.ReadQueryNarrowTest do
  # `read_query/2`'s `narrow:` fetches every column only for an event of one of its
  # `wide_types`. Of every other event it fetches the id, the type and the data, and the
  # stream's uuid with `stream: true`; the rest comes back nil. Everything else the read answers
  # is the released read's. Without the option every statement is the released one, byte for
  # byte.
  use Decree.Store.StorageCase

  alias Decree.Store.{EventData, LockSession, ReadResult, RecordedEvent, TagIndex}
  alias Decree.Store.{UnknownEventTypeError}
  alias Decree.Store.Storage.Reader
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
  @plain [command_tag: @command, tag_items: [1, 2]]

  # Every narrow row has these as the released read has them.
  @kept [:event_number, :event_id, :event_type, :data]
  @dropped [:stream_version, :correlation_id, :causation_id, :metadata, :created_at]

  # None, some and all of the matched events' types.
  @wide [[], ["paid"], ["placed", "paid", "fact", "noted"]]

  # The sha256 of each render without `narrow:`, from `Reader.Query.read_query_statement/4`
  # with the schema "public", since the read sorts positions, not wide rows:
  # `{positioned, direction, counter}`.
  @released_renders %{
    {false, :forward, false} =>
      "abb63b3f6470793783ea3748c27494a6cb6a98eb83db44fd8d529579abde3275",
    {false, :forward, true} => "cc72410f1748785ec1780117e4c5945caab6dc586901b193a9dcaf00ab37ba22",
    {false, :backward, false} =>
      "d690f3e87dad753c64612a95e2057f407b097ad4a0171a91c0bd4516c326ef91",
    {false, :backward, true} =>
      "5c06bca90c4f10c5b26df48d2600a8f7893fe1992dc6535fd644a652388cb01e",
    {true, :forward, false} => "3e8da741c52877d5ed716841ca734dd3f5b8cd30d68123669e99418bdde436c8",
    {true, :forward, true} => "695c8ad56cfd227c4bc6ab6a0ffb550e5fd249bc13ea9fc13211c1c828245535",
    {true, :backward, false} =>
      "0a76f87845d0a90f6456ceda51786a6295196048ad9c94ca00cc41300e5c602a",
    {true, :backward, true} => "35272b02a7e2a8c4da170388f7a5e7404697d5e7fcb7601c9660b12238022497"
  }

  defmodule KnownSerializer do
    @behaviour Decree.Store.Serializer

    # A nil metadata is stored as NULL.
    def serialize(nil), do: nil
    def serialize(term), do: Jason.encode!(term)

    # The metadata of a row fetched in full is decoded as released, a NULL one included.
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

    # Facts interleaved with business events, command matches, a deletable type and kind, an
    # unrelated event and one with no metadata; every other event with ids and metadata, so
    # the columns a narrow row leaves out hold something.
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

  describe "a narrow read" do
    test "answers the released read, but for the columns a narrow row leaves out" do
      for form <- [@positioned, @plain],
          direction <- [:forward, :backward],
          count <- [100, 3],
          counter <- [false, true],
          stream <- [true, false],
          wide <- @wide do
        opts = [direction: direction, count: count, deletion_counter: counter] ++ form
        assert_narrow(@items, opts, stream: stream, wide_types: wide)
      end
    end

    test "answers the released read from a position" do
      for form <- [@positioned, @plain],
          {direction, from} <- [forward: 4, backward: 12],
          stream <- [true, false] do
        opts = [direction: direction, from: from] ++ form
        assert_narrow(@items, opts, stream: stream, wide_types: ["paid"])
      end
    end

    test "with no wide type leaves out every row's columns, and holds what it read" do
      # A fact only the index item matched is a position in the positioned form, and an event
      # in the plain one.
      for {form, positions} <- [
            {@positioned, [2, 3, 4, 5, 6, 7, 10, 12, 13, 14, 15]},
            {@plain, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 13, 14, 15]}
          ],
          stream <- [true, false] do
        released = assert_narrow(@items, form, stream: stream, wide_types: [])

        assert Enum.map(released.events, & &1.event_number) == positions

        # The premise: the released rows hold every column the narrow rows leave out.
        for %RecordedEvent{event_number: number} = event <- released.events, number != 15 do
          assert event.metadata == %{"m" => "v"}
          assert is_binary(event.correlation_id) and is_binary(event.causation_id)
          assert %DateTime{} = event.created_at
          assert is_integer(event.stream_version) and is_binary(event.stream_uuid)
        end
      end
    end

    test "decodes a wide row's metadata as released, a NULL one included" do
      for form <- [@positioned, @plain], stream <- [true, false] do
        released = assert_narrow(@items, form, stream: stream, wide_types: ["paid"])

        assert %RecordedEvent{metadata: :null_metadata} =
                 Enum.find(released.events, &(&1.event_number == 15))
      end
    end

    test "drops a hit whose `$all` row has no original stream, as the released read does",
         %{observer: observer, schema: schema} do
      orphan(observer, schema, [2, 4, 8])

      for form <- [@positioned, @plain],
          direction <- [:forward, :backward],
          stream <- [true, false],
          wide <- @wide do
        released =
          assert_narrow(@items, [direction: direction] ++ form, stream: stream, wide_types: wide)

        refute Enum.any?(released.events, &(&1.event_number in [2, 4]))
      end
    end

    test "raises on an unknown type, at the first one, as the released read does" do
      append("four", [event("unknown", ["order:1"]), event("unknown", ["order:1"])])

      for form <- [@positioned, @plain], stream <- [true, false], wide <- [[], ["unknown"]] do
        released =
          assert_raise(UnknownEventTypeError, fn -> EventStore.read_query(@items, form) end)

        narrow =
          assert_raise UnknownEventTypeError, fn ->
            EventStore.read_query(@items, [narrow: [stream: stream, wide_types: wide]] ++ form)
          end

        assert narrow == released
        assert %UnknownEventTypeError{type: "unknown", event_number: 16} = narrow
      end
    end

    test "is sent only as the option asks: the types are a parameter, the stream is in the text" do
      for positioned <- [false, true],
          direction <- [:forward, :backward],
          counter <- [false, true] do
        released = render(direction, positioned, counter)
        types = if positioned, do: "$13::text[]", else: "$12::text[]"

        for stream <- [true, false] do
          narrow = render(direction, positioned, counter, stream)

          assert narrow != released
          assert narrow =~ types
          refute narrow =~ if(positioned, do: "$12::text[]", else: "$13::text[]")
          assert narrow =~ "OFFSET 0"
        end

        with_stream = render(direction, positioned, counter, true)
        without_stream = render(direction, positioned, counter, false)

        assert with_stream =~ ~s(INNER JOIN "public".streams s)
        refute without_stream =~ ~s(INNER JOIN "public".streams s)
        assert without_stream =~ ~s(LEFT JOIN "public".streams s)
      end
    end

    test "refuses any other value, and sends nothing" do
      invalid = [
        nil,
        true,
        :with_stream,
        [],
        [stream: true],
        [wide_types: []],
        [stream: "true", wide_types: []],
        [stream: true, wide_types: nil],
        [stream: true, wide_types: [:paid]],
        [stream: true, wide_types: ["paid" | "noted"]],
        [stream: true, wide_types: [], other: 1],
        [stream: true, stream: false, wide_types: []],
        %{stream: true, wide_types: []}
      ]

      for narrow <- invalid, form <- [@positioned, @plain] do
        assert_raise ArgumentError, ~r/`:narrow`/, fn ->
          EventStore.read_query(@items, [narrow: narrow] ++ form)
        end
      end
    end

    test "takes its keys in any order" do
      {:ok, %ReadResult{} = one} =
        EventStore.read_query(@items, [narrow: [stream: false, wide_types: ["paid"]]] ++ @plain)

      {:ok, %ReadResult{} = other} =
        EventStore.read_query(@items, [narrow: [wide_types: ["paid"], stream: false]] ++ @plain)

      assert %ReadResult{one | read_at: nil} == %ReadResult{other | read_at: nil}
    end
  end

  describe "a store whose configuration names `narrow:`" do
    test "reads in full without the call's own, and as the call says with it" do
      call = [narrow: [stream: true, wide_types: ["paid"]]]

      {:ok, %ReadResult{} = released} = EventStore.read_query(@items, @plain)
      {:ok, %ReadResult{} = narrow} = EventStore.read_query(@items, call ++ @plain)

      stop_supervised!(TestEventStore)

      start_supervised!(
        {TestEventStore,
         deletable: @deletable,
         enable_hard_deletes: true,
         serializer: KnownSerializer,
         narrow: [stream: false, wide_types: []]}
      )

      # Only a call's own `narrow:` narrows.
      {:ok, %ReadResult{} = full} = EventStore.read_query(@items, @plain)
      assert %ReadResult{full | read_at: nil} == %ReadResult{released | read_at: nil}

      for %RecordedEvent{event_number: number} = event <- full.events, number != 15 do
        assert event.metadata == %{"m" => "v"}
        assert is_binary(event.correlation_id) and is_binary(event.causation_id)
        assert %DateTime{} = event.created_at
        assert is_integer(event.stream_version) and is_binary(event.stream_uuid)
      end

      {:ok, %ReadResult{} = called} = EventStore.read_query(@items, call ++ @plain)
      assert %ReadResult{called | read_at: nil} == %ReadResult{narrow | read_at: nil}
    end
  end

  describe "without the option" do
    test "every statement is the released one, byte for byte" do
      for {{positioned, direction, counter}, sha256} <- @released_renders do
        rendered = render(direction, positioned, counter)

        assert :sha256 |> :crypto.hash(rendered) |> Base.encode16(case: :lower) == sha256,
               inspect({positioned, direction, counter})
      end

      assert map_size(@released_renders) == 8
    end
  end

  # Reads the items released and narrow, and asserts the narrow answer is the released one but
  # for the columns a narrow row leaves out. Answers the released read.
  defp assert_narrow(items, opts, narrow) do
    {:ok, %ReadResult{} = released} = EventStore.read_query(items, opts)
    {:ok, %ReadResult{} = answer} = EventStore.read_query(items, [narrow: narrow] ++ opts)

    label = inspect({narrow, opts})
    wide = Keyword.fetch!(narrow, :wide_types)

    assert %ReadResult{answer | read_at: nil, events: nil} ==
             %ReadResult{released | read_at: nil, events: nil},
           label

    assert length(answer.events) == length(released.events), label

    for {%RecordedEvent{} = got, %RecordedEvent{} = want} <-
          Enum.zip(answer.events, released.events) do
      if want.event_type in wide do
        assert got == want, label
      else
        assert Map.take(got, @kept) == Map.take(want, @kept), label

        assert got.stream_uuid ==
                 if(Keyword.fetch!(narrow, :stream), do: want.stream_uuid, else: nil),
               label

        assert Enum.all?(@dropped, &is_nil(Map.fetch!(got, &1))), label
      end
    end

    released
  end

  defp render(direction, positioned, counter) do
    "public"
    |> Reader.Query.read_query_statement(direction, positioned, counter)
    |> IO.iodata_to_binary()
  end

  # Through `apply/3`, so this file compiles against a reader with no narrow form.
  defp render(direction, positioned, counter, stream) do
    narrow = if stream, do: :with_stream, else: :without_stream

    Reader.Query
    |> apply(:read_query_statement, ["public", direction, positioned, counter, narrow])
    |> IO.iodata_to_binary()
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
