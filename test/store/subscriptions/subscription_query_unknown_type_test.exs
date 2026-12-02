defmodule Decree.Store.Subscriptions.SubscriptionQueryUnknownTypeTest do
  use Decree.Store.StorageCase

  # A query subscription still holds before an event of a type this instance does not know
  # (sparkle-space/sparklespace#7804), though the type is not in its query
  # (sparkle-space/sparklespace#9636). Its catch-up read finds, in the same statement and
  # snapshot as its rows, the first position above its cursor of each stored type outside
  # the query, and holds at the first of a type its serializer does not know.
  #
  # As in `subscription_unknown_event_type_test.exs`, `:old_store` runs `DenyListSerializer`,
  # which does not know `NewReleaseEvent`, for an old pod, and `TestEventStore` a new one.

  import Decree.Store.SubscriptionHelpers, only: [wait_for_lock_pool: 1]

  alias Decree.Store.{
    DenyListSerializer,
    EventData,
    EventFactory,
    NewReleaseEvent,
    RecordedEvent,
    Storage,
    TcpProxy,
    UUID
  }

  alias Decree.Store.Sql.Statements
  alias Decree.Store.Streams.Stream
  alias Decree.Store.Subscriptions.{Subscription, SubscriptionFsm}

  @old :old_store
  @held [:decree, :store, :subscription, :held]
  @consumed "Elixir.Decree.Store.EventFactory.Event"
  @new_type "Elixir.Decree.Store.NewReleaseEvent"

  setup do
    DenyListSerializer.deny([@new_type])
    on_exit(fn -> DenyListSerializer.allow_all() end)

    start_supervised!({TestEventStore, name: @old, serializer: DenyListSerializer},
      id: :old_store
    )

    wait_for_lock_pool(@old)
    wait_for_lock_pool(TestEventStore)

    test = self()
    handler_id = {__MODULE__, make_ref()}

    :ok =
      :telemetry.attach(
        handler_id,
        @held,
        fn _event, _measurements, metadata, _config -> send(test, {:held, metadata}) end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    [subscription_name: UUID.uuid4()]
  end

  describe "a query subscription meeting a type it does not know, outside its query" do
    # Rolling-deploy case A of the design: a new pod appends a type only it knows. The old
    # pod's filtered subscription holds before it, as an unfiltered one does, and the new
    # pod, which consumes the type, delivers it.
    test "holds before it, and an instance that knows the type delivers it", %{
      conn: conn,
      subscription_name: name
    } do
      append_mixed()

      old_subscriber = forwarder(:old)
      old = subscribe(@old, name, old_subscriber, query: [@consumed])

      assert_receive {:old, {:events, [%RecordedEvent{event_number: 1}]}}, 5_000
      :ok = Subscription.ack(old, 1, old_subscriber)

      assert_receive {:old, {:subscription_lock_lost, ^old}}, 5_000

      assert_receive {:held, %{subscription_name: ^name, event_number: 2, event_type: @new_type}},
                     5_000

      refute_receive {:old, {:events, _events}}, 300
      assert %Storage.Subscription{last_seen: 1} = row(conn, name)

      new_subscriber = forwarder(:new)
      new = subscribe(TestEventStore, name, new_subscriber, query: [@consumed, @new_type])

      assert receive_and_ack(:new, new, new_subscriber, 2) == [2, 3]
    end
  end

  describe "the catch-up read" do
    # The design's section 3.3: a catalog of stored types read in one statement and the rows
    # in a second one miss a type first appended between the two. The read then has no hold
    # point, and its checkpoint would pass the event. The store's read takes the catalog in
    # the same statement, so in the same snapshot, as the rows.
    test "finds a type appended after a catalog read in a separate statement would have run", %{
      conn: conn,
      schema: schema
    } do
      :ok = TestEventStore.append_to_stream(UUID.uuid4(), 0, [known_event(1)])

      # The separate catalog read, before the new type is appended.
      stale_catalog = two_statement_catalog(conn, schema)
      refute @new_type in stale_catalog

      :ok = TestEventStore.append_to_stream(UUID.uuid4(), 0, [new_event(2), known_event(3)])

      # Its second statement then reads the rows: no unknown type to hold at, the bound passes 2.
      assert two_statement_rows(conn, schema, stale_catalog, [@consumed], 0) ==
               {[1, 3], nil}

      # It holds at 2, and its bound stops below it.
      assert {:ok, [%RecordedEvent{event_number: 1}], {2, @new_type, :unknown_type}, 1} =
               read(conn, schema, [@consumed], 0, 10)
    end

    test "is one statement, which reads the catalog with the rows", context do
      %{config: config, postgrex_config: postgrex_config, schema: schema} = context
      %{serializer: serializer, subscription_name: name} = context

      :ok = TestEventStore.append_to_stream(UUID.uuid4(), 0, [known_event(1), new_event(2)])

      proxy =
        start_supervised!(
          {TcpProxy,
           upstream: {Keyword.fetch!(config, :hostname), Keyword.fetch!(config, :port)},
           tap: self()}
        )

      tapped =
        start_supervised!(
          {Postgrex,
           Keyword.merge(postgrex_config,
             hostname: "127.0.0.1",
             port: TcpProxy.port(proxy),
             pool_size: 1
           )},
          id: :tapped
        )

      Postgrex.query!(tapped, "SELECT 1", [])

      fsm =
        "$all"
        |> SubscriptionFsm.new(name,
          conn: tapped,
          event_store: TestEventStore,
          schema: schema,
          serializer: serializer,
          buffer_size: 10,
          query: [@consumed]
        )
        |> SubscriptionFsm.connect_subscriber(self(), [])
        |> SubscriptionFsm.subscribe()

      assert %SubscriptionFsm{state: :request_catch_up} = fsm
      _subscribe = sent()

      _fsm = SubscriptionFsm.catch_up(fsm)

      assert [statement] = parsed(sent())
      assert statement == text(Statements.read_query_subscription(schema))
      assert statement =~ "WITH RECURSIVE"
      assert statement =~ ~s("#{schema}".event_types)
    end

    test "is cut at max_size before it reaches the unknown type, and holds on the next read", %{
      conn: conn,
      schema: schema
    } do
      :ok =
        TestEventStore.append_to_stream(UUID.uuid4(), 0, [
          known_event(1),
          known_event(2),
          new_event(3),
          known_event(4)
        ])

      assert {:ok, [%RecordedEvent{event_number: 1}, %RecordedEvent{event_number: 2}], nil, 2} =
               read(conn, schema, [@consumed], 0, 2)

      assert {:ok, [], {3, @new_type, :unknown_type}, 2} =
               read(conn, schema, [@consumed], 2, 2)
    end

    test "holds at the first unknown type, with the rows below it", %{
      conn: conn,
      schema: schema
    } do
      :ok =
        TestEventStore.append_to_stream(UUID.uuid4(), 0, [
          known_event(1),
          known_event(2),
          new_event(3),
          known_event(4)
        ])

      assert {:ok, [%RecordedEvent{event_number: 1}, %RecordedEvent{event_number: 2}],
              {3, @new_type, :unknown_type}, 2} = read(conn, schema, [@consumed], 0, 10)
    end

    # An `event_types` row whose `$all` row is gone (an old pod's hard delete, or a raw
    # delete outside the store) is no hold point: no event is there to hold before.
    test "skips an orphan event_types row of an unknown type", %{conn: conn, schema: schema} do
      stream_uuid = UUID.uuid4()

      :ok = TestEventStore.append_to_stream(stream_uuid, 0, [known_event(1)])
      :ok = TestEventStore.append_to_stream(UUID.uuid4(), 0, [known_event(2)])

      :ok =
        Stream.delete(conn, stream_uuid, :any_version, :hard,
          schema: schema,
          enable_hard_deletes: true
        )

      Postgrex.query!(
        conn,
        ~s|INSERT INTO "#{schema}".event_types (event_type, position) VALUES ($1, 1)|,
        [@new_type]
      )

      assert {:ok, [%RecordedEvent{event_number: 2}], nil, 2} =
               read(conn, schema, [@consumed], 0, 10)
    end
  end

  defp read(conn, schema, types, after_position, count) do
    Stream.read_query_forward_known(conn, types, after_position, count,
      schema: schema,
      serializer: DenyListSerializer
    )
  end

  # A model of the two-statement read the design rejects, for the test only: the catalog of
  # stored types in one statement ...
  defp two_statement_catalog(conn, schema) do
    %Postgrex.Result{rows: rows} =
      Postgrex.query!(conn, ~s(SELECT DISTINCT event_type FROM "#{schema}".event_types), [])

    List.flatten(rows)
  end

  # ... and the rows, with each outside type's first position, in a second: the positions it
  # reads and the hold point it finds.
  defp two_statement_rows(conn, schema, catalog, types, after_position) do
    %Postgrex.Result{rows: rows} =
      Postgrex.query!(
        conn,
        ~s|SELECT position FROM "#{schema}".event_types WHERE event_type = ANY($1) AND position > $2 ORDER BY position|,
        [types, after_position]
      )

    unknown =
      for type <- catalog -- types, not DenyListSerializer.known_type?(type) do
        %Postgrex.Result{rows: [[first]]} =
          Postgrex.query!(
            conn,
            ~s|SELECT min(position) FROM "#{schema}".event_types WHERE event_type = $1 AND position > $2|,
            [type, after_position]
          )

        {first, type}
      end

    hold = unknown |> Enum.reject(&is_nil(elem(&1, 0))) |> Enum.min(fn -> nil end)

    {List.flatten(rows), hold}
  end

  # [E1, E2 of the new type, E3] in one append.
  defp append_mixed do
    :ok =
      TestEventStore.append_to_stream(UUID.uuid4(), 0, [
        known_event(1),
        new_event(2),
        known_event(3)
      ])
  end

  defp known_event(number), do: EventFactory.create_event(nil, number)

  defp new_event(number) do
    %EventData{event_type: @new_type, data: %NewReleaseEvent{event: number}, metadata: %{}}
  end

  defp subscribe(event_store, name, subscriber, opts) do
    {:ok, subscription} =
      TestEventStore.subscribe_to_all_streams(
        name,
        subscriber,
        Keyword.merge([name: event_store, buffer_size: 10], opts)
      )

    tag = if event_store == @old, do: :old, else: :new

    assert_receive {^tag, {:subscribed, ^subscription}}, 5_000

    subscription
  end

  defp receive_and_ack(tag, subscription, subscriber, count, acc \\ [])

  defp receive_and_ack(_tag, _subscription, _subscriber, 0, acc), do: Enum.reverse(acc)

  defp receive_and_ack(tag, subscription, subscriber, count, acc) do
    assert_receive {^tag, {:events, events}}, 5_000

    numbers = Enum.map(events, & &1.event_number)

    :ok = Subscription.ack(subscription, List.last(numbers), subscriber)

    receive_and_ack(
      tag,
      subscription,
      subscriber,
      count - length(numbers),
      Enum.reverse(numbers, acc)
    )
  end

  defp row(conn, name) do
    {:ok, row} = Storage.Subscription.subscription(conn, "$all", name, schema: "public")

    row
  end

  # A process that forwards every message to the test as `{tag, message}`, so it can be a
  # subscriber of its own while the test reads what it is sent.
  defp forwarder(tag) do
    test = self()

    pid =
      spawn_link(fn ->
        loop = fn loop ->
          receive do
            message -> send(test, {tag, message})
          end

          loop.(loop)
        end

        loop.(loop)
      end)

    on_exit(fn -> Process.exit(pid, :kill) end)

    pid
  end

  # Everything the tapped connection sent since the last call.
  defp sent(acc \\ "") do
    receive do
      {:tcp_proxy_sent, data} -> sent(acc <> data)
    after
      100 -> acc
    end
  end

  # The query texts of the Parse messages in the frontend messages sent.
  defp parsed(<<?P, length::32, rest::binary>>) do
    body_length = length - 4
    <<body::binary-size(^body_length), rest::binary>> = rest
    [_name, query | _] = :binary.split(body, <<0>>, [:global])

    [query | parsed(rest)]
  end

  defp parsed(<<_type, length::32, rest::binary>>) do
    body_length = length - 4
    <<_body::binary-size(^body_length), rest::binary>> = rest

    parsed(rest)
  end

  defp parsed(<<>>), do: []

  defp text(iodata), do: IO.iodata_to_binary(iodata)
end
