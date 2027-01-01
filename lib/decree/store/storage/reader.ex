defmodule Decree.Store.Storage.Reader do
  @moduledoc false

  require Logger

  alias Decree.Store.{LogTerms, ReadResult, RecordedEvent, UUID}
  alias Decree.Store.Sql.Statements
  alias Decree.Store.Storage.Reader

  @all_stream_id 0

  @doc """
  Read events from a single stream forwards from the given starting version.
  """
  def read_forward(conn, stream_id, start_version, count, opts) do
    {correlation_id_type, opts} = Keyword.pop(opts, :correlation_id_type, "uuid")
    {causation_id_type, opts} = Keyword.pop(opts, :causation_id_type, "uuid")

    case Reader.Query.read_events_forward(conn, stream_id, start_version, count, opts) do
      {:ok, []} = reply -> reply
      {:ok, rows} -> map_rows_to_event_data(rows, correlation_id_type, causation_id_type)
      {:error, reason} -> failed_to_read(stream_id, reason)
    end
  end

  @doc """
  Read events from a single stream backwards from the given starting version.
  """
  def read_backward(conn, stream_id, start_version, count, opts) do
    {correlation_id_type, opts} = Keyword.pop(opts, :correlation_id_type, "uuid")
    {causation_id_type, opts} = Keyword.pop(opts, :causation_id_type, "uuid")

    case Reader.Query.read_events_backward(conn, stream_id, start_version, count, opts) do
      {:ok, []} = reply -> reply
      {:ok, rows} -> map_rows_to_event_data(rows, correlation_id_type, causation_id_type)
      {:error, reason} -> failed_to_read(stream_id, reason)
    end
  end

  @doc """
  Read the events matching a compiled query, with the `$all` head of the same snapshot, and
  the tags of the matches any of `tag_items` matched. A match only `opts`' `position_items`
  matched comes with no event. With `opts`' `deletion_counter: true`, the deletion counter of
  the same snapshot too. With `opts`' `narrow: {stream?, wide_types}`, an event of a type not
  in `wide_types` comes with its id, type and data, its stream's uuid only when `stream?`, and
  nil in every other field. With `opts`' `positions_only: true` and `position_items`, the
  same read with no event: `events` is `[]` and `positions` the matches that read answers
  with an event, in order. With `opts`' `bounded: true` and `position_items`, the same read,
  but when its bodied matches reach `count` it answers them as a positions read does, with no
  event, in the same statement: `positions` is then a list, and nil otherwise.
  """
  def read_query(conn, query, direction, bound, count, command_tag, tag_items, opts) do
    {correlation_id_type, opts} = Keyword.pop(opts, :correlation_id_type, "uuid")
    {causation_id_type, opts} = Keyword.pop(opts, :causation_id_type, "uuid")
    counter? = Keyword.get(opts, :deletion_counter, false)
    positions_only? = Keyword.get(opts, :positions_only, false)
    bounded? = Keyword.get(opts, :bounded, false) and not positions_only?
    position_items = Keyword.get(opts, :position_items, [])

    case Reader.Query.read_query(
           conn,
           query,
           direction,
           bound,
           count,
           command_tag,
           tag_items,
           opts
         ) do
      # The head comes from `$all`'s row, which every store has, so a read answers a row.
      {:ok, []} ->
        failed_to_read(@all_stream_id, :stream_not_found)

      # `cut`'s answer leads every row, ahead of the counter.
      {:ok, rows} when bounded? ->
        {cut?, rows} = take_counter(rows)
        {counter, rows} = if counter?, do: take_counter(rows), else: {nil, rows}

        result =
          if cut?,
            do: map_rows_to_cut(rows, position_items),
            else: map_rows_to_read_result(rows, correlation_id_type, causation_id_type)

        {:ok, if(counter?, do: %ReadResult{result | deletion_counter: counter}, else: result)}

      {:ok, rows} when counter? ->
        {counter, rows} = take_counter(rows)
        result = map_rows(rows, correlation_id_type, causation_id_type, positions_only?)

        {:ok, %ReadResult{result | deletion_counter: counter}}

      {:ok, rows} ->
        {:ok, map_rows(rows, correlation_id_type, causation_id_type, positions_only?)}

      {:error, reason} ->
        failed_to_read(@all_stream_id, reason)
    end
  end

  @doc """
  The catch-up read of a `$all` subscription with `query:`: `{:ok, head, events, outside}`,
  `$all`'s head, the events of the given stored types after `after_position`, at most `count`,
  and `outside`, `[{event_type, position}]`, the first position after `after_position` of
  each other stored type, read in one statement and so one snapshot.
  """
  def read_query_subscription(conn, types, after_position, count, opts) do
    {correlation_id_type, opts} = Keyword.pop(opts, :correlation_id_type, "uuid")
    {causation_id_type, opts} = Keyword.pop(opts, :causation_id_type, "uuid")

    case Reader.Query.read_query_subscription(conn, types, after_position, count, opts) do
      # The head comes from `$all`'s row, which every store has, so a read answers a row.
      {:ok, []} ->
        failed_to_read(@all_stream_id, :stream_not_found)

      {:ok, [[head | _row] | _rows] = rows} ->
        event_rows = for [_head | [_position, event_id | _] = event] <- rows, event_id, do: event

        outside =
          for [_head, position, nil, _uuid, _version, event_type | _] <- rows,
              is_binary(event_type),
              do: {event_type, position}

        events =
          Reader.EventAdapter.to_event_data(event_rows, correlation_id_type, causation_id_type)

        {:ok, head, events, outside}

      {:error, reason} ->
        failed_to_read(@all_stream_id, reason)
    end
  end

  @doc """
  Read the tags at the given positions, leaving out the given kinds and every tag of an event
  of the given types, as `%{position => [tag]}`. A position with no such row is absent.
  """
  def read_tags(conn, positions, tag_kinds, event_types, opts) do
    case Reader.Query.read_tags(conn, positions, tag_kinds, event_types, opts) do
      {:ok, rows} -> {:ok, Map.new(rows, fn [position, tags] -> {position, tags} end)}
      {:error, reason} -> failed_to_read(@all_stream_id, reason)
    end
  end

  @doc """
  The events at the given `$all` positions, in their order, a position with no event absent.
  With `opts`' `narrow:` each is fetched as a narrow `read_query/8` fetches it.
  """
  def read_bodies(conn, positions, opts) do
    {correlation_id_type, opts} = Keyword.pop(opts, :correlation_id_type, "uuid")
    {causation_id_type, opts} = Keyword.pop(opts, :causation_id_type, "uuid")

    case Reader.Query.read_bodies(conn, positions, opts) do
      {:ok, rows} -> map_rows_to_event_data(rows, correlation_id_type, causation_id_type)
      {:error, reason} -> failed_to_read(@all_stream_id, reason)
    end
  end

  defp map_rows_to_event_data(rows, correlation_id_type, causation_id_type) do
    {:ok, Reader.EventAdapter.to_event_data(rows, correlation_id_type, causation_id_type)}
  end

  # With the counter, every row starts with it, the same in each, ahead of the head.
  defp take_counter([[counter | _row] | _rows] = rows), do: {counter, Enum.map(rows, &tl/1)}

  defp map_rows(rows, correlation, causation, false),
    do: map_rows_to_read_result(rows, correlation, causation)

  defp map_rows(rows, _correlation, _causation, true), do: map_rows_to_positions(rows)

  # Rows are `[head, read_at, items, command_row_found, stamp, tags | event columns]`. An
  # empty match is one row with `nil` in every column after `read_at`, and `tags` is `nil` for
  # a match with no tag to answer. A bare match, one only `position_items` matched, has its
  # position and `nil` in every other event column, so it is a match with no event.
  defp map_rows_to_read_result([[head, read_at | _row] | _rows] = rows, correlation, causation) do
    matches = Enum.filter(rows, fn [_head, _read_at, items | _row] -> items end)

    event_rows =
      for [_head, _read_at, _items, _found, _stamp, _tags | [_position, event_id | _] = event] <-
            matches,
          event_id,
          do: event

    %ReadResult{
      events: Reader.EventAdapter.to_event_data(event_rows, correlation, causation),
      after: head,
      read_at: read_at,
      command_stamps:
        for [_head, _read_at, _items, true, stamp, _tags, position | _row] <- matches,
            into: %{} do
          {position, stamp}
        end,
      matched_items:
        for [_head, _read_at, items, _found, _stamp, _tags, position | _row] <- matches,
            into: %{} do
          {position, Enum.sort(items)}
        end,
      tags:
        for [_head, _read_at, _items, _found, _stamp, tags, position | _row] <- matches,
            is_list(tags),
            into: %{} do
          {position, tags}
        end
    }
  end

  # A bounded read whose bodied matches reached `count`: its rows are the read's with no event,
  # so a bodied match is one some item other than a position item matched.
  defp map_rows_to_cut([[head, read_at | _row] | _rows] = rows, position_items) do
    matches = Enum.filter(rows, fn [_head, _read_at, items | _row] -> items end)

    %ReadResult{
      events: [],
      after: head,
      read_at: read_at,
      command_stamps:
        for [_head, _read_at, _items, true, stamp, _tags, position | _row] <- matches,
            into: %{} do
          {position, stamp}
        end,
      matched_items:
        for [_head, _read_at, items, _found, _stamp, _tags, position | _row] <- matches,
            into: %{} do
          {position, Enum.sort(items)}
        end,
      tags:
        for [_head, _read_at, _items, _found, _stamp, tags, position | _row] <- matches,
            is_list(tags),
            into: %{} do
          {position, tags}
        end,
      positions:
        for [_head, _read_at, items, _found, _stamp, _tags, position | _row] <- matches,
            not Enum.all?(items, &(&1 in position_items)) do
          position
        end
    }
  end

  # A positions read's rows are `[head, read_at, items, command_row_found, stamp, tags,
  # position, bare]`, an empty match one row with `nil` after `read_at`. Every match is
  # answered as `map_rows_to_read_result/3` answers it, but for the event: a match that is not
  # bare is one that read answers with an event, and its position is in `positions`.
  defp map_rows_to_positions([[head, read_at | _row] | _rows] = rows) do
    matches = Enum.filter(rows, fn [_head, _read_at, items | _row] -> items end)

    %ReadResult{
      events: [],
      after: head,
      read_at: read_at,
      command_stamps:
        for [_head, _read_at, _items, true, stamp, _tags, position, _bare] <- matches,
            into: %{} do
          {position, stamp}
        end,
      matched_items:
        for [_head, _read_at, items, _found, _stamp, _tags, position, _bare] <- matches,
            into: %{} do
          {position, Enum.sort(items)}
        end,
      tags:
        for [_head, _read_at, _items, _found, _stamp, tags, position, _bare] <- matches,
            is_list(tags),
            into: %{} do
          {position, tags}
        end,
      positions:
        for [_head, _read_at, _items, _found, _stamp, _tags, position, false] <- matches do
          position
        end
    }
  end

  defp failed_to_read(stream_id, reason) do
    Logger.warning(
      "Failed to read events from stream id #{stream_id} due to: " <>
        inspect(LogTerms.reduce(reason))
    )

    {:error, reason}
  end

  defmodule EventAdapter do
    @moduledoc false

    @doc """
    Map event data from the database to `RecordedEvent` struct
    """
    def to_event_data(rows, correlation_id_type, causation_id_type),
      do: Enum.map(rows, &to_event_data_from_row(&1, correlation_id_type, causation_id_type))

    def to_event_data_from_row(
          [
            event_number,
            event_id,
            stream_uuid,
            stream_version,
            event_type,
            correlation_id,
            causation_id,
            data,
            metadata,
            created_at
          ],
          correlation_id_type,
          causation_id_type
        ) do
      %RecordedEvent{
        event_number: event_number,
        event_id: from_uuid(event_id),
        stream_uuid: stream_uuid,
        stream_version: stream_version,
        event_type: event_type,
        correlation_id: decode_id(correlation_id, correlation_id_type),
        causation_id: decode_id(causation_id, causation_id_type),
        data: data,
        metadata: metadata,
        created_at: from_timestamp(created_at)
      }
    end

    defp from_uuid(nil), do: nil
    defp from_uuid(uuid), do: UUID.binary_to_string!(uuid)

    defp decode_id(nil, _type), do: nil
    defp decode_id(value, "uuid"), do: UUID.binary_to_string!(value)
    defp decode_id(value, "text"), do: value

    # A narrow row of `read_query` answers no `created_at`. Every stored event has one.
    defp from_timestamp(nil), do: nil
    defp from_timestamp(%DateTime{} = timestamp), do: timestamp

    defp from_timestamp(%NaiveDateTime{} = timestamp) do
      DateTime.from_naive(timestamp, "Etc/UTC")
    end

    if Code.ensure_loaded?(Postgrex.Timestamp) do
      defp from_timestamp(%Postgrex.Timestamp{} = timestamp) do
        %Postgrex.Timestamp{
          year: year,
          month: month,
          day: day,
          hour: hour,
          min: minute,
          sec: second,
          usec: microsecond
        } = timestamp

        with {:ok, naive} <-
               NaiveDateTime.new(year, month, day, hour, minute, second, {microsecond, 6}),
             {:ok, datetime} <- DateTime.from_naive(naive, "Etc/UTC") do
          datetime
        end
      end
    end
  end

  defmodule Query do
    @moduledoc false

    def read_events_forward(conn, stream_id, start_version, count, opts) do
      {schema, opts} = Keyword.pop(opts, :schema)

      query = Statements.query_stream_events_forward(schema)

      do_query(conn, query, [stream_id, start_version, count], opts)
    end

    def read_events_backward(conn, stream_id, start_version, count, opts) do
      {schema, opts} = Keyword.pop(opts, :schema)

      query = Statements.query_stream_events_backward(schema)

      do_query(conn, query, [stream_id, start_version, count], opts)
    end

    def read_query(conn, query, direction, bound, count, command_tag, tag_items, opts) do
      {schema, opts} = Keyword.pop(opts, :schema)
      {position_items, opts} = Keyword.pop(opts, :position_items, [])
      {counter, opts} = Keyword.pop(opts, :deletion_counter, false)
      {narrow, opts} = Keyword.pop(opts, :narrow)
      {positions_only, opts} = Keyword.pop(opts, :positions_only, false)
      {bounded, opts} = Keyword.pop(opts, :bounded, false)

      deletable = Keyword.get(opts, :deletable, [])
      tag_kinds = Keyword.get(deletable, :tag_kinds, [])
      event_types = Keyword.get(deletable, :event_types, [])

      %Decree.Store.Query{
        probe_items: probe_items,
        probe_tags: probe_tags,
        probe_types: probe_types,
        rest_items: rest_items,
        rest_tags: rest_tags
      } = query

      params = [
        probe_items,
        probe_tags,
        probe_types,
        rest_items,
        rest_tags,
        bound,
        count,
        command_tag,
        tag_items,
        tag_kinds,
        event_types
      ]

      {fetch, wide_types} = narrow_fetch(narrow)

      case position_items do
        # A positions read fetches no event, so `narrow` renders nothing in it.
        [_item | _items] when positions_only ->
          statement = read_positions_statement(schema, direction, counter)

          do_query(conn, statement, params ++ [position_items], opts)

        [] ->
          statement = read_query_statement(schema, direction, false, counter, fetch)

          do_query(conn, statement, params ++ wide_types, opts)

        _items ->
          statement = read_query_statement(schema, direction, true, counter, fetch, bounded)

          do_query(conn, statement, params ++ [position_items] ++ wide_types, opts)
      end
    end

    # The fetch `narrow:` renders, and its wide types as the statement's last parameter.
    defp narrow_fetch(nil), do: {nil, []}
    defp narrow_fetch({true, wide_types}), do: {:with_stream, [wide_types]}
    defp narrow_fetch({false, wide_types}), do: {:without_stream, [wide_types]}

    # `positioned` renders the `position_items` form, with them as `$12`. With none the text is
    # the plain read's, so a read naming none plans as it always did. `counter` reads the
    # deletion counter in `head` and puts it first in every row. Without it the text is the
    # plain read's, byte for byte. `narrow`, `:with_stream` or `:without_stream`, renders the
    # narrow fetch, its wide types the parameter after the others: `$12` plain, `$13`
    # positioned. With it nil the text is the released one, byte for byte. `bounded`, in the
    # positioned form only, answers the positions with no event when the bodied hits reach
    # `$7`, and puts that answer first in every row. Without it the text is unchanged.
    def read_query_statement(
          schema,
          direction,
          positioned \\ false,
          counter \\ false,
          narrow \\ nil,
          bounded \\ false
        ) do
      {op, order} = bound_and_order(direction)

      positions =
        Statements.query_positions(
          ~s("#{schema}".),
          "$1::bigint[]",
          "$2::text[]",
          "$3::text[]",
          "$4::bigint[]",
          "$5::text[]",
          "$6::bigint",
          probe_limit(positioned),
          op,
          order
        )

      wide = if positioned, do: "$13::text[]", else: "$12::text[]"

      Statements.read_query(
        schema,
        positions,
        order,
        positioned,
        counter,
        narrow,
        wide,
        positioned and bounded
      )
    end

    # The positioned form's positions with no body, its hits and its parameters the same, so
    # the same positions, cut at the same place.
    def read_positions_statement(schema, direction, counter \\ false) do
      {op, order} = bound_and_order(direction)

      positions =
        Statements.query_positions(
          ~s("#{schema}".),
          "$1::bigint[]",
          "$2::text[]",
          "$3::text[]",
          "$4::bigint[]",
          "$5::text[]",
          "$6::bigint",
          probe_limit(true),
          op,
          order
        )

      Statements.read_positions(schema, positions, order, counter)
    end

    def read_bodies(conn, positions, opts) do
      {schema, opts} = Keyword.pop(opts, :schema)
      {narrow, opts} = Keyword.pop(opts, :narrow)
      {fetch, wide_types} = narrow_fetch(narrow)

      do_query(conn, Statements.read_bodies(schema, fetch), [positions | wide_types], opts)
    end

    # `LIMIT NULL` is `LIMIT ALL`: a position item's probe is never cut.
    defp probe_limit(false), do: "$7::bigint"

    defp probe_limit(true),
      do: "CASE WHEN probe.item = ANY($12::bigint[]) THEN NULL ELSE $7::bigint END"

    def read_query_subscription(conn, types, after_position, count, opts) do
      {schema, opts} = Keyword.pop(opts, :schema)

      query = Statements.read_query_subscription(schema)

      do_query(conn, query, [types, after_position, count], opts)
    end

    def read_tags(conn, positions, tag_kinds, event_types, opts) do
      {schema, opts} = Keyword.pop(opts, :schema)

      do_query(conn, Statements.read_tags(schema), [positions, tag_kinds, event_types], opts)
    end

    defp failed_query(error) do
      Logger.warning(
        "Failed to read events from stream due to: " <> inspect(LogTerms.reduce(error))
      )
    end

    defp bound_and_order(:forward), do: {">=", "ASC"}
    defp bound_and_order(:backward), do: {"<=", "DESC"}

    defp do_query(conn, query, params, opts) do
      case Postgrex.query(conn, query, params, opts) do
        {:ok, %Postgrex.Result{num_rows: 0}} ->
          {:ok, []}

        {:ok, %Postgrex.Result{rows: rows}} ->
          {:ok, rows}

        # The reply keeps the error's message, as upstream's does; the log line names the
        # error by its class, as the message can carry a value.
        {:error, %Postgrex.Error{postgres: %{message: message}} = error} ->
          failed_query(error)

          {:error, message}

        {:error, %DBConnection.ConnectionError{message: message} = error} ->
          failed_query(error)

          {:error, message}

        {:error, error} = reply ->
          failed_query(error)

          reply
      end
    end
  end
end
