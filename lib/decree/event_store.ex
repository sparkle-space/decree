defmodule Decree.EventStore do
  @moduledoc """
  Use the event store configured for a Decree application: the `Decree.Store` module named by
  `event_store: [event_store: MyApp.EventStore]` in its config, called with the store process's
  `name:`. The framework's `Decree.EventStore.EventData`, `RecordedEvent` and `SnapshotData` are
  mapped to the store's structs and back here.

  ### Telemetry Events

  Adds telemetry events for the following functions. Events are emitted in the form

  `[:decree, :event_store, event]` with their spannable postfixes (`start`, `stop`, `exception`)

    * ack_event/3
    * append_to_stream/4
    * append_to_streams/3
    * delete_snapshot/2
    * delete_subscription/3
    * prune_snapshots/3
    * read_query/3
    * read_snapshot/3
    * read_tags/3
    * record_snapshot/2
    * stream_forward/2
    * stream_forward/3
    * stream_forward/4
    * subscribe/2
    * subscribe_to/5
    * subscribe_to/6
    * unsubscribe/2

  `read_query/3`'s span never fires `exception`, and a failure stops it with `error`: its doc
  says why.
  """
  alias Decree.Application
  alias Decree.Event.Upcast
  alias Decree.EventStore.{EventData, RecordedEvent, SnapshotData, TypeProvider}
  alias Decree.ProtocolCache
  alias Decree.Store.Config, as: StoreConfig
  alias Decree.Store.ReadResult

  require Logger

  @type application :: Application.t()
  @type config :: Keyword.t()
  @type stream_uuid :: String.t()
  @type start_from :: :origin | :current | integer
  @type expected_version :: :any_version | :no_stream | :stream_exists | non_neg_integer
  @type subscription_name :: String.t()
  @type subscription :: any
  @type subscriber :: pid
  @type source_uuid :: String.t()
  @type error :: term

  @all_stream "$all"

  @doc """
  Append one or more events to a stream atomically.

  The store's answers come back unchanged (see `c:Decree.Store.append_to_stream/4`).
  `{:error, :wrong_expected_version}` makes an aggregate rebuild its state and retry the
  command while it has attempts left. A failure of the append statement other than its domain
  answers is `{:error, %Decree.Store.AppendError{}}`, classified `:unavailable`, `:retryable`
  or `:rejected`, and the aggregate returns it as the command's error. After an
  `:unavailable` one the aggregate stops, so the next command rebuilds its state from the
  stream (see `Decree.Store.AppendError`).

  With `returning: :append_result` in `opts`, success answers
  `{:ok, %Decree.Store.AppendResult{}}` instead of `:ok`.
  """
  def append_to_stream(application, stream_uuid, expected_version, events, opts \\ []) do
    meta = %{
      application: application,
      stream_uuid: stream_uuid,
      expected_version: expected_version
    }

    span(:append_to_stream, meta, fn ->
      store_append(application, stream_uuid, expected_version, events, opts)
    end)
  end

  @doc """
  Appends one or more events to a stream atomically, as `append_to_stream/5` does, with no
  telemetry event.

  It answers what `append_to_stream/5` answers, and a raise, an exit or a throw reaches the
  caller as it would there.
  """
  # No `span/3`: a span's exception event holds the raised term and its stacktrace, and a
  # stacktrace's first frame can hold a call's arguments.
  def append_without_span(application, stream_uuid, expected_version, events) do
    store_append(application, stream_uuid, expected_version, events, [])
  end

  defp store_append(application, stream_uuid, expected_version, events, opts) do
    {event_store, name} = store(application)

    events = Enum.map(events, &to_event_data/1)

    event_store.append_to_stream(stream_uuid, expected_version, events, with_name(opts, name))
  end

  @doc """
  Append events to several streams atomically, in one statement.

  `appends` is a list of `{stream_uuid, expected_version, events}`, one per stream. The
  options and answers are those of `c:Decree.Store.append_to_streams/2`: with `condition:` an
  event past its `after` matching its `items` answers `{:error, :append_condition_failed}`, and
  with `returning: :append_result` success answers `{:ok, %Decree.Store.AppendResult{}}`.
  """
  def append_to_streams(application, appends, opts \\ []) do
    # Names the streams only: every telemetry handler sees this, and the events are plaintext.
    meta = %{application: application, stream_uuids: Enum.map(appends, &elem(&1, 0))}

    span(:append_to_streams, meta, fn ->
      {event_store, name} = store(application)

      appends =
        Enum.map(appends, fn {stream_uuid, expected_version, events} ->
          {stream_uuid, expected_version, Enum.map(events, &to_event_data/1)}
        end)

      event_store.append_to_streams(appends, with_name(opts, name))
    end)
  end

  @doc """
  Reads the events matching a query across every stream, in one statement, each upcast as
  `stream_forward/4` upcasts it.

  See `c:Decree.Store.read_query/2` for the items, options and answers. The result's
  events are `Decree.EventStore.RecordedEvent`s.

  Its span covers the store's answer, and the upcast runs after it stops. A raise, an exit or
  a throw from either, the store's deserializing and the mapping included, reaches
  the caller as it was raised, and no telemetry event holds it. The span never fires its
  exception event. A failure inside it stops it with `error` in the stop metadata, the kind
  alone: `:error`, `:exit` or `:throw`. A read that answered stops with no `error`.

  It takes no `narrow:`: every event is fetched in full, so an upcaster receives every key
  `Decree.Event.Upcaster` documents. `narrow:` in `opts` raises an `ArgumentError`, before any
  statement. So does `positions_only:`, internal to a decision's paged fold, and `bounded:`,
  internal to a decision's whole read: every match is read with its event.
  """
  def read_query(application, items, opts \\ []) do
    refuse_narrow(opts)
    refuse_positions_only(opts)
    refuse_bounded(opts)

    query_read(application, items, opts)
  end

  @doc false
  # A decision's or rule's read: `read_query/3`, with `narrow` from `narrow_option/1` passed to
  # the store as `narrow:` when it is not nil. The span, the mapping and the upcast are
  # `read_query/3`'s.
  #
  # The wide types are stored types, but an upcaster dispatches on the decoded event, which a
  # `Decree.Serialization.JsonDecoder` implementation can make a struct of another module. When
  # an event fetched narrow decodes to a struct with an upcaster other than `Any`, the answer is
  # dropped whole and the read done again without `narrow:`, so every upcaster still receives
  # every key `Decree.Event.Upcaster` documents. The two answers never mix: the one upcast is
  # one statement's, from one snapshot. The read done again is a second
  # `[:decree, :event_store, :read_query]` span; the first stops with no `error`, its answer
  # dropped, and a decision's `read_time` covers both statements.
  #
  # `narrow:` is internal to decree's own store: it is sent only to a store module made with
  # `use Decree.Store`, which exports `__narrow_read__/0`. Any other store module is sent the
  # released read, with no option it does not document, and is read in full, as before.
  #
  # The read, and the read done again, are decoded and upcast under one
  # `Decree.ProtocolCache.cached/1`, as a paged fold's page is (`read_bodies_narrow/4`): a build
  # that does not consolidate protocols looks each type's implementations up once a read, not
  # once an event.
  def read_query_narrow(application, items, opts, narrow) do
    refuse_narrow(opts)

    ProtocolCache.cached(fn ->
      if is_nil(narrow) or not narrow_store?(application),
        do: query_read(application, items, opts),
        else: narrow_read(application, items, opts, narrow)
    end)
  end

  defp narrow_store?(application) do
    {event_store, _name} = store(application)

    Code.ensure_loaded?(event_store) and function_exported?(event_store, :__narrow_read__, 0)
  end

  defp narrow_read(application, items, opts, narrow) do
    read =
      case mapped_read(application, items, opts ++ [narrow: narrow]) do
        {:ok, %ReadResult{events: events}} = read ->
          if narrow_upcast?(events, Keyword.fetch!(narrow, :wide_types)),
            do: mapped_read(application, items, opts),
            else: read

        other ->
          other
      end

    upcast_read(read, application)
  end

  # Whether an event fetched narrow, one whose stored type is not wide, decodes to a struct
  # with an upcaster other than `Any`: one `impl_for/1` per such event.
  defp narrow_upcast?(events, wide_types) do
    wide = MapSet.new(wide_types)

    Enum.any?(events, fn %RecordedEvent{event_type: type, data: data} ->
      not MapSet.member?(wide, type) and
        Decree.Event.Upcaster.impl_for(data) != Decree.Event.Upcaster.Any
    end)
  end

  @doc false
  # Whether the application's store module takes a decision's paged fold: `positions_only:`,
  # `read_bodies/2` and `read_transaction/2`, which a store module made with `use Decree.Store`
  # defines and marks with `__paged_read__/0`. A decision with `paged_fold: true` on any other
  # store module reads whole, with no transaction, as the narrow fetch reads in full there.
  def paged_read?(application) do
    {event_store, _name} = store(application)

    Code.ensure_loaded?(event_store) and function_exported?(event_store, :__paged_read__, 0)
  end

  @doc false
  # A paged fold's page: the events at `positions`, in their order, mapped and upcast as
  # `read_query_narrow/4` answers a read's events, each fetch a
  # `[:decree, :event_store, :read_bodies]` span whose metadata holds the number of
  # positions asked. `opts` carries the transaction's `conn:`. A page fetched narrow whose events
  # decode to a struct with an upcaster other than `Any` is dropped whole and fetched again
  # without `narrow:`, under the same snapshot, as `read_query_narrow/4` does a read: two spans,
  # the first stopping with no `error`.
  #
  # The page is decoded and upcast under one `Decree.ProtocolCache.cached/1`, so a build that
  # does not consolidate protocols looks each type's `Decree.Serialization.JsonDecoder` and
  # `Decree.Event.Upcaster` up once a page, not once an event, inside the transaction.
  def read_bodies_narrow(application, positions, opts, narrow) do
    ProtocolCache.cached(fn ->
      read =
        if is_nil(narrow) do
          mapped_bodies(application, positions, opts)
        else
          case mapped_bodies(application, positions, opts ++ [narrow: narrow]) do
            {:ok, events} = read ->
              if narrow_upcast?(events, Keyword.fetch!(narrow, :wide_types)),
                do: mapped_bodies(application, positions, opts),
                else: read

            other ->
              other
          end
        end

      with {:ok, events} <- read do
        upcast_opts = [additional_metadata: %{application: application}]

        {:ok, Upcast.upcast_event_stream(events, upcast_opts)}
      end
    end)
  end

  defp mapped_bodies(application, positions, opts) do
    meta = %{application: application, positions: length(positions), opts: opts}

    contained_span(:read_bodies, meta, fn ->
      {event_store, name} = store(application)

      with {:ok, events} <- event_store.read_bodies(positions, with_name(opts, name)) do
        {:ok, Enum.map(events, &from_recorded_event/1)}
      end
    end)
  end

  @doc false
  # A paged fold's transaction on the application's store: `fun` runs with `[conn: tx]`, to
  # add to every read of the fold, in one `REPEATABLE READ, READ ONLY` transaction on the
  # store's own pool, held no longer than the store's `timeout`. Answers what `fun` answers, or
  # `{:error, reason}` when the transaction could not be begun as one.
  def read_transaction(application, fun) do
    {event_store, name} = store(application)

    event_store.read_transaction(fun, name: name)
  end

  defp refuse_positions_only(opts) do
    if Keyword.has_key?(opts, :positions_only) do
      raise ArgumentError,
        message:
          "Decree.EventStore.read_query/3 takes no `:positions_only`: every match is read " <>
            "with its event"
    end
  end

  defp refuse_bounded(opts) do
    if Keyword.has_key?(opts, :bounded) do
      raise ArgumentError,
        message:
          "Decree.EventStore.read_query/3 takes no `:bounded`: every match is read with its event"
    end
  end

  defp refuse_narrow(opts) do
    if Keyword.has_key?(opts, :narrow) do
      raise ArgumentError,
        message: "Decree.EventStore.read_query/3 takes no `:narrow`: every event is read in full"
    end
  end

  @doc false
  # The store's `narrow:` for a decision's or rule's read, or nil to fetch it in full. An
  # event's row is fetched in full when its stored type has an upcaster other than `Any`, so
  # every upcaster receives every key `Decree.Event.Upcaster` documents. `stream?` fetches every
  # row's stream, for a fold that decrypts.
  @spec narrow_option(boolean()) :: [stream: boolean(), wide_types: [String.t()]] | nil
  def narrow_option(stream?) do
    narrow_option(
      Decree.Event.Upcaster.__protocol__(:impls),
      TypeProvider.type_provider(),
      stream?
    )
  end

  @doc false
  # The same from `impls`, what `Decree.Event.Upcaster.__protocol__(:impls)` answers, and the
  # type provider. Nil unless the list of wide types is exact: the protocol is consolidated, the
  # type provider stores one type per module, and every implementation but `Any` is a struct
  # module that loads. An implementation whose stored type is not known is never skipped,
  # since its events would be fetched narrow.
  @spec narrow_option(:not_consolidated | {:consolidated, [module()]}, module(), boolean()) ::
          [stream: boolean(), wide_types: [String.t()]] | nil
  def narrow_option({:consolidated, impls}, Decree.Serialization.ModuleNameTypeProvider, stream?)
      when is_boolean(stream?) do
    case upcaster_stored_types(impls) do
      {types, true} -> [stream: stream?, wide_types: types |> Enum.uniq() |> Enum.sort()]
      {_types, false} -> nil
    end
  end

  def narrow_option(_impls, _type_provider, _stream?), do: nil

  defp query_read(application, items, opts) do
    application
    |> mapped_read(items, opts)
    |> upcast_read(application)
  end

  # The store's answer in its span, its events mapped, not yet upcast.
  defp mapped_read(application, items, opts) do
    meta = %{application: application, items: items, opts: opts}

    contained_span(:read_query, meta, fn ->
      {event_store, name} = store(application)

      with {:ok, %ReadResult{events: events} = result} <-
             event_store.read_query(items, with_name(opts, name)) do
        {:ok, %ReadResult{result | events: Enum.map(events, &from_recorded_event/1)}}
      end
    end)
  end

  # Not in the span: an upcaster's failure can hold the stored event it failed on, and it
  # reaches the caller as it was raised.
  defp upcast_read(read, application) do
    with {:ok, %ReadResult{events: events} = result} <- read do
      upcast_opts = [additional_metadata: %{application: application}]

      {:ok, %ReadResult{result | events: Upcast.upcast_event_stream(events, upcast_opts)}}
    end
  end

  @doc """
  Reads the tags of the events at the given `$all` positions, in one statement.

  Answers as `c:Decree.Store.read_tags/2` does: a position with no row is absent, and so are
  tags of a kind the store declares deletable and every tag of an event of a type it declares.
  """
  def read_tags(application, positions, opts \\ []) do
    meta = %{application: application, positions: positions}

    span(:read_tags, meta, fn ->
      {event_store, name} = store(application)

      event_store.read_tags(positions, with_name(opts, name))
    end)
  end

  @doc """
  Streams events from the given stream, in the order in which they were originally written.
  """
  def stream_forward(application, stream_uuid, start_version \\ 0, read_batch_size \\ 1_000) do
    meta = %{
      application: application,
      stream_uuid: stream_uuid,
      start_version: start_version,
      read_batch_size: read_batch_size
    }

    span(:stream_forward, meta, fn ->
      {event_store, name} = store(application)

      opts = [name: name, read_batch_size: read_batch_size]

      case event_store.stream_forward(stream_uuid, start_version, opts) do
        {:error, _error} = error ->
          error

        stream ->
          stream
          |> Stream.map(&from_recorded_event/1)
          |> Upcast.upcast_event_stream(additional_metadata: %{application: application})
      end
    end)
  end

  @doc """
  Reads the last event of the given stream, upcast as `stream_forward/4` upcasts.

  Answers `{:ok, recorded_event}`, or `{:error, :stream_not_found}` for a stream that never
  existed and for one hard-deleted, which nothing tells apart, or `{:error, reason}` for a read
  that failed. A failed read is never `:stream_not_found`.

  Its cost does not grow with the stream.
  """
  # No `span/3`: a span's exception event holds the raised term, and `Jason.DecodeError` holds
  # the row it failed on.
  def read_stream_head(application, stream_uuid) do
    {event_store, name} = store(application)

    case event_store.read_stream_backward(stream_uuid, -1, 1, name: name) do
      {:ok, [event]} ->
        event = from_recorded_event(event)

        {:ok, Upcast.upcast_event(event, additional_metadata: %{application: application})}

      # The store reads the stream's row, then its events: a hard delete can land between them.
      {:ok, []} ->
        {:error, :stream_not_found}

      {:error, _error} = error ->
        error
    end
  end

  @doc """
  The stream prefixes the application's event store declares as deletable.

  A store without `enable_hard_deletes` answers `[]`, whatever it declares: no delete can reach
  a stream there.
  """
  def deletable_stream_prefixes(application) do
    {_event_store, name} = store(application)

    # `delete_stream/4` refuses a hard delete without this setting, so what a store declares
    # could never be deleted. The config's parse makes it a boolean.
    if StoreConfig.lookup(name, :enable_hard_deletes) do
      case StoreConfig.lookup(name, :deletable) do
        nil -> []
        deletable -> Keyword.get(deletable, :stream_prefixes, [])
      end
    else
      []
    end
  end

  @doc """
  The targets the application's running event store's `conditional_appends` declares, or `[]`
  if it declares none.

  It answers from the config the store parsed as it started, so it agrees with what the store
  refuses. An application with a rule route or a windowed aggregate calls this as it starts,
  right after its store has, and an application with neither never calls it. See "Two
  declarations" in `Decree.Decision.Rule`.
  """
  def conditional_targets(application) do
    {_event_store, name} = store(application)

    case StoreConfig.lookup(name, :conditional_appends) do
      nil -> []
      conditional_appends -> Keyword.get(conditional_appends, :targets, [])
    end
  end

  @doc """
  Create a transient subscription to a single event stream.

  The event store will publish any events appended to the given stream to the
  `subscriber` process as an `{:events, events}` message.

  The subscriber does not need to acknowledge receipt of the events.
  """
  def subscribe(application, stream_uuid) do
    span(:subscribe, %{application: application, stream_uuid: stream_uuid}, fn ->
      {event_store, name} = store(application)

      event_store.subscribe(stream(stream_uuid), name: name, mapper: &from_recorded_event/1)
    end)
  end

  @doc """
  Create a persistent subscription to an event stream.

  To subscribe to all events appended to any stream use `:all` as the stream
  when subscribing.

  The event store will remember the subscribers last acknowledged event.
  Restarting the named subscription will resume from the next event following
  the last seen.

  Once subscribed, the subscriber process should be sent a
  `{:subscribed, subscription}` message to allow it to defer initialisation
  until the subscription has started.

  The subscriber process will be sent all events persisted to the stream. It
  will receive a `{:events, events}` message for each batch of events persisted
  for a single aggregate.

  The subscriber must ack each received, and successfully processed event, using
  `Decree.EventStore.ack_event/3`.

  ## Examples

  Subscribe to all streams:

      {:ok, subscription} =
        Decree.EventStore.subscribe_to(MyApp, :all, "Example", self(), :current)

  Subscribe to a single stream:

      {:ok, subscription} =
        Decree.EventStore.subscribe_to(MyApp, "stream1", "Example", self(), :origin)

  ## A query source

  `{:query, items}` subscribes to every stream, as `:all` does, and reads only the events
  whose stored type is one of the items' types (sparkle-space/sparklespace#9636):

      {:ok, subscription} =
        Decree.EventStore.subscribe_to(
          MyApp,
          {:query, [Decree.Query.types([MyApp.AccountOpened, MyApp.AccountClosed])]},
          "Example",
          self(),
          :origin
        )

  The subscription is the store's `$all` subscription of that name, with the same lock and
  `$all` positions, so a subscriber can move between `:all` and a query under one name with
  no reset: each resumes after the last event the other acknowledged.
  `delete_subscription/3` deletes it given either source.

  An item is types-only: a `Decree.Query.types/1` item, or a keyword list or a map with
  `:types`, a list of stored type strings, and no other key. Anything else, an item with tags,
  a `key:` or `replay: true` included, and a source that is not a list, is refused with
  `{:error, :invalid_query}`. An empty list is a query that names no type: the subscription
  reads only the upcasters' source types below, so with no upcaster it delivers nothing, and
  it still holds before an event of a type this node does not know.

  Beside the items' types, the subscription reads the stored type of every
  `Decree.Event.Upcaster` implementation's struct, read from the consolidated protocol when
  it subscribes: an upcaster can turn an event into another struct, which a handler may
  match. When the protocol is not consolidated its implementations cannot be listed, so the
  subscription reads every event, as `:all` does, and logs a warning, once per subscription.
  Mix consolidates protocols by default, in releases and in tests.

  A query needs `Decree.Serialization.ModuleNameTypeProvider`, the default type provider,
  which names each module by one stored type. Under any other provider a query source is
  refused with `{:error, :unsupported_type_provider}`.

  The store's hold contract stays: the subscription holds before an event of a type this node
  does not know, whether or not its query names it. It does not read an event of a known type
  outside its query, so a corrupt event of such a type does not hold it. See
  `c:Decree.Store.subscribe_to_all_streams/3`.

  """
  def subscribe_to(
        application,
        stream_uuid,
        subscription_name,
        subscriber,
        start_from,
        opts \\ []
      ) do
    meta = %{
      application: application,
      stream_uuid: stream_uuid,
      subscription_name: subscription_name,
      subscriber: subscriber,
      start_from: start_from
    }

    span(:subscribe_to, meta, fn ->
      {event_store, name} = store(application)

      opts = subscription_options(name, start_from, opts)

      case stream_uuid do
        :all ->
          event_store.subscribe_to_all_streams(subscription_name, subscriber, opts)

        {:query, items} ->
          with {:ok, query} <- query_types(items, subscription_name) do
            opts = if query == :all, do: opts, else: Keyword.put(opts, :query, query)

            event_store.subscribe_to_all_streams(subscription_name, subscriber, opts)
          end

        stream_uuid ->
          event_store.subscribe_to_stream(stream_uuid, subscription_name, subscriber, opts)
      end
    end)
  end

  # The stored types a query source reads, or `:all` when the upcaster protocol is not
  # consolidated.
  defp query_types(items, subscription_name) do
    with {:ok, types} <- item_types(items),
         :ok <- module_name_type_provider() do
      case Decree.Event.Upcaster.__protocol__(:impls) do
        {:consolidated, impls} ->
          # A query subscription skips an implementation that is not a loadable struct module.
          {upcaster_types, _all_structs?} = upcaster_stored_types(impls)

          {:ok, Enum.uniq(types ++ upcaster_types)}

        :not_consolidated ->
          Logger.warning(
            "Decree.EventStore: the Decree.Event.Upcaster protocol is not consolidated, so " <>
              "the query subscription " <>
              inspect(subscription_name) <>
              " cannot list the upcasters' source types and reads every event"
          )

          {:ok, :all}
      end
    end
  end

  defp item_types(items) when is_list(items) do
    Enum.reduce_while(items, {:ok, []}, fn item, {:ok, acc} ->
      case item_fields(item) do
        %{types: types} = fields when map_size(fields) == 1 and is_list(types) ->
          if Enum.all?(types, &is_binary/1),
            do: {:cont, {:ok, acc ++ types}},
            else: {:halt, {:error, :invalid_query}}

        _other ->
          {:halt, {:error, :invalid_query}}
      end
    end)
  end

  defp item_types(_items), do: {:error, :invalid_query}

  defp item_fields(item) when is_map(item), do: item

  defp item_fields(item) when is_list(item) do
    if Keyword.keyword?(item) and
         length(Keyword.keys(item)) == length(Enum.uniq(Keyword.keys(item))),
       do: Map.new(item),
       else: nil
  end

  defp item_fields(_item), do: nil

  # One stored type per module, so a module's events are every event of its stored type.
  defp module_name_type_provider do
    if TypeProvider.type_provider() == Decree.Serialization.ModuleNameTypeProvider,
      do: :ok,
      else: {:error, :unsupported_type_provider}
  end

  # The stored type of each upcaster implemented for a struct, in `impls`' order, and whether
  # every implementation but `Any` is a struct module that loads. Protocol dispatch is by the
  # stored struct, so a type-changing upcaster's source is one of these. Both callers require
  # `Decree.Serialization.ModuleNameTypeProvider`, so a module's stored type is its name. A
  # query subscription takes the types and skips an implementation that is not a loadable
  # struct; `narrow_option/3` fetches every event in full when there is one.
  defp upcaster_stored_types(impls) do
    {types, all_structs?} =
      impls
      |> Enum.reject(&(&1 == Any))
      |> Enum.reduce({[], true}, fn module, {types, all_structs?} ->
        if Code.ensure_loaded?(module) and function_exported?(module, :__struct__, 0),
          do:
            {[Decree.Serialization.ModuleNameTypeProvider.to_string(module.__struct__()) | types],
             all_structs?},
          else: {types, false}
      end)

    {Enum.reverse(types), all_structs?}
  end

  @doc """
  Acknowledge receipt and successful processing of the given event received from
  a subscription to an event stream. If the event is part of a batch, every event that
  precedes it in the batch is acknowledged as well.
  """
  def ack_event(application, subscription, %RecordedEvent{} = event) do
    meta = %{application: application, subscription: subscription, event: event}

    span(:ack_event, meta, fn ->
      {event_store, _name} = store(application)

      %RecordedEvent{event_number: event_number} = event

      event_store.ack(subscription, event_number)
    end)
  end

  @doc """
  Unsubscribe an existing subscriber from event notifications.

  This will not delete the subscription.

  ## Example

      :ok = Decree.EventStore.unsubscribe(MyApp, subscription)

  """
  def unsubscribe(application, subscription) do
    span(:unsubscribe, %{application: application, subscription: subscription}, fn ->
      Decree.Store.Subscriptions.Subscription.unsubscribe(subscription)
    end)
  end

  @doc """
  Delete an existing subscription.

  ## Example

      :ok = Decree.EventStore.delete_subscription(MyApp, :all, "Example")

  """
  def delete_subscription(application, subscribe_to, handler_name) do
    meta = %{application: application, subscribe_to: subscribe_to, handler_name: handler_name}

    span(:delete_subscription, meta, fn ->
      {event_store, name} = store(application)

      event_store.delete_subscription(stream(subscribe_to), handler_name, name: name)
    end)
  end

  @doc """
  Read a snapshot, if available, for a given source at a snapshot version.

  A source has one row per snapshot version, so code at another version never reads or
  overwrites this one's. A nil `snapshot_version` is refused with
  `{:error, :invalid_snapshot_version}`.
  """
  def read_snapshot(application, source_uuid, snapshot_version) do
    {event_store, name} = store(application)

    meta = %{
      application: application,
      source_uuid: source_uuid,
      snapshot_version: snapshot_version
    }

    span(:read_snapshot, meta, fn ->
      opts = [name: name, snapshot_version: snapshot_version]

      with {:ok, snapshot} <- event_store.read_snapshot(source_uuid, opts) do
        {:ok, from_snapshot_data(snapshot)}
      end
    end)
  end

  @doc """
  Record a snapshot of the data and metadata for a given source
  """
  def record_snapshot(application, snapshot) do
    {event_store, name} = store(application)

    span(:record_snapshot, %{application: application, snapshot: snapshot}, fn ->
      snapshot
      |> to_snapshot_data()
      |> event_store.record_snapshot(name: name)
    end)
  end

  @doc """
  Delete a previously recorded snapshot for a given source, at every snapshot version.
  """
  def delete_snapshot(application, source_uuid) do
    {event_store, name} = store(application)

    span(:delete_snapshot, %{application: application, source_uuid: source_uuid}, fn ->
      event_store.delete_snapshot(source_uuid, name: name)
    end)
  end

  @doc """
  Delete the snapshots of a source type whose snapshot version is below the given one.
  See `Decree.Aggregate.prune_snapshots/2`.
  """
  def prune_snapshots(application, source_type, snapshot_version) do
    {event_store, name} = store(application)

    meta = %{
      application: application,
      source_type: source_type,
      snapshot_version: snapshot_version
    }

    span(:prune_snapshots, meta, fn ->
      event_store.prune_snapshots(source_type, snapshot_version, name: name)
    end)
  end

  # The application's `Decree.Store` module and the name its store process runs under.
  defp store(application) do
    %{event_store: event_store, name: name} = Application.event_store(application)

    {event_store, name}
  end

  defp with_name(opts, name), do: Keyword.put(opts, :name, name)

  defp stream(:all), do: @all_stream
  defp stream({:query, _items}), do: @all_stream
  defp stream(stream_uuid), do: stream_uuid

  defp subscription_options(name, start_from, opts) do
    opts
    |> Keyword.merge(name: name, start_from: start_from, mapper: &from_recorded_event/1)
    |> Keyword.update(:partition_by, nil, fn
      nil ->
        nil

      partition_by when is_function(partition_by, 1) ->
        fn %Decree.Store.RecordedEvent{} = event ->
          event |> from_recorded_event() |> partition_by.()
        end
    end)
  end

  # The mapping between the framework's structs and the store's.

  defp to_event_data(%EventData{} = event_data) do
    %EventData{
      causation_id: causation_id,
      correlation_id: correlation_id,
      event_type: event_type,
      data: data,
      metadata: metadata,
      tags: tags,
      required_tag_kinds: required_tag_kinds
    } = event_data

    %Decree.Store.EventData{
      causation_id: causation_id,
      correlation_id: correlation_id,
      event_type: event_type,
      data: data,
      metadata: metadata,
      tags: tags,
      required_tag_kinds: required_tag_kinds
    }
  end

  defp from_recorded_event(%Decree.Store.RecordedEvent{} = event) do
    %Decree.Store.RecordedEvent{
      event_id: event_id,
      event_number: event_number,
      stream_uuid: stream_uuid,
      stream_version: stream_version,
      correlation_id: correlation_id,
      causation_id: causation_id,
      event_type: event_type,
      data: data,
      metadata: metadata,
      created_at: created_at
    } = event

    %RecordedEvent{
      event_id: event_id,
      event_number: event_number,
      stream_id: stream_uuid,
      stream_version: stream_version,
      correlation_id: correlation_id,
      causation_id: causation_id,
      event_type: event_type,
      data: data,
      metadata: metadata,
      created_at: created_at
    }
  end

  defp to_snapshot_data(%SnapshotData{} = snapshot) do
    %SnapshotData{
      source_uuid: source_uuid,
      source_version: source_version,
      source_type: source_type,
      data: data,
      metadata: metadata,
      created_at: created_at,
      snapshot_version: snapshot_version
    } = snapshot

    %Decree.Store.Snapshots.SnapshotData{
      source_uuid: source_uuid,
      source_version: source_version,
      source_type: source_type,
      data: data,
      metadata: metadata,
      created_at: created_at,
      snapshot_version: snapshot_version
    }
  end

  defp from_snapshot_data(%Decree.Store.Snapshots.SnapshotData{} = snapshot) do
    %Decree.Store.Snapshots.SnapshotData{
      source_uuid: source_uuid,
      source_version: source_version,
      source_type: source_type,
      data: data,
      metadata: metadata,
      created_at: created_at,
      snapshot_version: snapshot_version
    } = snapshot

    %SnapshotData{
      source_uuid: source_uuid,
      source_version: source_version,
      source_type: source_type,
      data: data,
      metadata: metadata,
      created_at: created_at,
      snapshot_version: snapshot_version
    }
  end

  # TODO convert to macro
  defp span(event, meta, func) do
    :telemetry.span([:decree, :event_store, event], meta, fn ->
      {func.(), meta}
    end)
  end

  # A span whose exception event never fires. That event holds the raised term and its
  # stacktrace, and a read's failure can hold the stored bytes it failed on, as
  # `Jason.DecodeError` does. So a raise, an exit or a throw in `func` is answered as a value,
  # the span stops with `error` set to its kind and nothing else of it, and it is raised again,
  # as it was, for the caller's own boundary to decide.
  defp contained_span(event, meta, func) do
    contained =
      :telemetry.span([:decree, :event_store, event], meta, fn ->
        try do
          {{:answered, func.()}, meta}
        catch
          kind, value -> {{:left, kind, value, __STACKTRACE__}, Map.put(meta, :error, kind)}
        end
      end)

    case contained do
      {:answered, answer} -> answer
      {:left, kind, value, stacktrace} -> :erlang.raise(kind, value, stacktrace)
    end
  end
end
