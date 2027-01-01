defmodule Decree.PagedFoldFixtures do
  @moduledoc false

  # A decision dispatched whole and the same decision with `paged_fold: true`. The modules that
  # declare the option, and the router and applications that route to them, are built at run
  # time by `load!/0`, so this file compiles against a decree with no such option and each test
  # fails on its own. The commands, the events and the store below are plain modules.

  alias Decree.DecisionFixtures.Claimed

  for name <- [Whole, Paged, Tight, Personal, Gated] do
    defmodule Module.concat(__MODULE__, name) do
      @moduledoc false
      defstruct [:command_id, :claim_id, :scope, script: %{}]
    end
  end

  # A stored type with no upcaster whose decoder answers a `Recasted`, which has one.
  defmodule Recasted do
    @moduledoc false
    defstruct [:scope, :note, :event_id, :stream_version, :correlation_id, :created_at]

    defimpl Decree.Event.Upcaster do
      def upcast(event, metadata) do
        %{
          event
          | event_id: metadata.event_id,
            stream_version: metadata.stream_version,
            correlation_id: metadata.correlation_id,
            created_at: metadata.created_at
        }
      end
    end
  end

  defmodule Recast do
    @moduledoc false
    @derive Jason.Encoder
    defstruct [:scope, :note]

    defimpl Decree.Serialization.JsonDecoder do
      def decode(%Decree.PagedFoldFixtures.Recast{scope: scope, note: note}),
        do: %Decree.PagedFoldFixtures.Recasted{scope: scope, note: note}
    end
  end

  # The callbacks every decision here shares: the state is the list of events folded. An event
  # whose note is "hold" holds the fold, inside the paged attempt's transaction, while a process
  # is registered as `:paged_fold_hold`.
  defmodule Deciding do
    @moduledoc false

    defmacro __using__(opts) do
      quote do
        use Decree.Decision, unquote(Keyword.put_new(opts, :create, false))

        alias Decree.DecisionFixtures.Claimed

        def command_window_ms, do: 300_000

        def query(command, _tag_context) do
          case command.script do
            %{query: query} -> query.(command)
            _script -> [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> command.scope]]]
          end
        end

        def initial_state, do: []

        def evolve(state, event) do
          Decree.PagedFoldFixtures.folding(event)

          state ++ [event]
        end

        def decide(state, command) do
          case command.script do
            %{decide: decide} ->
              decide.(state, command)

            _script ->
              %Claimed{
                claim_id: command.claim_id,
                scope: "out-" <> command.scope,
                note: "decided"
              }
          end
        end
      end
    end
  end

  def folding(%{note: "hold"}) do
    with pid when is_pid(pid) <- Process.whereis(:paged_fold_hold) do
      send(pid, {:folding, self()})

      receive do
        :go -> :ok
      end
    end
  end

  def folding(_event), do: :ok

  # A store module that implements `Decree.Store` itself, delegating every callback to the
  # framework store, as a host's wrapper might. Its `read_query/2` tells the process registered
  # as `:paged_strict_recorder` the options it was sent, and refuses any
  # `c:Decree.Store.read_query/2` does not document.
  defmodule StrictStore do
    @moduledoc false
    @behaviour Decree.Store

    @store Decree.FrameworkEventStore

    @documented [
      :from,
      :direction,
      :count,
      :command_tag,
      :tag_items,
      :position_items,
      :deletion_counter,
      :name,
      :conn,
      :timeout
    ]

    def child_spec(opts), do: @store.child_spec(Keyword.put_new(opts, :name, __MODULE__))

    @impl Decree.Store
    def start_link(opts), do: @store.start_link(Keyword.put_new(opts, :name, __MODULE__))

    for {fun, arity} <-
          Decree.Store.behaviour_info(:callbacks) --
            [
              {:start_link, 1},
              {:read_query, 2} | Decree.Store.behaviour_info(:optional_callbacks)
            ] do
      args = Macro.generate_arguments(arity, __MODULE__)

      @impl Decree.Store
      def unquote(fun)(unquote_splicing(args)), do: @store.unquote(fun)(unquote_splicing(args))
    end

    @impl Decree.Store
    def read_query(items, opts) do
      with pid when is_pid(pid) <- Process.whereis(:paged_strict_recorder),
           do: send(pid, {:strict_read_query, Keyword.keys(opts)})

      case Keyword.keys(opts) -- @documented do
        [] -> @store.read_query(items, opts)
        undocumented -> raise ArgumentError, "undocumented options: #{inspect(undocumented)}"
      end
    end
  end

  # A store module made like `StrictStore` that takes the paged fold, and whose page reads
  # answer each page without its last event, as no store made with `use Decree.Store` does
  # under the transaction's snapshot.
  defmodule ShortStore do
    @moduledoc false
    @behaviour Decree.Store

    @store Decree.FrameworkEventStore

    def child_spec(opts), do: @store.child_spec(Keyword.put_new(opts, :name, __MODULE__))

    @impl Decree.Store
    def start_link(opts), do: @store.start_link(Keyword.put_new(opts, :name, __MODULE__))

    for {fun, arity} <-
          Decree.Store.behaviour_info(:callbacks) --
            [{:start_link, 1} | Decree.Store.behaviour_info(:optional_callbacks)] do
      args = Macro.generate_arguments(arity, __MODULE__)

      @impl Decree.Store
      def unquote(fun)(unquote_splicing(args)), do: @store.unquote(fun)(unquote_splicing(args))
    end

    def __paged_read__, do: true

    def read_transaction(fun, opts), do: @store.read_transaction(fun, opts)

    def read_bodies(positions, opts) do
      with {:ok, events} <- @store.read_bodies(positions, opts),
           do: {:ok, Enum.drop(events, -1)}
    end
  end

  # The activation `GatedDecision` waits for. No test appends one.
  @switched_on "Elixir.Decree.PagedFoldFixtures.SwitchedOn"

  @apps [
    App: "enable_hard_deletes: true",
    PoolApp: "pool_size: 1",
    HoldApp: "pool_size: 1, queue_target: 1_000, queue_interval: 5_000",
    BoundApp: "pool_size: 1, queue_target: 1_000, queue_interval: 5_000, timeout: 500",
    PageBoundApp: "pool_size: 1, queue_target: 5_000, queue_interval: 10_000, timeout: 2_000",
    StrictApp: "event_store: Decree.PagedFoldFixtures.StrictStore",
    # A queued checkout is dropped within a few hundred ms, well inside the store's timeout,
    # so a read queued behind a held connection fails rather than waits for the pool to take
    # the connection back.
    ReadHandlerApp: "pool_size: 1, queue_target: 50, queue_interval: 100, timeout: 2_000",
    ShortApp: "event_store: Decree.PagedFoldFixtures.ShortStore"
  ]

  @doc """
  Builds the decisions that declare `paged_fold:`, their router and the applications, once.
  """
  def load! do
    if not Code.ensure_loaded?(Decree.PagedFoldFixtures.App) do
      Code.compile_string(source())
    end

    :ok
  end

  defp source do
    """
    defmodule Decree.PagedFoldFixtures.WholeDecision do
      @moduledoc false
      use Decree.PagedFoldFixtures.Deciding
    end

    defmodule Decree.PagedFoldFixtures.PagedDecision do
      @moduledoc false
      use Decree.PagedFoldFixtures.Deciding, paged_fold: true
    end

    defmodule Decree.PagedFoldFixtures.TightDecision do
      @moduledoc false
      use Decree.PagedFoldFixtures.Deciding, paged_fold: true, max_events: 5
    end

    defmodule Decree.PagedFoldFixtures.PersonalDecision do
      @moduledoc false
      use Decree.PagedFoldFixtures.Deciding, paged_fold: true
      use Decree.PersonalFields.Aggregate

      @personal_fold []
    end

    defmodule Decree.PagedFoldFixtures.GatedDecision do
      @moduledoc false
      use Decree.PagedFoldFixtures.Deciding,
        paged_fold: true,
        activation: [types: ["#{@switched_on}"], tags: ["feature:paged-gated"]]
    end

    defmodule Decree.PagedFoldFixtures.Router do
      @moduledoc false
      use Decree.Commands.Router

      alias Decree.PagedFoldFixtures, as: F

      decide(F.Whole, to: F.WholeDecision, identity: :claim_id, identity_prefix: "pfwhole-")
      decide(F.Paged, to: F.PagedDecision, identity: :claim_id, identity_prefix: "pfpaged-")
      decide(F.Tight, to: F.TightDecision, identity: :claim_id, identity_prefix: "pftight-")

      decide(F.Personal,
        to: F.PersonalDecision,
        identity: :claim_id,
        identity_prefix: "pfpersonal-"
      )

      decide(F.Gated, to: F.GatedDecision, identity: :claim_id, identity_prefix: "pfgated-")
    end

    #{Enum.map_join(@apps, "\n", &app/1)}
    """
  end

  defp app({name, store}) do
    store =
      if String.starts_with?(store, "event_store:"),
        do: store,
        else: "event_store: Decree.FrameworkEventStore, " <> store

    """
    defmodule Decree.PagedFoldFixtures.#{name} do
      @moduledoc false

      use Decree.Application,
        otp_app: :decree,
        event_store: [
          #{store},
          conditional_appends: [
            stream_prefixes: ["pfwhole-", "pfpaged-", "pftight-", "pfpersonal-", "pfgated-"]
          ]
        ],
        registry: :local

      router Decree.PagedFoldFixtures.Router

      def init(config), do: {:ok, Decree.FrameworkStorage.name_event_store(config)}
    end
    """
  end

  @doc """
  The type `Claimed` is stored as.
  """
  def claimed, do: Atom.to_string(Claimed)
end

defmodule Decree.Decision.PagedFoldTest do
  # A decision with `paged_fold: true` reads its matched positions, then their events a page of
  # 5,000 at a time, in one `REPEATABLE READ, READ ONLY` transaction, and answers what the same
  # decision answers on a whole read, but for the order of its refusals beside an event it
  # cannot read: it decides `max_events` and the index and activation checks on the positions,
  # before it reads any event. Some tests load the consolidated upcaster protocol, and some
  # trace every process's protocol lookups; both are global, so this case is never async.
  use Decree.DecisionStoreCase

  alias Decree.Commands.ExecutionResult
  alias Decree.EventStore.EventData
  alias Decree.PagedFoldFixtures

  alias Decree.PagedFoldFixtures.{
    App,
    BoundApp,
    Gated,
    HoldApp,
    PageBoundApp,
    Paged,
    Personal,
    PoolApp,
    ReadHandlerApp,
    Recast,
    Recasted,
    ShortApp,
    StrictApp,
    Tight,
    Whole
  }

  @bodies_stop [:decree, :event_store, :read_bodies, :stop]
  @query_stop [:decree, :event_store, :read_query, :stop]
  @read [:decree, :decision, :read]
  @stop [:decree, :decision, :execute, :stop]
  @refused [:decree, :decision, :refused]

  @page 5_000

  setup do
    PagedFoldFixtures.load!()
    attach_telemetry([@bodies_stop, @query_stop, @read, @stop, @refused])

    :ok
  end

  # The tests that fold a page of 5,000 events run once for each fetch a page can take: narrow,
  # as a consumer's build reads, and in full. Only a consolidated upcaster protocol turns the
  # narrow fetch on, so the narrow arm loads one, undone when the test exits. The full arm runs
  # on decree's test build as it is, with no protocol consolidated: a page, and the whole read
  # `both/2` compares it with, look each type's implementations up once, not once an event (see
  # the two "on protocols that are not consolidated" cases). `assert_fetch/2` pins which fetch
  # each page took.
  defp build!(:narrow), do: Decree.ConsolidatedUpcasters.consolidate!()

  defp build!(:full) do
    assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated
    assert Decree.Serialization.JsonDecoder.__protocol__(:impls) == :not_consolidated
  end

  # A narrow page asks for `Claimed`'s narrow row: its `narrow:` is set and does not list the
  # type as wide. A full page sends no `narrow:`.
  defp assert_fetch(%{pages: [_ | _] = pages}, :narrow) do
    for page <- pages do
      assert [_ | _] = narrow = Keyword.get(page.opts, :narrow)
      refute PagedFoldFixtures.claimed() in Keyword.fetch!(narrow, :wide_types)
    end
  end

  defp assert_fetch(%{pages: [_ | _] = pages}, :full),
    do: refute(Enum.any?(pages, &Keyword.has_key?(&1.opts, :narrow)))

  defp start!(app) do
    start_supervised!(app)
    drain()
  end

  defp command(module, scope, opts \\ []) do
    {script, fields} = Keyword.split(opts, [:query, :decide])

    struct!(
      module,
      [command_id: UUID.uuid4(), claim_id: UUID.uuid4(), scope: scope, script: Map.new(script)]
      |> Keyword.merge(fields)
    )
  end

  defp dispatch(app, command, timeout \\ 60_000),
    do: app.dispatch(command, returning: :execution_result, timeout: timeout)

  # The same command whole and paged, the same claim id, each with its own `command_id`.
  # Answers both answers, with the read and page spans of each.
  defp both(scope, opts \\ []) do
    claim_id = UUID.uuid4()

    whole = dispatch(App, command(Whole, scope, [claim_id: claim_id] ++ opts))
    whole_spans = spans(App)

    paged = dispatch(App, command(Paged, scope, [claim_id: claim_id] ++ opts))
    paged_spans = spans(App)

    {{whole, whole_spans}, {paged, paged_spans}}
  end

  # Asserts the two answers are the same: the events, the state and the version.
  defp assert_same({:ok, %ExecutionResult{} = whole}, {:ok, %ExecutionResult{} = paged}) do
    assert paged.events == whole.events
    assert paged.aggregate_state == whole.aggregate_state
    assert paged.aggregate_version == whole.aggregate_version
  end

  defp assert_same(whole, paged), do: assert(paged == whole)

  # What the application's dispatches have sent since the last call: the page reads' metadata,
  # and the `[:decree, :decision, :read]` events' measurements and metadata.
  defp spans(app, acc \\ %{pages: [], reads: [], queries: 0}) do
    receive do
      {:telemetry, @bodies_stop, _measurements, %{application: ^app} = metadata} ->
        spans(app, %{acc | pages: acc.pages ++ [metadata]})

      {:telemetry, @read, measurements, %{application: ^app} = metadata} ->
        spans(app, %{acc | reads: acc.reads ++ [{measurements, metadata}]})

      {:telemetry, @query_stop, _measurements, %{application: ^app}} ->
        spans(app, %{acc | queries: acc.queries + 1})
    after
      0 -> acc
    end
  end

  defp drain do
    receive do
      {:telemetry, _event, _measurements, _metadata} -> drain()
    after
      0 -> :ok
    end
  end

  defp page_sizes(%{pages: pages}), do: Enum.map(pages, & &1.positions)

  defp paged?(%{reads: reads}), do: Enum.map(reads, fn {_m, metadata} -> metadata.paged end)

  defp matched(%{reads: reads}), do: Enum.map(reads, fn {m, _metadata} -> m.matched_events end)

  defp claimed(scope, note, app \\ App, stream \\ nil),
    do: seed(%Claimed{scope: scope, note: note}, ["scope:" <> scope], app, stream)

  # `count` events of `scope`, a thousand to an append, on streams no decision owns.
  defp seed_many(scope, count, from \\ 1, app \\ App) do
    from..(from + count - 1)//1
    |> Enum.chunk_every(1_000)
    |> Enum.each(fn numbers ->
      events =
        for n <- numbers do
          %EventData{
            event_type: PagedFoldFixtures.claimed(),
            data: %Claimed{scope: scope, note: "n#{n}"},
            metadata: %{},
            tags: ["scope:" <> scope]
          }
        end

      :ok = EventStore.append_to_stream(app, "other-" <> UUID.uuid4(), :any_version, events)
    end)
  end

  defp notes(state), do: Enum.map(state, & &1.note)

  describe "a paged decision answers what the same decision answers whole, on events it can read" do
    setup do
      start!(App)
      :ok
    end

    test "within one page, the store's index facts among its positions" do
      scope = scope()
      claimed(scope, "a")
      claimed(scope, "b")
      claimed(scope, "c")

      {{whole, whole_spans}, {paged, paged_spans}} = both(scope)

      assert {:ok, %ExecutionResult{aggregate_state: state}} = paged
      assert notes(state) == ["a", "b", "c", "decided"]
      assert_same(whole, paged)

      assert page_sizes(whole_spans) == []
      assert paged?(whole_spans) == [false]
      assert page_sizes(paged_spans) == [3]
      assert paged?(paged_spans) == [true]
      assert matched(paged_spans) == matched(whole_spans)
    end

    for fetch <- [:narrow, :full] do
      test "at exactly one page, and one event past it, fetched #{fetch}" do
        build!(unquote(fetch))
        scope = scope()
        seed_many(scope, @page)

        {{whole, whole_spans}, {paged, paged_spans}} = both(scope)

        assert {:ok, %ExecutionResult{aggregate_state: state}} = paged
        assert length(state) == @page + 1
        assert_same(whole, paged)
        assert page_sizes(paged_spans) == [@page]
        assert matched(paged_spans) == matched(whole_spans)
        assert_fetch(paged_spans, unquote(fetch))

        seed_many(scope, 1, @page + 1)

        {{whole, whole_spans}, {paged, paged_spans}} = both(scope)

        assert {:ok, %ExecutionResult{aggregate_state: state}} = paged
        assert length(state) == @page + 2
        assert notes(state) == Enum.map(1..(@page + 1), &"n#{&1}") ++ ["decided"]
        assert_same(whole, paged)
        assert page_sizes(paged_spans) == [@page, 1]
        assert paged?(paged_spans) == [true]
        assert matched(paged_spans) == matched(whole_spans)
        assert page_sizes(whole_spans) == []
        assert_fetch(paged_spans, unquote(fetch))
      end
    end

    test "on an empty match" do
      {{whole, whole_spans}, {paged, paged_spans}} = both(scope())

      assert {:ok, %ExecutionResult{aggregate_state: state}} = paged
      assert notes(state) == ["decided"]
      assert_same(whole, paged)

      assert page_sizes(paged_spans) == []
      assert paged?(paged_spans) == [true]
      assert matched(paged_spans) == [0]
      assert matched(whole_spans) == [0]
      assert paged?(whole_spans) == [false]
    end

    test "with a command match among its positions, fetched and not folded" do
      scope = scope()
      claimed(scope, "a")
      claimed(scope, "b")

      whole = command(Whole, scope)
      paged = command(Paged, scope)

      assert {:ok, %ExecutionResult{}} = dispatch(App, whole)
      assert {:ok, %ExecutionResult{}} = dispatch(App, paged)
      drain()

      whole_answer = dispatch(App, whole)
      whole_spans = spans(App)
      paged_answer = dispatch(App, paged)
      paged_spans = spans(App)

      assert paged_answer == {:error, :duplicate_command}
      assert_same(whole_answer, paged_answer)

      # The two business events and the command's own, which the command item alone matched.
      assert page_sizes(paged_spans) == [3]
      assert matched(paged_spans) == matched(whole_spans)
      assert matched(paged_spans) == [3]
    end

    test "on a decision that adopts personal fields and lists no event" do
      scope = scope()
      claimed(scope, "a")
      claimed(scope, "b")

      claim_id = UUID.uuid4()
      whole = dispatch(App, command(Whole, scope, claim_id: claim_id))
      drain()

      personal = dispatch(App, command(Personal, scope, claim_id: claim_id))
      personal_spans = spans(App)

      assert_same(whole, personal)
      assert page_sizes(personal_spans) == [2]
      assert paged?(personal_spans) == [true]
    end
  end

  describe "a paged attempt" do
    test "completes on a store with a one-connection pool" do
      start!(PoolApp)

      scope = scope()
      claimed(scope, "a", PoolApp)
      claimed(scope, "b", PoolApp)

      assert {:ok, %ExecutionResult{aggregate_state: state}} =
               dispatch(PoolApp, command(Paged, scope))

      assert notes(state) == ["a", "b", "decided"]

      spans = spans(PoolApp)
      assert page_sizes(spans) == [2]
      assert paged?(spans) == [true]
    end

    for fetch <- [:narrow, :full] do
      test "folds its snapshot when a matched stream is hard deleted between two pages, fetched #{fetch}" do
        build!(unquote(fetch))
        start!(App)

        scope = scope()
        doomed = "other-" <> UUID.uuid4()
        seed_many(scope, @page)
        claimed(scope, "doomed", App, doomed)

        test = self()
        id = make_ref()
        store = Module.concat([App, "FrameworkEventStore"])

        # On the first page's stop, inside the paged attempt's transaction, another connection
        # of the pool hard deletes the stream whose event is on the second page.
        :telemetry.attach(
          id,
          @bodies_stop,
          fn _event, _measurements, %{application: App}, _config ->
            :telemetry.detach(id)

            deleted =
              Decree.FrameworkEventStore.delete_stream(doomed, :any_version, :hard, name: store)

            send(test, {:deleted, deleted})
          end,
          nil
        )

        on_exit(fn -> :telemetry.detach(id) end)

        assert {:ok, %ExecutionResult{aggregate_state: state}} =
                 dispatch(App, command(Paged, scope))

        assert_received {:deleted, :ok}
        assert length(state) == @page + 2
        assert state |> notes() |> Enum.take(-2) == ["doomed", "decided"]
        pages = spans(App)
        assert page_sizes(pages) == [@page, 1]
        assert_fetch(pages, unquote(fetch))

        # A dispatch after the delete reads what the store holds now.
        assert {:ok, %ExecutionResult{aggregate_state: state}} =
                 dispatch(App, command(Paged, scope))

        assert length(state) == @page + 1
        refute "doomed" in notes(state)
      end
    end

    test "is refused on `max_events` by its positions' count, before any page is read" do
      start!(App)

      scope = scope()
      for note <- ~w(a b c d e f), do: claimed(scope, note)

      assert {:error, :decision_query_too_large} =
               capture_log_answer(fn -> dispatch(App, command(Tight, scope)) end)

      spans = spans(App)
      assert page_sizes(spans) == []
      assert paged?(spans) == [true]
      assert matched(spans) == [6]

      assert_received {:telemetry, @refused, %{value: 6, limit: 5}, %{bound: :events}}
    end

    test "keeps no read: a failed condition retries with a fresh paged read" do
      start!(App)

      test = self()
      scope = scope()
      claimed(scope, "a")

      decide = fn state, command ->
        if notes(state) == ["a"] do
          send(test, {:deciding, self()})

          receive do
            :go -> :ok
          end
        end

        %Claimed{claim_id: command.claim_id, scope: "out-" <> command.scope, note: "decided"}
      end

      command = command(Paged, scope, decide: decide)
      task = Task.async(fn -> dispatch(App, command) end)

      assert_receive {:deciding, pid}
      claimed(scope, "rival")
      send(pid, :go)

      assert {:ok, %ExecutionResult{aggregate_state: state}} = Task.await(task, :infinity)
      assert notes(state) == ["a", "rival", "decided"]

      assert_receive {:telemetry, @stop, _measurements,
                      %{attempts: 2, incremental_attempts: 0, incremental_fallbacks: 0}}

      spans = spans(App)
      assert paged?(spans) == [true, true]
      assert page_sizes(spans) == [1, 2]
      assert matched(spans) == [1, 2]
    end

    test "gives its connection back when the dispatch times out inside the transaction" do
      start!(HoldApp)
      Process.register(self(), :paged_fold_hold)

      scope = scope()
      claimed(scope, "hold", HoldApp)

      assert {:error, :decision_execution_timeout} =
               capture_log_answer(fn -> dispatch(HoldApp, command(Paged, scope), 500) end)

      assert_received {:folding, holder}
      refute Process.alive?(holder)

      # The pool's one connection serves the next read.
      items = [[types: [PagedFoldFixtures.claimed()], tags: ["scope:" <> scope]]]

      assert {:ok, %{events: [%{data: %Claimed{note: "hold"}}]}} =
               EventStore.read_query(HoldApp, items, timeout: 5_000)
    end

    test "holds its connection no longer than the store's timeout, whatever the dispatch's" do
      start!(BoundApp)
      Process.register(self(), :paged_fold_hold)

      scope = scope()
      claimed(scope, "hold", BoundApp)

      task =
        Task.async(fn ->
          capture_log_answer(fn -> dispatch(BoundApp, command(Paged, scope), :infinity) end)
        end)

      assert_receive {:folding, holder}

      # The fold holds the pool's one connection inside its transaction. The store's timeout,
      # 500 ms, bounds that hold: past it the pool takes the connection back, and this read,
      # queued behind it with a timeout of its own, is served.
      items = [[types: [PagedFoldFixtures.claimed()], tags: ["scope:" <> scope]]]
      started = System.monotonic_time(:millisecond)

      assert {:ok, %{events: [_event]}} = EventStore.read_query(BoundApp, items, timeout: 5_000)
      assert System.monotonic_time(:millisecond) - started < 5_000
      assert Process.alive?(holder)

      send(holder, :go)

      # Every page was read under the snapshot before the hold, so the fold stands.
      assert {:ok, %ExecutionResult{aggregate_state: state}} = Task.await(task, :infinity)
      assert notes(state) == ["hold", "decided"]
    end

    for fetch <- [:narrow, :full] do
      test "answers an error, not another snapshot's events, once its hold outlasts the store's timeout, fetched #{fetch}" do
        build!(unquote(fetch))
        start!(PageBoundApp)
        Process.register(self(), :paged_fold_hold)

        scope = scope()
        claimed(scope, "hold", PageBoundApp)
        seed_many(scope, @page, 1, PageBoundApp)
        drain()

        task =
          Task.async(fn ->
            capture_log_answer(fn -> dispatch(PageBoundApp, command(Paged, scope), :infinity) end)
          end)

        # The fold holds on the first page's first event, inside the transaction.
        assert_receive {:folding, holder}, 30_000

        # Served only once the pool has taken the connection back, past the store's timeout. The
        # timeout, 2,000 ms, leaves the first page's read well inside it.
        items = [[types: [PagedFoldFixtures.claimed()], tags: ["scope:none"]]]
        assert {:ok, %{events: []}} = EventStore.read_query(PageBoundApp, items, timeout: 5_000)

        send(holder, :go)

        # The second page is read on a connection the pool has taken back: an error, not the
        # events of another snapshot.
        assert {:error, message} = Task.await(task, :infinity)
        assert is_binary(message)

        spans = spans(PageBoundApp)
        assert page_sizes(spans) == [@page, 1]
        assert matched(spans) == []
        assert_fetch(spans, unquote(fetch))
      end
    end

    test "answers a connection the pool cannot give it as a whole read answers it" do
      start!(HoldApp)
      Process.register(self(), :paged_fold_hold)

      scope = scope()
      claimed(scope, "hold", HoldApp)

      holding =
        Task.async(fn ->
          capture_log_answer(fn -> dispatch(HoldApp, command(Paged, scope), :infinity) end)
        end)

      assert_receive {:folding, holder}

      # The pool's one connection is held, so both queue for it and are dropped.
      whole =
        Task.async(fn ->
          capture_log_answer(fn -> dispatch(HoldApp, command(Whole, scope)) end)
        end)

      paged =
        Task.async(fn ->
          capture_log_answer(fn -> dispatch(HoldApp, command(Paged, scope)) end)
        end)

      assert {:error, whole_message} = Task.await(whole, :infinity)
      assert {:error, paged_message} = Task.await(paged, :infinity)
      assert whole_message =~ "connection not available"
      assert paged_message =~ "connection not available"

      send(holder, :go)

      assert {:ok, %ExecutionResult{}} = Task.await(holding, :infinity)
    end
  end

  # A whole read emits `[:decree, :decision, :read]` holding no connection, so a handler on it
  # may read the store. A paged attempt emits it, and a refusal's alarm, once its transaction
  # has given its connection back: on a one-connection pool, a handler's read queued behind
  # the transaction would be dropped.
  describe "a paged attempt's read event" do
    setup do
      start!(ReadHandlerApp)
      :ok
    end

    test "is emitted once its connection is released, so a handler on it can read the store" do
      scope = scope()
      claimed(scope, "a", ReadHandlerApp)
      claimed(scope, "b", ReadHandlerApp)
      read_in_handler(ReadHandlerApp, scope, [@read])

      assert {:ok, %ExecutionResult{aggregate_state: state}} =
               dispatch(ReadHandlerApp, command(Paged, scope))

      assert notes(state) == ["a", "b", "decided"]

      assert_receive {:handler_read, @read, read}
      assert {:ok, %{events: [_a, _b]}} = read

      spans = spans(ReadHandlerApp)
      assert page_sizes(spans) == [2]
      assert paged?(spans) == [true]
    end

    test "is emitted with the refusal's alarm once its connection is released, when refused on `max_events`" do
      scope = scope()
      for note <- ~w(a b c d e f), do: claimed(scope, note, ReadHandlerApp)
      read_in_handler(ReadHandlerApp, scope, [@read, @refused])

      assert {:error, :decision_query_too_large} =
               capture_log_answer(fn -> dispatch(ReadHandlerApp, command(Tight, scope)) end)

      assert_receive {:handler_read, @read, read}
      assert {:ok, %{events: [_ | _]}} = read
      assert_receive {:handler_read, @refused, refused}
      assert {:ok, %{events: [_ | _]}} = refused

      spans = spans(ReadHandlerApp)
      assert page_sizes(spans) == []
      assert paged?(spans) == [true]
      assert matched(spans) == [6]
    end
  end

  # A handler on `events` of `app` reads the scope's events from the store, with the store's
  # own timeout, and sends the test what the read answered. An assertion inside a handler
  # would only detach it, so the test asserts on the answer.
  defp read_in_handler(app, scope, events) do
    test = self()
    id = make_ref()
    items = [[types: [PagedFoldFixtures.claimed()], tags: ["scope:" <> scope]]]

    :telemetry.attach_many(
      id,
      events,
      fn
        event, _measurements, %{application: ^app}, _config ->
          send(test, {:handler_read, event, EventStore.read_query(app, items)})

        _event, _measurements, _metadata, _config ->
          :ok
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  # Under the transaction's snapshot every position the positions read answered has an event,
  # so a page that comes back short is a fault, answered as one, and never folded.
  describe "a page short of its positions" do
    test "answers `{:error, :paged_fold_missing_event}`, and no read event" do
      start!(ShortApp)

      scope = scope()
      claimed(scope, "a", ShortApp)
      claimed(scope, "b", ShortApp)

      assert {:error, :paged_fold_missing_event} =
               capture_log_answer(fn -> dispatch(ShortApp, command(Paged, scope)) end)

      spans = spans(ShortApp)
      assert page_sizes(spans) == [2]
      assert spans.reads == []
    end
  end

  # A whole read deserializes each event as it reads it, before `max_events` and step 3's
  # checks, so an event of a type this release does not know answers `:unknown_event_type`
  # there. A paged attempt decides those on the positions, before it reads any event, so they
  # answer first, and the unknown type only once they pass. Each appends nothing.
  describe "beside a matched event of an unknown type" do
    setup do
      start!(App)
      start!(StrictApp)
      :ok
    end

    test "a paged attempt refuses on `max_events` where the same decision read whole answers `:unknown_event_type`" do
      scope = scope()

      # The unknown event first, so the whole read, cut at `max_events + 1`, reads it.
      unknown(scope)
      for note <- ~w(a b c d e f), do: claimed(scope, note)

      claim_id = UUID.uuid4()
      query = with_unknown()

      paged = command(Tight, scope, claim_id: claim_id, query: query)

      assert {:error, :decision_query_too_large} =
               capture_log_answer(fn -> dispatch(App, paged) end)

      paged_spans = spans(App)
      assert page_sizes(paged_spans) == []
      assert paged?(paged_spans) == [true]
      # Both reads are cut at `max_events + 1`.
      assert matched(paged_spans) == [6]

      # `StrictApp`'s store module takes no paged fold, so the same decision reads whole.
      whole = command(Tight, scope, claim_id: claim_id, query: query)

      assert {:error, :unknown_event_type} =
               capture_log_answer(fn -> dispatch(StrictApp, whole) end)

      assert spans(StrictApp).reads == []

      assert stored("pftight-" <> claim_id, App) == []
    end

    test "a paged attempt with no refusal on its positions answers `:unknown_event_type` from its page" do
      scope = scope()
      claimed(scope, "a")
      unknown(scope)
      claimed(scope, "b")

      claim_id = UUID.uuid4()
      query = with_unknown()

      whole = dispatch(App, command(Whole, scope, claim_id: claim_id, query: query))
      whole_spans = spans(App)
      assert {:error, :unknown_event_type} = whole
      assert page_sizes(whole_spans) == []
      assert whole_spans.reads == []

      paged = dispatch(App, command(Paged, scope, claim_id: claim_id, query: query))
      assert {:error, :unknown_event_type} = paged

      # It passed its checks on the positions, then raised reading its one page, whose span
      # stops with the error; the read event, emitted once the fold is done, never was.
      paged_spans = spans(App)
      assert [%{positions: 3, error: :error}] = paged_spans.pages
      assert paged_spans.reads == []

      assert stored("pfwhole-" <> claim_id, App) == []
      assert stored("pfpaged-" <> claim_id, App) == []
    end

    test "a paged attempt refuses `:decision_not_activated` where the same decision read whole answers `:unknown_event_type`" do
      scope = scope()
      claimed(scope, "a")
      unknown(scope)

      claim_id = UUID.uuid4()
      query = with_unknown()

      paged = command(Gated, scope, claim_id: claim_id, query: query)

      assert {:error, :decision_not_activated} =
               capture_log_answer(fn -> dispatch(App, paged) end)

      paged_spans = spans(App)
      assert page_sizes(paged_spans) == []
      assert paged_spans.reads == []

      whole = command(Gated, scope, claim_id: claim_id, query: query)

      assert {:error, :unknown_event_type} =
               capture_log_answer(fn -> dispatch(StrictApp, whole) end)

      assert stored("pfgated-" <> claim_id, App) == []
    end
  end

  @unknown_type "Elixir.Decree.X16.NotYetReleasedPagedEvent"

  # An event of a type this release does not know, as a newer release would append it. The
  # type names no module, so the store's serializer does not know it.
  defp unknown(scope) do
    :ok =
      EventStore.append_to_stream(App, "other-" <> UUID.uuid4(), :any_version, [
        %EventData{
          event_type: @unknown_type,
          data: %{"note" => "from a newer release"},
          metadata: %{},
          tags: ["scope:" <> scope]
        }
      ])
  end

  # The scope's `Claimed` events and its events of the unknown type.
  defp with_unknown do
    fn command ->
      [[types: [PagedFoldFixtures.claimed(), @unknown_type], tags: ["scope:" <> command.scope]]]
    end
  end

  describe "a page's narrow fetch" do
    setup do
      start!(App)
      :ok
    end

    test "fetches a page again in full when a narrow event decodes to a struct with an upcaster" do
      on_exit(fn -> assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated end)
      Decree.ConsolidatedUpcasters.consolidate!()

      scope = scope()
      claimed(scope, "a")

      seed(%Recast{scope: scope, note: "recast"}, ["scope:" <> scope], App)

      query = fn command ->
        [
          [
            types: [PagedFoldFixtures.claimed(), Atom.to_string(Recast)],
            tags: ["scope:" <> command.scope]
          ]
        ]
      end

      {{whole, _whole_spans}, {paged, paged_spans}} = both(scope, query: query)

      assert {:ok, %ExecutionResult{aggregate_state: [_claimed, %Recasted{} = recasted, _d]}} =
               paged

      # The upcaster saw every key: the page was fetched again in full.
      assert is_binary(recasted.event_id) and is_integer(recasted.stream_version)
      assert %DateTime{} = recasted.created_at
      assert_same(whole, paged)

      assert [narrow, full] = paged_spans.pages
      assert narrow.positions == 2 and full.positions == 2
      assert Keyword.has_key?(narrow.opts, :narrow)
      refute Keyword.has_key?(full.opts, :narrow)
    end

    test "fetches every page in full when the upcaster protocol is not consolidated" do
      assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated

      scope = scope()
      claimed(scope, "a")
      claimed(scope, "b")

      {{whole, _whole_spans}, {paged, paged_spans}} = both(scope)

      assert_same(whole, paged)
      assert [page] = paged_spans.pages
      assert page.positions == 2
      refute Keyword.has_key?(page.opts, :narrow)
    end
  end

  describe "a page on protocols that are not consolidated" do
    # decree's test build does not consolidate protocols, as a consumer's build that turns
    # consolidation off does not. Unconsolidated, a protocol looks a value's implementation up
    # with `Code.ensure_compiled/1`, and a lookup that finds none (a type that falls back to
    # `Any`) asks the code server, every time. `Claimed` has neither a decoder nor an upcaster,
    # and its metadata decodes to a map, which has no decoder either.
    @misses [
      Module.concat(Decree.Event.Upcaster, Claimed),
      Module.concat(Decree.Serialization.JsonDecoder, Claimed),
      Module.concat(Decree.Serialization.JsonDecoder, Map)
    ]

    setup do
      start!(App)
      :ok
    end

    test "looks each implementation up once a page, not once an event" do
      refute Decree.Event.Upcaster.__protocol__(:consolidated?)
      refute Decree.Serialization.JsonDecoder.__protocol__(:consolidated?)
      for impl <- @misses, do: refute(Code.ensure_loaded?(impl))

      # The probe sees a lookup: each protocol called once looks up once.
      test = self()

      assert %{^test => control} =
               lookups(fn ->
                 Decree.Serialization.JsonDecoder.decode(%Claimed{})
                 Decree.Serialization.JsonDecoder.decode(%{})
                 Decree.Event.Upcaster.upcast(%Claimed{}, %{})
               end)

      assert control == Map.new(@misses, &{&1, 1})

      scope = scope()
      seed_many(scope, 50)

      # The process that reads the page, which also decodes and upcasts it. Any other process,
      # such as a subscription catching up on the events just seeded, is not counted.
      id = make_ref()

      :telemetry.attach(
        id,
        [:decree, :event_store, :read_bodies, :start],
        fn _event, _measurements, %{application: App}, _config ->
          send(test, {:page_reader, self()})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(id) end)

      lookups =
        lookups(fn ->
          assert {:ok, %ExecutionResult{aggregate_state: state}} =
                   dispatch(App, command(Paged, scope))

          assert length(state) == 51
        end)

      assert_received {:page_reader, reader}
      refute_received {:page_reader, _reader}

      spans = spans(App)
      assert page_sizes(spans) == [50]
      assert_fetch(spans, :full)
      assert Map.get(lookups, reader) == Map.new(@misses, &{&1, 1})
    end
  end

  describe "a decision's whole read on protocols that are not consolidated" do
    setup do
      start!(App)
      :ok
    end

    # The same lookups as a page's (see "a page on protocols that are not consolidated"), on a
    # decision read whole: each read looks each implementation up once, not once an event.
    test "looks each implementation up once a read, not once an event" do
      refute Decree.Event.Upcaster.__protocol__(:consolidated?)
      refute Decree.Serialization.JsonDecoder.__protocol__(:consolidated?)

      scope = scope()
      seed_many(scope, 50)

      # The process that sends the reads, which also decodes and upcasts them.
      test = self()
      id = make_ref()

      :telemetry.attach(
        id,
        [:decree, :event_store, :read_query, :start],
        fn _event, _measurements, %{application: App}, _config ->
          send(test, {:reader, self()})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(id) end)

      lookups =
        lookups(fn ->
          assert {:ok, %ExecutionResult{aggregate_state: state}} =
                   dispatch(App, command(Whole, scope))

          assert length(state) == 51
        end)

      :telemetry.detach(id)
      assert [reader] = readers() |> Enum.uniq()

      spans = spans(App)
      assert page_sizes(spans) == []
      assert paged?(spans) == [false]
      assert spans.queries >= 1

      # One lookup of each a read at most, however many events it reads.
      assert %{} = reader_lookups = Map.get(lookups, reader)
      assert Map.keys(reader_lookups) |> Enum.sort() == Enum.sort(@misses)
      for {_impl, count} <- reader_lookups, do: assert(count <= spans.queries)
    end
  end

  defp readers do
    receive do
      {:reader, pid} -> [pid | readers()]
    after
      0 -> []
    end
  end

  # The lookups `fun` made of each of `@misses` through `Code.ensure_compiled/1`, the lookup an
  # unconsolidated protocol makes, counted per process and implementation. A process cannot
  # receive its own trace, so a collector does.
  defp lookups(fun) do
    collector = spawn_link(fn -> collect_lookups(%{}) end)
    session = :trace.session_create(:paged_fold_lookups, collector, [])

    try do
      spec = for impl <- @misses, do: {[impl], [], []}
      1 = :trace.function(session, {Code, :ensure_compiled, 1}, spec, [:local])
      :trace.process(session, :all, true, [:call])

      fun.()

      :trace.process(session, :all, false, [:call])
      ref = :trace.delivered(session, :all)

      receive do
        {:trace_delivered, :all, ^ref} -> :ok
      end

      send(collector, {:lookups, self()})

      receive do
        {:lookups, lookups} -> lookups
      end
    after
      :trace.session_destroy(session)
    end
  end

  defp collect_lookups(acc) do
    receive do
      {:trace, pid, :call, {Code, :ensure_compiled, [impl]}} ->
        acc
        |> Map.update(pid, %{impl => 1}, &Map.update(&1, impl, 1, fn n -> n + 1 end))
        |> collect_lookups()

      {:lookups, pid} ->
        send(pid, {:lookups, acc})
    end
  end

  describe "a store module not made with `use Decree.Store`" do
    test "reads a paged decision whole, with no transaction, and answers the same" do
      start!(App)
      start!(StrictApp)
      Process.register(self(), :paged_strict_recorder)

      scope = scope()
      claimed(scope, "a")
      claimed(scope, "b")

      claim_id = UUID.uuid4()
      whole = dispatch(App, command(Whole, scope, claim_id: claim_id))
      drain()
      strict_reads()

      paged = dispatch(StrictApp, command(Paged, scope, claim_id: claim_id))
      paged_spans = spans(StrictApp)

      assert_same(whole, paged)
      assert page_sizes(paged_spans) == []
      assert paged?(paged_spans) == [false]

      assert [keys] = strict_reads()
      refute :positions_only in keys
      refute :narrow in keys
    end
  end

  describe "Decree.EventStore.read_query/3" do
    test "refuses `positions_only:`, and sends nothing" do
      start!(App)

      items = [[types: [PagedFoldFixtures.claimed()], tags: ["scope:" <> scope()]]]

      for value <- [true, false] do
        assert_raise ArgumentError, ~r/`:positions_only`/, fn ->
          EventStore.read_query(App, items, positions_only: value, position_items: [0])
        end
      end

      assert spans(App).queries == 0
    end

    # `bounded:` is internal to a decision's whole read (sparklespace#11193): the facade reads
    # every match with its event.
    test "refuses `bounded:`, and sends nothing" do
      start!(App)

      items = [[types: [PagedFoldFixtures.claimed()], tags: ["scope:" <> scope()]]]

      for value <- [true, false] do
        assert_raise ArgumentError, ~r/`:bounded`/, fn ->
          EventStore.read_query(App, items, bounded: value, position_items: [0])
        end
      end

      assert spans(App).queries == 0
    end
  end

  # The option keys `StrictStore.read_query/2` has been sent since the last call.
  defp strict_reads(acc \\ []) do
    receive do
      {:strict_read_query, keys} -> strict_reads([keys | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp capture_log_answer(fun) do
    test = self()

    ExUnit.CaptureLog.capture_log(fn -> send(test, {:answer, fun.()}) end)

    receive do
      {:answer, answer} -> answer
    end
  end
end
