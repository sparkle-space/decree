# decision_append_bench.exs - do decision appends contend acceptably under the store's `$all`
# lock, compared with today's aggregate appends? (sparkle-space/sparklespace#9633, P1 item 3 of
# the decisions-as-default plan.) A MEASUREMENT, not a test: no assertion gates anything, it
# prints tables and writes a JSON file. It repeats the LM-1 method (sparklespace
# `docs/research/2026-10-28-es-toolkit-design.md` §2.2 and Appendix B) with decree's shipped
# functions in place of LM-1's stand-in raw-SQL probes. `test_ignore_filters` skips
# `test/store/manual/`, so it never enters an ExUnit run or CI.
#
#     MIX_ENV=test mix run test/store/manual/decision_append_bench.exs -- [options]
#
# Connection: `DECREE_PG_HOST`, `DECREE_PG_PORT`, `DECREE_PG_USER` and `DECREE_PG_PASSWORD`, as
# `config/test.exs` reads them, or `--password-file <path>` in place of the password variable.
# The password is never printed. The script creates its own database, `decree_bench_<random>`,
# initialises the store schema in it, and drops it at exit unless `--keep` is given. It never
# touches the test databases or the sandboxed stores.
#
# What it measures, each one event (two for the multi-stream modes) appended to a stream the
# writer already has, by writers that never share an identity or a tag:
#
#   Dispatch layer, through `App.dispatch/2` (the acceptance bar is judged here):
#     aggregate  - a plain aggregate route;
#     rule       - an aggregate route with `rule:` (a one-item `Decree.Decision.Rule`): the
#                  rule's conditional append;
#     decision1  - a `decide` route whose `query/2` answers one item;
#     decision5  - the same with five items;
#     decision2  - one item, `decide/2` answering `{:streams, [...]}` over two of the writer's
#                  streams (the multi-stream append).
#   Store layer, the store module called directly, at the stream's known expected version:
#     store_plain - `append_to_stream`;
#     store_cond1 - `append_to_stream` with `condition: [items: <1 item>, after: <$all head>]`;
#     store_cond5 - the same with 5 items;
#     store_two   - `append_to_streams` over two streams, with a 1-item condition.
#     `after` is the `$all` head read just before each append, outside the timed region.
#
# Every item names `Elixir.Bench.Seeded`, appended once per writer at setup and never by a
# measured append, with tags of that writer alone. So the set an item matches is constant
# through the run, and a writer's appends never fail another writer's condition.
#
# Runs:
#   closed - LM-1's method: for each writer count and dispatch mode, every writer dispatches
#            `--n` times back to back. p50/p95/p99/max per call, and ops/s over wall time.
#   store  - the same closed loop over the store-layer modes.
#   open   - the acceptance bar: per dispatch mode and rate, Poisson arrivals from a fixed
#            seed (the same schedule for every mode at a rate) over a duration, served FIFO by a
#            pool of `--open-workers` workers, each owning its own identities. Latency is taken
#            from the SCHEDULED arrival, so queueing counts. Start lag (send - scheduled) and
#            service time (finish - send) are reported beside it.
#
# Each run starts the application (its store pool included), warms every writer up with one
# unmeasured call, measures, and stops the application, so `pg_stat_database.deadlocks` is read
# from a fresh connection once every backend of the run has exited (a backend flushes the
# counter on exit). A check at start provokes one real deadlock to show the counter counts.
#
# Options (lists are comma-separated):
#   --only closed,open,store   which runs (default: all three)
#   --modes <list>             which modes (default: all nine)
#   --writers 1,4,16,64        closed-loop writer counts
#   --n 500                    calls per writer in a closed-loop run
#   --rates 8.5,70             open-loop arrival rates per second (fractions allowed)
#   --durations 150,30         open-loop seconds, paired with --rates by position
#   --open-workers 64          open-loop worker pool
#   --seed 9633                arrival-schedule seed
#   --preload-streams 2000     preload: streams ...
#   --preload-events 50        ... of this many events each, each tagged twice
#   --pool-size <n>            store pool (default: max(writers, open workers) + 16)
#   --password-file <path>     read the password from this file
#   --out <path>               JSON output (default: under the system tmp directory)
#   --keep                     keep the database
#   --micro-calls 200000       calls per protocol micro-measurement
#
# Protocols: :test compiles them unconsolidated. A struct with no implementation of its own
# reaches a protocol's `Any` fallback through a lookup that cost 15 to 190 us a call in the
# smoke runs, against 0.2 us for a struct with one, and only the rule and decision modes read
# an event (their `Seeded`). So every event the measured paths append or read implements, as
# identity, each protocol decree dispatches on with an `Any` fallback (`Bench.Plain`), and
# that :test-only cost stays out of the comparison. The protocol table at the top of the
# output still times both, `Bench.Preloaded` standing for a struct with none.

defmodule Bench.Plain do
  @moduledoc false

  # Identity implementations of `Decree.Event.Tags`, `Decree.Event.Upcaster`,
  # `Decree.Serialization.JsonDecoder` and `Decree.Event.PersonalFields`, the protocols with
  # `@fallback_to_any true` in decree's `lib/`.
  defmacro __using__(_opts) do
    quote do
      defimpl Decree.Event.Tags do
        def tags(_event, _context), do: {:ok, []}
      end

      defimpl Decree.Event.Upcaster do
        def upcast(event, _metadata), do: event
      end

      defimpl Decree.Serialization.JsonDecoder do
        def decode(data), do: data
      end

      defimpl Decree.Event.PersonalFields do
        def declaration(_event), do: nil
      end
    end
  end
end

defmodule Bench.Seeded do
  @moduledoc false
  @derive Jason.Encoder
  defstruct [:writer]

  use Bench.Plain
end

defmodule Bench.Created do
  @moduledoc false
  @derive Jason.Encoder
  defstruct [:agg_id]

  use Bench.Plain
end

defmodule Bench.Noted do
  @moduledoc false
  @derive Jason.Encoder
  defstruct [:id, :mode]

  use Bench.Plain
end

defmodule Bench.Preloaded do
  @moduledoc false

  # Never read, and the micro-measurement's struct with no implementation of its own.
  @derive Jason.Encoder
  defstruct [:body]
end

defmodule Bench.CreateAgg do
  @moduledoc false
  use Decree.Command
  defstruct [:command_id, :agg_id]
end

defmodule Bench.Note do
  @moduledoc false
  use Decree.Command
  defstruct [:command_id, :agg_id]
end

defmodule Bench.RuledNote do
  @moduledoc false
  use Decree.Command
  defstruct [:command_id, :agg_id, :writer, :rule_result]
end

defmodule Bench.D1 do
  @moduledoc false
  use Decree.Command
  defstruct [:command_id, :dec_id, :writer]
end

defmodule Bench.D5 do
  @moduledoc false
  use Decree.Command
  defstruct [:command_id, :dec_id, :writer]
end

defmodule Bench.D2 do
  @moduledoc false
  use Decree.Command
  defstruct [:command_id, :dec_id, :dec2_id, :writer]
end

defmodule Bench.Items do
  @moduledoc false

  @seeded "Elixir.Bench.Seeded"

  def seeded_type, do: @seeded

  def writer_tag(writer), do: "bwriter:" <> writer
  def slot_tag(writer, slot), do: "slot:" <> writer <> "-" <> Integer.to_string(slot)

  # One item: the writer's own `Seeded` event.
  def one(writer), do: [[types: [@seeded], tags: [writer_tag(writer)]]]

  # Five items, each led by a tag only the writer's `Seeded` event carries.
  def five(writer), do: for(slot <- 1..5, do: [types: [@seeded], tags: [slot_tag(writer, slot)]])

  def seeded_tags(writer),
    do: [writer_tag(writer) | for(slot <- 1..5, do: slot_tag(writer, slot))]
end

defmodule Bench.Agg do
  @moduledoc false

  # Counts, never keeps a list: a per-call cost that does not grow with the run.
  alias Decree.Decision.Rule.Result

  defstruct [:agg_id, notes: 0]

  def execute(%__MODULE__{agg_id: nil}, %Bench.CreateAgg{agg_id: agg_id}),
    do: %Bench.Created{agg_id: agg_id}

  def execute(%__MODULE__{agg_id: nil}, _command), do: {:error, :no_aggregate}
  def execute(%__MODULE__{}, %Bench.CreateAgg{}), do: {:error, :aggregate_exists}
  def execute(%__MODULE__{agg_id: id}, %Bench.Note{}), do: %Bench.Noted{id: id, mode: "aggregate"}

  def execute(%__MODULE__{agg_id: id}, %Bench.RuledNote{rule_result: %Result{events: events}}) do
    case events do
      [%Bench.Seeded{}] -> %Bench.Noted{id: id, mode: "rule"}
      other -> {:error, {:unexpected_rule_fold, length(other)}}
    end
  end

  def apply(%__MODULE__{} = state, %Bench.Created{agg_id: agg_id}),
    do: %__MODULE__{state | agg_id: agg_id}

  def apply(%__MODULE__{notes: notes} = state, %Bench.Noted{}),
    do: %__MODULE__{state | notes: notes + 1}
end

defmodule Bench.Rule do
  @moduledoc false
  use Decree.Decision.Rule

  @impl Decree.Decision.Rule
  def query(%Bench.RuledNote{writer: writer}, _tag_context), do: Bench.Items.one(writer)
end

defmodule Bench.Folding do
  @moduledoc false

  # The fold and decide every bench decision shares: it counts the `Seeded` events it read, and
  # appends only on exactly one, so a fold that grew or shrank answers an error.
  defmacro __using__(mode: mode) do
    quote do
      use Decree.Decision, create: false

      @impl Decree.Decision
      def command_window_ms, do: :timer.minutes(5)

      @impl Decree.Decision
      def initial_state, do: 0

      @impl Decree.Decision
      def evolve(count, %Bench.Seeded{}), do: count + 1
      # Step 8 applies the new events to the state too.
      def evolve(count, %Bench.Noted{}), do: count

      @impl Decree.Decision
      def decide(1, command), do: decided(command)
      def decide(count, _command), do: {:error, {:unexpected_fold, count}}

      defp noted(id), do: %Bench.Noted{id: id, mode: unquote(mode)}
    end
  end
end

defmodule Bench.Decide1 do
  @moduledoc false
  use Bench.Folding, mode: "decision1"

  @impl Decree.Decision
  def query(%Bench.D1{writer: writer}, _tag_context), do: Bench.Items.one(writer)

  defp decided(%Bench.D1{dec_id: id}), do: noted(id)
end

defmodule Bench.Decide5 do
  @moduledoc false
  use Bench.Folding, mode: "decision5"

  @impl Decree.Decision
  def query(%Bench.D5{writer: writer}, _tag_context), do: Bench.Items.five(writer)

  defp decided(%Bench.D5{dec_id: id}), do: noted(id)
end

defmodule Bench.Decide2 do
  @moduledoc false
  use Bench.Folding, mode: "decision2"

  @impl Decree.Decision
  def query(%Bench.D2{writer: writer}, _tag_context), do: Bench.Items.one(writer)

  # The route's member first, with the route's kind, then the writer's second stream.
  defp decided(%Bench.D2{dec_id: id, dec2_id: id2}) do
    {:streams, [{:dec, id, noted(id)}, {:dec, id2, noted(id2)}]}
  end
end

defmodule Bench.Router do
  @moduledoc false
  use Decree.Commands.Router

  identify Bench.Agg, by: :agg_id, prefix: "bagg-"

  dispatch [Bench.CreateAgg, Bench.Note], to: Bench.Agg
  dispatch Bench.RuledNote, to: Bench.Agg, rule: Bench.Rule

  decide(Bench.D1, to: Bench.Decide1, identity: :dec_id, identity_prefix: "bdec1-")
  decide(Bench.D5, to: Bench.Decide5, identity: :dec_id, identity_prefix: "bdec5-")
  decide(Bench.D2, to: Bench.Decide2, identity: :dec_id, identity_prefix: "bdec2-")
end

defmodule Bench.Store do
  @moduledoc false
  use Decree.Store, otp_app: :decree
end

defmodule Bench.App do
  @moduledoc false

  # The decision prefixes and the store layer's conditional prefix, and the rule's target. The
  # aggregate's own prefix is not one of them, so its plain commands append.
  use Decree.Application,
    otp_app: :decree,
    event_store: [
      event_store: Bench.Store,
      conditional_appends: [
        stream_prefixes: ["bdec1-", "bdec5-", "bdec2-", "bcond-"],
        targets: [Bench.Agg]
      ]
    ],
    registry: :local

  router Bench.Router
  router Decree.TagIndexFixtures.Router

  # The bench database and pool, known only at runtime.
  def init(config) do
    store_opts = :persistent_term.get({Bench, :store_opts})

    {:ok, Keyword.update!(config, :event_store, &Keyword.merge(&1, store_opts))}
  end
end

defmodule Bench do
  @moduledoc false

  alias Decree.Store.{Config, EventData, LockSession}
  alias Decree.Store.Storage.{Database, Initializer}
  alias Decree.UUID

  @dispatch_modes [:aggregate, :rule, :decision1, :decision5, :decision2]
  @store_modes [:store_plain, :store_cond1, :store_cond5, :store_two]
  @dispatch_timeout 60_000

  @telemetry_events [
    [:decree, :decision, :retry],
    [:decree, :decision, :execute, :stop],
    [:decree, :decision, :read],
    [:decree, :decision, :refused],
    [:decree, :aggregate, :execute, :stop],
    [:decree, :application, :dispatch, :stop]
  ]

  # ---------------------------------------------------------------------------------------
  # Options

  def parse_args(argv) do
    argv = Enum.drop_while(argv, &(&1 == "--"))

    {opts, rest, invalid} =
      OptionParser.parse(argv,
        strict: [
          only: :string,
          modes: :string,
          writers: :string,
          n: :integer,
          rates: :string,
          durations: :string,
          open_workers: :integer,
          seed: :integer,
          preload_streams: :integer,
          preload_events: :integer,
          pool_size: :integer,
          password_file: :string,
          out: :string,
          keep: :boolean,
          micro_calls: :integer
        ]
      )

    if rest != [] or invalid != [] do
      raise ArgumentError, "unknown arguments: #{inspect(rest ++ invalid)}"
    end

    runs = list(opts[:only], &String.to_existing_atom/1, [:closed, :open, :store])
    modes = list(opts[:modes], &String.to_existing_atom/1, @dispatch_modes ++ @store_modes)
    writers = list(opts[:writers], &String.to_integer/1, [1, 4, 16, 64])
    rates = list(opts[:rates], &number/1, [8.5, 70])
    durations = list(opts[:durations], &number/1, [150, 30])

    for run <- runs,
        run not in [:closed, :open, :store],
        do: raise(ArgumentError, "--only #{run}")

    for mode <- modes,
        mode not in (@dispatch_modes ++ @store_modes),
        do: raise(ArgumentError, "--modes #{mode}")

    if length(rates) != length(durations) do
      raise ArgumentError, "--rates and --durations pair by position: give as many of each"
    end

    open_workers = Keyword.get(opts, :open_workers, 64)
    max_writers = Enum.max([open_workers | writers])

    %{
      runs: runs,
      modes: modes,
      writers: writers,
      n: Keyword.get(opts, :n, 500),
      rates: Enum.zip(rates, durations),
      open_workers: open_workers,
      seed: Keyword.get(opts, :seed, 9633),
      preload_streams: Keyword.get(opts, :preload_streams, 2_000),
      preload_events: Keyword.get(opts, :preload_events, 50),
      identities: max_writers,
      pool_size: Keyword.get(opts, :pool_size, max_writers + 16),
      password_file: opts[:password_file],
      out:
        Keyword.get_lazy(opts, :out, fn ->
          Path.join(System.tmp_dir!(), "decision_append_bench_#{System.os_time(:second)}.json")
        end),
      keep: Keyword.get(opts, :keep, false),
      micro_calls: Keyword.get(opts, :micro_calls, 200_000)
    }
  end

  defp list(nil, _parse, default), do: default

  defp list(value, parse, _default) do
    value |> String.split(",", trim: true) |> Enum.map(&(&1 |> String.trim() |> parse.()))
  end

  defp number(string) do
    case Float.parse(string) do
      {value, ""} -> if value == trunc(value), do: trunc(value), else: value
      _other -> raise ArgumentError, "not a number: #{string}"
    end
  end

  # ---------------------------------------------------------------------------------------
  # Connection and database

  def pg(opts) do
    password =
      case {System.get_env("DECREE_PG_PASSWORD"), opts.password_file} do
        {nil, nil} -> "postgres"
        {_env, path} when is_binary(path) -> path |> File.read!() |> String.trim()
        {env, nil} -> env
      end

    [
      username: System.get_env("DECREE_PG_USER", "postgres"),
      password: password,
      hostname: System.get_env("DECREE_PG_HOST", "localhost"),
      port: String.to_integer(System.get_env("DECREE_PG_PORT", "5432"))
    ]
  end

  def store_config(pg, database, pool_size) do
    true = String.starts_with?(database, "decree_bench_")

    Config.parse(
      pg ++
        [
          database: database,
          serializer: Decree.Serialization.JsonSerializer,
          pool_size: pool_size,
          # A queued checkout under 64 writers waits; it must not be dropped.
          queue_target: 5_000,
          queue_interval: 30_000
        ]
    )
  end

  def create_database!(config) do
    true = String.starts_with?(config[:database], "decree_bench_")
    :ok = Database.create(config)

    # The database is ours from here on: a failed initializer drops it before re-raising.
    try do
      conn = connect(config)

      try do
        {:ok, _} = Initializer.run!(conn, config)
      after
        GenServer.stop(conn)
      end
    catch
      kind, reason ->
        drop_database(config)
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  def drop_database(config) do
    true = String.starts_with?(config[:database], "decree_bench_")

    case Database.drop(config) do
      :ok ->
        IO.puts("\ndropped database #{config[:database]}")

      {:error, reason} ->
        IO.puts("\ncould not drop database #{config[:database]}: #{inspect(reason)}")
    end
  end

  def connect(config) do
    {:ok, conn} =
      config
      |> Config.default_postgrex_opts()
      |> Keyword.put(:pool_size, 1)
      |> Postgrex.start_link()

    conn
  end

  def leftover_databases(config) do
    conn = config |> Keyword.put(:database, "postgres") |> connect()

    %Postgrex.Result{rows: rows} =
      Postgrex.query!(
        conn,
        "SELECT datname FROM pg_database WHERE datname LIKE 'decree\\_bench\\_%' ORDER BY 1",
        []
      )

    GenServer.stop(conn)
    List.flatten(rows)
  end

  def settings(config, opts) do
    conn = connect(config)

    %Postgrex.Result{rows: [row]} =
      Postgrex.query!(
        conn,
        """
        SELECT version(), current_setting('fsync'), current_setting('synchronous_commit'),
          current_setting('full_page_writes'), current_setting('max_connections'),
          current_setting('shared_buffers'), current_setting('deadlock_timeout')
        """,
        []
      )

    GenServer.stop(conn)

    [version, fsync, sync_commit, fpw, max_conn, shared_buffers, deadlock_timeout] = row

    %{
      postgres_version: version,
      fsync: fsync,
      synchronous_commit: sync_commit,
      full_page_writes: fpw,
      max_connections: max_conn,
      shared_buffers: shared_buffers,
      deadlock_timeout: deadlock_timeout,
      decree_version: to_string(Application.spec(:decree, :vsn)),
      git_head: git_head(),
      elixir: System.version(),
      otp: System.otp_release(),
      schedulers_online: System.schedulers_online(),
      pool_size: opts.pool_size,
      tags_protocol_consolidated: Protocol.consolidated?(Decree.Event.Tags),
      logger_level: Logger.level(),
      database: config[:database]
    }
  end

  # Only this directory's own checkout: the v0.5.0 archive is not one, and must not report
  # an enclosing repository's head.
  defp git_head do
    cwd = File.cwd!()

    with {top, 0} <- System.cmd("git", ["rev-parse", "--show-toplevel"], stderr_to_stdout: true),
         true <- Path.expand(String.trim(top)) == Path.expand(cwd),
         {head, 0} <- System.cmd("git", ["rev-parse", "HEAD"], stderr_to_stdout: true) do
      String.trim(head)
    else
      _other -> nil
    end
  rescue
    _error -> nil
  end

  # ---------------------------------------------------------------------------------------
  # Deadlocks

  # Waits until no other client backend is on the bench database, then reads the counter on a
  # connection of its own, in autocommit (`stats_fetch_consistency` keeps a snapshot for a
  # transaction).
  def deadlocks(config) do
    conn = connect(config)

    wait_until(15_000, fn ->
      %Postgrex.Result{rows: [[others]]} =
        Postgrex.query!(
          conn,
          "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 " <>
            "AND pid <> pg_backend_pid() AND backend_type = 'client backend'",
          [config[:database]]
        )

      others == 0
    end)

    %Postgrex.Result{rows: [[deadlocks]]} =
      Postgrex.query!(
        conn,
        "SELECT deadlocks FROM pg_stat_database WHERE datname = $1",
        [config[:database]]
      )

    GenServer.stop(conn)
    deadlocks
  end

  defp wait_until(timeout, fun) do
    cond do
      fun.() -> :ok
      timeout <= 0 -> raise "timed out waiting on the bench database's backends"
      true -> pause(20, fn -> wait_until(timeout - 20, fun) end)
    end
  end

  # The load test's `assert_counter_sees_a_deadlock`: two sessions take two stream rows in
  # opposite orders, so the server detects one deadlock, and the counter must move by one.
  def counter_sees_a_deadlock!(config, [stream_a, stream_b]) do
    before = deadlocks(config)
    postgrex_config = Config.default_postgrex_opts(config)
    observer = connect(config)

    first = LockSession.start(postgrex_config)
    second = LockSession.start(postgrex_config)

    :ok = LockSession.run(first, &lock_row(&1, stream_a))
    :ok = LockSession.run(second, &lock_row(&1, stream_b))

    waiting = LockSession.start_run(first, &lock_row(&1, stream_b))
    LockSession.wait_until_blocked(observer, first.backend, second.backend)
    closing = LockSession.start_run(second, &lock_row(&1, stream_a))

    answers = [LockSession.await_run(waiting), LockSession.await_run(closing)]

    detected =
      Enum.count(answers, &match?(%Postgrex.Error{postgres: %{code: :deadlock_detected}}, &1))

    LockSession.rollback(first)
    LockSession.rollback(second)

    for conn <- [first.conn, second.conn, observer], do: GenServer.stop(conn)

    after_deadlock = deadlocks(config)

    if detected != 1 or after_deadlock != before + 1 do
      raise "the deadlock counter does not count here: #{detected} detected, " <>
              "counter #{before} -> #{after_deadlock}"
    end

    %{detected: detected, counter_before: before, counter_after: after_deadlock}
  end

  defp lock_row(tx, stream_uuid) do
    case Postgrex.query(
           tx,
           "SELECT 1 FROM streams WHERE stream_uuid = $1 FOR NO KEY UPDATE",
           [stream_uuid]
         ) do
      {:ok, %Postgrex.Result{num_rows: 1}} -> :ok
      {:error, error} -> error
    end
  end

  # ---------------------------------------------------------------------------------------
  # Application lifecycle

  # Answers once the store's pool has every connection open, so no connection setup lands in a
  # measured call. The pool connects in the background as it starts.
  def start_app(config) do
    {:ok, pid} = Bench.App.start_link()
    Process.unlink(pid)

    conn = connect(config)

    wait_until(15_000, fn ->
      %Postgrex.Result{rows: [[backends]]} =
        Postgrex.query!(
          conn,
          "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 " <>
            "AND pid <> pg_backend_pid() AND backend_type = 'client backend'",
          [config[:database]]
        )

      backends >= config[:pool_size]
    end)

    GenServer.stop(conn)
    pid
  end

  def stop_app(pid), do: Supervisor.stop(pid, :normal, 60_000)

  # ---------------------------------------------------------------------------------------
  # Telemetry

  def attach_telemetry do
    :ets.new(:bench_run, [:named_table, :public, :set, read_concurrency: true])
    :ets.new(:bench_tel, [:named_table, :public, :duplicate_bag, write_concurrency: true])

    :telemetry.attach_many(
      "decision-append-bench",
      @telemetry_events,
      &__MODULE__.handle_telemetry/4,
      nil
    )
  end

  def handle_telemetry(event, measurements, metadata, _config) do
    case :ets.lookup(:bench_run, :current) do
      [{:current, run}] -> record(run, event, measurements, metadata)
      [] -> :ok
    end
  end

  defp record(run, [:decree, :decision, :retry], _measurements, metadata) do
    :ets.insert(:bench_tel, {run, :retry, Map.get(metadata, :reason)})
  end

  defp record(run, [:decree, :decision, :execute, :stop], measurements, metadata) do
    :ets.insert(:bench_tel, {run, :decision_execute_us, us(measurements.duration)})

    case Map.get(metadata, :attempts) do
      attempts when is_integer(attempts) and attempts > 1 ->
        :ets.insert(:bench_tel, {run, :attempts_over_one, attempts})

      _attempts ->
        :ok
    end
  end

  defp record(run, [:decree, :decision, :read], measurements, _metadata) do
    :ets.insert(:bench_tel, [
      {run, :read_time_us, us(measurements.read_time)},
      {run, :fold_time_us, us(measurements.fold_time)},
      {run, :items, measurements.items},
      {run, :probes, measurements.probes},
      {run, :matched_events, measurements.matched_events}
    ])
  end

  defp record(run, [:decree, :decision, :refused], _measurements, metadata) do
    :ets.insert(:bench_tel, {run, :refused, Map.get(metadata, :bound)})
  end

  defp record(run, [:decree, :aggregate, :execute, :stop], measurements, _metadata) do
    :ets.insert(:bench_tel, {run, :aggregate_execute_us, us(measurements.duration)})
  end

  defp record(run, [:decree, :application, :dispatch, :stop], measurements, _metadata) do
    :ets.insert(:bench_tel, {run, :app_dispatch_us, us(measurements.duration)})
  end

  defp us(native), do: System.convert_time_unit(native, :native, :microsecond)

  def telemetry_summary(run) do
    rows = :ets.match_object(:bench_tel, {run, :_, :_})
    by_key = Enum.group_by(rows, &elem(&1, 1), &elem(&1, 2))

    spans =
      for key <- [:decision_execute_us, :aggregate_execute_us, :app_dispatch_us],
          values = Map.get(by_key, key, []),
          values != [],
          into: %{},
          do: {key, latency(values, [0.5, 0.95, 0.99])}

    reads =
      for key <- [:read_time_us, :fold_time_us],
          values = Map.get(by_key, key, []),
          values != [],
          into: %{},
          do: {key, latency(values, [0.5, 0.95])}

    shapes =
      for key <- [:items, :probes, :matched_events],
          values = Map.get(by_key, key, []),
          values != [],
          into: %{},
          do: {key, frequencies(values)}

    %{
      retries: length(Map.get(by_key, :retry, [])),
      retry_reasons: frequencies(Map.get(by_key, :retry, [])),
      attempts_over_one: length(Map.get(by_key, :attempts_over_one, [])),
      refused: frequencies(Map.get(by_key, :refused, [])),
      spans: spans,
      reads: reads,
      shapes: shapes
    }
  end

  defp frequencies(values) do
    values |> Enum.frequencies() |> Map.new(fn {value, count} -> {label(value), count} end)
  end

  # ---------------------------------------------------------------------------------------
  # Identities and setup

  def identity do
    %{
      writer: UUID.uuid4(),
      agg: UUID.uuid4(),
      ragg: UUID.uuid4(),
      d1: UUID.uuid4(),
      d5: UUID.uuid4(),
      d2: UUID.uuid4(),
      d2b: UUID.uuid4(),
      plain: "bplain-" <> UUID.uuid4(),
      cond1: "bcond-" <> UUID.uuid4(),
      cond5: "bcond-" <> UUID.uuid4(),
      two_a: "bcond-" <> UUID.uuid4(),
      two_b: "bcond-" <> UUID.uuid4()
    }
  end

  def preload!(streams, events_per_stream) do
    body = String.duplicate("x", 300)

    1..streams
    |> Task.async_stream(
      fn stream ->
        guarded(fn ->
          id = UUID.uuid4()
          group = "group:" <> Integer.to_string(rem(stream, 100))

          events =
            for _event <- 1..events_per_stream do
              %EventData{
                event_id: UUID.uuid4(),
                event_type: "Elixir.Bench.Preloaded",
                data: %Bench.Preloaded{body: body},
                metadata: %{},
                tags: ["item:" <> id, group]
              }
            end

          Bench.Store.append_to_stream("bpre-" <> id, :no_stream, events)
        end)
      end,
      max_concurrency: 16,
      timeout: :infinity
    )
    |> Enum.each(fn {:ok, answer} ->
      case unguarded!(answer) do
        :ok -> :ok
        other -> raise "preload append failed: #{inspect(other)}"
      end
    end)
  end

  # Each writer's `Seeded` event, its aggregates, its decision streams and its store streams,
  # created before anything is measured. Answers what refused.
  def setup_writers!(identities) do
    identities
    |> Task.async_stream(&guarded(fn -> setup_writer(&1) end),
      max_concurrency: 16,
      timeout: :infinity
    )
    |> Enum.flat_map(fn {:ok, failures} -> unguarded!(failures) end)
  end

  # A raise in a linked task kills the main process past every `after`, so the database would
  # stay. A task body answers its raise instead, and the caller raises it again.
  defp guarded(fun) do
    {:ok, fun.()}
  catch
    kind, reason -> {:raised, kind, reason, __STACKTRACE__}
  end

  defp unguarded!({:ok, value}), do: value

  defp unguarded!({:raised, kind, reason, stacktrace}),
    do: :erlang.raise(kind, reason, stacktrace)

  defp setup_writer(%{writer: writer} = id) do
    seeded = %EventData{
      event_id: UUID.uuid4(),
      event_type: Bench.Items.seeded_type(),
      data: %Bench.Seeded{writer: writer},
      metadata: %{},
      tags: Bench.Items.seeded_tags(writer)
    }

    steps = [
      seed: fn -> Bench.Store.append_to_stream("bseed-" <> writer, :no_stream, [seeded]) end,
      create_agg: fn -> dispatch(%Bench.CreateAgg{command_id: UUID.uuid4(), agg_id: id.agg}) end,
      create_ragg: fn -> dispatch(%Bench.CreateAgg{command_id: UUID.uuid4(), agg_id: id.ragg}) end,
      decision1: fn -> call(:decision1, id) end,
      decision5: fn -> call(:decision5, id) end,
      decision2: fn -> call(:decision2, id) end,
      store_plain: fn -> append(id.plain, :no_stream, nil) end,
      store_cond1: fn -> append(id.cond1, :no_stream, Bench.Items.one(writer)) end,
      store_cond5: fn -> append(id.cond5, :no_stream, Bench.Items.five(writer)) end,
      store_two: fn ->
        append_two([{id.two_a, :no_stream}, {id.two_b, :no_stream}], Bench.Items.one(writer))
      end
    ]

    Enum.flat_map(steps, fn {step, fun} ->
      case fun.() do
        :ok -> []
        answer -> [{step, label(answer)}]
      end
    end)
  end

  # ---------------------------------------------------------------------------------------
  # One call per mode

  defp dispatch(command), do: Bench.App.dispatch(command, timeout: @dispatch_timeout)

  def command(:aggregate, id), do: %Bench.Note{command_id: UUID.uuid4(), agg_id: id.agg}

  def command(:rule, id),
    do: %Bench.RuledNote{command_id: UUID.uuid4(), agg_id: id.ragg, writer: id.writer}

  def command(:decision1, id),
    do: %Bench.D1{command_id: UUID.uuid4(), dec_id: id.d1, writer: id.writer}

  def command(:decision5, id),
    do: %Bench.D5{command_id: UUID.uuid4(), dec_id: id.d5, writer: id.writer}

  def command(:decision2, id),
    do: %Bench.D2{command_id: UUID.uuid4(), dec_id: id.d2, dec2_id: id.d2b, writer: id.writer}

  def call(mode, id) when mode in @dispatch_modes, do: dispatch(command(mode, id))

  # A store-layer event carries the tags a framework append gives an event: its command, its
  # command kind and its stream's entity.
  defp store_event(stream_uuid) do
    command_id = UUID.uuid4()

    %EventData{
      event_id: UUID.uuid4(),
      event_type: "Elixir.Bench.Noted",
      data: %Bench.Noted{id: stream_uuid, mode: "store"},
      metadata: %{"command_id" => command_id},
      tags: [
        "command:" <> command_id,
        "command_kind:Elixir.Bench.StoreNote",
        "bstream:" <> stream_uuid
      ]
    }
  end

  defp append(stream_uuid, version, nil),
    do: Bench.Store.append_to_stream(stream_uuid, version, [store_event(stream_uuid)])

  defp append(stream_uuid, version, items) do
    Bench.Store.append_to_stream(stream_uuid, version, [store_event(stream_uuid)],
      condition: [items: items, after: head()]
    )
  end

  defp append_two(members, items) do
    appends =
      for {stream_uuid, version} <- members,
          do: {stream_uuid, version, [store_event(stream_uuid)]}

    Bench.Store.append_to_streams(appends, condition: [items: items, after: head()])
  end

  defp head do
    {:ok, %{stream_version: head}} = Bench.Store.stream_info(:all)
    head
  end

  defp version(stream_uuid) do
    {:ok, %{stream_version: version}} = Bench.Store.stream_info(stream_uuid)
    version
  end

  # A store-layer call is prepared outside the timed region: the stream's expected version is
  # known, and a condition's `after` is the `$all` head read just before. Answers the state for
  # the next call and the function to time.
  def store_state(:store_plain, id), do: %{a: version(id.plain)}
  def store_state(:store_cond1, id), do: %{a: version(id.cond1)}
  def store_state(:store_cond5, id), do: %{a: version(id.cond5)}
  def store_state(:store_two, id), do: %{a: version(id.two_a), b: version(id.two_b)}

  def prepared(:store_plain, id, %{a: a}) do
    event = store_event(id.plain)
    fn -> Bench.Store.append_to_stream(id.plain, a, [event]) end
  end

  def prepared(mode, id, %{a: a}) when mode in [:store_cond1, :store_cond5] do
    {stream_uuid, items} =
      if mode == :store_cond1,
        do: {id.cond1, Bench.Items.one(id.writer)},
        else: {id.cond5, Bench.Items.five(id.writer)}

    event = store_event(stream_uuid)
    condition = [items: items, after: head()]
    fn -> Bench.Store.append_to_stream(stream_uuid, a, [event], condition: condition) end
  end

  def prepared(:store_two, id, %{a: a, b: b}) do
    appends = [{id.two_a, a, [store_event(id.two_a)]}, {id.two_b, b, [store_event(id.two_b)]}]
    condition = [items: Bench.Items.one(id.writer), after: head()]
    fn -> Bench.Store.append_to_streams(appends, condition: condition) end
  end

  def advance(_mode, state, :ok), do: Map.new(state, fn {key, version} -> {key, version + 1} end)
  def advance(mode, _state, _error), do: {:reread, mode}

  # ---------------------------------------------------------------------------------------
  # Closed loop

  # One writer's `n` calls back to back. Answers `{micros, answer}` per call.
  def closed_writer(mode, id, n) when mode in @dispatch_modes do
    for _call <- 1..n do
      started = System.monotonic_time(:microsecond)
      answer = call(mode, id)
      {System.monotonic_time(:microsecond) - started, answer}
    end
  end

  def closed_writer(mode, id, n) when mode in @store_modes do
    {samples, _state} =
      Enum.map_reduce(1..n, store_state(mode, id), fn _call, state ->
        fun = prepared(mode, id, state)
        started = System.monotonic_time(:microsecond)
        answer = fun.()
        micros = System.monotonic_time(:microsecond) - started

        state =
          case advance(mode, state, answer) do
            {:reread, mode} -> store_state(mode, id)
            state -> state
          end

        {{micros, answer}, state}
      end)

    samples
  end

  def warm_up(mode, identities) do
    identities
    |> Task.async_stream(
      fn id ->
        guarded(fn ->
          case mode do
            mode when mode in @dispatch_modes -> call(mode, id)
            mode -> closed_writer(mode, id, 1) |> hd() |> elem(1)
          end
        end)
      end,
      max_concurrency: length(identities),
      timeout: :infinity
    )
    |> Enum.map(fn {:ok, answer} -> unguarded!(answer) end)
    |> Enum.reject(&(&1 == :ok))
    |> Enum.map(&label/1)
    |> Enum.frequencies()
  end

  def closed_run(config, mode, writers, n, identities) do
    ids = Enum.take(identities, writers)

    measured(
      config,
      %{layer: layer(mode), loop: :closed, mode: mode, writers: writers},
      ids,
      fn ->
        started = System.monotonic_time(:microsecond)

        samples =
          ids
          |> Task.async_stream(&closed_writer(mode, &1, n),
            max_concurrency: writers,
            timeout: :infinity,
            ordered: false
          )
          |> Enum.flat_map(fn {:ok, samples} -> samples end)

        wall = System.monotonic_time(:microsecond) - started
        micros = Enum.map(samples, &elem(&1, 0))

        Map.merge(latency(micros, [0.5, 0.95, 0.99]), %{
          n: length(samples),
          wall_s: Float.round(wall / 1_000_000, 3),
          ops_per_s: round(length(samples) / (wall / 1_000_000)),
          answers: answers(Enum.map(samples, &elem(&1, 1)))
        })
      end
    )
  end

  defp layer(mode) when mode in @dispatch_modes, do: :dispatch
  defp layer(_mode), do: :store

  # Starts the application, warms every writer up, measures under a run label the telemetry
  # handlers read, stops the application, and reads the deadlock counter once its backends
  # have gone.
  defp measured(config, row, ids, fun) do
    before = deadlocks(config)
    pid = start_app(config)

    # A raise stops the application anyway, so the store pool lets go of the database.
    {warm, run, result} =
      try do
        warm = warm_up(row.mode, ids)
        run = System.unique_integer([:positive, :monotonic])

        :ets.insert(:bench_run, {:current, run})
        {warm, run, fun.()}
      after
        :ets.delete(:bench_run, :current)
        stop_app(pid)
      end

    deadlocks = deadlocks(config) - before

    row
    |> Map.merge(result)
    |> Map.merge(%{
      warm_up_failures: warm,
      deadlocks: deadlocks,
      telemetry: telemetry_summary(run)
    })
  end

  # ---------------------------------------------------------------------------------------
  # Open loop

  # Poisson arrival offsets in microseconds over `duration` seconds, from a fixed seed: the
  # same schedule for every mode at a rate.
  def arrivals(rate, duration, seed, index) do
    state = :rand.seed_s(:exsss, {seed, index, 9633})
    limit = duration * 1_000_000

    Stream.unfold({0.0, state}, fn {at, state} ->
      {u, state} = :rand.uniform_real_s(state)
      next = at - :math.log(u) / rate * 1_000_000

      if next >= limit, do: nil, else: {round(next), {next, state}}
    end)
    |> Enum.to_list()
  end

  def open_run(config, mode, {rate, duration}, index, opts, identities) do
    ids = Enum.take(identities, opts.open_workers)
    schedule = arrivals(rate, duration, opts.seed, index)
    offsets = List.to_tuple(schedule)
    total = tuple_size(offsets)

    row = %{
      layer: :dispatch,
      loop: :open,
      mode: mode,
      rate: rate,
      duration_s: duration,
      workers: length(ids),
      arrival_process: "poisson, seed #{opts.seed}/#{index}"
    }

    measured(config, row, ids, fn ->
      counter = :atomics.new(1, signed: false)
      origin = System.monotonic_time(:microsecond) + 200_000

      samples =
        ids
        |> Enum.map(fn id ->
          Task.async(fn -> open_worker(mode, id, counter, offsets, total, origin) end)
        end)
        |> Task.await_many(:infinity)
        |> List.flatten()

      finished = Enum.max(Enum.map(samples, & &1.finished), fn -> origin end)

      Map.merge(latency(Enum.map(samples, & &1.latency), [0.5, 0.95, 0.99]), %{
        arrivals: total,
        n: length(samples),
        # The schedule's own rate, and when the last call finished: near `duration` means the
        # pool kept up with the schedule.
        arrival_rate: Float.round(total / duration, 2),
        last_finished_s: Float.round((finished - origin) / 1_000_000, 2),
        start_lag: latency(Enum.map(samples, & &1.lag), [0.5, 0.95, 0.99]),
        service: latency(Enum.map(samples, & &1.service), [0.5, 0.95, 0.99]),
        answers: answers(Enum.map(samples, & &1.answer))
      })
    end)
  end

  # Takes the next arrival, waits for its scheduled time, serves it, and takes the next: a FIFO
  # queue served by the pool, so an arrival no worker is free for waits, and that wait counts.
  defp open_worker(mode, id, counter, offsets, total, origin, acc \\ []) do
    case :atomics.add_get(counter, 1, 1) do
      k when k > total ->
        acc

      k ->
        scheduled = origin + elem(offsets, k - 1)
        wait_for(scheduled)
        sent = System.monotonic_time(:microsecond)
        answer = call(mode, id)
        finished = System.monotonic_time(:microsecond)

        sample = %{
          latency: finished - scheduled,
          lag: sent - scheduled,
          service: finished - sent,
          finished: finished,
          answer: answer
        }

        open_worker(mode, id, counter, offsets, total, origin, [sample | acc])
    end
  end

  # Sleeps to within 2 ms, then spins, so a send lands on its schedule, not a millisecond late.
  defp wait_for(at) do
    remaining = at - System.monotonic_time(:microsecond)

    cond do
      remaining <= 0 -> :ok
      remaining > 2_000 -> pause(div(remaining - 2_000, 1_000), fn -> wait_for(at) end)
      true -> wait_for(at)
    end
  end

  defp pause(ms, next) do
    receive do
    after
      ms -> next.()
    end
  end

  # ---------------------------------------------------------------------------------------
  # Protocol overhead

  # :test compiles with protocols unconsolidated. Each line times a protocol call against the
  # direct call to its implementation, which is what consolidation buys at most, for a struct
  # with an implementation of its own (`Bench.Noted`, as every measured event has) and for one
  # that falls back to `Any` (`Bench.Preloaded`).
  def micro(calls) do
    event = %Bench.Noted{id: UUID.uuid4(), mode: "micro"}
    bare = %Bench.Preloaded{body: "micro"}
    context = struct(Decree.Event.TagContext)
    plain = Map.from_struct(event)

    [
      {"Decree.Event.Tags.tags/2 (protocol, own impl)",
       fn -> Decree.Event.Tags.tags(event, context) end},
      {"Decree.Event.Tags.Bench.Noted.tags/2 (direct)",
       fn -> Decree.Event.Tags.Bench.Noted.tags(event, context) end},
      {"Decree.Event.Tags.tags/2 (protocol, no impl: Any)",
       fn -> Decree.Event.Tags.tags(bare, context) end},
      {"Decree.Event.Upcaster.upcast/2 (protocol, own impl)",
       fn -> Decree.Event.Upcaster.upcast(event, %{}) end},
      {"Decree.Event.Upcaster.upcast/2 (protocol, no impl: Any)",
       fn -> Decree.Event.Upcaster.upcast(bare, %{}) end},
      {"Decree.Event.Upcaster.Any.upcast/2 (direct)",
       fn -> Decree.Event.Upcaster.Any.upcast(bare, %{}) end},
      {"Decree.Serialization.JsonDecoder.decode/1 (protocol, no impl: Any)",
       fn -> Decree.Serialization.JsonDecoder.decode(bare) end},
      {"Decree.Event.PersonalFields.declaration/1 (protocol, no impl: Any)",
       fn -> Decree.Event.PersonalFields.declaration(bare) end},
      {"Jason.encode!/1 of the event struct (Jason.Encoder protocol)",
       fn -> Jason.encode!(event) end},
      {"Jason.encode!/1 of the same fields as a map (no protocol)",
       fn -> Jason.encode!(plain) end}
    ]
    |> Enum.map(fn {name, fun} ->
      for _warm <- 1..1_000, do: fun.()
      started = System.monotonic_time(:nanosecond)
      micro_loop(fun, calls)
      elapsed = System.monotonic_time(:nanosecond) - started

      %{call: name, us_per_call: Float.round(elapsed / calls / 1_000, 3)}
    end)
  end

  defp micro_loop(_fun, 0), do: :ok

  defp micro_loop(fun, n) do
    fun.()
    micro_loop(fun, n - 1)
  end

  # ---------------------------------------------------------------------------------------
  # Statistics and output

  def latency([], _percentiles), do: %{}

  def latency(micros, percentiles) do
    sorted = Enum.sort(micros)
    count = length(sorted)

    percentiles
    |> Map.new(fn p ->
      {:"p#{round(p * 100)}_ms", ms(Enum.at(sorted, min(count - 1, trunc(p * count))))}
    end)
    |> Map.put(:max_ms, ms(List.last(sorted)))
  end

  defp ms(micros), do: Float.round(micros / 1_000, 2)

  defp answers(answers), do: frequencies(answers)

  def label(:ok), do: "ok"
  def label(value) when is_atom(value) or is_integer(value), do: to_string(value)
  def label(value), do: inspect(value, limit: 10, printable_limit: 200)

  def non_ok(row), do: Map.drop(row.answers, ["ok"])

  def print_settings(settings, opts) do
    IO.puts("\n## Settings\n")

    for {key, value} <- Enum.sort(settings), do: IO.puts("- #{key}: #{inspect(value)}")

    IO.puts(
      "- runs: #{inspect(opts.runs)}, modes: #{inspect(opts.modes)}, writers: " <>
        "#{inspect(opts.writers)}, n: #{opts.n}, rates/durations: #{inspect(opts.rates)}, " <>
        "open workers: #{opts.open_workers}, preload: #{opts.preload_streams} x " <>
        "#{opts.preload_events}"
    )
  end

  def print_closed(rows, title) do
    IO.puts("\n## #{title}\n")

    IO.puts(
      "| writers | mode | n | p50 ms | p95 ms | p99 ms | max ms | ops/s | non-ok | retries | deadlocks |"
    )

    IO.puts("|---|---|---|---|---|---|---|---|---|---|---|")

    for r <- rows do
      IO.puts(
        "| #{r.writers} | #{r.mode} | #{r.n} | #{r[:p50_ms]} | #{r[:p95_ms]} | #{r[:p99_ms]} | " <>
          "#{r[:max_ms]} | #{r.ops_per_s} | #{fmt_map(non_ok(r))} | #{r.telemetry.retries} | " <>
          "#{r.deadlocks} |"
      )
    end
  end

  def print_open(rows) do
    IO.puts("\n## Open loop (latency from the scheduled arrival)\n")

    IO.puts(
      "| mode | rate/s | s | arrivals | arrivals/s | last done s | p50 ms | p95 ms | p99 ms | max ms | " <>
        "lag p50/p99 ms | service p50/p99 ms | non-ok | retries | deadlocks |"
    )

    IO.puts("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")

    for r <- rows do
      IO.puts(
        "| #{r.mode} | #{r.rate} | #{r.duration_s} | #{r.arrivals} | #{r.arrival_rate} | " <>
          "#{r.last_finished_s} | " <>
          "#{r[:p50_ms]} | #{r[:p95_ms]} | #{r[:p99_ms]} | #{r[:max_ms]} | " <>
          "#{r.start_lag[:p50_ms]}/#{r.start_lag[:p99_ms]} | " <>
          "#{r.service[:p50_ms]}/#{r.service[:p99_ms]} | #{fmt_map(non_ok(r))} | " <>
          "#{r.telemetry.retries} | #{r.deadlocks} |"
      )
    end
  end

  # Each mode's p95 and p99 over `aggregate`'s at the same rate: the acceptance bar.
  def ratios(rows) do
    by_rate = Enum.group_by(rows, & &1.rate)

    for {rate, rate_rows} <- Enum.sort(by_rate),
        base = Enum.find(rate_rows, &(&1.mode == :aggregate)),
        base != nil,
        r <- rate_rows,
        r.mode != :aggregate do
      %{
        mode: r.mode,
        rate: rate,
        p95_ratio: ratio(r[:p95_ms], base[:p95_ms]),
        p99_ratio: ratio(r[:p99_ms], base[:p99_ms])
      }
    end
  end

  defp ratio(value, base) when is_number(value) and is_number(base) and base > 0,
    do: Float.round(value / base, 2)

  defp ratio(_value, _base), do: nil

  def print_ratios(ratios) do
    IO.puts("\n## Open loop: p95 and p99 over aggregate's at the same rate\n")
    IO.puts("| mode | rate/s | p95 ratio | p99 ratio |")
    IO.puts("|---|---|---|---|")

    for r <- ratios, do: IO.puts("| #{r.mode} | #{r.rate} | #{r.p95_ratio} | #{r.p99_ratio} |")
  end

  def print_telemetry(rows) do
    IO.puts("\n## Telemetry per run (ms; read and fold times p50/p95)\n")

    IO.puts(
      "| loop | writers/rate | mode | decision execute p50/p95/p99 | aggregate execute " <>
        "p50/p95/p99 | app dispatch p50/p95/p99 | read_time | fold_time | items | probes | " <>
        "matched | retry reasons | attempts>1 | refused |"
    )

    IO.puts("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")

    for r <- rows do
      t = r.telemetry

      IO.puts(
        "| #{r.loop} | #{Map.get(r, :writers) || Map.get(r, :rate)} | #{r.mode} | " <>
          "#{fmt_span(t.spans[:decision_execute_us])} | #{fmt_span(t.spans[:aggregate_execute_us])} | " <>
          "#{fmt_span(t.spans[:app_dispatch_us])} | #{fmt_read(t.reads[:read_time_us])} | " <>
          "#{fmt_read(t.reads[:fold_time_us])} | #{fmt_map(t.shapes[:items] || %{})} | " <>
          "#{fmt_map(t.shapes[:probes] || %{})} | #{fmt_map(t.shapes[:matched_events] || %{})} | " <>
          "#{fmt_map(t.retry_reasons)} | #{t.attempts_over_one} | #{fmt_map(t.refused)} |"
      )
    end
  end

  def print_micro(micro) do
    IO.puts("\n## Protocol overhead (unconsolidated in :test)\n")
    IO.puts("| call | us/call |")
    IO.puts("|---|---|")
    for m <- micro, do: IO.puts("| #{m.call} | #{m.us_per_call} |")
  end

  defp fmt_span(nil), do: "-"
  defp fmt_span(span), do: "#{span[:p50_ms]}/#{span[:p95_ms]}/#{span[:p99_ms]}"

  defp fmt_read(nil), do: "-"
  defp fmt_read(span), do: "#{span[:p50_ms]}/#{span[:p95_ms]}"

  defp fmt_map(map) when map_size(map) == 0, do: "-"
  defp fmt_map(map), do: Enum.map_join(map, ", ", fn {key, count} -> "#{key}: #{count}" end)

  # ---------------------------------------------------------------------------------------
  # Main

  def main(opts) do
    Logger.configure(level: :warning)

    # `config/test.exs` turns the default handler off; warnings and errors still reach stderr.
    :logger.add_handler(:bench_stderr, :logger_std_h, %{
      level: :warning,
      config: %{type: :standard_error},
      formatter: Logger.default_formatter()
    })

    database = "decree_bench_" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)
    config = store_config(pg(opts), database, opts.pool_size)

    :persistent_term.put(
      {Bench, :store_opts},
      Keyword.take(config, [
        :username,
        :password,
        :hostname,
        :port,
        :database,
        :serializer,
        :pool_size,
        :queue_target,
        :queue_interval
      ])
    )

    create_database!(config)

    try do
      run(config, opts)
    after
      if opts.keep do
        IO.puts("\nkept database #{database}")
      else
        drop_database(config)
      end

      IO.puts(
        "decree_bench_ databases left on the server: #{inspect(leftover_databases(config))}"
      )
    end
  end

  defp run(config, opts) do
    settings = settings(config, opts)
    print_settings(settings, opts)
    attach_telemetry()

    identities = for _identity <- 1..opts.identities, do: identity()
    controls = ["bctl-" <> UUID.uuid4(), "bctl-" <> UUID.uuid4()]

    pid = start_app(config)

    # A raise stops the application anyway, so the store pool lets go of the database.
    setup_failures =
      try do
        {preload_us, :ok} =
          :timer.tc(fn -> preload!(opts.preload_streams, opts.preload_events) end)

        IO.puts(
          "\npreloaded #{opts.preload_streams} streams x #{opts.preload_events} events in " <>
            "#{Float.round(preload_us / 1_000_000, 1)} s"
        )

        for stream_uuid <- controls do
          :ok = Bench.Store.append_to_stream(stream_uuid, :no_stream, [store_event(stream_uuid)])
        end

        # The families the items' tags need: `command` for a decision's command item, and
        # `entity` for `bwriter:` and `slot:`, which are no named family.
        Decree.TagIndexFixtures.enable!(Bench.App, [{"command", nil}, {"entity", nil}])

        setup_writers!(identities)
      after
        stop_app(pid)
      end

    if setup_failures != [] do
      raise "setup refused: #{inspect(Enum.frequencies(setup_failures))}"
    end

    IO.puts("set up #{length(identities)} writers (seed, aggregates, decision and store streams)")

    deadlock_check = counter_sees_a_deadlock!(config, controls)
    IO.puts("deadlock counter check: #{inspect(deadlock_check)}")

    micro = micro(opts.micro_calls)
    print_micro(micro)

    dispatch_modes = Enum.filter(opts.modes, &(&1 in @dispatch_modes))
    store_modes = Enum.filter(opts.modes, &(&1 in @store_modes))

    closed =
      if :closed in opts.runs do
        for writers <- opts.writers, mode <- dispatch_modes do
          row = closed_run(config, mode, writers, opts.n, identities)
          IO.puts("closed #{writers} #{mode}: p95 #{row[:p95_ms]} ms, #{inspect(row.answers)}")
          row
        end
      else
        []
      end

    store =
      if :store in opts.runs do
        for writers <- opts.writers, mode <- store_modes do
          row = closed_run(config, mode, writers, opts.n, identities)
          IO.puts("store #{writers} #{mode}: p95 #{row[:p95_ms]} ms, #{inspect(row.answers)}")
          row
        end
      else
        []
      end

    open =
      if :open in opts.runs do
        for {{rate, duration}, index} <- Enum.with_index(opts.rates, 1), mode <- dispatch_modes do
          row = open_run(config, mode, {rate, duration}, index, opts, identities)
          IO.puts("open #{rate}/s #{mode}: p95 #{row[:p95_ms]} ms, #{inspect(row.answers)}")
          row
        end
      else
        []
      end

    ratios = ratios(open)

    if closed != [], do: print_closed(closed, "Closed loop, dispatch layer")
    if store != [], do: print_closed(store, "Closed loop, store layer")

    if open != [] do
      print_open(open)
      print_ratios(ratios)
    end

    print_telemetry(closed ++ store ++ open)

    print_micro(micro)

    rows = closed ++ store ++ open
    keys = [:loop, :mode, :writers, :rate]
    non_ok = for row <- rows, non_ok(row) != %{}, do: Map.take(row, [:answers | keys])

    warm =
      for row <- rows, row.warm_up_failures != %{}, do: Map.take(row, [:warm_up_failures | keys])

    IO.puts("\nnon-ok answers: #{if non_ok == [], do: "none", else: inspect(non_ok)}")
    IO.puts("warm-up failures: #{if warm == [], do: "none", else: inspect(warm)}")

    IO.puts(
      "deadlocks across runs: #{Enum.sum(Enum.map(closed ++ store ++ open, & &1.deadlocks))}"
    )

    json = %{
      settings: settings,
      options:
        Map.update!(
          Map.drop(opts, [:password_file]),
          :rates,
          &Enum.map(&1, fn {r, d} -> %{rate: r, duration_s: d} end)
        ),
      deadlock_check: deadlock_check,
      micro: micro,
      closed: closed,
      store: store,
      open: open,
      open_ratios: ratios
    }

    File.write!(opts.out, Jason.encode_to_iodata!(json, pretty: true))
    IO.puts("wrote #{opts.out}")
  end
end

System.argv() |> Bench.parse_args() |> Bench.main()
