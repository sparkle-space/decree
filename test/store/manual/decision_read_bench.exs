# decision_read_bench.exs - what does a decision's read cost as the events its items match
# grow, and where does the cost land: the database, the BEAM, the `$all` lock or retries? A
# MEASUREMENT, not a test: no assertion gates anything, it prints tables and writes a JSON
# file. `test_ignore_filters` skips `test/store/manual/`, so it never enters an ExUnit run or CI.
#
#     MIX_ENV=test mix run test/store/manual/decision_read_bench.exs -- [options]
#
# Connection: `DECREE_PG_HOST`, `DECREE_PG_PORT`, `DECREE_PG_USER` and `DECREE_PG_PASSWORD`, or
# `--password-file <path>`, as `decision_append_bench.exs` reads them. The script creates its own
# database, `decree_bench_<random>`, and drops it at exit unless `--keep` is given.
#
# The sizes, small, refuse and broad runs read `pg_stat_statements`, so the server needs it in
# `shared_preload_libraries`; they reset its statistics with `pg_stat_statements_reset()`, which
# clears them for every database on the server, so point the bench at a server of its own.
#
# The decision under test reads one item, `[types: ["Elixir.Bench.Hist"], tags: ["bent:<id>"]]`,
# so its matched events are exactly the entity's seeded history. Its fold keeps a count and the
# last sequence number; `decide/2` appends one `Bench.Noted`, which no item reads, so the history
# stays at its seeded size. `max_events` is raised past the largest size, so the bound never
# refuses and what is measured is the read.
#
# Runs:
#   sizes - per size N and arm (`--arms`), one entity with N matched events. The `narrow` arm's
#           entity holds `Bench.Hist` events, which have no `Decree.Event.Upcaster`
#           implementation, so its decision's read fetches them narrow: id, type and data. The
#           `wide` arm's holds `Bench.HistWide` events, the same struct, body bytes and count
#           with an identity upcaster, so its read fetches them in full. Each arm has its own
#           decision, and the run checks before it starts that the store's `narrow:` lists
#           `Bench.HistWide` and not `Bench.Hist`, and raises otherwise. `--repeats` rounds, each
#           dispatching every arm once in turn, the first round after a CHECKPOINT. Per
#           dispatch: wall time, the read cycle's `read_time` and `fold_time`
#           (`[:decree, :decision, :read]`), the store read span
#           (`[:decree, :event_store, :read_query]`, the store's answer with deserializing and
#           mapping), the append span (`append_to_streams`, which holds `$all` for the
#           condition), the peak rise in VM memory (total, binary, processes) sampled every
#           millisecond, whether its reads carried `narrow:`, pg_stat_statements' figures for its
#           read statement (reset before each dispatch, since both arms send the same text), and
#           `uptime`'s 1-minute load at its start and end. Per arm: the median and max wall and
#           peak rise, the median statement figures, the load's min and max over the run, and
#           one dispatch at the router's default timeout of 5,000 ms, whose answer is printed.
#           Two further arms, given by `--arms`: `narrow2` dispatches the `narrow` arm's decision
#           again, interleaved, so the spread between the two is the run's noise; `paged`
#           dispatches the same decision with `paged_fold: true` over the `narrow` arm's
#           entity. A paged dispatch's store read span is its positions read, its pages are
#           `[:decree, :event_store, :read_bodies]` spans, and pg_stat_statements' figures are
#           its positions read's and, summed over its calls, its page statement's. The run checks
#           that a paged dispatch read one page per 5,000 matched events and any other none.
#   small - an entity of `--small-events` events, dispatched through four decisions that
#           differ only in `max_events` (1,000, 10,000, 100,000, 1,000,000): the read's `count`
#           is `max_events + 1`, the per-probe `LIMIT`, so this shows whether a larger bound
#           changes a small read's cost.
#   hot   - per size N in `--hot-sizes` and rate in `--hot-rates`, a writer appends a matched
#           event to the entity at that rate while `--hot-dispatches` dispatches run back to
#           back: attempts, retries, answers and latency, each dispatch's attempts read off its
#           execute span's stop. An unrelated writer appends to its own
#           stream at `--bystander-rate` throughout, and its append latency is reported beside
#           an idle baseline.
#   refuse - the entity of `--refuse-size` events dispatched through each smaller bound: what a
#           refusal with `:decision_query_too_large` costs. From the release that bounds a whole
#           read (sparklespace#11193) it is one statement that counts `max_events + 1` positions
#           and fetches no event; before it, a read of `max_events + 1` events.
#   broad - per size B in `--broad-sizes`, a group of B events tagged `bgrp:<group>` of which
#           `--broad-matched` also carry the target's `bent:` tag. One decision leads its item
#           with the group tag (the index searches B hits, the later tag is checked on each), the
#           other with the entity tag; both match the same `--broad-matched` events.
#   contend - per size N in `--contend-sizes` and K in `--contend-k`, K processes each run
#           `--contend-dispatches` dispatches back to back on one entity of N events, through a
#           decision whose own event matches its item: answers, attempts and latency. Each block
#           (round, size, K and arm) seeds an entity of its own, so none reads what an earlier
#           one appended, and the arms alternate which runs first across rounds and levels. Per
#           dispatch: its answer, wall time and attempts, and, from a release that reports them on
#           the execute span's stop, how many attempts extended the read a failed attempt kept
#           (`incremental`), how many read in full (`full`) and how many kept a read but fell back
#           to a full one (`fallbacks`); nil from a release that does not. The block's totals and
#           `:too_many_attempts` refusals beside them. The printed line leaves the per-dispatch
#           list out; the JSON keeps it. `--contend-arms` adds `paged`, the same decision with
#           `paged_fold: true`, which keeps no read for its retries.
#   plans - with `auto_explain` loaded for the bench database's sessions, one dispatch per size
#           and per small decision; the plans go to the server's log, which this run does not read.
#
# Options (lists are comma-separated):
#   --only sizes,small,hot,refuse,broad,contend,plans  which runs (default: sizes,small,hot)
#   --sizes 1000,10000,100000,1000000
#   --arms narrow,wide          the sizes run's arms, interleaved in each round (default:
#                               narrow,wide; also narrow2 and paged)
#   --repeats 5
#   --body-bytes 250            each event's body, random base64 (one body for every event)
#   --batch 1000                events per seeding append
#   --background 100000         unrelated events seeded first, 100 per stream, each tagged
#   --small-events 10
#   --small-repeats 200
#   --hot-sizes 1000,10000,100000
#   --hot-rates 1,5,20          matched appends per second on the hot entity
#   --hot-dispatches 20
#   --hot-intervals-ms 180000,5000  the hot writer's interval between appends, in place of the
#                               rates; each writer starts at a random phase within one interval
#   --contend-sizes 1000,10000,100000
#   --contend-k 2,4,8           dispatches running at once on one entity, through a decision
#                               whose own event matches its item
#   --contend-dispatches 10     dispatches each of the K runs back to back
#   --contend-arms base         the contend run's arms (default: base; also paged)
#   --contend-rounds 1          how many times the contend run repeats its blocks
#   --bystander-rate 20         the unrelated writer's appends per second
#   --refuse-size N             the entity the refuse run reads (default: the largest size)
#   --broad-sizes 10000,100000  events under the broad group tag
#   --broad-matched 10          of them, the events the item matches
#   --work-mem 16MB             set on the bench database before any session opens (default: the
#                               server's)
#   --store-timeout-ms 120000   the store's query timeout (default: the store's, 15,000 ms), so a
#                               read at 1,000,000 can finish under load
#   --password-file <path>
#   --out <path>                JSON output (default: under the system tmp directory)
#   --keep                      keep the database

defmodule Bench.Plain do
  @moduledoc false

  # Identity implementations of the protocols with `@fallback_to_any true` in decree's `lib/`.
  # `:test` compiles protocols unconsolidated, and a struct reaching a fallback through a
  # lookup costs far more per call than one with its own implementation (see
  # `decision_append_bench.exs`), which would inflate every per-event cost here. With
  # `upcaster: false` the struct has no `Decree.Event.Upcaster` implementation, so a decision
  # reads it narrow; the bench consolidates every protocol, so its `Any` fallback is as fast.
  defmacro __using__(opts) do
    tags =
      if opts[:tags] == :entity do
        quote do
          def tags(%{entity: entity}, _context), do: {:ok, ["bent:" <> entity]}
        end
      else
        quote do
          def tags(_event, _context), do: {:ok, []}
        end
      end

    quote do
      defimpl Decree.Event.Tags do
        unquote(tags)
      end

      unquote(
        if Keyword.get(opts, :upcaster, true) do
          quote do
            defimpl Decree.Event.Upcaster do
              def upcast(event, _metadata), do: event
            end
          end
        end
      )

      defimpl Decree.Serialization.JsonDecoder do
        def decode(data), do: data
      end

      defimpl Decree.Event.PersonalFields do
        def declaration(_event), do: nil
      end
    end
  end
end

# No upcaster, so a decision's read fetches it narrow.
defmodule Bench.Hist do
  @moduledoc false
  @derive Jason.Encoder
  defstruct [:entity, :seq, :body]

  use Bench.Plain, upcaster: false
end

# `Bench.Hist` with an identity upcaster, so a decision's read fetches it in full.
defmodule Bench.HistWide do
  @moduledoc false
  @derive Jason.Encoder
  defstruct [:entity, :seq, :body]

  use Bench.Plain
end

defmodule Bench.Noted do
  @moduledoc false
  @derive Jason.Encoder
  defstruct [:entity]

  use Bench.Plain
end

# The contend decision's own event: tagged with its entity, so it matches the decision's item and
# each dispatch's append can fail another's condition.
defmodule Bench.Step do
  @moduledoc false
  @derive Jason.Encoder
  defstruct [:entity]

  use Bench.Plain, tags: :entity
end

defmodule Bench.Background do
  @moduledoc false
  @derive Jason.Encoder
  defstruct [:body]

  use Bench.Plain
end

for name <- [Bench.Read, Bench.ReadWide, Bench.ReadPaged] do
  defmodule name do
    @moduledoc false
    use Decree.Command
    defstruct [:command_id, :ent_id, :entity]
  end
end

defmodule Bench.Folding do
  @moduledoc false

  defmacro __using__(opts) do
    quote do
      use Decree.Decision, unquote(opts)

      @impl Decree.Decision
      def command_window_ms, do: :timer.minutes(5)

      @impl Decree.Decision
      def initial_state, do: {0, nil}

      @impl Decree.Decision
      def evolve({count, _last}, %Bench.Hist{seq: seq}), do: {count + 1, seq}
      def evolve({count, _last}, %Bench.HistWide{seq: seq}), do: {count + 1, seq}
      def evolve(state, %Bench.Noted{}), do: state

      @impl Decree.Decision
      def decide({count, _last}, %{ent_id: id}) when count > 0, do: %Bench.Noted{entity: id}
      def decide(_state, _command), do: {:error, :empty_fold}

      def item(entity), do: [[types: ["Elixir.Bench.Hist"], tags: ["bent:" <> entity]]]
    end
  end
end

defmodule Bench.ReadDecision do
  @moduledoc false
  use Bench.Folding,
    create: false,
    max_events: 2_000_000,
    bound_reason: "the read bench measures reads up to its largest size"

  @impl Decree.Decision
  def query(%Bench.Read{entity: entity}, _tag_context), do: item(entity)
end

# The sizes run's paged arm: `Bench.ReadDecision` with `paged_fold: true`.
defmodule Bench.ReadPagedDecision do
  @moduledoc false
  use Bench.Folding,
    create: false,
    paged_fold: true,
    max_events: 2_000_000,
    bound_reason: "the read bench measures reads up to its largest size"

  @impl Decree.Decision
  def query(%Bench.ReadPaged{entity: entity}, _tag_context), do: item(entity)
end

# The sizes run's wide arm: `Bench.ReadDecision` over `Bench.HistWide`.
defmodule Bench.ReadWideDecision do
  @moduledoc false
  use Bench.Folding,
    create: false,
    max_events: 2_000_000,
    bound_reason: "the read bench measures reads up to its largest size"

  @impl Decree.Decision
  def query(%Bench.ReadWide{entity: entity}, _tag_context),
    do: [[types: ["Elixir.Bench.HistWide"], tags: ["bent:" <> entity]]]
end

defmodule Bench.Small1k do
  @moduledoc false
  use Bench.Folding, create: false, max_events: 1_000

  @impl Decree.Decision
  def query(%{entity: entity}, _tag_context), do: item(entity)
end

defmodule Bench.Small10k do
  @moduledoc false
  use Bench.Folding, create: false, max_events: 10_000, bound_reason: "bench"

  @impl Decree.Decision
  def query(%{entity: entity}, _tag_context), do: item(entity)
end

defmodule Bench.Small100k do
  @moduledoc false
  use Bench.Folding, create: false, max_events: 100_000, bound_reason: "bench"

  @impl Decree.Decision
  def query(%{entity: entity}, _tag_context), do: item(entity)
end

defmodule Bench.Small1m do
  @moduledoc false
  use Bench.Folding, create: false, max_events: 1_000_000, bound_reason: "bench"

  @impl Decree.Decision
  def query(%{entity: entity}, _tag_context), do: item(entity)
end

for name <- [Bench.Contend, Bench.ContendPaged] do
  defmodule name do
    @moduledoc false
    use Decree.Command
    defstruct [:command_id, :ent_id, :entity]
  end
end

# The contend run's decision, and its paged arm's, which differs only in `paged_fold: true`.
for {name, paged_fold} <- [{Bench.ContendDecision, false}, {Bench.ContendPagedDecision, true}] do
  defmodule name do
    @moduledoc false
    use Decree.Decision,
      create: false,
      paged_fold: paged_fold,
      max_events: 2_000_000,
      bound_reason: "the read bench measures reads up to its largest size"

    @impl Decree.Decision
    def command_window_ms, do: :timer.minutes(5)

    @impl Decree.Decision
    def query(%{entity: entity}, _tag_context),
      do: [[types: ["Elixir.Bench.Hist", "Elixir.Bench.Step"], tags: ["bent:" <> entity]]]

    @impl Decree.Decision
    def initial_state, do: 0

    @impl Decree.Decision
    def evolve(count, %Bench.Hist{}), do: count + 1
    def evolve(count, %Bench.Step{}), do: count + 1

    @impl Decree.Decision
    def decide(_count, %{entity: entity}), do: %Bench.Step{entity: entity}
  end
end

for name <- [Bench.Broad, Bench.Narrow] do
  defmodule name do
    @moduledoc false
    use Decree.Command
    defstruct [:command_id, :ent_id, :group, :entity]
  end
end

defmodule Bench.BroadLead do
  @moduledoc false
  use Bench.Folding, create: false, max_events: 1_000

  # Leads with the broad group tag: the index searches every `bgrp:` hit of the type, and the
  # entity tag is checked on each.
  @impl Decree.Decision
  def query(%{group: group, entity: entity}, _tag_context),
    do: [[types: ["Elixir.Bench.Hist"], tags: ["bgrp:" <> group, "bent:" <> entity]]]
end

defmodule Bench.NarrowLead do
  @moduledoc false
  use Bench.Folding, create: false, max_events: 1_000

  # The same tags, the narrow one first.
  @impl Decree.Decision
  def query(%{group: group, entity: entity}, _tag_context),
    do: [[types: ["Elixir.Bench.Hist"], tags: ["bent:" <> entity, "bgrp:" <> group]]]
end

for name <- [Bench.S1k, Bench.S10k, Bench.S100k, Bench.S1m] do
  defmodule name do
    @moduledoc false
    use Decree.Command
    defstruct [:command_id, :ent_id, :entity]
  end
end

defmodule Bench.Router do
  @moduledoc false
  use Decree.Commands.Router

  decide(Bench.Read, to: Bench.ReadDecision, identity: :ent_id, identity_prefix: "bread-")

  decide(Bench.ReadWide,
    to: Bench.ReadWideDecision,
    identity: :ent_id,
    identity_prefix: "breadw-"
  )

  decide(Bench.S1k, to: Bench.Small1k, identity: :ent_id, identity_prefix: "bs1k-")
  decide(Bench.S10k, to: Bench.Small10k, identity: :ent_id, identity_prefix: "bs10k-")
  decide(Bench.S100k, to: Bench.Small100k, identity: :ent_id, identity_prefix: "bs100k-")
  decide(Bench.S1m, to: Bench.Small1m, identity: :ent_id, identity_prefix: "bs1m-")
  decide(Bench.Broad, to: Bench.BroadLead, identity: :ent_id, identity_prefix: "bbroad-")
  decide(Bench.Narrow, to: Bench.NarrowLead, identity: :ent_id, identity_prefix: "bnarrow-")
  decide(Bench.Contend, to: Bench.ContendDecision, identity: :ent_id, identity_prefix: "bcont-")

  decide(Bench.ReadPaged,
    to: Bench.ReadPagedDecision,
    identity: :ent_id,
    identity_prefix: "breadp-"
  )

  decide(Bench.ContendPaged,
    to: Bench.ContendPagedDecision,
    identity: :ent_id,
    identity_prefix: "bcontp-"
  )
end

defmodule Bench.Store do
  @moduledoc false
  use Decree.Store, otp_app: :decree
end

defmodule Bench.App do
  @moduledoc false

  use Decree.Application,
    otp_app: :decree,
    event_store: [
      event_store: Bench.Store,
      conditional_appends: [
        stream_prefixes: [
          "bread-",
          "breadw-",
          "bs1k-",
          "bs10k-",
          "bs100k-",
          "bs1m-",
          "bbroad-",
          "bnarrow-",
          "bcont-",
          "breadp-",
          "bcontp-"
        ]
      ]
    ],
    registry: :local

  router Bench.Router
  router Decree.TagIndexFixtures.Router

  def init(config) do
    store_opts = :persistent_term.get({Bench, :store_opts})
    {:ok, Keyword.update!(config, :event_store, &Keyword.merge(&1, store_opts))}
  end
end

defmodule Bench do
  @moduledoc false

  alias Decree.Store.{Config, EventData}
  alias Decree.Store.Storage.{Database, Initializer}
  alias Decree.UUID

  @long_timeout 600_000

  @telemetry_events [
    [:decree, :decision, :read],
    [:decree, :decision, :retry],
    [:decree, :decision, :refused],
    [:decree, :decision, :execute, :stop],
    [:decree, :event_store, :read_query, :stop],
    [:decree, :event_store, :read_bodies, :stop],
    [:decree, :event_store, :append_to_streams, :stop]
  ]

  # ---------------------------------------------------------------------------------------
  # Options

  def parse_args(argv) do
    argv = Enum.drop_while(argv, &(&1 == "--"))

    {opts, rest, invalid} =
      OptionParser.parse(argv,
        strict: [
          only: :string,
          sizes: :string,
          arms: :string,
          repeats: :integer,
          body_bytes: :integer,
          batch: :integer,
          background: :integer,
          small_events: :integer,
          small_repeats: :integer,
          hot_sizes: :string,
          hot_rates: :string,
          hot_dispatches: :integer,
          bystander_rate: :integer,
          refuse_size: :integer,
          broad_sizes: :string,
          broad_matched: :integer,
          work_mem: :string,
          store_timeout_ms: :integer,
          hot_intervals_ms: :string,
          contend_sizes: :string,
          contend_k: :string,
          contend_dispatches: :integer,
          contend_rounds: :integer,
          contend_arms: :string,
          password_file: :string,
          out: :string,
          keep: :boolean
        ]
      )

    if rest != [] or invalid != [],
      do: raise(ArgumentError, "unknown arguments: #{inspect(rest ++ invalid)}")

    ints = fn key, default ->
      case opts[key] do
        nil -> default
        value -> value |> String.split(",", trim: true) |> Enum.map(&String.to_integer/1)
      end
    end

    runs =
      case opts[:only] do
        nil -> [:sizes, :small, :hot]
        value -> value |> String.split(",", trim: true) |> Enum.map(&String.to_existing_atom/1)
      end

    sizes = ints.(:sizes, [1_000, 10_000, 100_000, 1_000_000])

    arms =
      case opts[:arms] do
        nil -> [:narrow, :wide]
        value -> value |> String.split(",", trim: true) |> Enum.map(&arm!/1)
      end

    hot_sizes = ints.(:hot_sizes, [1_000, 10_000, 100_000])
    contend_sizes = ints.(:contend_sizes, [1_000, 10_000, 100_000])

    %{
      runs: runs,
      sizes: sizes,
      arms: arms,
      repeats: Keyword.get(opts, :repeats, 5),
      body_bytes: Keyword.get(opts, :body_bytes, 250),
      batch: Keyword.get(opts, :batch, 1_000),
      background: Keyword.get(opts, :background, 100_000),
      small_events: Keyword.get(opts, :small_events, 10),
      small_repeats: Keyword.get(opts, :small_repeats, 200),
      hot_sizes: hot_sizes,
      hot_rates: ints.(:hot_rates, [1, 5, 20]),
      hot_dispatches: Keyword.get(opts, :hot_dispatches, 20),
      bystander_rate: Keyword.get(opts, :bystander_rate, 20),
      refuse_size: Keyword.get(opts, :refuse_size, Enum.max(sizes)),
      broad_sizes: ints.(:broad_sizes, [10_000, 100_000]),
      broad_matched: Keyword.get(opts, :broad_matched, 10),
      work_mem: opts[:work_mem],
      store_timeout_ms: opts[:store_timeout_ms],
      hot_intervals_ms: ints.(:hot_intervals_ms, nil),
      contend_sizes: contend_sizes,
      contend_k: ints.(:contend_k, [2, 4, 8]),
      contend_dispatches: Keyword.get(opts, :contend_dispatches, 10),
      contend_rounds: positive!(:contend_rounds, Keyword.get(opts, :contend_rounds, 1)),
      contend_arms:
        case opts[:contend_arms] do
          nil -> [:base]
          value -> value |> String.split(",", trim: true) |> Enum.map(&String.to_atom/1)
        end,
      password_file: opts[:password_file],
      out: opts[:out],
      keep: Keyword.get(opts, :keep, false)
    }
  end

  defp positive!(_option, value) when is_integer(value) and value > 0, do: value

  defp positive!(option, value),
    do:
      raise(
        ArgumentError,
        "--#{String.replace(to_string(option), "_", "-")} must be at least 1, got #{inspect(value)}"
      )

  defp arm!("narrow"), do: :narrow
  defp arm!("narrow2"), do: :narrow2
  defp arm!("paged"), do: :paged
  defp arm!("wide"), do: :wide

  defp arm!(other),
    do:
      raise(
        ArgumentError,
        "unknown arm #{inspect(other)}: narrow, narrow2, paged or wide"
      )

  # Each arm's page size, nil when it does not page: a paged fold's, which no option sets.
  def page_size(:paged), do: 5_000
  def page_size(_arm), do: nil

  # `uptime`'s 1-minute load average, or nil when it cannot be read.
  def load_1m do
    case System.cmd("uptime", [], stderr_to_stdout: true) do
      {out, 0} ->
        case Regex.run(~r/load averages?:\s*([0-9]+[.,][0-9]+)/, out) do
          [_, load] -> load |> String.replace(",", ".") |> String.to_float()
          _ -> nil
        end

      _ ->
        nil
    end
  rescue
    _ -> nil
  end

  # ---------------------------------------------------------------------------------------
  # Connection, database, app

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
    ] ++ if(opts.store_timeout_ms, do: [timeout: opts.store_timeout_ms], else: [])
  end

  def store_config(pg, database) do
    true = String.starts_with?(database, "decree_bench_")

    Config.parse(
      pg ++
        [
          database: database,
          serializer: Decree.Serialization.JsonSerializer,
          pool_size: 24,
          queue_target: 5_000,
          queue_interval: 30_000
        ]
    )
  end

  def create_database!(config) do
    :ok = Database.create(config)

    try do
      conn = connect(config)

      try do
        {:ok, _} = Initializer.run!(conn, config)
        Postgrex.query!(conn, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", [])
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

  def sql!(config, statement, params \\ []) do
    conn = connect(config)

    try do
      Postgrex.query!(conn, statement, params, timeout: @long_timeout)
    after
      GenServer.stop(conn)
    end
  end

  def start_app do
    {:ok, pid} = Bench.App.start_link()
    Process.unlink(pid)
    pid
  end

  def stop_app(pid), do: Supervisor.stop(pid, :normal, 60_000)

  # ---------------------------------------------------------------------------------------
  # Telemetry: each handler appends to the calling process's current sink, named in ETS by
  # the dispatching process. A decision's read runs in a task, so the sink is keyed globally
  # per run, and the hot run tags its own.

  def attach_telemetry do
    :ets.new(:bench_sink, [:named_table, :public, :duplicate_bag, write_concurrency: true])
    :ets.new(:bench_run, [:named_table, :public, :set])
    :telemetry.attach_many("decision-read-bench", @telemetry_events, &__MODULE__.handle/4, nil)
  end

  def handle(event, measurements, metadata, _config) do
    case :ets.lookup(:bench_run, :current) do
      [{:current, run}] ->
        :ets.insert(:bench_sink, {run, event, measurements, metadata_view(metadata)})

      [] ->
        :ok
    end
  end

  # Only what the reports read: never the command or the events.
  defp metadata_view(metadata) do
    metadata
    |> Map.take([
      :attempts,
      :attempt,
      :reason,
      :bound,
      :decision,
      :error,
      :stream_uuids,
      :incremental,
      :incremental_attempts,
      :incremental_fallbacks
    ])
    |> Map.merge(command_id(metadata))
    |> Map.merge(narrow_read(metadata))
  end

  # Whether a store read was sent with `narrow:`, and whether it read positions alone (a paged
  # fold's first read, which fetches no event), from its span's options.
  defp narrow_read(%{opts: opts}) when is_list(opts),
    do: %{
      narrow: not is_nil(Keyword.get(opts, :narrow)),
      positions_only: Keyword.get(opts, :positions_only, false)
    }

  defp narrow_read(_metadata), do: %{}

  # The dispatch a decision's span stop belongs to, so a run can attribute it.
  defp command_id(%{execution_context: %{command: %{command_id: id}}}), do: %{command_id: id}
  defp command_id(_metadata), do: %{}

  # A dispatch's attempts, from its execute span's stop: how many, and of them how many
  # extended a kept read (`incremental`), read in full (`full`) and kept a read but fell back
  # (`fallbacks`). A release that does not report the last two leaves them nil, and so `full`;
  # a dispatch that overran its timeout has no stop, so no counts.
  def attempt_counts(stop) do
    attempts = stop[:attempts]
    incremental = stop[:incremental_attempts]

    %{
      attempts: attempts,
      incremental: incremental,
      full: if(is_integer(attempts) and is_integer(incremental), do: attempts - incremental),
      fallbacks: stop[:incremental_fallbacks]
    }
  end

  # The total of `key` over the counts that have it, or nil when none does.
  def total(counts, key) do
    case for(count <- counts, is_integer(count[key]), do: count[key]) do
      [] -> nil
      values -> Enum.sum(values)
    end
  end

  def set_run(run), do: :ets.insert(:bench_run, {:current, run})

  def take_run(run) do
    rows = :ets.lookup(:bench_sink, run)
    :ets.delete(:bench_sink, run)
    Enum.map(rows, fn {_run, event, m, meta} -> {event, m, meta} end)
  end

  def us(native), do: System.convert_time_unit(native, :native, :microsecond)

  # ---------------------------------------------------------------------------------------
  # Memory: the rise over the pre-dispatch level, sampled every millisecond.

  def with_memory(fun) do
    # Every process, so what an earlier dispatch left in a pool connection or a task does not
    # lower this one's rise.
    for pid <- Process.list(), do: :erlang.garbage_collect(pid)
    base = :erlang.memory()
    parent = self()
    sampler = spawn_link(fn -> sample(parent, base, %{total: 0, binary: 0, processes: 0}) end)

    result = fun.()

    send(sampler, :stop)

    peak =
      receive do
        {:peak, peak} -> peak
      end

    {result, peak}
  end

  defp sample(parent, base, peak) do
    receive do
      :stop -> send(parent, {:peak, observe(base, peak)})
    after
      1 -> sample(parent, base, observe(base, peak))
    end
  end

  defp observe(base, peak) do
    now = :erlang.memory()

    Map.new(peak, fn {key, value} -> {key, max(value, now[key] - base[key])} end)
  end

  # ---------------------------------------------------------------------------------------
  # Seeding

  def seed_background!(0, _body), do: :ok

  def seed_background!(events, body) do
    streams = div(events, 100)

    1..streams
    |> Task.async_stream(
      fn stream ->
        id = UUID.uuid4()
        group = "bgroup:" <> Integer.to_string(rem(stream, 100))

        data =
          for _ <- 1..100 do
            %EventData{
              event_id: UUID.uuid4(),
              event_type: "Elixir.Bench.Background",
              data: %Bench.Background{body: body},
              metadata: %{},
              tags: ["bitem:" <> id, group]
            }
          end

        :ok = Bench.Store.append_to_stream("bbg-" <> id, :no_stream, data)
      end,
      max_concurrency: 8,
      timeout: :infinity
    )
    |> Stream.run()
  end

  # `n` matched events on one entity, in appends of `batch`, each tagged `bent:<entity>`, of
  # `Bench.Hist` or, for the sizes run's wide arm, `Bench.HistWide`.
  def seed_entity!(entity, n, batch, body, module \\ Bench.Hist) do
    0..(n - 1)//batch
    |> Enum.each(fn from ->
      upto = min(from + batch, n) - 1

      data =
        for seq <- from..upto do
          %EventData{
            event_id: UUID.uuid4(),
            event_type: Atom.to_string(module),
            data: struct!(module, entity: entity, seq: seq, body: body),
            metadata: %{},
            tags: ["bent:" <> entity]
          }
        end

      :ok = Bench.Store.append_to_stream("bhist-" <> entity, :any_version, data)
    end)
  end

  # `scanned` events under one group tag, each on another entity, then `matched` on the target.
  def seed_broad!(scanned, matched, batch, body) do
    group = UUID.uuid4()
    target = UUID.uuid4()

    0..(scanned - 1)//batch
    |> Enum.each(fn from ->
      upto = min(from + batch, scanned) - 1
      other = UUID.uuid4()

      data =
        for seq <- from..upto do
          %EventData{
            event_id: UUID.uuid4(),
            event_type: "Elixir.Bench.Hist",
            data: %Bench.Hist{entity: other, seq: seq, body: body},
            metadata: %{},
            tags: ["bgrp:" <> group, "bent:" <> other]
          }
        end

      :ok = Bench.Store.append_to_stream("bgrp-" <> other, :no_stream, data)
    end)

    data =
      for seq <- 0..(matched - 1) do
        %EventData{
          event_id: UUID.uuid4(),
          event_type: "Elixir.Bench.Hist",
          data: %Bench.Hist{entity: target, seq: seq, body: body},
          metadata: %{},
          tags: ["bgrp:" <> group, "bent:" <> target]
        }
      end

    :ok = Bench.Store.append_to_stream("bhist-" <> target, :no_stream, data)
    {group, target}
  end

  def hist_event(entity, seq) do
    %EventData{
      event_id: UUID.uuid4(),
      event_type: "Elixir.Bench.Hist",
      data: %Bench.Hist{entity: entity, seq: seq, body: "hot"},
      metadata: %{},
      tags: ["bent:" <> entity]
    }
  end

  # ---------------------------------------------------------------------------------------
  # One dispatch, measured

  def dispatch(command, timeout \\ @long_timeout) do
    Bench.App.dispatch(command, timeout: timeout)
  end

  def measured_dispatch(run, command, timeout \\ @long_timeout) do
    set_run(run)
    started = System.monotonic_time()
    {answer, peak} = with_memory(fn -> dispatch(command, timeout) end)
    wall = System.monotonic_time() - started
    rows = take_run(run)

    read = for {[:decree, :decision, :read], m, _} <- rows, do: m

    store_reads =
      for {[:decree, :event_store, :read_query, :stop], m, _} <- rows, do: us(m.duration)

    page_reads =
      for {[:decree, :event_store, :read_bodies, :stop], m, _} <- rows, do: us(m.duration)

    appends =
      for {[:decree, :event_store, :append_to_streams, :stop], m, _} <- rows, do: us(m.duration)

    retries = for {[:decree, :decision, :retry], _m, meta} <- rows, do: meta[:reason]
    stop = Enum.find_value(rows, %{}, &execute_stop/1)

    # The reads that fetched events: a paged fold's pages, and every read but its positions read.
    narrow =
      for {[:decree, :event_store, span, :stop], _m, meta} <- rows,
          span in [:read_query, :read_bodies],
          not meta[:positions_only],
          do: meta[:narrow]

    %{
      answer: label(answer),
      wall_us: us(wall),
      attempt_counts: attempt_counts(stop),
      matched: read |> List.last() |> then(&(&1 && &1.matched_events)),
      read_us: read |> Enum.map(&us(&1.read_time)) |> Enum.sum(),
      fold_us: read |> Enum.map(&us(&1.fold_time)) |> Enum.sum(),
      store_read_us: Enum.sum(store_reads) + Enum.sum(page_reads),
      positions_read_us: Enum.sum(store_reads),
      page_read_us: Enum.sum(page_reads),
      pages: length(page_reads),
      append_us: Enum.sum(appends),
      cycles: length(read),
      narrow_reads: Enum.count(narrow, &(&1 == true)),
      wide_reads: Enum.count(narrow, &(&1 != true)),
      retries: retries,
      peak_total_mb: mb(peak.total),
      peak_binary_mb: mb(peak.binary),
      peak_processes_mb: mb(peak.processes)
    }
  end

  defp execute_stop({[:decree, :decision, :execute, :stop], _m, meta}), do: meta
  defp execute_stop(_row), do: nil

  defp mb(bytes), do: Float.round(bytes / 1_048_576, 1)

  def label(:ok), do: "ok"
  def label({:ok, _}), do: "ok"
  def label({:error, reason}) when is_atom(reason), do: Atom.to_string(reason)
  def label(other), do: inspect(other, limit: 5, printable_limit: 100)

  # ---------------------------------------------------------------------------------------
  # pg_stat_statements: the read statement's figures since the last reset.

  def stat_reset(config), do: sql!(config, "SELECT pg_stat_statements_reset()")

  def stat_read(config) do
    %Postgrex.Result{rows: rows, columns: columns} =
      sql!(
        config,
        """
        SELECT CASE WHEN query LIKE 'WITH head AS MATERIALIZED%' THEN 'read' ELSE 'bodies' END,
               calls, round(mean_exec_time::numeric, 2), round(max_exec_time::numeric, 2),
               round(mean_plan_time::numeric, 2), rows / greatest(calls, 1),
               shared_blks_hit / greatest(calls, 1), shared_blks_read / greatest(calls, 1),
               temp_blks_written / greatest(calls, 1)
        FROM pg_stat_statements
        WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
          AND (query LIKE 'WITH head AS MATERIALIZED%' OR query LIKE 'SELECT p.position%')
        ORDER BY 1 DESC, calls DESC
        """
      )

    names =
      ~w(statement calls mean_exec_ms max_exec_ms mean_plan_ms rows_per_call blks_hit_per_call blks_read_per_call temp_blks_per_call)

    Enum.map(rows, fn row ->
      Map.new(Enum.zip(names, Enum.map(row, &num/1)))
    end)
    |> tap(fn _ -> columns end)
  end

  defp num(%Decimal{} = d), do: Decimal.to_float(d)
  defp num(other), do: other

  def checkpoint(config), do: sql!(config, "CHECKPOINT")

  # ---------------------------------------------------------------------------------------
  # Runs

  # Per size, the arms in turn in each round, so a load that drifts over the run falls on every
  # arm alike. Each dispatch's statement figures are its own: both arms send the same text.
  def sizes_run(config, opts, entities, wide_entities) do
    check_arms!()

    for n <- opts.sizes do
      read = fn module ->
        fn ->
          struct!(module,
            command_id: UUID.uuid4(),
            ent_id: UUID.uuid4(),
            entity: Map.fetch!(entities, n)
          )
        end
      end

      commands = %{
        narrow: read.(Bench.Read),
        narrow2: read.(Bench.Read),
        paged: read.(Bench.ReadPaged),
        wide: fn ->
          %Bench.ReadWide{
            command_id: UUID.uuid4(),
            ent_id: UUID.uuid4(),
            entity: Map.fetch!(wide_entities, n)
          }
        end
      }

      checkpoint(config)

      rounds =
        for i <- 1..opts.repeats, arm <- opts.arms do
          load_start = load_1m()
          stat_reset(config)
          sample = measured_dispatch({:size, n, arm, i}, commands[arm].())
          statements = stat_read(config)
          load_end = load_1m()

          sample =
            Map.merge(sample, %{
              arm: arm,
              round: i,
              statements: statements,
              load_start: load_start,
              load_end: load_end
            })

          check_fetch!(arm, sample)
          check_paged!(arm, n, sample)
          IO.puts("  size #{n} #{arm} ##{i}: #{inspect(Map.delete(sample, :statements))}")
          sample
        end

      arms =
        Map.new(opts.arms, fn arm ->
          samples = Enum.filter(rounds, &(&1.arm == arm))

          default_timeout = measured_dispatch({:size_default, n, arm}, commands[arm].(), 5_000)

          {arm,
           %{samples: samples, summary: arm_summary(samples), at_default_timeout: default_timeout}}
        end)

      row = %{size: n, arms: arms}

      print_size(row)
      row
    end
  end

  # The store's `narrow:` for a read that decrypts nothing: it must list `Bench.HistWide` and
  # not `Bench.Hist`, or both arms would fetch alike and the run would measure nothing.
  defp check_arms! do
    case Decree.EventStore.narrow_option(false) do
      [stream: false, wide_types: wide] ->
        if "Elixir.Bench.HistWide" not in wide or "Elixir.Bench.Hist" in wide,
          do: raise("the arms would fetch alike: wide types #{inspect(wide)}")

      other ->
        raise "no narrow fetch (#{inspect(other)}): is the upcaster protocol consolidated?"
    end
  end

  # The arm is proved by count, not timing. A paged arm reads ceil(N / page size) pages, any other none, and every arm matches N and
  # answers ok.
  defp check_paged!(arm, n, sample) do
    expected = if size = page_size(arm), do: div(n + size - 1, size), else: 0

    if sample.pages != expected or sample.matched != n or sample.answer != "ok" do
      raise "the #{arm} arm did not read as expected at #{n}: #{inspect(Map.take(sample, [:pages, :matched, :answer]))}"
    end
  end

  # Every read of a dispatch that fetched events carried `narrow:`; the arm decides only which
  # rows are wide.
  defp check_fetch!(arm, %{narrow_reads: narrow, wide_reads: 0}) when narrow > 0, do: arm

  defp check_fetch!(arm, sample) do
    raise "the #{arm} arm's reads were not sent with `narrow:`: #{inspect(Map.take(sample, [:narrow_reads, :wide_reads]))}"
  end

  defp arm_summary(samples) do
    median = fn values -> values |> Enum.sort() |> Enum.at(div(length(values), 2)) end
    of = fn key -> Enum.map(samples, &Map.fetch!(&1, key)) end
    loads = for sample <- samples, load <- [sample.load_start, sample.load_end], load, do: load

    statement = fn key, kind ->
      values =
        for %{statements: statements} <- samples,
            row = Enum.find(statements, &(&1["statement"] == kind)),
            row,
            is_number(row[key]),
            do:
              if(kind == "bodies" and key == "mean_exec_ms",
                do: row[key] * row["calls"],
                else: row[key]
              )

      if values == [], do: nil, else: median.(values)
    end

    %{
      wall_median_ms: ms(median.(of.(:wall_us))),
      wall_max_ms: ms(Enum.max(of.(:wall_us))),
      read_median_ms: ms(median.(of.(:read_us))),
      store_read_median_ms: ms(median.(of.(:store_read_us))),
      fold_median_ms: ms(median.(of.(:fold_us))),
      peak_total_median_mb: median.(of.(:peak_total_mb)),
      peak_total_max_mb: Enum.max(of.(:peak_total_mb)),
      peak_binary_median_mb: median.(of.(:peak_binary_mb)),
      peak_processes_median_mb: median.(of.(:peak_processes_mb)),
      mean_exec_median_ms: statement.("mean_exec_ms", "read"),
      bodies_exec_total_median_ms: statement.("mean_exec_ms", "bodies"),
      blks_hit_median: statement.("blks_hit_per_call", "read"),
      blks_read_median: statement.("blks_read_per_call", "read"),
      temp_blks_median: statement.("temp_blks_per_call", "read"),
      positions_read_median_ms: ms(median.(of.(:positions_read_us))),
      page_read_median_ms: ms(median.(of.(:page_read_us))),
      pages_median: median.(of.(:pages)),
      load_min: if(loads == [], do: nil, else: Enum.min(loads)),
      load_max: if(loads == [], do: nil, else: Enum.max(loads))
    }
  end

  def small_run(config, opts, entity) do
    commands = [
      {1_000, Bench.S1k},
      {10_000, Bench.S10k},
      {100_000, Bench.S100k},
      {1_000_000, Bench.S1m}
    ]

    # Warm every route once.
    for {_bound, module} <- commands do
      "ok" =
        label(
          dispatch(struct(module, command_id: UUID.uuid4(), ent_id: UUID.uuid4(), entity: entity))
        )
    end

    # Interleaved rounds, so drift on the host lands on every bound alike, then each bound alone
    # for its statement figures.
    walls =
      for _round <- 1..opts.small_repeats, {bound, module} <- commands, reduce: %{} do
        acc ->
          command = struct(module, command_id: UUID.uuid4(), ent_id: UUID.uuid4(), entity: entity)
          started = System.monotonic_time()
          "ok" = label(dispatch(command))

          Map.update(
            acc,
            bound,
            [us(System.monotonic_time() - started)],
            &[us(System.monotonic_time() - started) | &1]
          )
      end

    for {bound, module} <- commands do
      stat_reset(config)

      for _ <- 1..opts.small_repeats do
        "ok" =
          label(
            dispatch(
              struct(module, command_id: UUID.uuid4(), ent_id: UUID.uuid4(), entity: entity)
            )
          )
      end

      row = %{
        bound: bound,
        dispatch: latency(Map.fetch!(walls, bound)),
        statements: stat_read(config)
      }

      IO.puts("  small bound #{bound}: #{inspect(row)}")
      row
    end
  end

  def refuse_run(config, opts, entities) do
    entity = Map.fetch!(entities, opts.refuse_size)

    commands =
      Enum.filter(
        [
          {1_000, Bench.S1k},
          {10_000, Bench.S10k},
          {100_000, Bench.S100k},
          {1_000_000, Bench.S1m}
        ],
        fn {bound, _} -> bound < opts.refuse_size end
      )

    for {bound, module} <- commands do
      stat_reset(config)

      samples =
        for i <- 1..opts.repeats do
          command = struct(module, command_id: UUID.uuid4(), ent_id: UUID.uuid4(), entity: entity)
          sample = measured_dispatch({:refuse, bound, i}, command)
          IO.puts("  refuse bound #{bound} ##{i}: #{inspect(sample)}")
          sample
        end

      row = %{
        bound: bound,
        entity_size: opts.refuse_size,
        summary: summary(samples),
        statements: stat_read(config)
      }

      IO.puts("  refuse bound #{bound} over #{opts.refuse_size}: #{inspect(row)}")
      row
    end
  end

  def broad_run(config, opts, broads) do
    for b <- opts.broad_sizes,
        {lead, module} <- [{:broad, Bench.Broad}, {:narrow, Bench.Narrow}] do
      {group, target} = Map.fetch!(broads, b)
      stat_reset(config)

      samples =
        for i <- 1..opts.repeats do
          command =
            struct(module,
              command_id: UUID.uuid4(),
              ent_id: UUID.uuid4(),
              group: group,
              entity: target
            )

          sample = measured_dispatch({:broad, b, lead, i}, command)
          IO.puts("  broad #{b} #{lead} ##{i}: #{inspect(sample)}")
          sample
        end

      row = %{group_size: b, lead: lead, summary: summary(samples), statements: stat_read(config)}
      IO.puts("  broad group #{b} lead #{lead}: #{inspect(row)}")
      row
    end
  end

  def summary(samples) do
    %{
      answers: frequencies(Enum.map(samples, & &1.answer)),
      matched: samples |> Enum.map(& &1.matched) |> Enum.uniq(),
      wall: latency(Enum.map(samples, & &1.wall_us)),
      store_read: latency(Enum.map(samples, & &1.store_read_us)),
      peak_total_mb_max: samples |> Enum.map(& &1.peak_total_mb) |> Enum.max()
    }
  end

  def hot_run(_config, opts, entities) do
    {:ok, bystander} = Agent.start_link(fn -> [] end)
    bystander_stream = "bby-" <> UUID.uuid4()

    :ok =
      Bench.Store.append_to_stream(bystander_stream, :no_stream, [hist_event(UUID.uuid4(), 0)])

    idle = bystander_window(bystander_stream, opts.bystander_rate, 10_000)
    IO.puts("  bystander idle: #{inspect(idle)}")

    rows =
      for n <- opts.hot_sizes,
          interval <- opts.hot_intervals_ms || Enum.map(opts.hot_rates, &div(1_000, &1)) do
        entity = Map.fetch!(entities, n)
        stop = :atomics.new(1, [])
        writer = Task.async(fn -> hot_writer(entity, interval, stop) end)
        by = Task.async(fn -> bystander(bystander_stream, opts.bystander_rate, stop, []) end)

        samples =
          for i <- 1..opts.hot_dispatches do
            command = %Bench.Read{command_id: UUID.uuid4(), ent_id: UUID.uuid4(), entity: entity}
            measured_dispatch({:hot, n, interval, i}, command)
          end

        :atomics.put(stop, 1, 1)
        written = Task.await(writer, :infinity)
        by_lat = Task.await(by, :infinity)

        row = %{
          size: n,
          interval_ms: interval,
          hot_appends: written,
          answers: frequencies(Enum.map(samples, & &1.answer)),
          cycles: frequencies(Enum.map(samples, & &1.cycles)),
          attempts: frequencies(Enum.map(samples, & &1.attempt_counts.attempts)),
          incremental_attempts: samples |> Enum.map(& &1.attempt_counts) |> total(:incremental),
          full_attempts: samples |> Enum.map(& &1.attempt_counts) |> total(:full),
          fallbacks: samples |> Enum.map(& &1.attempt_counts) |> total(:fallbacks),
          retries: samples |> Enum.flat_map(& &1.retries) |> frequencies(),
          wall: latency(Enum.map(samples, & &1.wall_us)),
          append_per_cycle:
            latency(
              for(s <- samples, s.cycles > 0, s.append_us > 0, do: div(s.append_us, s.cycles))
            ),
          bystander: latency(by_lat)
        }

        IO.puts("  hot size #{n} interval #{interval} ms: #{inspect(row)}")
        row
      end

    Agent.stop(bystander)
    %{bystander_idle: idle, rows: rows}
  end

  # Starts at a random phase within one interval, so a slow cadence does not land its first append
  # on the first dispatch, then appends once per interval until stopped.
  defp hot_writer(entity, interval, stop) do
    sleep_unless_stopped(:rand.uniform(interval), stop)
    hot_writer(entity, interval, stop, 0)
  end

  defp hot_writer(entity, interval, stop, written) do
    if :atomics.get(stop, 1) == 1 do
      written
    else
      :ok =
        Bench.Store.append_to_stream("bhot-" <> entity, :any_version, [hist_event(entity, -1)])

      sleep_unless_stopped(interval, stop)
      hot_writer(entity, interval, stop, written + 1)
    end
  end

  # Sleeps in slices, so a long interval does not hold the run past its stop.
  defp sleep_unless_stopped(ms, stop) when ms <= 0, do: :atomics.get(stop, 1)

  defp sleep_unless_stopped(ms, stop) do
    if :atomics.get(stop, 1) == 1 do
      :stopped
    else
      Process.sleep(min(ms, 100))
      sleep_unless_stopped(ms - 100, stop)
    end
  end

  defp bystander(stream, rate, stop, acc) do
    if :atomics.get(stop, 1) == 1 do
      acc
    else
      started = System.monotonic_time()
      :ok = Bench.Store.append_to_stream(stream, :any_version, [hist_event(UUID.uuid4(), 0)])
      took = us(System.monotonic_time() - started)
      Process.sleep(div(1_000, rate))
      bystander(stream, rate, stop, [took | acc])
    end
  end

  defp bystander_window(stream, rate, ms) do
    stop = :atomics.new(1, [])
    task = Task.async(fn -> bystander(stream, rate, stop, []) end)
    Process.sleep(ms)
    :atomics.put(stop, 1, 1)
    latency(Task.await(task, :infinity))
  end

  def contend_run(opts, body) do
    cells = for n <- opts.contend_sizes, k <- opts.contend_k, do: {n, k}

    for round <- 1..opts.contend_rounds//1,
        {{n, k}, cell} <- Enum.with_index(cells),
        arm <- contend_arm_order(opts.contend_arms, cell + round - 1) do
      # Each block folds an entity of its own, seeded with the same `n` events, so no arm or
      # level reads what an earlier one appended.
      entity = UUID.uuid4()
      seed_entity!(entity, n, opts.batch, body)
      run = {:contend, round, n, k, arm}
      module = if arm == :paged, do: Bench.ContendPaged, else: Bench.Contend
      set_run(run)
      started = System.monotonic_time()

      results =
        1..k
        |> Enum.map(fn _ ->
          Task.async(fn ->
            for _ <- 1..opts.contend_dispatches do
              command =
                struct!(module, command_id: UUID.uuid4(), ent_id: UUID.uuid4(), entity: entity)

              t0 = System.monotonic_time()
              answer = label(dispatch(command))
              {answer, us(System.monotonic_time() - t0), command.command_id}
            end
          end)
        end)
        |> Enum.flat_map(&Task.await(&1, :infinity))

      elapsed = us(System.monotonic_time() - started)
      rows = take_run(run)
      reads = for {[:decree, :decision, :read], m, _} <- rows, do: m
      retries = for {[:decree, :decision, :retry], _m, meta} <- rows, do: meta[:reason]
      oks = Enum.count(results, fn {answer, _, _} -> answer == "ok" end)

      stops =
        for {[:decree, :decision, :execute, :stop], _m, %{command_id: id} = meta} <- rows,
            into: %{},
            do: {id, meta}

      per_dispatch =
        Enum.map(results, fn {answer, wall_us, id} ->
          stops
          |> Map.get(id, %{})
          |> attempt_counts()
          |> Map.merge(%{answer: answer, wall_us: wall_us})
        end)

      pages = for {[:decree, :event_store, :read_bodies, :stop], _m, _} <- rows, do: 1

      row = %{
        round: round,
        size: n,
        k: k,
        arm: arm,
        pages: length(pages),
        dispatches: length(results),
        answers: frequencies(Enum.map(results, &elem(&1, 0))),
        refused_too_many_attempts: Enum.count(results, &(elem(&1, 0) == "too_many_attempts")),
        reads: length(reads),
        retries: frequencies(retries),
        attempts: total(per_dispatch, :attempts),
        incremental_attempts: total(per_dispatch, :incremental),
        full_attempts: total(per_dispatch, :full),
        fallbacks: total(per_dispatch, :fallbacks),
        per_dispatch: per_dispatch,
        wall: latency(Enum.map(results, &elem(&1, 1))),
        elapsed_ms: div(elapsed, 1_000),
        ok_per_s: Float.round(oks * 1_000_000 / max(elapsed, 1), 2)
      }

      IO.puts(
        "  contend round #{round} size #{n} k #{k} #{arm}: " <>
          inspect(Map.delete(row, :per_dispatch))
      )

      row
    end
  end

  # The arms in the given order on an even step and reversed on an odd one. The step is the
  # block's place in its round (across sizes and levels) plus the round, so the order flips from
  # each block to the next and, for one size and level, from each round to the next.
  defp contend_arm_order(arms, step) when rem(step, 2) == 0, do: arms
  defp contend_arm_order(arms, _step), do: Enum.reverse(arms)

  def plans_run(config, opts, entities, small_entity, broads) do
    db = config[:database]
    sql!(config, ~s(ALTER DATABASE "#{db}" SET session_preload_libraries = 'auto_explain'))
    sql!(config, ~s(ALTER DATABASE "#{db}" SET auto_explain.log_min_duration = 0))
    sql!(config, ~s(ALTER DATABASE "#{db}" SET auto_explain.log_analyze = on))
    sql!(config, ~s(ALTER DATABASE "#{db}" SET auto_explain.log_buffers = on))
    sql!(config, ~s(ALTER DATABASE "#{db}" SET auto_explain.log_timing = on))

    app = start_app()

    try do
      for n <- opts.sizes do
        IO.puts("  plan: size #{n}")

        dispatch(%Bench.Read{
          command_id: UUID.uuid4(),
          ent_id: UUID.uuid4(),
          entity: Map.fetch!(entities, n)
        })
      end

      for module <- [Bench.S1k, Bench.S10k, Bench.S100k, Bench.S1m] do
        IO.puts("  plan: small #{inspect(module)}")

        dispatch(
          struct(module, command_id: UUID.uuid4(), ent_id: UUID.uuid4(), entity: small_entity)
        )
      end

      for {b, {group, target}} <- broads, module <- [Bench.Broad, Bench.Narrow] do
        IO.puts("  plan: #{inspect(module)} over a group of #{b}")

        dispatch(
          struct(module,
            command_id: UUID.uuid4(),
            ent_id: UUID.uuid4(),
            group: group,
            entity: target
          )
        )
      end
    after
      stop_app(app)
      sql!(config, ~s(ALTER DATABASE "#{db}" RESET ALL))
    end
  end

  # ---------------------------------------------------------------------------------------
  # Reports

  def latency([]), do: %{}

  def latency(micros) do
    sorted = Enum.sort(micros)
    n = length(sorted)
    at = fn p -> Enum.at(sorted, min(n - 1, round(p * (n - 1)))) end

    %{
      n: n,
      p50_ms: ms(at.(0.5)),
      p95_ms: ms(at.(0.95)),
      p99_ms: ms(at.(0.99)),
      max_ms: ms(List.last(sorted))
    }
  end

  defp ms(micros), do: Float.round(micros / 1_000, 2)

  defp frequencies(values),
    do: values |> Enum.frequencies() |> Map.new(fn {k, v} -> {inspect(k), v} end)

  def print_size(%{size: n, arms: arms}) do
    IO.puts("SIZE #{n}")

    IO.puts(
      "  arm    | wall med / max ms   | peak total med / max MB | read / store / fold med ms  | exec med ms | blks hit | temp blks | load min-max | at 5,000 ms"
    )

    for {arm, %{samples: samples, summary: s, at_default_timeout: d}} <- arms do
      IO.puts(
        "  #{String.pad_trailing(Atom.to_string(arm), 6)} | " <>
          "#{s.wall_median_ms} / #{s.wall_max_ms} | " <>
          "#{s.peak_total_median_mb} / #{s.peak_total_max_mb} | " <>
          "#{s.read_median_ms} / #{s.store_read_median_ms} / #{s.fold_median_ms} | " <>
          "#{inspect(s.mean_exec_median_ms)} | #{inspect(s.blks_hit_median)} | " <>
          "#{inspect(s.temp_blks_median)} | #{inspect(s.load_min)}-#{inspect(s.load_max)} | " <>
          "#{d.answer} in #{ms(d.wall_us)} ms (#{length(samples)} dispatches, the first in round 1, after the CHECKPOINT: wall #{ms(hd(samples).wall_us)} ms)"
      )
    end

    IO.puts("")
  end

  defp git_head do
    case System.cmd("git", ["rev-parse", "--short=12", "HEAD"], stderr_to_stdout: true) do
      {sha, 0} -> String.trim(sha)
      _ -> "unknown"
    end
  end

  def settings(config) do
    %Postgrex.Result{rows: rows} =
      sql!(
        config,
        "SELECT name, setting, coalesce(unit, '') FROM pg_settings WHERE name IN " <>
          "('shared_buffers','work_mem','effective_cache_size','random_page_cost','server_version','max_connections') ORDER BY 1"
      )

    Map.new(rows, fn [name, setting, unit] -> {name, setting <> unit} end)
  end

  # ---------------------------------------------------------------------------------------
  # Main

  # `:test` compiles protocols unconsolidated, and an unconsolidated dispatch (every `Enum` call
  # on a list or map included) costs far more than a consolidated one, which a release has. So
  # every protocol on the code path is consolidated here, at runtime, with the bench's own
  # structs' implementations added, and loaded in place of the unconsolidated module.
  def consolidate_protocols!(structs) do
    paths = :code.get_path()

    protocols = Protocol.extract_protocols(paths)

    for protocol <- protocols do
      impls = Protocol.extract_impls(protocol, paths)
      extra = for s <- structs, Code.ensure_loaded?(Module.concat(protocol, s)), do: s
      {:ok, binary} = Protocol.consolidate(protocol, Enum.uniq(impls ++ extra))
      :code.purge(protocol)
      {:module, ^protocol} = :code.load_binary(protocol, ~c"consolidated", binary)
    end

    IO.puts("consolidated #{length(protocols)} protocols at runtime")
  end

  def main(argv) do
    opts = parse_args(argv)

    consolidate_protocols!([
      Bench.Hist,
      Bench.HistWide,
      Bench.Noted,
      Bench.Background,
      Bench.Step
    ])

    database =
      "decree_bench_" <> (8 |> :crypto.strong_rand_bytes() |> Base.encode16(case: :lower))

    config = store_config(pg(opts), database)
    :persistent_term.put({Bench, :store_opts}, config)

    IO.puts(
      "decree #{git_head()}, OTP #{System.otp_release()}, Elixir #{System.version()}, database #{database}"
    )

    create_database!(config)

    if opts.work_mem do
      true = Regex.match?(~r/^\d+(kB|MB|GB)$/, opts.work_mem)
      sql!(config, ~s(ALTER DATABASE "#{database}" SET work_mem = '#{opts.work_mem}'))
    end

    IO.puts("server: #{inspect(settings(config))}")

    try do
      run(config, opts)
    after
      unless opts.keep, do: drop_database(config)
    end
  end

  defp run(config, opts) do
    attach_telemetry()
    app = start_app()

    # Stopped on every exit, so the pool's sessions are gone when `main/1` drops the database:
    # `DROP DATABASE` refuses while a session is connected.
    {results, entities, small_entity, broads} =
      try do
        measure(config, opts)
      after
        stop_app(app)
      end

    if :plans in opts.runs do
      IO.puts("\nRUN plans (to the server log)")
      plans_run(config, opts, entities, small_entity, broads)
    end

    out =
      opts.out ||
        Path.join(System.tmp_dir!(), "decision_read_bench_#{System.os_time(:second)}.json")

    File.write!(out, Jason.encode_to_iodata!(results, pretty: true))
    IO.puts("\nwrote #{out}")
  end

  defp measure(config, opts) do
    # Random base64, so the store cannot compress a body past the TOAST threshold (about 2 kB a
    # row) below its size: a repeated character would compress to almost nothing.
    body =
      opts.body_bytes
      |> :crypto.strong_rand_bytes()
      |> Base.encode64()
      |> binary_part(0, opts.body_bytes)

    {seed_us, {entities, wide_entities, small_entity}} =
      :timer.tc(fn ->
        seed_background!(opts.background, body)

        sizes =
          Enum.uniq(
            opts.sizes ++
              opts.hot_sizes ++
              if(:refuse in opts.runs, do: [opts.refuse_size], else: [])
          )

        entities =
          Map.new(sizes, fn n ->
            entity = UUID.uuid4()
            seed_entity!(entity, n, opts.batch, body)
            {n, entity}
          end)

        # The sizes run's wide arm: the same count and body, as `Bench.HistWide`.
        wide_entities =
          if :sizes in opts.runs and :wide in opts.arms,
            do:
              Map.new(opts.sizes, fn n ->
                entity = UUID.uuid4()
                seed_entity!(entity, n, opts.batch, body, Bench.HistWide)
                {n, entity}
              end),
            else: %{}

        small = UUID.uuid4()
        seed_entity!(small, opts.small_events, opts.batch, body)

        broads =
          if :broad in opts.runs,
            do:
              Map.new(
                opts.broad_sizes,
                &{&1, seed_broad!(&1, opts.broad_matched, opts.batch, body)}
              ),
            else: %{}

        {entities, wide_entities, {small, broads}}
      end)

    {small_entity, broads} = small_entity

    IO.puts("seeded in #{div(seed_us, 1_000_000)} s")
    :ok = Decree.TagIndexFixtures.enable!(Bench.App, [{"command", nil}, {"entity", nil}])
    sql!(config, "VACUUM ANALYZE")
    checkpoint(config)

    %Postgrex.Result{rows: [[db_size]]} =
      sql!(config, "SELECT pg_size_pretty(pg_database_size(current_database()))")

    IO.puts("database size after seeding: #{db_size}")

    results = %{
      settings: settings(config),
      database_size: db_size,
      opts: Map.drop(opts, [:password_file])
    }

    results =
      if :sizes in opts.runs do
        IO.puts("\nRUN sizes")
        Map.put(results, :sizes, sizes_run(config, opts, entities, wide_entities))
      else
        results
      end

    results =
      if :small in opts.runs do
        IO.puts("\nRUN small")
        Map.put(results, :small, small_run(config, opts, small_entity))
      else
        results
      end

    results =
      if :refuse in opts.runs do
        IO.puts("\nRUN refuse")
        Map.put(results, :refuse, refuse_run(config, opts, entities))
      else
        results
      end

    results =
      if :broad in opts.runs do
        IO.puts("\nRUN broad")
        Map.put(results, :broad, broad_run(config, opts, broads))
      else
        results
      end

    results =
      if :contend in opts.runs do
        IO.puts("\nRUN contend")
        Map.put(results, :contend, contend_run(opts, body))
      else
        results
      end

    results =
      if :hot in opts.runs do
        IO.puts("\nRUN hot")
        Map.put(results, :hot, hot_run(config, opts, entities))
      else
        results
      end

    {results, entities, small_entity, broads}
  end
end

Bench.main(System.argv())
