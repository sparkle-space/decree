defmodule Decree.IncrementalRetryFixtures do
  @moduledoc false

  # Decisions with no `followup_query/3`, which keep a failed attempt's read: every fixture
  # decision built on `Decree.DecisionFixtures.Scripting` defines one, so it always reads in
  # full.

  defmodule Plain do
    @moduledoc false
    defstruct [:command_id, :claim_id, :scope, script: %{}]
  end

  defmodule Tight do
    @moduledoc false
    defstruct [:command_id, :claim_id, :scope, script: %{}]
  end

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

        def evolve(state, event), do: state ++ [event]

        def decide(state, command) do
          case command.script do
            %{decide: decide} -> decide.(state, command)
            _script -> %Claimed{claim_id: command.claim_id, scope: command.scope, note: "decided"}
          end
        end
      end
    end
  end

  defmodule PlainDecision do
    @moduledoc false
    use Decree.IncrementalRetryFixtures.Deciding
  end

  defmodule TightDecision do
    @moduledoc false
    use Decree.IncrementalRetryFixtures.Deciding, max_events: 3
  end

  defmodule Keyed do
    @moduledoc false
    defstruct [:command_id, :claim_id, :scope, script: %{}]
  end

  defmodule KeyedDecision do
    @moduledoc false

    # Folds with `evolve/3`, so its items may carry keys, with no `followup_query/3`. The state
    # is the list of `{event, matched_keys}` folded, in order.
    use Decree.Decision, create: false

    def command_window_ms, do: 300_000

    def query(command, _tag_context), do: command.script.query.(command)

    def initial_state, do: []

    def evolve(state, event, matched_keys), do: state ++ [{event, matched_keys}]

    def decide(state, command), do: command.script.decide.(state, command)
  end

  defmodule Switched do
    @moduledoc false
    defstruct [:command_id, :claim_id, :scope, script: %{}]
  end

  defmodule SwitchedDecision do
    @moduledoc false

    # Switched on by a `Released` tagged in `tenant_slug`, a family its own items, in `entity`,
    # do not require, so that family can be disabled while it decides. `max_events: 3`.
    use Decree.IncrementalRetryFixtures.Deciding,
      max_events: 3,
      activation: [
        types: ["Elixir.Decree.DecisionFixtures.Released"],
        tags: ["tenant_slug:inc-switch"]
      ]
  end

  defmodule PersonalPlain do
    @moduledoc false
    defstruct [:command_id, :claim_id, :scope, script: %{}]
  end

  defmodule PersonalPlainDecision do
    @moduledoc false

    # Lists `Registered`, so its fold decrypts it, with no `followup_query/3`.
    use Decree.Decision, create: false
    use Decree.PersonalFields.Aggregate

    alias Decree.PersonalFields.Fixtures.Events.{Plain, Registered}

    @personal_fold [Registered]

    def command_window_ms, do: 300_000

    def query(command, _tag_context) do
      [
        [
          types: [Atom.to_string(Registered), Atom.to_string(Plain)],
          tags: ["scope:" <> command.scope]
        ]
      ]
    end

    def initial_state, do: []

    def evolve(state, event), do: state ++ [event]

    def decide(state, command), do: command.script.decide.(state, command)
  end

  defmodule PersonalRouter do
    @moduledoc false
    use Decree.Commands.Router

    decide(Decree.IncrementalRetryFixtures.PersonalPlain,
      to: Decree.IncrementalRetryFixtures.PersonalPlainDecision,
      identity: :claim_id,
      identity_prefix: "personal-plain-"
    )
  end

  defmodule PersonalIncApp do
    @moduledoc false

    use Decree.Application,
      otp_app: :decree,
      key_source: Decree.PersonalFields.Fixtures.Keys,
      personal_metadata_keys: [:email],
      event_store: [
        event_store: Decree.FrameworkEventStore,
        conditional_appends: [stream_prefixes: ["personal-plain-"]]
      ],
      registry: :local

    router Decree.IncrementalRetryFixtures.PersonalRouter

    def init(config), do: {:ok, Decree.FrameworkStorage.name_event_store(config)}
  end

  defmodule Router do
    @moduledoc false
    use Decree.Commands.Router

    decide(Decree.IncrementalRetryFixtures.Plain,
      to: Decree.IncrementalRetryFixtures.PlainDecision,
      identity: :claim_id,
      identity_prefix: "plain-"
    )

    decide(Decree.IncrementalRetryFixtures.Tight,
      to: Decree.IncrementalRetryFixtures.TightDecision,
      identity: :claim_id,
      identity_prefix: "tightplain-"
    )

    decide(Decree.IncrementalRetryFixtures.Keyed,
      to: Decree.IncrementalRetryFixtures.KeyedDecision,
      identity: :claim_id,
      identity_prefix: "keyedplain-"
    )

    decide(Decree.IncrementalRetryFixtures.Switched,
      to: Decree.IncrementalRetryFixtures.SwitchedDecision,
      identity: :claim_id,
      identity_prefix: "switchedplain-"
    )
  end

  defmodule IncApp do
    @moduledoc false

    use Decree.Application,
      otp_app: :decree,
      event_store: [
        event_store: Decree.FrameworkEventStore,
        conditional_appends: [
          stream_prefixes: ["plain-", "tightplain-", "keyedplain-", "switchedplain-"]
        ],
        enable_hard_deletes: true
      ],
      registry: :local

    router Decree.IncrementalRetryFixtures.Router

    def init(config), do: {:ok, Decree.FrameworkStorage.name_event_store(config)}
  end
end

defmodule Decree.Decision.IncrementalRetryTest do
  # A retry after a failed condition decides on the failed attempt's read and an extension
  # from its `after + 1`, or falls back to the full read. The counter's row is moved and put
  # back by some tests, so this case is never async.
  use Decree.DecisionStoreCase

  alias Decree.IncrementalRetryFixtures.{IncApp, Keyed, Plain, Switched, Tight}
  alias Decree.Store.Config

  @retry [:decree, :decision, :retry]
  @read [:decree, :decision, :read]
  @stop [:decree, :decision, :execute, :stop]
  @store Module.concat([IncApp, "FrameworkEventStore"])

  setup do
    start_supervised!(IncApp)
    attach_telemetry([@retry, @read, @stop])

    :ok
  end

  defp plain(opts, module \\ Plain) do
    {script, fields} = Keyword.split(opts, [:decide, :query])

    struct!(
      module,
      [command_id: UUID.uuid4(), claim_id: UUID.uuid4(), scope: scope(), script: Map.new(script)]
      |> Keyword.merge(fields)
    )
  end

  defp dispatch_async(command) do
    Task.async(fn -> IncApp.dispatch(command, timeout: 60_000) end)
  end

  defp holding_decide(test) do
    fn state, command ->
      hold(test, {:deciding, state})

      %Claimed{claim_id: command.claim_id, scope: command.scope, note: "decided"}
    end
  end

  defp claimed(scope, note),
    do: seed(%Claimed{scope: scope, note: note}, ["scope:" <> scope], IncApp)

  # Holds the first attempt only, on "a" alone, so a retry that decides answers at once.
  defp holding_first(test) do
    fn state, command ->
      if notes(state) == ["a"], do: hold(test, :deciding)

      %Claimed{claim_id: command.claim_id, scope: command.scope, note: "decided"}
    end
  end

  # A switch event for `SwitchedDecision`, on a stream no decision owns, at its position.
  defp released(tags),
    do: seed(%Released{claim_id: UUID.uuid4(), scope: "switch"}, tags, IncApp)

  # The row a repair writes for a switch event, outside any append.
  defp switch_row!(position) do
    sql!(
      "INSERT INTO event_tags (position, tag, event_type) VALUES ($1, $2, $3)",
      [position, "tenant_slug:inc-switch", Atom.to_string(Released)]
    )
  end

  defp notes(state), do: Enum.map(state, & &1.note)

  defp stop_metadata(%{command_id: id}) do
    assert_receive {:telemetry, @stop, _measurements,
                    %{execution_context: %{command: %{command_id: ^id}}} = metadata}

    metadata
  end

  defp sql!(statement, params \\ []) do
    {:ok, conn} =
      Decree.FrameworkStorage.config() |> Config.default_postgrex_opts() |> Postgrex.start_link()

    try do
      Postgrex.query!(conn, statement, params)
    after
      GenServer.stop(conn)
    end
  end

  defp counter do
    %Postgrex.Result{rows: [[value]]} = sql!("SELECT value FROM public.deletion_counter")
    value
  end

  describe "a retry that races an append matching the query" do
    test "decides on the kept read and the extension, and appends once" do
      test = self()
      command = plain(decide: holding_decide(test))
      scope = command.scope

      claimed(scope, "a")
      claimed(scope, "b")

      task = dispatch_async(command)

      assert_receive {{:deciding, state}, pid}
      assert notes(state) == ["a", "b"]

      claimed(scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["a", "b", "rival"]

      # A fresh dispatch's first attempt is a full read: it folds the same state.
      probe =
        plain(
          scope: scope,
          decide: fn state, _command ->
            send(test, {:probed, state})
            {:error, :probe}
          end
        )

      assert {:error, :probe} = IncApp.dispatch(probe)
      assert_receive {:probed, full}
      assert full == state

      send(pid, :go)
      assert :ok = Task.await(task, :infinity)

      assert_received {:telemetry, @retry, %{attempt: 1}, %{reason: :append_condition_failed}}
      refute_received {:telemetry, @retry, _, _}

      assert_received {:telemetry, @read, %{matched_events: 2} = first_measurements,
                       %{attempt: 1, incremental: false}}

      refute Map.has_key?(first_measurements, :extension_matched_events)

      assert_received {:telemetry, @read, %{matched_events: 3, extension_matched_events: 1},
                       %{attempt: 2, incremental: true}}

      assert [_one] = stored("plain-" <> command.claim_id, IncApp)

      metadata = stop_metadata(command)
      assert metadata.attempts == 2
      assert metadata.incremental_attempts == 1
      assert metadata.incremental_fallbacks == 0
    end

    test "a second race extends the extended read" do
      test = self()
      command = plain(decide: holding_decide(test))
      scope = command.scope

      claimed(scope, "a")
      task = dispatch_async(command)

      assert_receive {{:deciding, _state}, pid}
      claimed(scope, "r1")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["a", "r1"]
      claimed(scope, "r2")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["a", "r1", "r2"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      assert_received {:telemetry, @read, %{matched_events: 3, extension_matched_events: 1},
                       %{attempt: 3, incremental: true}}

      metadata = stop_metadata(command)
      assert metadata.attempts == 3
      assert metadata.incremental_attempts == 2
      assert metadata.incremental_fallbacks == 0
    end

    test "a refusal on the union is the answer" do
      test = self()

      decide = fn
        [_a], _command ->
          hold(test, :deciding)
          %Claimed{}

        [_a, _rival], _command ->
          {:error, :taken}
      end

      command = plain(decide: decide)
      claimed(command.scope, "a")
      task = dispatch_async(command)

      assert_receive {:deciding, pid}
      claimed(command.scope, "rival")
      send(pid, :go)

      assert {:error, :taken} = Task.await(task, :infinity)
      assert stored("plain-" <> command.claim_id, IncApp) == []
      assert stop_metadata(command).incremental_attempts == 1
    end
  end

  describe "calls `query/2` again on every attempt" do
    test "and extends the kept read when it answers the same items" do
      test = self()
      {:ok, calls} = Agent.start_link(fn -> 0 end)

      query = fn command ->
        Agent.update(calls, &(&1 + 1))
        [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> command.scope]]]
      end

      command = plain(decide: holding_decide(test), query: query)

      claimed(command.scope, "a")
      task = dispatch_async(command)

      assert_receive {{:deciding, _state}, pid}
      claimed(command.scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["a", "rival"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)
      assert Agent.get(calls, & &1) == 2

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 1
      assert metadata.incremental_fallbacks == 0
    end

    test "and reads in full when it answers other items than the kept read's" do
      test = self()
      other = scope()
      {:ok, calls} = Agent.start_link(fn -> 0 end)

      query = fn command ->
        scope = if Agent.get_and_update(calls, &{&1, &1 + 1}) == 0, do: command.scope, else: other
        [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> scope]]]
      end

      command = plain(decide: holding_decide(test), query: query)

      claimed(command.scope, "a")
      claimed(other, "b")
      task = dispatch_async(command)

      assert_receive {{:deciding, state}, pid}
      assert notes(state) == ["a"]
      claimed(command.scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["b"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      metadata = stop_metadata(command)
      assert metadata.attempts == 2
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 1
    end

    test "and answers its refusal" do
      test = self()
      {:ok, calls} = Agent.start_link(fn -> 0 end)

      query = fn command ->
        case Agent.get_and_update(calls, &{&1, &1 + 1}) do
          0 -> [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> command.scope]]]
          _later -> {:error, :moved}
        end
      end

      # Holds on the first attempt only, so a retry that decides answers at once.
      decide = fn
        [_a], command ->
          hold(test, :deciding)
          %Claimed{claim_id: command.claim_id, scope: command.scope, note: "decided"}

        _union, command ->
          %Claimed{claim_id: command.claim_id, scope: command.scope, note: "decided"}
      end

      command = plain(decide: decide, query: query)

      claimed(command.scope, "a")
      task = dispatch_async(command)

      assert_receive {:deciding, pid}
      claimed(command.scope, "rival")
      send(pid, :go)

      assert {:error, :moved} = Task.await(task, :infinity)
      assert stored("plain-" <> command.claim_id, IncApp) == []
    end

    test "and reads in full when a key changes to one only loosely equal to it" do
      test = self()
      {:ok, calls} = Agent.start_link(fn -> 0 end)

      query = fn command ->
        key = if Agent.get_and_update(calls, &{&1, &1 + 1}) == 0, do: 1, else: 1.0
        [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> command.scope], key: key]]
      end

      decide = fn state, command ->
        hold(test, {:deciding, state})
        %Claimed{claim_id: command.claim_id, scope: command.scope, note: "decided"}
      end

      command = plain([decide: decide, query: query], Keyed)

      claimed(command.scope, "a")
      task = dispatch_async(command)

      assert_receive {{:deciding, [{_a, [1]}]}, pid}
      claimed(command.scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert Enum.map(state, fn {_event, keys} -> keys end) === [[1.0], [1.0]]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)
      assert stop_metadata(command).incremental_fallbacks == 1
    end

    # `read_time` is read against the clock it is taken on, not against a fixed bound: with the
    # event's own `fold_time`, it must fit between the retry's `query/2` returning and its read
    # event, both stamped on the dispatch's process. The read starts after `query/2` returns, the
    # fold starts after the read ends, and the event fires after the fold ends, so the two
    # spans do not overlap and this holds however loaded the host is, however long the fold
    # takes. A `read_time` that held `query/2` would hold its 100 ms sleep and overrun the
    # bracket by about as much, less only what ran between those spans.
    test "and an extended attempt's `read_time` leaves `query/2` out" do
      test = self()
      {:ok, calls} = Agent.start_link(fn -> 0 end)

      query = fn command ->
        if Agent.get_and_update(calls, &{&1, &1 + 1}) > 0 do
          Process.sleep(100)
          send(test, {:query_returned, System.monotonic_time()})
        end

        [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> command.scope]]]
      end

      stamped = make_ref()

      :telemetry.attach(
        stamped,
        @read,
        fn _event, measurements, metadata, _config ->
          send(test, {:read_emitted, System.monotonic_time(), measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(stamped) end)

      command = plain(decide: holding_decide(test), query: query)

      claimed(command.scope, "a")
      task = dispatch_async(command)

      assert_receive {{:deciding, _state}, pid}
      claimed(command.scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, _state}, ^pid}
      send(pid, :go)
      assert :ok = Task.await(task, :infinity)

      assert_received {:query_returned, returned}

      assert_received {:read_emitted, emitted, %{read_time: read_time, fold_time: fold_time},
                       %{attempt: 2, incremental: true}}

      assert read_time + fold_time <= emitted - returned,
             "the extended attempt's read_time, " <>
               "#{System.convert_time_unit(read_time, :native, :microsecond)} us, with its " <>
               "fold_time, #{System.convert_time_unit(fold_time, :native, :microsecond)} us, " <>
               "is longer than the " <>
               "#{System.convert_time_unit(emitted - returned, :native, :microsecond)} " <>
               "us from `query/2` returning to its read event"
    end

    test "and a fallback's `read_time` holds `query/2`" do
      test = self()
      other = scope()
      {:ok, calls} = Agent.start_link(fn -> 0 end)

      query = fn command ->
        scope =
          if Agent.get_and_update(calls, &{&1, &1 + 1}) == 0 do
            command.scope
          else
            Process.sleep(100)
            other
          end

        [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> scope]]]
      end

      command = plain(decide: holding_decide(test), query: query)

      claimed(command.scope, "a")
      task = dispatch_async(command)

      assert_receive {{:deciding, _state}, pid}
      claimed(command.scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, _state}, ^pid}
      send(pid, :go)
      assert :ok = Task.await(task, :infinity)

      assert_received {:telemetry, @read, %{read_time: read_time},
                       %{attempt: 2, incremental: false}}

      assert read_time >= System.convert_time_unit(100, :millisecond, :native)
    end
  end

  describe "falls back to the full read" do
    test "on a command match in the extension, and classifies as a full read does" do
      test = self()
      command = plain(decide: holding_decide(test))

      task = dispatch_async(command)

      assert_receive {{:deciding, []}, pid}

      seed(%Released{scope: "x"}, ["command:" <> command.command_id], IncApp)
      send(pid, :go)

      assert {:error, :reused_command_id} = Task.await(task, :infinity)
      assert stored("plain-" <> command.claim_id, IncApp) == []

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 1
    end

    test "after a hard delete: the deleted event is not folded" do
      test = self()
      command = plain(decide: holding_decide(test))
      scope = command.scope
      doomed = "other-" <> UUID.uuid4()

      seed(%Claimed{scope: scope, note: "doomed"}, ["scope:" <> scope], IncApp, doomed)
      claimed(scope, "kept")

      task = dispatch_async(command)

      assert_receive {{:deciding, state}, pid}
      assert notes(state) == ["doomed", "kept"]

      :ok = Decree.FrameworkEventStore.delete_stream(doomed, :any_version, :hard, name: @store)
      claimed(scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["kept", "rival"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      assert_received {:telemetry, @read, measurements, %{attempt: 2, incremental: false}}
      refute Map.has_key?(measurements, :extension_matched_events)

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 1
    end

    test "after a tag deletion: an event that no longer matches is not folded" do
      test = self()
      command = plain(decide: holding_decide(test))
      scope = command.scope
      untagged = "other-" <> UUID.uuid4()

      seed(%Claimed{scope: scope, note: "untagged"}, ["scope:" <> scope], IncApp, untagged)
      claimed(scope, "kept")

      task = dispatch_async(command)

      assert_receive {{:deciding, state}, pid}
      assert notes(state) == ["untagged", "kept"]

      assert {:ok, 1} =
               Decree.FrameworkEventStore.delete_stream_tags(untagged, ["scope"], name: @store)

      claimed(scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["kept", "rival"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 1
    end

    test "when the counter's row moved between the attempts" do
      test = self()
      command = plain(decide: holding_decide(test))
      scope = command.scope

      claimed(scope, "a")
      task = dispatch_async(command)

      assert_receive {{:deciding, _state}, pid}

      before = counter()
      sql!("UPDATE public.deletion_counter SET value = value + 1")
      assert counter() == before + 1

      claimed(scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["a", "rival"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 1
    end

    test "when neither read answers a counter: nil is never equal" do
      before = counter()

      on_exit(fn ->
        sql!(
          "INSERT INTO public.deletion_counter (id, value) VALUES (true, $1) " <>
            "ON CONFLICT (id) DO NOTHING",
          [before]
        )
      end)

      sql!("DELETE FROM public.deletion_counter")

      test = self()
      command = plain(decide: holding_decide(test))
      scope = command.scope

      claimed(scope, "a")
      task = dispatch_async(command)

      assert_receive {{:deciding, _state}, pid}
      claimed(scope, "rival")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["a", "rival"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 1
    end

    test "on an index disable in the extension, and refuses as a full read does" do
      test = self()
      command = plain(decide: holding_decide(test))
      claimed(command.scope, "a")

      task = dispatch_async(command)

      assert_receive {{:deciding, _state}, pid}
      disable_index!("entity")
      send(pid, :go)

      assert {:error, :tag_index_not_enabled} = Task.await(task, :infinity)

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 1
    end

    test "after a repair: the event it tagged at or below the kept `after` is folded" do
      test = self()
      command = plain(decide: holding_decide(test))
      scope = command.scope

      # An event whose `scope:` row is missing, as an index built before its kind was.
      position = seed(%Claimed{scope: scope, note: "repaired"}, [], IncApp)
      claimed(scope, "a")

      task = dispatch_async(command)

      assert_receive {{:deciding, state}, pid}
      assert notes(state) == ["a"]

      # The repair: a disable, the row written outside any append, an enable under a new id.
      disable_index!("entity")

      sql!(
        "INSERT INTO event_tags (position, tag, event_type) VALUES ($1, $2, $3)",
        [position, "scope:" <> scope, Atom.to_string(Claimed)]
      )

      enable_index!("entity")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["repaired", "a"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 1
    end
  end

  describe "keeps the read of a decision with `activation:`" do
    # Step 3 requires nothing of the activation item's family, so its rows can be written at or
    # below a kept `after` with no fact past it: a repair under way, or a family never enabled.

    test "only when the facts at or below its `after` enable the activation item's family" do
      test = self()
      command = plain([decide: holding_first(test)], Switched)
      scope = command.scope

      # Two switch events whose `tenant_slug:` rows are missing, as an index built before its
      # kind was, the repair's disable, then a switch event an append tagged.
      repaired = for _n <- 1..2, do: released([])
      disable_index!("tenant_slug")
      released(["tenant_slug:inc-switch"])
      claimed(scope, "a")

      task = dispatch_async(command)

      assert_receive {:deciding, pid}
      claimed(scope, "rival")

      # The repair writes the missing rows, at or below the kept `after`, before its enable.
      for position <- repaired, do: switch_row!(position)
      send(pid, :go)

      # A full read now matches "a", "rival" and three switch events: past `max_events`.
      assert {:error, :decision_query_too_large} = Task.await(task, :infinity)
      assert stored("switchedplain-" <> command.claim_id, IncApp) == []

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 0
    end

    @tag :no_index_facts
    test "and not when the activation item's family was never enabled" do
      TagIndexFixtures.enable!(App, TagIndexFixtures.families() -- [{"tenant_slug", nil}])

      test = self()
      command = plain([decide: holding_first(test)], Switched)
      scope = command.scope

      repaired = for _n <- 1..2, do: released([])
      released(["tenant_slug:inc-switch"])
      claimed(scope, "a")

      task = dispatch_async(command)

      assert_receive {:deciding, pid}
      claimed(scope, "rival")

      for position <- repaired, do: switch_row!(position)
      send(pid, :go)

      assert {:error, :decision_query_too_large} = Task.await(task, :infinity)
      assert stored("switchedplain-" <> command.claim_id, IncApp) == []

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 0
    end

    test "and extends it when they do" do
      test = self()
      command = plain([decide: holding_first(test)], Switched)
      scope = command.scope

      released(["tenant_slug:inc-switch"])
      claimed(scope, "a")

      task = dispatch_async(command)

      assert_receive {:deciding, pid}
      claimed(scope, "rival")
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      metadata = stop_metadata(command)
      assert metadata.incremental_attempts == 1
      assert metadata.incremental_fallbacks == 0
    end
  end

  describe "keeps nothing" do
    test "for a decision with `followup_query/3`: it reads in full" do
      test = self()
      command = scripted(decide: holding_decide(test))

      task = Task.async(fn -> App.dispatch(command, timeout: 60_000) end)

      assert_receive {{:deciding, []}, pid}
      seed(%Claimed{scope: command.scope, note: "rival"}, ["scope:" <> command.scope])
      send(pid, :go)

      assert_receive {{:deciding, [%Claimed{note: "rival"}]}, ^pid}
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)

      assert_received {:telemetry, @read, measurements, %{attempt: 2, incremental: false}}
      refute Map.has_key?(measurements, :extension_matched_events)

      metadata = stop_metadata(command)
      assert metadata.attempts == 2
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 0
    end

    test "between dispatches: a dispatch with no retry names no incremental attempt" do
      command = plain([])
      claimed(command.scope, "a")

      assert :ok = IncApp.dispatch(command)

      assert_received {:telemetry, @read, %{matched_events: 1}, %{attempt: 1, incremental: false}}

      metadata = stop_metadata(command)
      assert metadata.attempts == 1
      assert metadata.incremental_attempts == 0
      assert metadata.incremental_fallbacks == 0
    end
  end

  describe "keys" do
    alias Decree.Aggregates.ExecutionContext
    alias Decree.Event.Append
    alias Decree.IncrementalRetryFixtures.{PersonalIncApp, PersonalPlain}
    alias Decree.PersonalFields.Fixtures.Events.{Plain, Registered}
    alias Decree.PersonalFields.Fixtures.Keys

    setup do
      start_supervised!(Keys)
      Keys.sink()
      start_supervised!(PersonalIncApp)
      :ok
    end

    # Written as a command would have, encrypted, to a stream no decision owns.
    defp seed_personal!(event, scope) do
      stream = "other-" <> UUID.uuid4()
      context = %ExecutionContext{command: %PersonalPlain{}, metadata: %{}}

      {:ok, prepared} = Append.prepare_events(PersonalIncApp, stream, [event], context)

      prepared =
        Enum.map(prepared, &Map.update!(&1, :tags, fn tags -> ["scope:" <> scope | tags] end))

      :ok = EventStore.append_to_stream(PersonalIncApp, stream, :any_version, prepared)
    end

    test "a key erased between the attempts is looked up again: the kept event folds erased" do
      test = self()
      scope = scope()
      user = Keys.mint(UUID.uuid4())
      secret = Decree.PersonalFields.Fixtures.email("kept-" <> UUID.uuid4())

      seed_personal!(%Registered{user_id: user, email: secret, note: "kept"}, scope)

      decide = fn
        [%Registered{}] = state, _command ->
          hold(test, {:deciding, state})
          %Plain{note: "decided"}

        state, _command ->
          send(test, {:folded, state})
          {:error, :seen}
      end

      command = %PersonalPlain{
        command_id: UUID.uuid4(),
        claim_id: UUID.uuid4(),
        scope: scope,
        script: %{decide: decide}
      }

      task = Task.async(fn -> PersonalIncApp.dispatch(command, timeout: 60_000) end)

      assert_receive {{:deciding, [%Registered{email: ^secret}]}, pid}

      seed_personal!(%Plain{note: "rival"}, scope)
      Keys.set(user, :erased)
      send(pid, :go)

      assert {:error, :seen} = Task.await(task, :infinity)
      assert_received {:folded, [%Registered{email: nil, note: "kept"}, %Plain{note: "rival"}]}
      assert stop_metadata(command).incremental_attempts == 1
    end
  end

  describe "the checks run over the union" do
    test "`max_events` counts the union, and refuses past it" do
      test = self()
      command = plain([decide: holding_decide(test)], Tight)
      scope = command.scope

      claimed(scope, "a")
      claimed(scope, "b")

      task = Task.async(fn -> IncApp.dispatch(command, timeout: 60_000) end)

      assert_receive {{:deciding, _state}, pid}
      claimed(scope, "r1")
      claimed(scope, "r2")
      send(pid, :go)

      assert {:error, :decision_query_too_large} = Task.await(task, :infinity)

      assert_received {:telemetry, @read, %{matched_events: 4, extension_matched_events: 2},
                       %{attempt: 2, incremental: true}}

      assert stored("tightplain-" <> command.claim_id, IncApp) == []
    end

    test "`max_events` admits a union at the bound" do
      test = self()
      command = plain([decide: holding_decide(test)], Tight)
      scope = command.scope

      claimed(scope, "a")
      claimed(scope, "b")

      task = Task.async(fn -> IncApp.dispatch(command, timeout: 60_000) end)

      assert_receive {{:deciding, _state}, pid}
      claimed(scope, "r1")
      send(pid, :go)

      assert_receive {{:deciding, state}, ^pid}
      assert notes(state) == ["a", "b", "r1"]
      send(pid, :go)

      assert :ok = Task.await(task, :infinity)
      assert stop_metadata(command).incremental_attempts == 1
    end
  end
end
