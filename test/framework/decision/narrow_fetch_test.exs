defmodule Decree.NarrowFetchFixtures do
  @moduledoc false

  # A decision reading two types: `Upcast`, whose upcaster copies every key its metadata holds
  # into the event, and `Plain`, with no upcaster. Another reads a type its fold decrypts. A
  # third reads `Recast`, a stored type with no upcaster whose decoder answers a `Recasted`,
  # which has one.

  defmodule Upcast do
    @moduledoc false
    @derive Jason.Encoder
    defstruct [
      :scope,
      :note,
      :event_id,
      :stream_id,
      :stream_version,
      :correlation_id,
      :causation_id,
      :created_at,
      :user_key
    ]

    defimpl Decree.Event.Upcaster do
      def upcast(event, metadata) do
        %{
          event
          | event_id: metadata.event_id,
            stream_id: metadata.stream_id,
            stream_version: metadata.stream_version,
            correlation_id: metadata.correlation_id,
            causation_id: metadata.causation_id,
            created_at: metadata.created_at,
            user_key: Map.get(metadata, "user_key")
        }
      end
    end
  end

  defmodule Plain do
    @moduledoc false
    @derive Jason.Encoder
    defstruct [:scope, :note]
  end

  defmodule Recasted do
    @moduledoc false
    defstruct [
      :scope,
      :note,
      :event_id,
      :stream_id,
      :stream_version,
      :correlation_id,
      :causation_id,
      :created_at,
      :user_key
    ]

    defimpl Decree.Event.Upcaster do
      def upcast(event, metadata) do
        %{
          event
          | event_id: metadata.event_id,
            stream_id: metadata.stream_id,
            stream_version: metadata.stream_version,
            correlation_id: metadata.correlation_id,
            causation_id: metadata.causation_id,
            created_at: metadata.created_at,
            user_key: Map.get(metadata, "user_key")
        }
      end
    end
  end

  defmodule Recast do
    @moduledoc false
    @derive Jason.Encoder
    defstruct [:scope, :note]

    defimpl Decree.Serialization.JsonDecoder do
      def decode(%Decree.NarrowFetchFixtures.Recast{scope: scope, note: note}),
        do: %Decree.NarrowFetchFixtures.Recasted{scope: scope, note: note}
    end
  end

  defmodule Folding do
    @moduledoc false
    defstruct [:command_id, :claim_id, :scope, script: %{}]
  end

  defmodule FoldingDecision do
    @moduledoc false
    use Decree.Decision, create: false

    alias Decree.DecisionFixtures.Claimed
    alias Decree.NarrowFetchFixtures.{Plain, Upcast}

    def command_window_ms, do: 300_000

    def query(command, _tag_context) do
      [
        [
          types: [Atom.to_string(Upcast), Atom.to_string(Plain)],
          tags: ["scope:" <> command.scope]
        ]
      ]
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

  defmodule Recasting do
    @moduledoc false
    defstruct [:command_id, :claim_id, :scope, script: %{}]
  end

  defmodule RecastDecision do
    @moduledoc false
    use Decree.Decision, create: false

    alias Decree.NarrowFetchFixtures.{Plain, Recast}

    def command_window_ms, do: 300_000

    def query(command, _tag_context) do
      [
        [
          types: [Atom.to_string(Recast), Atom.to_string(Plain)],
          tags: ["scope:" <> command.scope]
        ]
      ]
    end

    def initial_state, do: []
    def evolve(state, event), do: state ++ [event]
    def decide(state, command), do: command.script.decide.(state, command)
  end

  defmodule Personal do
    @moduledoc false
    defstruct [:command_id, :claim_id, :scope, script: %{}]
  end

  defmodule PersonalDecision do
    @moduledoc false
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

  defmodule Router do
    @moduledoc false
    use Decree.Commands.Router

    decide(Decree.NarrowFetchFixtures.Folding,
      to: Decree.NarrowFetchFixtures.FoldingDecision,
      identity: :claim_id,
      identity_prefix: "narrow-folding-"
    )

    decide(Decree.NarrowFetchFixtures.Personal,
      to: Decree.NarrowFetchFixtures.PersonalDecision,
      identity: :claim_id,
      identity_prefix: "narrow-personal-"
    )

    decide(Decree.NarrowFetchFixtures.Recasting,
      to: Decree.NarrowFetchFixtures.RecastDecision,
      identity: :claim_id,
      identity_prefix: "narrow-recast-"
    )
  end

  defmodule NarrowApp do
    @moduledoc false

    use Decree.Application,
      otp_app: :decree,
      key_source: Decree.PersonalFields.Fixtures.Keys,
      personal_metadata_keys: [:email],
      event_store: [
        event_store: Decree.FrameworkEventStore,
        conditional_appends: [
          stream_prefixes: ["narrow-folding-", "narrow-personal-", "narrow-recast-"]
        ]
      ],
      registry: :local

    router Decree.NarrowFetchFixtures.Router

    def init(config), do: {:ok, Decree.FrameworkStorage.name_event_store(config)}
  end

  # An application whose event store's configuration names `narrow:`, which no read takes.
  defmodule ConfiguredApp do
    @moduledoc false

    use Decree.Application,
      otp_app: :decree,
      event_store: [
        event_store: Decree.FrameworkEventStore,
        narrow: [stream: false, wide_types: []]
      ],
      registry: :local

    def init(config), do: {:ok, Decree.FrameworkStorage.name_event_store(config)}
  end

  # A store module that implements `Decree.Store` itself, delegating every callback to the
  # framework store, as a host's wrapper might. Its `read_query/2` tells the process registered
  # as `:strict_recorder` the options it was sent, and refuses any `c:Decree.Store.read_query/2`
  # does not document.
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
      with pid when is_pid(pid) <- Process.whereis(:strict_recorder),
           do: send(pid, {:strict_read_query, Keyword.keys(opts)})

      case Keyword.keys(opts) -- @documented do
        [] -> @store.read_query(items, opts)
        undocumented -> raise ArgumentError, "undocumented options: #{inspect(undocumented)}"
      end
    end
  end

  # `NarrowApp`'s decisions and the rule fixtures' routes, on `StrictStore`.
  defmodule StrictApp do
    @moduledoc false

    use Decree.Application,
      otp_app: :decree,
      key_source: Decree.PersonalFields.Fixtures.Keys,
      personal_metadata_keys: [:email],
      event_store: [
        event_store: Decree.NarrowFetchFixtures.StrictStore,
        conditional_appends: [
          stream_prefixes: ["narrow-folding-", "narrow-personal-", "narrow-recast-"],
          targets: Decree.RuleFixtures.Stores.targets()
        ]
      ],
      registry: :local

    router Decree.NarrowFetchFixtures.Router
    router Decree.RuleFixtures.Router

    def init(config), do: {:ok, Decree.FrameworkStorage.name_event_store(config)}
  end

  defmodule OtherTypeProvider do
    @moduledoc false
    @behaviour Decree.EventStore.TypeProvider

    def to_string(struct), do: "other:" <> Atom.to_string(struct.__struct__)
    def to_struct(type), do: type |> String.replace_prefix("other:", "") |> String.to_atom()
  end
end

defmodule Decree.Decision.NarrowFetchTest do
  # A decision's or rule's read fetches in full only an event whose stored type has an upcaster,
  # so every upcaster receives every documented key, and the metadata of every other event is
  # not fetched. decree's test build does not consolidate protocols, so a test that needs the
  # consolidated `Decree.Event.Upcaster` loads it, and the unconsolidated one is back when it
  # exits. That is global, so this case is never async.
  use Decree.DecisionStoreCase

  alias Decree.Aggregates.ExecutionContext
  alias Decree.Event.Append
  alias Decree.EventStore.EventData
  alias Decree.NarrowFetchFixtures.{Folding, NarrowApp, OtherTypeProvider, Personal, Plain}
  alias Decree.NarrowFetchFixtures.{Recast, Recasted, Recasting, Upcast}
  alias Decree.PersonalFields.Fixtures.Events.Plain, as: PersonalPlain
  alias Decree.PersonalFields.Fixtures.Events.Registered
  alias Decree.PersonalFields.Fixtures.Keys

  @read_stop [:decree, :event_store, :read_query, :stop]
  @execute_stop [:decree, :decision, :execute, :stop]

  setup do
    start_supervised!(Keys)
    Keys.sink()
    start_supervised!(NarrowApp)
    attach_telemetry([@read_stop, @execute_stop])

    :ok
  end

  # Loads the consolidated protocol for the rest of the test. The unconsolidated one is back
  # when the test exits: `Decree.ConsolidatedUpcasters` restores it, and the callback registered
  # first runs last, so it asserts the restore.
  defp consolidate! do
    on_exit(fn -> assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated end)

    Decree.ConsolidatedUpcasters.consolidate!()

    assert {:consolidated, impls} = Decree.Event.Upcaster.__protocol__(:impls)
    assert Upcast in impls
    refute Plain in impls
  end

  # Dispatches once, refusing with the folded state, and answers it with the `narrow:` its
  # one read was sent with.
  defp folded(module, scope) do
    command =
      struct!(module,
        command_id: UUID.uuid4(),
        claim_id: UUID.uuid4(),
        scope: scope,
        script: %{decide: fn state, _command -> {:error, {:folded, state}} end}
      )

    answer = NarrowApp.dispatch(command, timeout: 60_000)

    assert [opts] = reads()

    {answer, Keyword.get(opts, :narrow)}
  end

  # The options of every read the application has sent since the last call.
  defp reads(acc \\ []) do
    receive do
      {:telemetry, @read_stop, _measurements, %{application: NarrowApp, opts: opts}} ->
        reads([opts | acc])
    after
      0 -> Enum.reverse(acc)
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

  # Appended to a stream no decision owns, with ids and a user metadata key, so every key the
  # upcaster copies holds something.
  defp seed_full(event, scope) do
    data = %EventData{
      event_type: Atom.to_string(event.__struct__),
      data: event,
      metadata: %{"user_key" => "user-value"},
      correlation_id: UUID.uuid4(),
      causation_id: UUID.uuid4(),
      tags: ["scope:" <> scope]
    }

    :ok = EventStore.append_to_stream(NarrowApp, "other-" <> UUID.uuid4(), :any_version, [data])
  end

  defp seed_folding(scope) do
    seed_full(%Upcast{scope: scope, note: "a"}, scope)
    seed_full(%Plain{scope: scope, note: "b"}, scope)
    seed_full(%Upcast{scope: scope, note: "c"}, scope)
  end

  describe "a decision's read" do
    test "fetches an upcast event in full, so the upcaster sees every key, and a plain one narrow" do
      scope = scope()
      seed_folding(scope)

      # The released read: unconsolidated, so in full.
      assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated
      {released, nil} = folded(Folding, scope)

      assert {:error, {:folded, [%Upcast{note: "a"} = a, %Plain{note: "b"}, %Upcast{} = c]}} =
               released

      for %Upcast{} = upcast <- [a, c] do
        assert is_binary(upcast.event_id)
        assert "other-" <> _uuid = upcast.stream_id
        assert upcast.stream_version == 1
        assert is_binary(upcast.correlation_id) and is_binary(upcast.causation_id)
        assert %DateTime{} = upcast.created_at
        assert upcast.user_key == "user-value"
      end

      consolidate!()

      assert {^released, narrow} = folded(Folding, scope)
      assert Keyword.fetch!(narrow, :stream) == false

      wide = Keyword.fetch!(narrow, :wide_types)
      assert Atom.to_string(Upcast) in wide
      refute Atom.to_string(Plain) in wide
    end

    test "of a decision whose fold decrypts reads the stream, and decrypts" do
      scope = scope()
      user = Keys.mint(UUID.uuid4())
      secret = Decree.PersonalFields.Fixtures.email("narrow-" <> UUID.uuid4())

      seed_personal!(%Registered{user_id: user, email: secret, note: "kept"}, scope)
      seed_personal!(%PersonalPlain{note: "plain"}, scope)

      {released, nil} = folded(Personal, scope)

      consolidate!()

      # The reason is reduced for a decision whose fold decrypts, so the state is compared by
      # what reaches the caller, and shown decrypted through a decide that sends it.
      assert {^released, narrow} = folded(Personal, scope)
      assert Keyword.fetch!(narrow, :stream) == true
      refute Atom.to_string(Registered) in Keyword.fetch!(narrow, :wide_types)

      test = self()

      command = %Personal{
        command_id: UUID.uuid4(),
        claim_id: UUID.uuid4(),
        scope: scope,
        script: %{
          decide: fn state, _command ->
            send(test, {:state, state})
            {:error, :seen}
          end
        }
      }

      NarrowApp.dispatch(command, timeout: 60_000)

      assert_received {:state,
                       [%Registered{email: ^secret, note: "kept"}, %PersonalPlain{note: "plain"}]}

      assert [opts] = reads()
      assert Keyword.fetch!(opts, :narrow) == narrow
    end

    test "is fetched in full when a narrow event decodes to a struct with an upcaster" do
      scope = scope()
      seed_full(%Recast{scope: scope, note: "a"}, scope)
      seed_full(%Plain{scope: scope, note: "b"}, scope)

      # The released read: unconsolidated, so in full, and the upcaster sees every key.
      {released, nil} = folded(Recasting, scope)

      assert {:error, {:folded, [%Recasted{note: "a"} = recasted, %Plain{note: "b"}]}} = released

      assert is_binary(recasted.event_id)
      assert "other-" <> _uuid = recasted.stream_id
      assert recasted.stream_version == 1
      assert is_binary(recasted.correlation_id) and is_binary(recasted.causation_id)
      assert %DateTime{} = recasted.created_at
      assert recasted.user_key == "user-value"

      consolidate!()

      command = %Recasting{
        command_id: UUID.uuid4(),
        claim_id: UUID.uuid4(),
        scope: scope,
        script: %{decide: fn state, _command -> {:error, {:folded, state}} end}
      }

      # The stored type has no upcaster, so the first read is narrow; its event decodes to one
      # that has, so the read is done again in full, and that answer is the one folded.
      assert NarrowApp.dispatch(command, timeout: 60_000) == released

      assert [narrow_read, answered] = reads()
      assert [stream: false, wide_types: wide] = Keyword.fetch!(narrow_read, :narrow)
      refute Atom.to_string(Recast) in wide
      assert Atom.to_string(Recasted) in wide
      refute Keyword.has_key?(answered, :narrow)
    end

    test "on a store module not made with `use Decree.Store` is in full, with no `narrow:`" do
      Process.register(self(), :strict_recorder)
      start_supervised!(Decree.NarrowFetchFixtures.StrictApp)

      scope = scope()
      seed_folding(scope)

      {released, nil} = folded(Folding, scope)
      consolidate!()

      command = %Folding{
        command_id: UUID.uuid4(),
        claim_id: UUID.uuid4(),
        scope: scope,
        script: %{decide: fn state, _command -> {:error, {:folded, state}} end}
      }

      answer = Decree.NarrowFetchFixtures.StrictApp.dispatch(command, timeout: 60_000)

      assert [keys] = strict_reads()
      refute :narrow in keys
      assert answer == released
    end

    test "unconsolidated, is fetched in full: no `narrow:`" do
      scope = scope()
      seed_folding(scope)

      assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated

      assert {{:error, {:folded, [%Upcast{}, %Plain{}, %Upcast{}]}}, nil} =
               folded(Folding, scope)
    end

    test "an incremental retry's extension reads with the same `narrow:`" do
      consolidate!()

      test = self()
      scope = scope()
      seed_full(%Plain{scope: scope, note: "a"}, scope)

      # Holds the first attempt only, on "a" alone, so the retry decides at once.
      decide = fn state, command ->
        if Enum.map(state, & &1.note) == ["a"], do: hold(test, :deciding)

        send(test, {:decided_on, Enum.map(state, & &1.note)})

        %Decree.DecisionFixtures.Claimed{
          claim_id: command.claim_id,
          scope: command.scope,
          note: "decided"
        }
      end

      command = %Folding{
        command_id: UUID.uuid4(),
        claim_id: UUID.uuid4(),
        scope: scope,
        script: %{decide: decide}
      }

      task = Task.async(fn -> NarrowApp.dispatch(command, timeout: 60_000) end)

      assert_receive {:deciding, pid}
      seed_full(%Plain{scope: scope, note: "rival"}, scope)
      send(pid, :go)

      assert :ok = Task.await(task, 60_000)

      assert_receive {:decided_on, ["a"]}
      assert_receive {:decided_on, ["a", "rival"]}

      id = command.command_id

      assert_receive {:telemetry, @execute_stop, _measurements,
                      %{execution_context: %{command: %{command_id: ^id}}} = stop}

      assert %{attempts: 2, incremental_attempts: 1, incremental_fallbacks: 0} = stop

      # The first attempt's read, then the second attempt's extension, from past the first.
      assert [first, extension] = reads()
      refute Keyword.has_key?(first, :from)
      assert is_integer(Keyword.fetch!(extension, :from))

      assert [stream: false, wide_types: [_ | _]] = narrow = Keyword.fetch!(first, :narrow)
      assert Keyword.fetch!(extension, :narrow) == narrow
    end
  end

  describe "the narrow option" do
    @module_name Decree.Serialization.ModuleNameTypeProvider

    test "lists the stored type of every implementation but `Any`, sorted" do
      impls = {:consolidated, [Any, Upcast, Decree.DecisionFixtures.Stored]}

      assert narrow_option(impls, @module_name, false) == [
               stream: false,
               wide_types:
                 Enum.sort([
                   Atom.to_string(Upcast),
                   Atom.to_string(Decree.DecisionFixtures.Stored)
                 ])
             ]

      assert narrow_option(impls, @module_name, true)[:stream] == true
    end

    test "with `Any` alone lists no type" do
      assert narrow_option({:consolidated, [Any]}, @module_name, true) ==
               [stream: true, wide_types: []]

      assert narrow_option({:consolidated, []}, @module_name, false) ==
               [stream: false, wide_types: []]
    end

    test "is nil, so the read is fetched in full, when the list cannot be exact" do
      # Not consolidated: no list at all.
      assert narrow_option(:not_consolidated, @module_name, false) == nil

      # Another type provider: a module's stored type is not known to be its name.
      assert narrow_option({:consolidated, [Any, Upcast]}, OtherTypeProvider, false) == nil

      # An implementation that cannot be loaded, or is not for a struct: its stored type is not
      # known, so it is never skipped.
      for impl <- [Decree.NarrowFetchFixtures.NoSuchModule, Map, Integer] do
        assert narrow_option({:consolidated, [Any, Upcast, impl]}, @module_name, false) == nil,
               inspect(impl)
      end
    end

    test "is what the consolidated protocol and the configured provider give" do
      assert apply(Decree.EventStore, :narrow_option, [true]) == nil

      consolidate!()

      assert [stream: true, wide_types: wide] = apply(Decree.EventStore, :narrow_option, [true])
      assert Atom.to_string(Upcast) in wide
      refute Atom.to_string(Plain) in wide
    end
  end

  describe "Decree.EventStore.read_query/3" do
    test "reads in full when the store's configuration names `narrow:`" do
      start_supervised!(Decree.NarrowFetchFixtures.ConfiguredApp)
      scope = scope()

      data = %EventData{
        event_type: Atom.to_string(Plain),
        data: %Plain{scope: scope, note: "a"},
        metadata: %{"user_key" => "user-value"},
        correlation_id: UUID.uuid4(),
        causation_id: UUID.uuid4(),
        tags: ["scope:" <> scope]
      }

      app = Decree.NarrowFetchFixtures.ConfiguredApp
      :ok = EventStore.append_to_stream(app, "other-" <> UUID.uuid4(), :any_version, [data])

      assert {:ok, %{events: [event]}} =
               EventStore.read_query(app, [[tags: ["scope:" <> scope]]])

      assert %Plain{note: "a"} = event.data
      assert "other-" <> _uuid = event.stream_id
      assert event.stream_version == 1
      assert event.correlation_id == data.correlation_id
      assert event.causation_id == data.causation_id
      assert %DateTime{} = event.created_at
      assert event.metadata["user_key"] == "user-value"
    end

    test "refuses `narrow:`, and sends nothing" do
      for narrow <- [[stream: false, wide_types: []], nil] do
        assert_raise ArgumentError, ~r/`:narrow`/, fn ->
          EventStore.read_query(NarrowApp, [[types: ["Elixir.Any"]]], narrow: narrow)
        end
      end

      assert reads() == []
    end
  end

  # Through `apply/3`, so this file compiles against a framework with no narrow option.
  defp narrow_option(impls, provider, stream?),
    do: apply(Decree.EventStore, :narrow_option, [impls, provider, stream?])

  # Written as a command would have, encrypted, to a stream no decision owns.
  defp seed_personal!(event, scope) do
    stream = "other-" <> UUID.uuid4()
    context = %ExecutionContext{command: %Personal{}, metadata: %{}}

    {:ok, prepared} = Append.prepare_events(NarrowApp, stream, [event], context)

    prepared =
      Enum.map(prepared, &Map.update!(&1, :tags, fn tags -> ["scope:" <> scope | tags] end))

    :ok = EventStore.append_to_stream(NarrowApp, stream, :any_version, prepared)
  end
end

defmodule Decree.Decision.RuleNarrowFetchTest do
  # A rule's reads in an aggregate's process, its second read included, are sent with the
  # same `narrow:` as a decision's. Loads the consolidated protocol, so never async.
  use Decree.RuleCase

  @read_stop [:decree, :event_store, :read_query, :stop]

  test "a rule's first and second reads both fetch narrow, and the rule sees the same events" do
    scope = scope()
    other = scope()

    seed(%Read{scope: scope, note: "first"}, ["scope:" <> scope], App)
    seed(%Read{scope: other, note: "second"}, ["scope:" <> other], App)

    test = self()
    attach_telemetry([@read_stop])

    command = fn ->
      ruled(
        scope: scope,
        followup: fn _command, _tag_context, _events ->
          [[types: [Atom.to_string(Read)], tags: ["scope:" <> other]]]
        end,
        execute: fn %RuledAggregate{}, %{id: id, rule_result: %Result{} = result} ->
          send(test, {:rode, Enum.map(result.events, & &1.note)})
          %Noted{id: id, note: length(result.events)}
        end
      )
    end

    assert :ok = App.dispatch(command.())
    assert_received {:rode, ["first", "second"]}
    assert [nil, nil] = Enum.map(received(@read_stop), &Keyword.get(elem(&1, 1).opts, :narrow))

    on_exit(fn -> assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated end)
    Decree.ConsolidatedUpcasters.consolidate!()

    assert :ok = App.dispatch(command.())
    assert_received {:rode, ["first", "second"]}

    assert [narrow, narrow] =
             Enum.map(received(@read_stop), &Keyword.get(elem(&1, 1).opts, :narrow))

    assert [stream: false, wide_types: wide] = narrow
    refute Atom.to_string(Read) in wide
  end

  test "a rule's reads on a store module not made with `use Decree.Store` are in full" do
    Process.register(self(), :strict_recorder)
    start_supervised!(Decree.NarrowFetchFixtures.StrictApp)

    scope = scope()
    other = scope()

    seed(%Read{scope: scope, note: "first"}, ["scope:" <> scope], App)
    seed(%Read{scope: other, note: "second"}, ["scope:" <> other], App)

    on_exit(fn -> assert Decree.Event.Upcaster.__protocol__(:impls) == :not_consolidated end)
    Decree.ConsolidatedUpcasters.consolidate!()

    test = self()

    command =
      ruled(
        scope: scope,
        followup: fn _command, _tag_context, _events ->
          [[types: [Atom.to_string(Read)], tags: ["scope:" <> other]]]
        end,
        execute: fn %RuledAggregate{}, %{id: id, rule_result: %Result{} = result} ->
          send(test, {:rode, Enum.map(result.events, & &1.note)})
          %Noted{id: id, note: length(result.events)}
        end
      )

    answer = Decree.NarrowFetchFixtures.StrictApp.dispatch(command, timeout: 60_000)

    assert [first, second] = strict_reads()
    refute :narrow in first
    refute :narrow in second
    assert :ok = answer
    assert_received {:rode, ["first", "second"]}
  end

  defp strict_reads(acc \\ []) do
    receive do
      {:strict_read_query, keys} -> strict_reads([keys | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end
end
