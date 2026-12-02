defmodule Decree.Decision.EvolveKeysTest.Keyed do
  @moduledoc false
  defstruct [:command_id, :claim_id, :scope, script: %{}]
end

defmodule Decree.Decision.EvolveKeysTest.KeyedCreate do
  @moduledoc false
  defstruct [:command_id, :claim_id, :scope, script: %{}]
end

defmodule Decree.Decision.EvolveKeysTest.KeyedPersonal do
  @moduledoc false
  defstruct [:command_id, :claim_id, :scope, script: %{}]
end

defmodule Decree.Decision.EvolveKeysTest.KeyedRaising do
  @moduledoc false
  defstruct [:command_id, :claim_id, :scope, script: %{}]
end

defmodule Decree.Decision.EvolveKeysTest.Folding do
  @moduledoc false

  # A decision folding with `evolve/3`, whose callbacks do what the command's script says. The
  # state is the list of `{event, matched_keys}` folded, in order.
  defmacro __using__(opts) do
    quote do
      use Decree.Decision, unquote(Keyword.put_new(opts, :create, false))

      alias Decree.DecisionFixtures.Claimed

      def command_window_ms, do: Decree.DecisionFixtures.command_window_ms()

      def scope_tags(command) do
        case command.script do
          %{scope_tags: scope_tags} -> scope_tags.(command)
          _script -> []
        end
      end

      def query(command, tag_context) do
        case command.script do
          %{query: query} ->
            query.(command, tag_context)

          _script ->
            [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> command.scope], key: :scope]]
        end
      end

      def followup_query(command, tag_context, business_events) do
        case command.script do
          %{followup: followup} -> followup.(command, tag_context, business_events)
          _script -> []
        end
      end

      def initial_state, do: []

      def evolve(state, event, matched_keys), do: state ++ [{event, matched_keys}]

      def decide(state, command) do
        case command.script do
          %{decide: decide} -> decide.(state, command)
          _script -> %Claimed{claim_id: command.claim_id, scope: command.scope}
        end
      end
    end
  end
end

defmodule Decree.Decision.EvolveKeysTest.KeyedDecision do
  @moduledoc false
  use Decree.Decision.EvolveKeysTest.Folding
end

defmodule Decree.Decision.EvolveKeysTest.KeyedCreateDecision do
  @moduledoc false
  use Decree.Decision.EvolveKeysTest.Folding,
    create: [types: ["Elixir.Decree.DecisionFixtures.Claimed"]]
end

defmodule Decree.Decision.EvolveKeysTest.KeyedPersonalDecision do
  @moduledoc false

  # Lists `Registered` and leaves `Unfolded` off, so a fold sees one decrypted and one as stored.
  use Decree.Decision.EvolveKeysTest.Folding
  use Decree.PersonalFields.Aggregate

  @personal_fold [Decree.PersonalFields.Fixtures.Events.Registered]
end

defmodule Decree.Decision.EvolveKeysTest.KeyedRaisingDecision do
  @moduledoc false

  # A decision folding with `evolve/3` that does not use `Decree.PersonalFields.Aggregate`. Its
  # fold raises on a `Claimed` noted "raise" and has no clause for one noted "no clause", the
  # keys among a clause error's arguments. `followup_query/3`, `admit/2` and `decide/2` do what
  # the script says.
  use Decree.Decision, create: false

  alias Decree.DecisionFixtures.Claimed

  def command_window_ms, do: Decree.DecisionFixtures.command_window_ms()

  def query(command, tag_context), do: command.script.query.(command, tag_context)

  def followup_query(command, tag_context, business_events) do
    case command.script do
      %{followup: followup} -> followup.(command, tag_context, business_events)
      _script -> []
    end
  end

  def initial_state, do: []

  def admit(state, command) do
    case command.script do
      %{admit: admit} -> admit.(state, command)
      _script -> :ok
    end
  end

  def evolve(_state, %Claimed{note: "raise"}, _matched_keys) do
    raise ArgumentError, "the fold refused"
  end

  def evolve(state, %Claimed{note: note} = event, matched_keys) when note != "no clause" do
    state ++ [{event, matched_keys}]
  end

  def decide(state, command) do
    case command.script do
      %{decide: decide} -> decide.(state, command)
      _script -> %Claimed{claim_id: command.claim_id, scope: command.scope}
    end
  end
end

defmodule Decree.Decision.EvolveKeysTest.Router do
  @moduledoc false
  use Decree.Commands.Router

  alias Decree.Decision.EvolveKeysTest.{
    Keyed,
    KeyedCreate,
    KeyedCreateDecision,
    KeyedDecision,
    KeyedPersonal,
    KeyedPersonalDecision,
    KeyedRaising,
    KeyedRaisingDecision
  }

  middleware Decree.DecisionFixtures.RecordingMiddleware

  decide(Keyed, to: KeyedDecision, identity: :claim_id, identity_prefix: "keyed-")
  decide(KeyedCreate, to: KeyedCreateDecision, identity: :claim_id, identity_prefix: "kcreate-")

  decide(KeyedPersonal,
    to: KeyedPersonalDecision,
    identity: :claim_id,
    identity_prefix: "kpersonal-"
  )

  decide(KeyedRaising, to: KeyedRaisingDecision, identity: :claim_id, identity_prefix: "kraise-")
end

defmodule Decree.Decision.EvolveKeysTest.KeyedApp do
  @moduledoc false

  use Decree.Application,
    otp_app: :decree,
    key_source: Decree.PersonalFields.Fixtures.Keys,
    personal_metadata_keys: [:email],
    event_store: [
      event_store: Decree.FrameworkEventStore,
      conditional_appends: [stream_prefixes: ["keyed-", "kcreate-", "kpersonal-", "kraise-"]]
    ],
    registry: :local

  router Decree.Decision.EvolveKeysTest.Router

  def init(config), do: {:ok, Decree.FrameworkStorage.name_event_store(config)}
end

defmodule Decree.Decision.EvolveKeysTest do
  # A decision that folds with `evolve/3` may key its items, and each event it folds comes with
  # the keys of the items that matched it, as a rule's `matched_keys` does
  # (sparkle-space/sparklespace#9631). A decision on `evolve/2` still refuses a keyed item
  # (`classification_test.exs`, "UF-1, a decision's item takes no key:").
  use Decree.DecisionStoreCase

  import Decree.PersonalFields.Fixtures, only: [email: 1]
  import ExUnit.CaptureLog

  alias Decree.Aggregates.ExecutionContext
  alias Decree.Decision.EvolveKeysTest.{Keyed, KeyedApp, KeyedCreate, KeyedPersonal, KeyedRaising}
  alias Decree.Event.Append
  alias Decree.EventStore.EventData
  alias Decree.Middleware.Pipeline
  alias Decree.PersonalFields.Envelope
  alias Decree.PersonalFields.Fixtures.Events.{Registered, Unfolded}
  alias Decree.PersonalFields.Fixtures.Keys
  alias Decree.PersonalFields.RedactedError

  @read_query [:decree, :event_store, :read_query, :start]
  @exception [:decree, :decision, :execute, :exception]

  @decision_events [
    [:decree, :decision, :execute, :start],
    [:decree, :decision, :execute, :stop],
    @exception,
    [:decree, :decision, :read],
    [:decree, :decision, :retry],
    [:decree, :decision, :refused],
    [:decree, :application, :dispatch, :start],
    [:decree, :application, :dispatch, :stop]
  ]
  @claimed Atom.to_string(Claimed)
  @released Atom.to_string(Released)

  setup do
    start_supervised!(Keys)
    Keys.sink()
    start_supervised!(KeyedApp)

    :ok
  end

  defp keyed(types, tags, key), do: [types: types, tags: tags, key: key]

  defp unkeyed(types, tags), do: [types: types, tags: tags]

  # Sends the test the state `decide/2` sees, and refuses, so nothing is appended.
  defp folded(test) do
    fn state, _command ->
      send(test, {:folded, state})

      {:error, :seen}
    end
  end

  defp keyed_command(opts), do: scripted(opts, Keyed)

  defp notes(state), do: Enum.map(state, fn {event, _keys} -> event.note end)

  defp keys(state), do: Enum.map(state, fn {_event, keys} -> keys end)

  describe "a decision on `evolve/3`" do
    test "folds an event two keyed items match once, with both keys" do
      email = "email:" <> scope()
      uid = "uid:" <> scope()

      seed(%Claimed{note: "both"}, [email, uid], KeyedApp)
      seed(%Claimed{note: "email"}, [email], KeyedApp)
      seed(%Claimed{note: "uid"}, [uid], KeyedApp)
      seed(%Claimed{note: "unrelated"}, ["uid:" <> scope()], KeyedApp)

      query = fn _command, _context ->
        [keyed([@claimed], [email], :email), keyed([@claimed], [uid], :oauth_uid)]
      end

      command = keyed_command(query: query, decide: folded(self()))

      assert {:error, :seen} = KeyedApp.dispatch(command)

      assert_received {:folded, state}
      assert notes(state) == ["both", "email", "uid"]
      assert keys(state) == [[:email, :oauth_uid], [:email], [:oauth_uid]]
    end

    test "folds a follow-up item's key after the first read's, and gives the follow-up no keys" do
      test = self()
      email = "email:" <> scope()
      candidate = UUID.uuid4()
      release = "release:" <> candidate

      seed(%Claimed{note: "first only"}, [email], KeyedApp)
      seed(%Claimed{note: "both reads"}, [email, release], KeyedApp)
      seed(%Claimed{note: "follow-up only"}, [release], KeyedApp)

      followup = fn _command, _context, events ->
        send(test, {:followup, events})

        [keyed([@claimed], [release], {:release, candidate})]
      end

      command =
        keyed_command(
          query: fn _command, _context -> [keyed([@claimed], [email], :email)] end,
          followup: followup,
          decide: folded(test)
        )

      assert {:error, :seen} = KeyedApp.dispatch(command)

      # The follow-up sees the first read's events as a rule's does: plain, with no keys.
      assert_received {:followup, [%Claimed{note: "first only"}, %Claimed{note: "both reads"}]}

      assert_received {:folded, state}
      assert notes(state) == ["first only", "both reads", "follow-up only"]

      assert keys(state) == [
               [:email],
               [:email, {:release, candidate}],
               [{:release, candidate}]
             ]
    end

    test "folds an event only unkeyed items match with `[]`, and a keyed and unkeyed match with the key alone" do
      tag = "scope:" <> scope()
      plain = "plain:" <> scope()

      seed(%Claimed{note: "both items"}, [tag], KeyedApp)
      seed(%Claimed{note: "unkeyed only"}, [plain], KeyedApp)

      query = fn _command, _context ->
        [
          keyed([@claimed], [tag], :scope),
          unkeyed([@claimed], [tag]),
          unkeyed([@claimed], [plain])
        ]
      end

      assert {:error, :seen} =
               KeyedApp.dispatch(keyed_command(query: query, decide: folded(self())))

      assert_received {:folded, state}
      assert notes(state) == ["both items", "unkeyed only"]
      assert keys(state) == [[:scope], []]
    end

    test "sends the store no key" do
      attach_telemetry([@read_query])

      tag = "scope:" <> scope()
      type = @claimed

      command =
        keyed_command(
          query: fn _command, _context -> [keyed([type], [tag], :first)] end,
          followup: fn _command, _context, _events ->
            [%{types: [type], tags: [tag], key: :second}]
          end,
          decide: folded(self())
        )

      assert {:error, :seen} = KeyedApp.dispatch(command)

      assert_received {:telemetry, @read_query, _, %{items: first}}
      assert_received {:telemetry, @read_query, _, %{items: second}}

      for item <- first ++ second do
        refute (is_list(item) and Keyword.has_key?(item, :key)) or
                 (is_map(item) and Map.has_key?(item, :key))
      end

      assert [[types: [^type], tags: [^tag]] | _framework] = first
      assert [%{types: [^type], tags: [^tag]} | _framework] = second
    end

    test "takes a key on a `replay: true` item, and folds the resend's own event with it" do
      test = self()

      gate = fn command ->
        [
          types: [@claimed],
          tags: [
            "scope:" <> command.scope,
            "claim:" <> command.claim_id,
            Append.kind_tag(command)
          ],
          replay: true,
          key: :gate
        ]
      end

      decide = fn
        [], command ->
          %Claimed{claim_id: command.claim_id, scope: command.scope}

        state, _command ->
          send(test, {:folded, state})

          :duplicate
      end

      command = keyed_command(query: fn command, _context -> [gate.(command)] end, decide: decide)

      assert :ok = KeyedApp.dispatch(command)
      assert {:error, :duplicate_command} = KeyedApp.dispatch(command)

      claim_id = command.claim_id

      assert_received {:folded, [{%Claimed{claim_id: ^claim_id}, [:gate]}]}
    end

    test "folds what only a create's fact item matched with `[]`, its own items' keys unshifted" do
      test = self()
      tag = "scope:" <> scope()

      seed(%Claimed{note: "seeded"}, [tag], KeyedApp)

      first =
        scripted(
          [
            query: fn _command, _context -> [keyed([@claimed], [tag], :scope)] end,
            decide: fn state, command ->
              send(test, {:folded, state})

              %Claimed{claim_id: command.claim_id, scope: command.scope, note: "fact"}
            end
          ],
          KeyedCreate
        )

      assert :ok = KeyedApp.dispatch(first)

      assert_received {:folded, state}
      assert notes(state) == ["seeded"]
      assert keys(state) == [[:scope]]

      # The same route identity, another scope: only the fact item finds the first's event.
      second =
        scripted(
          [
            claim_id: first.claim_id,
            query: fn _command, _context -> [keyed([@claimed], ["scope:" <> scope()], :scope)] end,
            decide: folded(test)
          ],
          KeyedCreate
        )

      assert {:error, :seen} = KeyedApp.dispatch(second)

      assert_received {:folded, state}
      assert notes(state) == ["fact"]
      assert keys(state) == [[]]
    end
  end

  describe "the state a dispatch returns" do
    test "folds each decided event with the keys this dispatch's items give it, as a re-read does" do
      test = self()
      scope = scope()
      claim_id = UUID.uuid4()
      tag = "scope:" <> scope
      stream_tag = "claim:" <> claim_id

      seed(%Claimed{scope: scope, note: "seeded"}, [tag], KeyedApp)

      # Types any-of and tags all-of: a two-type item, a two-tag item, an item whose type
      # matches and one of whose tags does not, an item of another type, and an unkeyed one.
      items = [
        keyed([@claimed], [tag], :scope),
        keyed([@claimed, @released], [tag, stream_tag], :mine),
        keyed([@released], [tag], :released),
        keyed([@claimed], [tag, "scope:" <> scope()], :near_miss),
        unkeyed([@claimed], [tag])
      ]

      followup = fn _command, _context, _events -> [keyed([@claimed], [tag], {:followup, 1})] end

      decide = fn _state, command ->
        [
          %Claimed{claim_id: command.claim_id, scope: scope, note: "decided"},
          %Released{claim_id: command.claim_id, scope: scope}
        ]
      end

      first =
        keyed_command(
          claim_id: claim_id,
          scope: scope,
          query: fn _command, _context -> items end,
          followup: followup,
          decide: decide
        )

      assert {:ok, returned} = KeyedApp.dispatch(first, returning: :aggregate_state)

      assert [
               {%Claimed{note: "seeded"}, [:scope, {:followup, 1}]},
               {%Claimed{note: "decided"}, [:scope, :mine, {:followup, 1}]},
               {%Released{}, [:mine, :released]}
             ] = returned

      # The oracle: another command reading the same items after the append.
      again =
        keyed_command(
          claim_id: claim_id,
          scope: scope,
          query: fn _command, _context -> items end,
          followup: followup,
          decide: folded(test)
        )

      assert {:error, :seen} = KeyedApp.dispatch(again)

      assert_received {:folded, reread}
      assert returned == reread
    end
  end

  describe "a decision on `evolve/2`" do
    test "still refuses the keyed item a decision on `evolve/3` reads" do
      attach_telemetry([@read_query])

      query = fn command, _context -> [claimed_item(command.scope) ++ [key: :scope]] end

      assert {:error, :invalid_query} = App.dispatch(scripted(query: query))
      refute_received {:telemetry, @read_query, _, _}

      assert :ok = KeyedApp.dispatch(keyed_command(query: query))
      assert_received {:telemetry, @read_query, _, _}
    end
  end

  describe "a decision on `evolve/3` that lists its fold" do
    # Writes an event as a command would have, encrypted, to a stream no decision owns.
    defp seed!(event, tags) do
      stream = "other-" <> UUID.uuid4()
      context = %ExecutionContext{command: %KeyedPersonal{}, metadata: %{}}

      {:ok, prepared} = Append.prepare_events(KeyedApp, stream, [event], context)

      prepared =
        Enum.map(prepared, fn %EventData{} = data -> Map.update!(data, :tags, &(tags ++ &1)) end)

      :ok = EventStore.append_to_stream(KeyedApp, stream, :any_version, prepared)
    end

    test "folds each decrypted event with its own keys, a listed and an unlisted one interleaved" do
      user = Keys.mint(UUID.uuid4())
      tag = "scope:" <> scope()
      also = "also:" <> scope()

      first = email("first-" <> UUID.uuid4())
      unlisted = email("unlisted-" <> UUID.uuid4())
      last = email("last-" <> UUID.uuid4())

      seed!(%Registered{user_id: user, email: first, note: "first"}, [tag])
      seed!(%Unfolded{user_id: user, email: unlisted}, [tag, also])
      seed!(%Registered{user_id: user, email: last, note: "last"}, [tag, also])

      query = fn _command, _context ->
        [
          keyed([Atom.to_string(Registered)], [tag], :registered),
          keyed([Atom.to_string(Unfolded)], [tag], :unfolded),
          keyed([Atom.to_string(Registered), Atom.to_string(Unfolded)], [also], :also)
        ]
      end

      command = scripted([query: query, decide: folded(self())], KeyedPersonal)

      assert {:error, :seen} = KeyedApp.dispatch(command)

      assert_received {:folded,
                       [
                         {%Registered{email: ^first}, [:registered]},
                         {%Unfolded{email: envelope}, [:unfolded, :also]},
                         {%Registered{email: ^last}, [:registered, :also]}
                       ]}

      assert Envelope.envelope?(envelope)
    end
  end

  describe "a raise from a decision on `evolve/3` that does not list its fold" do
    # The secret rides in an item's key alone, built in the query's closure: telemetry's metadata
    # holds the command, so a secret in one of its fields would show however the raise is
    # reported.
    setup do
      attach_telemetry(@decision_events)

      [secret: "secret-key-#{System.unique_integer([:positive])}"]
    end

    defp leaks?(term, value) do
      inspect(term, limit: :infinity, printable_limit: :infinity) =~ value
    end

    defp flush_telemetry(collected \\ []) do
      receive do
        {:telemetry, _event, _measurements, _metadata} = message ->
          flush_telemetry([message | collected])
      after
        0 -> collected
      end
    end

    # The leaks first, then the shape, so a fold that leaks says so before anything else fails.
    defp assert_redacted(command, type, secret) do
      log = capture_log(fn -> send(self(), {:answer, KeyedApp.dispatch(command)}) end)

      assert_received {:answer, answer}
      assert_received {:telemetry, @exception, measurements, metadata}
      assert_received {:middleware, :after_failure, %Pipeline{} = pipeline}

      refute log =~ secret
      refute leaks?({measurements, metadata}, secret)
      refute leaks?(answer, secret)
      refute leaks?(pipeline, secret)
      refute leaks?(flush_telemetry(), secret)

      assert {:error, %RedactedError{type: ^type}} = answer

      assert %{kind: :error, reason: %RedactedError{type: ^type}, stacktrace: stacktrace} =
               metadata

      assert Enum.all?(stacktrace, fn frame -> is_integer(elem(frame, tuple_size(frame) - 2)) end)
      assert {:error, %RedactedError{type: ^type}} = pipeline.response
      assert log =~ inspect(RedactedError)
    end

    defp raising_command(secret, opts) do
      query = fn command, _context ->
        [keyed([@claimed], ["scope:" <> command.scope], secret)]
      end

      scripted([query: query] ++ opts, KeyedRaising)
    end

    test "from the read's fold, with no clause for the event, is redacted", %{secret: secret} do
      command = raising_command(secret, [])

      seed(
        %Claimed{scope: command.scope, note: "no clause"},
        ["scope:" <> command.scope],
        KeyedApp
      )

      assert_redacted(command, FunctionClauseError, secret)
    end

    test "from the read's fold, raising, is redacted", %{secret: secret} do
      command = raising_command(secret, [])

      seed(%Claimed{scope: command.scope, note: "raise"}, ["scope:" <> command.scope], KeyedApp)

      assert_redacted(command, ArgumentError, secret)
    end

    test "from the decided fold, with no clause for the new event, is redacted", %{secret: secret} do
      decide = fn _state, command ->
        %Claimed{claim_id: command.claim_id, scope: command.scope, note: "no clause"}
      end

      command = raising_command(secret, decide: decide)

      assert_redacted(command, FunctionClauseError, secret)
      assert stored("kraise-" <> command.claim_id, KeyedApp) == []
    end

    test "from the decided fold, raising, is redacted", %{secret: secret} do
      decide = fn _state, command ->
        %Claimed{claim_id: command.claim_id, scope: command.scope, note: "raise"}
      end

      command = raising_command(secret, decide: decide)

      assert_redacted(command, ArgumentError, secret)
      assert stored("kraise-" <> command.claim_id, KeyedApp) == []
    end
  end

  describe "a refusal from a decision on `evolve/3` that does not list its fold" do
    # The reason is built from the key the fold put in the state, as a decision telling which
    # item matched would build it.
    setup do
      attach_telemetry(@decision_events)

      [secret: "secret-key-#{System.unique_integer([:positive])}"]
    end

    defp taken(state, _command) do
      [{_event, [key]} | _] = state

      {:error, {:taken, key}}
    end

    defp refusing_command(secret, opts) do
      command = raising_command(secret, opts)
      tag = "scope:" <> command.scope

      seed(%Claimed{scope: command.scope, note: "held"}, [tag], KeyedApp)

      command
    end

    defp assert_reduced(command, secret) do
      answer = KeyedApp.dispatch(command)

      assert_received {:middleware, :after_failure, %Pipeline{} = pipeline}

      refute leaks?(answer, secret)
      refute leaks?(pipeline, secret)
      refute leaks?(flush_telemetry(), secret)

      assert {:error, {:taken, :redacted}} = answer
      assert {:error, {:taken, :redacted}} = pipeline.response
    end

    test "from `admit/2` is reduced", %{secret: secret} do
      assert_reduced(refusing_command(secret, admit: &taken/2), secret)
    end

    test "from `decide/2` is reduced", %{secret: secret} do
      assert_reduced(refusing_command(secret, decide: &taken/2), secret)
    end

    # `followup_query/3` sees no keys, so its reason carries the secret from the closure.
    test "from `followup_query/3` is reduced", %{secret: secret} do
      followup = fn _command, _context, _events -> {:error, {:taken, secret}} end

      assert_reduced(refusing_command(secret, followup: followup), secret)
    end

    test "keeps an atom reason from `followup_query/3` as it is", %{secret: secret} do
      followup = fn _command, _context, _events -> {:error, :email_already_registered} end

      assert {:error, :email_already_registered} =
               KeyedApp.dispatch(refusing_command(secret, followup: followup))

      assert_received {:middleware, :after_failure, %Pipeline{} = pipeline}
      assert {:error, :email_already_registered} = pipeline.response
    end

    test "keeps an atom reason as it is", %{secret: secret} do
      for callback <- [:admit, :decide] do
        refuse = fn _state, _command -> {:error, :email_already_registered} end
        command = refusing_command(secret, [{callback, refuse}])

        assert {:error, :email_already_registered} = KeyedApp.dispatch(command)

        assert_received {:middleware, :after_failure, %Pipeline{} = pipeline}
        assert {:error, :email_already_registered} = pipeline.response
      end
    end
  end
end
