defmodule Decree.Decision.UseTest do
  use ExUnit.Case, async: true

  import Decree.BuildFixture, only: [build: 2]
  import ExUnit.CaptureIO
  import ExUnit.CaptureLog

  alias Decree.Aggregates.ExecutionContext
  alias Decree.Decision.{Assertions, Dispatch}
  alias Decree.DecisionFixtures.{App, Claim, ClaimDecision, TightDecision}
  alias Decree.UUID

  # A decision the build takes, but for what a test adds.
  defp compile(opts, body \\ "") do
    source(", create: false" <> opts, "def command_window_ms, do: 1\n" <> body)
  end

  defp source(opts, body) do
    name = "Decree.Decision.UseTest.Fixture#{System.unique_integer([:positive])}"

    Code.eval_string("""
    defmodule #{name} do
      use Decree.Decision#{opts}

      def query(_command, _context), do: []
      def initial_state, do: nil
      def evolve(state, _event), do: state
      def decide(_state, _command), do: nil

      #{body}
    end
    """)

    Module.concat([name])
  end

  # A `use` after `use Decree.Decision`, so its `@before_compile` runs after that one's.
  defp injecting(name, families) do
    """
    defmodule #{name}.Families do
      defmacro __using__(_opts) do
        quote do
          @before_compile #{name}.Families
        end
      end

      defmacro __before_compile__(_env) do
        quote do
          def index_families, do: #{families}
        end
      end
    end

    defmodule #{name} do
      use Decree.Decision, create: false
      use #{name}.Families

      def command_window_ms, do: 1
      def query(_command, _context), do: []
      def initial_state, do: nil
      def evolve(state, _event), do: state
      def decide(_state, _command), do: nil
    end
    """
  end

  # `visibility` is what the two sides of the private `index_families/0` tests differ in.
  defp declaring(name, visibility) do
    """
    defmodule #{name} do
      use Decree.Decision, create: false

      def command_window_ms, do: 1
      def query(_command, _context), do: []
      def initial_state, do: nil
      def evolve(state, _event), do: state
      def decide(_state, _command), do: nil
      #{visibility} index_families, do: %{"email" => :digest}
    end
    """
  end

  # A `use` after `use Decree.Decision` whose `@before_compile`, run after decree's, adds
  # `injected`. `written` is what the module body defines itself.
  defp hooked(name, injected, written) do
    """
    defmodule #{name}.Hook do
      defmacro __using__(_opts) do
        quote do
          @before_compile #{name}.Hook
        end
      end

      defmacro __before_compile__(_env) do
        quote do
          #{injected}
        end
      end
    end

    defmodule #{name} do
      use Decree.Decision, create: false
      use #{name}.Hook

      def query(_command, _context), do: []
      def initial_state, do: nil
      def evolve(state, _event), do: state
      def decide(_state, _command), do: nil
      #{written}
    end
    """
  end

  # `hooked/3` built as `mix compile` builds it: the messages of its warnings.
  defp build_hooked(label, injected, written \\ "def command_window_ms, do: 1") do
    name = "Decree.Decision.UseTest.#{label}#{System.unique_integer([:positive])}"

    {result, _stderr} = with_io(:stderr, fn -> build(name, hooked(name, injected, written)) end)

    assert {_dir, {:ok, _modules, %{compile_warnings: warnings}}} = result

    Enum.map(warnings, & &1.message)
  end

  describe "bounds" do
    test "default to what was measured" do
      assert %{max_items: 16, max_probes: 48, max_events: 10_000, max_batch_events: 100} =
               ClaimDecision.__decision__()
    end

    test "take `max_events` up to 10,000 with no reason" do
      assert %{max_events: 1_001} = compile(", max_events: 1_001").__decision__()
    end

    test "may be lowered with no reason" do
      assert %{max_items: 4, max_probes: 5, max_events: 12, max_batch_events: 2} =
               TightDecision.__decision__()
    end

    test "must be positive integers" do
      for bound <- [:max_items, :max_probes, :max_events, :max_batch_events],
          value <- ["0", "-1", "1.5", ~s("1"), "nil", ":many"] do
        assert_raise ArgumentError, ~r/invalid `#{bound}`/, fn ->
          compile(", #{bound}: #{value}")
        end
      end
    end

    test "may not be raised past a default without a reason" do
      for {bound, value} <- [
            max_items: 17,
            max_probes: 49,
            max_events: 10_001,
            max_batch_events: 101
          ] do
        assert_raise ArgumentError, ~r/`#{bound}` past its default/, fn ->
          compile(", #{bound}: #{value}")
        end

        for reason <- [~s(""), ~s("  "), "nil", ":because"] do
          assert_raise ArgumentError, ~r/bound_reason/, fn ->
            compile(", #{bound}: #{value}, bound_reason: #{reason}")
          end
        end

        decision = compile(", #{bound}: #{value}, bound_reason: \"measured\"")

        assert decision.__decision__()[bound] == value
      end
    end

    test "a value at its default needs no reason" do
      assert compile(", max_items: 16, max_probes: 48, max_events: 10000, max_batch_events: 100")
    end

    test "refuse an unknown option" do
      assert_raise ArgumentError, ~r/unknown option/, fn -> compile(", max_things: 1") end
    end
  end

  describe "`create:`" do
    test "is required" do
      assert_raise ArgumentError, ~r/no `create:` option/, fn ->
        source("", "def command_window_ms, do: 1")
      end
    end

    test "takes `false` or a list of types, and `__decision__/0` holds it" do
      assert %{create: false} = compile("").__decision__()

      assert %{create: ["Elixir.A", "Elixir.B"]} =
               source(
                 ~S|, create: [types: ["Elixir.A", "Elixir.B"]]|,
                 "def command_window_ms, do: 1"
               ).__decision__()
    end

    test "refuses anything else" do
      for create <- [
            "true",
            "nil",
            ":always",
            ~s(["Elixir.A"]),
            "[types: []]",
            "[types: nil]",
            ~s([types: "Elixir.A"]),
            ~s([types: [""]]),
            "[types: [Elixir.A]]",
            ~s([types: ["Elixir.A"], tags: ["t"]]),
            ~s([tags: ["t"]])
          ] do
        assert_raise ArgumentError, ~r/invalid `create`/, fn ->
          source(", create: #{create}", "def command_window_ms, do: 1")
        end
      end
    end

    test "cannot be a replay item" do
      assert_raise ArgumentError, ~r/`replay:` in `create:`/, fn ->
        source(~S|, create: [types: ["Elixir.A"], replay: true]|, "def command_window_ms, do: 1")
      end
    end
  end

  describe "`activation:`" do
    test "is optional, and `__decision__/0` holds it or nil" do
      assert %{activation: nil} = compile("").__decision__()

      assert %{activation: [types: ["Elixir.On"], tags: ["feature:x"]]} =
               compile(~S|, activation: [types: ["Elixir.On"], tags: ["feature:x"]]|).__decision__()
    end

    test "refuses anything else" do
      long = String.duplicate("a", 513)

      for activation <- [
            "true",
            "nil",
            "[]",
            ~s([types: ["Elixir.On"]]),
            ~s([tags: ["feature:x"]]),
            ~s([tags: ["feature:x"], types: ["Elixir.On"]]),
            ~s([types: [], tags: ["feature:x"]]),
            ~s([types: [""], tags: ["feature:x"]]),
            ~s([types: "Elixir.On", tags: ["feature:x"]]),
            ~s([types: ["Elixir.On"], tags: []]),
            ~s([types: ["Elixir.On"], tags: [""]]),
            ~s([types: ["Elixir.On"], tags: [:feature]]),
            ~s([types: ["Elixir.On"], tags: ["#{long}"]]),
            ~s([types: ["Elixir.On"], tags: ["feature:x"], scope: ["s"]])
          ] do
        assert_raise ArgumentError, ~r/invalid `activation`/, fn ->
          compile(", activation: #{activation}")
        end
      end
    end

    test "cannot be a replay item" do
      assert_raise ArgumentError, ~r/`replay:` in `activation:`/, fn ->
        compile(~S|, activation: [types: ["Elixir.On"], tags: ["feature:x"], replay: true]|)
      end
    end
  end

  describe "`command_window_ms/0`" do
    test "is required" do
      assert_raise ArgumentError, ~r/does not define `command_window_ms\/0`/, fn ->
        source(", create: false", "")
      end
    end

    test "is required under the compiler too" do
      name = "Decree.Decision.UseTest.Windowless#{System.unique_integer([:positive])}"

      capture_io(:stderr, fn ->
        assert {_dir, {:error, [%{message: message}], _warnings}} =
                 build(name, hooked(name, "", ""))

        assert message =~ "#{name} uses Decree.Decision and does not define `command_window_ms/0`"
      end)
    end

    test "may come from a later `use`'s `@before_compile`" do
      name = "Decree.Decision.UseTest.HookedWindow#{System.unique_integer([:positive])}"

      Code.eval_string(hooked(name, "def command_window_ms, do: 1", ""))

      decision = Module.concat([name])

      assert %{create: false} = decision.__decision__()
      assert decision.command_window_ms() == 1
    end
  end

  describe "the fold" do
    # A decision the build takes but for its fold, which `evolve` defines.
    defp folding(evolve, query \\ "def query(_command, _context), do: []") do
      name = "Decree.Decision.UseTest.Folding#{System.unique_integer([:positive])}"

      Code.eval_string("""
      defmodule #{name} do
        use Decree.Decision, create: false

        def command_window_ms, do: 1
        #{query}
        def initial_state, do: nil
        def decide(_state, _command), do: nil

        #{evolve}
      end
      """)

      Module.concat([name])
    end

    test "is `evolve/2` or `evolve/3`, and `__decision__/0` says which" do
      assert %{evolve_keys?: false} =
               folding("def evolve(state, _event), do: state").__decision__()

      decision = folding("def evolve(state, _event, _matched_keys), do: state")

      assert %{evolve_keys?: true} = decision.__decision__()
      assert decision.evolve(:state, :event, [:key]) == :state
    end

    # A fold the build warns of, built where its warning is captured: `{decision, stderr}`.
    defp folding_warned(evolve, query \\ "def query(_command, _context), do: []") do
      with_io(:stderr, fn -> folding(evolve, query) end)
    end

    @keyed_query ~S|def query(_command, _context), do: [[types: ["Elixir.T"], tags: ["t:1"], key: :k]]|

    # A keyed item, sent through the dispatch with no store: the parse refuses it before any read.
    defp keyed_dispatch(decision) do
      claim_id = UUID.uuid4()
      command = %Claim{command_id: UUID.uuid4(), claim_id: claim_id, scope: "s"}

      context = %ExecutionContext{
        command: command,
        identity: :claim_id,
        aggregate_identity: claim_id,
        metadata: %{}
      }

      Dispatch.execute(App, decision, "fold-" <> claim_id, "fold-", context)
    end

    test "warns with both, folds with `evolve/2`, and refuses a keyed item" do
      {decision, stderr} =
        folding_warned(
          """
          def evolve(state, _event), do: state
          def evolve(state, _event, _matched_keys), do: state
          """,
          @keyed_query
        )

      assert stderr =~ "defines both `evolve/2` and `evolve/3`"
      assert stderr =~ "folds with `evolve/2`"
      assert %{evolve_keys?: false} = decision.__decision__()
      assert {:error, :invalid_query} = keyed_dispatch(decision)
    end

    test "warns with neither, and folds with `evolve/2`, which is not there" do
      {decision, stderr} = folding_warned("")

      assert stderr =~ "defines neither `evolve/2` nor `evolve/3`"
      assert %{evolve_keys?: false} = decision.__decision__()
      refute function_exported?(decision, :evolve, 2)
    end

    test "warns of an `evolve/3` whose keys have a default, which defines both" do
      {decision, stderr} =
        folding_warned(
          "def evolve(state, _event, _matched_keys \\\\ []), do: state",
          @keyed_query
        )

      assert stderr =~ "defines both `evolve/2` and `evolve/3`"
      assert %{evolve_keys?: false} = decision.__decision__()
      assert {:error, :invalid_query} = keyed_dispatch(decision)
    end

    # Elixir warns of a private function named as a callback, which is its own say, not the build
    # check's: the module still builds.
    test "counts a public function only, so a private helper of the other arity builds" do
      capture_io(:stderr, fn ->
        assert %{evolve_keys?: false} =
                 folding("""
                 def evolve(state, event), do: evolve(state, event, [])
                 defp evolve(state, _event, _keys), do: state
                 """).__decision__()

        assert %{evolve_keys?: true} =
                 folding("""
                 def evolve(state, event, _matched_keys), do: evolve(state, event)
                 defp evolve(state, _event), do: state
                 """).__decision__()
      end)

      {decision, stderr} = folding_warned("defp evolve(state, _event), do: state")

      assert stderr =~ "defines neither `evolve/2` nor `evolve/3`"
      assert %{evolve_keys?: false} = decision.__decision__()
    end

    test "warns under the compiler too, where the module is not loaded yet" do
      name = "Decree.Decision.UseTest.CompiledFold#{System.unique_integer([:positive])}"

      source = """
      defmodule #{name} do
        use Decree.Decision, create: false

        def command_window_ms, do: 1
        def query(_command, _context), do: []
        def initial_state, do: nil
        def evolve(state, _event), do: state
        def evolve(state, _event, _matched_keys), do: state
        def decide(_state, _command), do: nil
      end
      """

      capture_io(:stderr, fn ->
        assert {_dir, {:ok, _modules, %{compile_warnings: warnings}}} = build(name, source)

        assert Enum.any?(warnings, &(&1.message =~ "defines both `evolve/2` and `evolve/3`"))
      end)
    end

    # A fold a `use` after `use Decree.Decision` defines in its own `@before_compile`, which runs
    # after decree's: `{decision, stderr}`. `written` is what the module body defines itself.
    # The capture is shared with every async test writing to stderr meanwhile (a neighbour's
    # compile warnings included), so a test reads in it only what names its own module.
    defp injecting_fold(injected, written) do
      name = "Decree.Decision.UseTest.Injected#{System.unique_integer([:positive])}"

      with_io(:stderr, fn ->
        Code.eval_string("""
        defmodule #{name}.Fold do
          defmacro __using__(_opts) do
            quote do
              @before_compile #{name}.Fold
            end
          end

          defmacro __before_compile__(_env) do
            quote do
              #{injected}
            end
          end
        end

        defmodule #{name} do
          use Decree.Decision, create: false
          use #{name}.Fold

          def command_window_ms, do: 1
          #{@keyed_query}
          def initial_state, do: []
          def decide(state, _command), do: {:error, {:folded, state}}
          #{written}
        end
        """)

        Module.concat([name])
      end)
    end

    defp claim do
      %Claim{command_id: UUID.uuid4(), claim_id: UUID.uuid4(), scope: "s"}
    end

    test "is read off the final module: a later hook's lone `evolve/3` keys the items" do
      {decision, stderr} =
        injecting_fold("def evolve(state, _event, keys), do: state ++ keys", "")

      refute stderr =~ inspect(decision)
      assert %{evolve_keys?: true} = decision.__decision__()

      assert {:error, {:folded, [:k]}} =
               Assertions.decision_result(decision, [{:event, [:k]}], claim())

      capture_log(fn -> refute keyed_dispatch(decision) == {:error, :invalid_query} end)
    end

    test "is read off the final module: a later hook's `evolve/3` beside `evolve/2` warns" do
      {decision, stderr} =
        injecting_fold(
          "def evolve(state, _event, keys), do: state ++ keys",
          "def evolve(state, event), do: state ++ [event]"
        )

      assert stderr =~ "defines both `evolve/2` and `evolve/3`"
      assert %{evolve_keys?: false} = decision.__decision__()

      assert {:error, {:folded, [:event]}} =
               Assertions.decision_result(decision, [:event], claim())

      assert {:error, :invalid_query} = keyed_dispatch(decision)
    end

    test "is read off the final module: a later hook's lone `evolve/2` folds with no warning" do
      {decision, stderr} = injecting_fold("def evolve(state, event), do: state ++ [event]", "")

      refute stderr =~ inspect(decision)
      assert %{evolve_keys?: false} = decision.__decision__()

      assert {:error, {:folded, [:event]}} =
               Assertions.decision_result(decision, [:event], claim())

      assert {:error, :invalid_query} = keyed_dispatch(decision)
    end

    test "is either callback, each optional" do
      optional = Decree.Decision.behaviour_info(:optional_callbacks)

      assert {:evolve, 2} in optional
      assert {:evolve, 3} in optional
    end
  end

  describe "optional callbacks" do
    test "`admit/2` defaults to `:ok` and can be overridden" do
      assert compile("").admit(:state, :command) == :ok

      assert compile("", "def admit(_state, _command), do: {:error, :no}").admit(:s, :c) ==
               {:error, :no}
    end

    test "`scope_tags/1` defaults to `[]` and can be overridden" do
      assert compile("").scope_tags(:command) == []

      decision = compile("", ~S|def scope_tags(_command), do: ["a:b"]|)

      assert decision.scope_tags(:command) == ["a:b"]
    end

    test "`followup_query/3` is noticed when it is defined" do
      assert %{followup_query?: false} = compile("").__decision__()

      assert %{followup_query?: true} =
               compile("", "def followup_query(_c, _t, _e), do: []").__decision__()
    end

    test "`index_families/0` is read when it is defined" do
      assert %{index_families: families} = compile("").__decision__()
      assert families == %{}

      assert %{index_families: %{"email" => :digest}} =
               compile("", ~s(def index_families, do: %{"email" => :digest})).__decision__()
    end

    test "`index_families/0` a later `use` injects is read" do
      name = "Decree.Decision.UseTest.Injected#{System.unique_integer([:positive])}"
      decision = Module.concat([name])

      assert {dir, {:ok, _modules, _warnings}} =
               build(name, injecting(name, ~s(%{"email" => :digest})))

      assert {:module, ^decision} = :code.load_abs(~c"#{Path.join(dir, "Elixir." <> name)}")

      on_exit(fn ->
        :code.purge(decision)
        :code.delete(decision)
      end)

      assert %{index_families: %{"email" => :digest}} = decision.__decision__()
    end
  end

  describe "a bad `index_families/0`" do
    for {name, answer} <- [
          {"an atom key", ~s(%{email: :digest})},
          {"an empty-string key", ~s(%{"" => :digest})},
          {"a key with a colon", ~s(%{"email:x" => :digest})},
          {"an unknown family", ~s(%{"email" => :digests})},
          {"a map that is good but for one family", ~s(%{"a" => :digest, "b" => :plan})},
          {"something other than a map", ~s([{"email", :digest}])},
          {"nil", ~s(nil)}
        ] do
      test "fails the build for #{name}" do
        body = "def index_families, do: #{unquote(answer)}"

        assert_raise ArgumentError, ~r/UseTest\.Fixture\d+ has an invalid `index_families/, fn ->
          compile("", body)
        end
      end
    end

    for kind <- ~w(command command_kind correlation tag_index tag_index_state),
        family <- [":digest", ":plain"] do
      test "fails the build listing `#{kind}` as #{family}" do
        body = ~s(def index_families, do: %{"#{unquote(kind)}" => #{unquote(family)}})

        assert_raise ArgumentError, ~r/lists `#{unquote(kind)}` in `index_families\/0`/, fn ->
          compile("", body)
        end
      end
    end

    test "fails the build when the callback raises" do
      assert_raise RuntimeError, "no families", fn ->
        compile("", ~s[def index_families, do: raise("no families")])
      end
    end

    test "fails under the compiler too, where the module is not loaded yet" do
      name = "Decree.Decision.UseTest.Compiled#{System.unique_integer([:positive])}"

      source = """
      defmodule #{name} do
        use Decree.Decision, create: false

        def command_window_ms, do: 1
        def query(_command, _context), do: []
        def initial_state, do: nil
        def evolve(state, _event), do: state
        def decide(_state, _command), do: nil
        def index_families, do: %{email: :digest}
      end
      """

      capture_io(:stderr, fn ->
        assert {_dir, {:error, [%{message: message}], _warnings}} = build(name, source)

        assert message =~ "#{name} has an invalid `index_families/0`"
      end)
    end

    test "fails the build when a later `use` injects it" do
      name = "Decree.Decision.UseTest.Injected#{System.unique_integer([:positive])}"

      capture_io(:stderr, fn ->
        assert {_dir, {:error, [%{message: message}], _warnings}} =
                 build(name, injecting(name, "%{email: :digest}"))

        assert message =~ "#{name} has an invalid `index_families/0`"
      end)
    end

    test "fails the build when it is a `defp`, and writes no module" do
      name = "Decree.Decision.UseTest.Private#{System.unique_integer([:positive])}"

      capture_io(:stderr, fn ->
        assert {dir, {:error, errors, _warnings}} = build(name, declaring(name, "defp"))

        assert Enum.any?(
                 errors,
                 &(&1.message =~ "index_families/0" and &1.message =~ ~r/\bdefp\b/)
               )

        assert File.ls!(dir) == ["decision.ex"]
      end)
    end

    test "the same module with a `def` builds, so it is the `defp` that fails" do
      name = "Decree.Decision.UseTest.Public#{System.unique_integer([:positive])}"

      assert {dir, {:ok, _modules, _warnings}} = build(name, declaring(name, "def"))
      assert "Elixir.#{name}.beam" in File.ls!(dir)
    end

    test "a valid map compiles" do
      body = ~s(def index_families, do: %{"email" => :digest, "label" => :plain})

      assert %{index_families: %{"email" => :digest, "label" => :plain}} =
               compile("", body).__decision__()
    end

    test "an empty map compiles" do
      assert %{index_families: families} =
               compile("", "def index_families, do: %{}").__decision__()

      assert families == %{}
    end
  end

  describe "a decision reacts to no event" do
    test "defining `handle/2` fails to compile" do
      assert_raise ArgumentError, ~r/reacts to no event/, fn ->
        compile("", "def handle(_event, _metadata), do: :ok")
      end
    end

    test "declaring `Decree.Event.Handler` fails to compile" do
      assert_raise ArgumentError, ~r/reacts to no event/, fn ->
        compile("", "@behaviour Decree.Event.Handler")
      end
    end

    # Each built before the check read the final module, so each keeps building, with a warning.
    test "`handle/2` from a later `use`'s `@before_compile` builds with a warning" do
      warnings = build_hooked("HookedHandle", "def handle(_event, _metadata), do: :ok")

      assert Enum.any?(warnings, &(&1 =~ "uses Decree.Decision and handles events"))
    end

    test "`Decree.Event.Handler` from a later `use`'s `@before_compile` builds with a warning" do
      warnings = build_hooked("HookedBehaviour", "@behaviour Decree.Event.Handler")

      assert Enum.any?(warnings, &(&1 =~ "uses Decree.Decision and handles events"))
    end

    test "no module of decree is a process manager" do
      {:ok, modules} = :application.get_key(:decree, :modules)

      names =
        modules
        |> Enum.map(&inspect/1)
        |> Enum.filter(&(&1 =~ ~r/process_?manager|saga/i))

      assert names == []
    end

    test "a decision's callbacks take no event to react to and no subscription" do
      callbacks = Decree.Decision.behaviour_info(:callbacks)

      assert Enum.sort(callbacks) == [
               admit: 2,
               command_window_ms: 0,
               decide: 2,
               evolve: 2,
               evolve: 3,
               followup_query: 3,
               index_families: 0,
               initial_state: 0,
               query: 2,
               scope_tags: 1
             ]
    end
  end
end
