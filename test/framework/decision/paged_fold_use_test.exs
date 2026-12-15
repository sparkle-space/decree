defmodule Decree.Decision.PagedFoldUseTest do
  # `use Decree.Decision, paged_fold: true` and what the build refuses with it. Every module
  # here is built at run time, so this file compiles against a decree with no such option.
  use ExUnit.Case, async: true

  import Decree.BuildFixture, only: [build: 2]
  import ExUnit.CaptureIO

  defp name(label),
    do: "Decree.Decision.PagedFoldUseTest.#{label}#{System.unique_integer([:positive])}"

  defp decision(name, opts, body \\ "") do
    """
    defmodule #{name} do
      use Decree.Decision, create: false#{opts}

      def command_window_ms, do: 1
      def query(_command, _context), do: []
      def initial_state, do: nil
      def evolve(state, _event), do: state
      def decide(_state, _command), do: nil

      #{body}
    end
    """
  end

  # A decision that adopts `Decree.PersonalFields.Aggregate` with `fold` as its `@personal_fold`.
  defp personal(name, fold) do
    decision(name, ", paged_fold: true", """
    use Decree.PersonalFields.Aggregate

    @personal_fold #{fold}
    """)
  end

  # A `use` after `use Decree.Decision` whose `@before_compile`, run after decree's, defines
  # `followup_query/3`.
  defp hooked_followup(name) do
    """
    defmodule #{name}.Hook do
      defmacro __using__(_opts) do
        quote do
          @before_compile #{name}.Hook
        end
      end

      defmacro __before_compile__(_env) do
        quote do
          def followup_query(_command, _context, _events), do: []
        end
      end
    end

    #{decision(name, ", paged_fold: true", "use #{name}.Hook")}
    """
  end

  # The one error the build answers for `source`, built as `mix compile` builds it.
  defp build_error(name, source) do
    capture_io(:stderr, fn ->
      send(self(), {:built, build(name, source)})
    end)

    assert_received {:built, {_dir, {:error, [%{message: message} | _], _warnings}}}

    message
  end

  defp built(name, source) do
    capture_io(:stderr, fn -> send(self(), {:built, build(name, source)}) end)

    assert_received {:built, {_dir, {:ok, _modules, _warnings}}}

    :ok
  end

  describe "`paged_fold:`" do
    test "is false by default, and true when asked" do
      off = name("Off")
      on = name("On")

      Code.eval_string(decision(off, ""))
      Code.eval_string(decision(on, ", paged_fold: true"))

      assert %{paged_fold: false} = Module.concat([off]).__decision__()
      assert %{paged_fold: true} = Module.concat([on]).__decision__()
    end

    test "takes `false`" do
      off = name("False")

      Code.eval_string(decision(off, ", paged_fold: false"))

      assert %{paged_fold: false} = Module.concat([off]).__decision__()
    end

    test "is a boolean, or the build fails" do
      for value <- ["nil", ":yes", ~s("true"), "1", "[]"] do
        assert_raise ArgumentError, ~r/invalid `paged_fold`: .*expected a boolean/, fn ->
          Code.eval_string(decision(name("Invalid"), ", paged_fold: #{value}"))
        end
      end
    end
  end

  describe "the build refuses `paged_fold: true`" do
    test "on a decision whose fold decrypts: its `@personal_fold` lists an event" do
      name = name("Decrypting")

      message =
        build_error(name, personal(name, "[Decree.PersonalFields.Fixtures.Events.Registered]"))

      assert message =~ "#{name} has `paged_fold: true` and its fold decrypts"
      assert message =~ "one pool connection"
    end

    test "on a decision with `followup_query/3`" do
      name = name("Followup")

      message =
        build_error(
          name,
          decision(name, ", paged_fold: true", "def followup_query(_c, _t, _events), do: []")
        )

      assert message =~ "#{name} has `paged_fold: true` and defines `followup_query/3`"
    end

    test "on a decision whose `followup_query/3` a later `@before_compile` defines" do
      name = name("HookedFollowup")

      message = build_error(name, hooked_followup(name))

      assert message =~ "#{name} has `paged_fold: true` and defines `followup_query/3`"
    end
  end

  describe "the build takes `paged_fold: true`" do
    test "on a decision that adopts personal fields with an empty `@personal_fold`" do
      name = name("NoneListed")

      assert :ok = built(name, personal(name, "[]"))
    end

    test "on a decision with `followup_query/3` when it is false" do
      name = name("FollowupOff")

      assert :ok =
               built(
                 name,
                 decision(name, ", paged_fold: false", "def followup_query(_c, _t, _e), do: []")
               )
    end
  end

  describe "a rule" do
    test "refuses `paged_fold:` as an unknown option" do
      for value <- ["true", "false"] do
        assert_raise ArgumentError, ~r/unknown option: :paged_fold/, fn ->
          Code.eval_string("""
          defmodule #{name("Rule")} do
            use Decree.Decision.Rule, paged_fold: #{value}

            def query(_command, _context), do: []
          end
          """)
        end
      end
    end
  end
end
