defmodule Decree.Decision.RuleLaterHookTest do
  use Decree.RuleCase

  import ExUnit.CaptureLog

  # A `use` after `use Decree.Decision.Rule`, whose `@before_compile` runs after decree's and
  # defines the second read.
  defmodule Followup do
    defmacro __using__(_opts) do
      quote do
        @before_compile Decree.Decision.RuleLaterHookTest.Followup
      end
    end

    defmacro __before_compile__(_env) do
      quote do
        def followup_query(_command, _context, _events), do: {:error, :followup_ran}
      end
    end
  end

  defmodule HookedRule do
    use Decree.Decision.Rule
    use Decree.Decision.RuleLaterHookTest.Followup

    def query(%Ruled{scope: scope}, _context) do
      [[types: [Atom.to_string(Read)], tags: ["scope:" <> scope]]]
    end
  end

  defmodule HookedRouter do
    use Decree.Commands.Router

    identify RuledAggregate, by: :id, prefix: "ruled-"

    dispatch Ruled, to: RuledAggregate, rule: HookedRule
  end

  test "a later hook's `followup_query/3` counts as one written in the module" do
    assert %{followup_query?: true} = HookedRule.__rule__()
  end

  test "a later hook's `followup_query/3` is the rule's second read" do
    command = ruled()

    capture_log(fn ->
      assert {:error, :followup_ran} = HookedRouter.dispatch(command, application: App)
    end)

    assert stored(ruled_stream(command), App) == []
  end
end
