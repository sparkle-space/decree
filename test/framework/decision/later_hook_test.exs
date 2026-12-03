defmodule Decree.Decision.LaterHookTest do
  use Decree.DecisionStoreCase

  import ExUnit.CaptureLog

  # A `use` after `use Decree.Decision`, whose `@before_compile` runs after decree's and defines
  # the second read.
  defmodule Followup do
    defmacro __using__(_opts) do
      quote do
        @before_compile Decree.Decision.LaterHookTest.Followup
      end
    end

    defmacro __before_compile__(_env) do
      quote do
        def followup_query(_command, _context, _events), do: {:error, :followup_ran}
      end
    end
  end

  defmodule HookedDecision do
    use Decree.Decision, create: false
    use Decree.Decision.LaterHookTest.Followup

    def command_window_ms, do: Decree.DecisionFixtures.command_window_ms()

    def query(%Scripted{scope: scope}, _context) do
      [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> scope]]]
    end

    def initial_state, do: nil
    def evolve(state, _event), do: state
    def decide(_state, _command), do: {:error, :decided}
  end

  defmodule HookedRouter do
    use Decree.Commands.Router

    decide(Scripted, to: HookedDecision, identity: :claim_id, identity_prefix: "scripted-")
  end

  test "a later hook's `followup_query/3` counts as one written in the module" do
    assert %{followup_query?: true} = HookedDecision.__decision__()
  end

  test "a later hook's `followup_query/3` is the decision's second read" do
    command = scripted()

    capture_log(fn ->
      assert {:error, :followup_ran} = HookedRouter.dispatch(command, application: App)
    end)

    assert stored("scripted-" <> command.claim_id) == []
  end
end
