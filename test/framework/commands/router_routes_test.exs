defmodule Decree.Commands.RouterRoutesTest do
  # `Decree.Commands.Router.routes/1`: a router's, a composite router's or an application's
  # route table, as a dispatch resolves it.
  use ExUnit.Case, async: true

  alias Decree.Commands.{Route, Router}
  alias Decree.DecisionFixtures.{ParityAggregate, ParityAggregateCommand, ParityCommand}
  alias Decree.DecisionFixtures.{ParityDecision, ParityRouter}
  alias Decree.ExampleDomain.{BankAccount, BankApp, BankRouter, MoneyTransfer}
  alias Decree.ExampleDomain.BankAccount.Commands.{CloseAccount, DepositMoney, OpenAccount}
  alias Decree.ExampleDomain.BankAccount.Commands.WithdrawMoney
  alias Decree.ExampleDomain.MoneyTransfer.Commands.TransferMoney
  alias Decree.ExampleDomain.{OpenAccountHandler, TransferMoneyHandler}
  alias Decree.RuleFixtures

  defp by_command(routes), do: Map.new(routes, &{&1.command, &1})

  # Built at run time, so this file compiles before `Decree.Commands.Route` exists.
  defp route(fields), do: struct!(Route, fields)

  test "a router answers one route per registered command, `identify` applied" do
    routes = Router.routes(BankRouter)

    assert Enum.all?(routes, &(&1.__struct__ == Route))

    assert Enum.sort(Enum.map(routes, & &1.command)) ==
             Enum.sort([OpenAccount, DepositMoney, WithdrawMoney, CloseAccount, TransferMoney])

    routes = by_command(routes)

    assert routes[OpenAccount] ==
             route(
               command: OpenAccount,
               aggregate: BankAccount,
               decision: nil,
               handler: OpenAccountHandler,
               function: :handle,
               rule: nil,
               identity: :account_number,
               identity_prefix: nil,
               identity_opaque: true,
               stream_tag: nil
             )

    assert %{
             aggregate: MoneyTransfer,
             handler: TransferMoneyHandler,
             identity: :transfer_uuid,
             identity_opaque: false
           } = routes[TransferMoney]
  end

  test "a route to the aggregate itself and a decision route" do
    routes = ParityRouter |> Router.routes() |> by_command()

    assert routes[ParityAggregateCommand] ==
             route(
               command: ParityAggregateCommand,
               aggregate: ParityAggregate,
               decision: nil,
               handler: ParityAggregate,
               function: :execute,
               rule: nil,
               identity: :id,
               identity_prefix: "parity-aggregate-",
               identity_opaque: false,
               stream_tag: nil
             )

    assert routes[ParityCommand] ==
             route(
               command: ParityCommand,
               aggregate: nil,
               decision: ParityDecision,
               handler: ParityDecision,
               function: :decide,
               rule: nil,
               identity: :id,
               identity_prefix: "parity-decision-",
               identity_opaque: false,
               stream_tag: nil
             )
  end

  test "a route's rule" do
    routes = RuleFixtures.Router |> Router.routes() |> by_command()

    assert %{aggregate: RuleFixtures.User, rule: RuleFixtures.EmailRule} =
             routes[RuleFixtures.RegisterUser]
  end

  test "an application, a composite router, answers its routers' routes" do
    assert Enum.sort_by(Router.routes(BankApp), & &1.command) ==
             Enum.sort_by(Router.routes(BankRouter), & &1.command)
  end

  test "a router may define and call a routes/1 of its own" do
    # `use Decree.Commands.Router` imports the router macros; `routes/1` must not be
    # imported with them, or a local `routes/1` called unqualified no longer compiles.
    module = Module.concat([__MODULE__, "OwnRoutes#{System.unique_integer([:positive])}"])

    Code.eval_string("""
    defmodule #{inspect(module)} do
      use Decree.Commands.Router

      def routes(prefix), do: prefix <> "-routes"
      def call_routes, do: routes("own")
    end
    """)

    assert module.call_routes() == "own-routes"
  end

  test "a module that is not a router is refused" do
    for module <- [BankAccount, Decree.Commands.RouterRoutesTest.NotLoaded] do
      assert_raise ArgumentError, ~r/is not a router/, fn -> Router.routes(module) end
    end

    assert_raise ArgumentError, ~r/expected a router module/, fn -> Router.routes("x") end
  end
end
