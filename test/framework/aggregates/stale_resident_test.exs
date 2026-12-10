defmodule Decree.Aggregates.StaleResidentTest do
  # A resident aggregate that has not seen an event another instance appended is behind the
  # stream. Its next command's append is refused on the expected version; the aggregate
  # folds the events it missed and executes the command again on them. On Postgres, with
  # no mocked store: the instance's notifications listener is held, so the event appended
  # behind the resident reaches it only through that refusal.
  use Decree.PostgresCase

  alias Decree.Aggregates.Aggregate
  alias Decree.EventStore
  alias Decree.EventStore.EventData
  alias Decree.ExampleDomain.{BankAccount, BankApp}
  alias Decree.ExampleDomain.BankAccount.Commands.{DepositMoney, OpenAccount}
  alias Decree.Helpers.CommandAuditMiddleware
  alias Decree.UUID

  @listener Module.concat([BankApp, "FrameworkEventStore", Decree.Store.Notifications.Listener])

  setup do
    start_supervised!(BankApp)
    start_supervised!(CommandAuditMiddleware)

    :ok
  end

  test "a stale resident's append is refused, it folds what it missed, and the command is retried" do
    account_number = UUID.uuid4()

    :ok =
      BankApp.dispatch(%OpenAccount{
        command_id: UUID.uuid4(),
        account_number: account_number,
        initial_balance: 1_000
      })

    assert Aggregate.aggregate_version(BankApp, BankAccount, account_number) == 1

    # Hold the instance's notifications, then append behind the resident, as another
    # instance would.
    listener = Process.whereis(@listener)
    assert is_pid(listener)
    :ok = :sys.suspend(listener)
    on_exit(fn -> if Process.alive?(listener), do: :sys.resume(listener) end)

    :ok =
      EventStore.append_to_stream(BankApp, account_number, 1, [
        %EventData{
          event_type: "Elixir.Decree.ExampleDomain.BankAccount.Events.MoneyDeposited",
          data: %{
            "account_number" => account_number,
            "transfer_uuid" => UUID.uuid4(),
            "amount" => 100,
            "balance" => 1_100
          },
          metadata: %{}
        }
      ])

    # Premise: the resident is behind the stream.
    pid =
      Decree.Registration.whereis_name(
        BankApp,
        Aggregate.name(BankApp, BankAccount, account_number)
      )

    assert %BankAccount{balance: 1_000} = Aggregate.running_state(pid)
    assert Aggregate.aggregate_version(BankApp, BankAccount, account_number) == 1

    # The deposit's execution starts on the stale version. The aggregate retries a refused
    # append inside that one execution, after folding what it missed.
    test_pid = self()
    handler_id = {__MODULE__, account_number}

    :telemetry.attach(
      handler_id,
      [:decree, :aggregate, :execute, :start],
      fn _event, _measurements, metadata, _config ->
        if metadata.aggregate_uuid == account_number,
          do: send(test_pid, {:executed, metadata.aggregate_version})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    assert {:ok, %BankAccount{balance: 1_150}} =
             BankApp.dispatch(
               %DepositMoney{
                 command_id: UUID.uuid4(),
                 account_number: account_number,
                 transfer_uuid: UUID.uuid4(),
                 amount: 50
               },
               returning: :aggregate_state
             )

    assert_received {:executed, 1}
    refute_received {:executed, _version}

    assert Aggregate.aggregate_version(BankApp, BankAccount, account_number) == 3

    assert BankApp
           |> EventStore.stream_forward(account_number)
           |> Enum.map(&{&1.stream_version, Map.get(&1.data, :balance)}) ==
             [{1, nil}, {2, 1_100}, {3, 1_150}]
  end
end
