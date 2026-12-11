defmodule Decree.PublicApiTest do
  # Functions a caller outside decree needs and may rely on, each documented with a spec and
  # its contract pinned here:
  #
  #   * an aggregate's resident process: its registered name (`Aggregate.name/3`), the
  #     registry lookup (`Registration.whereis_name/2`) and its version
  #     (`Aggregate.aggregate_version/3,4`);
  #   * an aggregate's state folded from the store without its process
  #     (`Aggregate.durable_state/3`);
  #   * an aggregate module's own snapshot declaration (`Decree.Aggregate.declared/1`) and
  #     its personal-fields declaration (`Decree.PersonalFields.declared/1`);
  #   * an event handler's subscription name (`Handler.subscription_name/1`), its registered
  #     name (`Handler.name/2,3`), the event types it handles (`Handler.handled_types/1`) and
  #     the shape of its child spec, including
  #     `Decree.Event.Handler.Supervisor` at a concurrency above 1.
  use Decree.PostgresCase

  alias Decree.Aggregates.{Aggregate, AppendItemsHandler, ExampleAggregate}
  alias Decree.Aggregates.Supervisor, as: AggregateSupervisor
  alias Decree.Aggregates.ExampleAggregate.Commands.AppendItems
  alias Decree.Aggregates.ExecutionContext
  alias Decree.DefaultApp
  alias Decree.Event.Handler
  alias Decree.EventStore
  alias Decree.EventStore.EventData
  alias Decree.ExampleDomain.BankAccount
  alias Decree.ExampleDomain.BankAccount.Commands.OpenAccount
  alias Decree.ExampleDomain.BankApp
  alias Decree.Helpers.CommandAuditMiddleware
  alias Decree.{Registration, UUID}

  defmodule Declared do
    use Decree.Aggregate, snapshot: [every: 4, version: 2]
    defstruct [:id]
  end

  defmodule DeclaredDefaultVersion do
    use Decree.Aggregate, snapshot: [every: 7]
    defstruct [:id]
  end

  defmodule NoSnapshot do
    use Decree.Aggregate, command_window: [ms: 1_000]
    defstruct [:id]
    def authorize(_state, _command), do: :ok
  end

  defmodule NotAnAggregate do
    defstruct [:id]
  end

  defmodule OneHandler do
    use Decree.Event.Handler, application: BankApp, name: "PublicApiTest.OneHandler"
  end

  defmodule ModuleNamedHandler do
    use Decree.Event.Handler, application: BankApp, name: __MODULE__
  end

  describe "the public API" do
    for {module, name, arity} <- [
          {Aggregate, :aggregate_version, 4},
          {Aggregate, :name, 3},
          {Aggregate, :durable_state, 3},
          {Registration, :whereis_name, 2},
          {Decree.Aggregate, :declared, 1},
          {Handler, :subscription_name, 1},
          {Handler, :name, 3},
          {Handler, :handled_types, 1},
          {Decree.PersonalFields, :declared, 1},
          {Handler.Supervisor, :start_link, 1},
          {Handler.Supervisor, :child_spec, 1}
        ] do
      test "#{inspect(module)}.#{name}/#{arity} is documented, with a spec" do
        module = unquote(module)
        name = unquote(name)
        arity = unquote(arity)

        assert {:docs_v1, _anno, _lang, _format, moduledoc, _meta, docs} =
                 Code.fetch_docs(module)

        refute moduledoc in [:hidden, :none], "#{inspect(module)}'s moduledoc is hidden"

        assert {_key, _anno, _signature, doc, _meta} =
                 Enum.find(docs, &match?({{:function, ^name, ^arity}, _, _, _, _}, &1)),
               "no doc entry for #{name}/#{arity}"

        assert %{"en" => text} = doc, "#{name}/#{arity} is not documented"
        assert String.trim(text) != ""

        assert {:ok, specs} = Code.Typespec.fetch_specs(module)
        assert List.keymember?(specs, {name, arity}, 0), "no @spec for #{name}/#{arity}"
      end
    end

    for {module, name, arity} <- [{Aggregate, :aggregate_version, 3}, {Handler, :name, 2}] do
      test "#{inspect(module)}.#{name}/#{arity}, an arity with a default, is exported, with a spec" do
        module = unquote(module)
        name = unquote(name)
        arity = unquote(arity)

        assert function_exported?(module, name, arity)

        assert {:ok, specs} = Code.Typespec.fetch_specs(module)
        assert List.keymember?(specs, {name, arity}, 0), "no @spec for #{name}/#{arity}"
      end
    end

    test "Handler.parse_name/1 still answers, as subscription_name/1 does" do
      for name <- ["foo", "", nil, :foo, ModuleNamedHandler, {:foo, :bar}] do
        assert Handler.parse_name(name) == Handler.subscription_name(name)
      end
    end
  end

  describe "Handler.subscription_name/1" do
    doctest Handler, only: [subscription_name: 1]

    test "is the name the handler's subscription row is keyed by" do
      assert %{start: {OneHandler, :start_link, [opts]}} = OneHandler.child_spec([])
      assert Handler.subscription_name(Keyword.fetch!(opts, :name)) == "PublicApiTest.OneHandler"

      assert %{start: {ModuleNamedHandler, :start_link, [opts]}} =
               ModuleNamedHandler.child_spec([])

      assert Handler.subscription_name(Keyword.fetch!(opts, :name)) ==
               "Decree.PublicApiTest.ModuleNamedHandler"
    end
  end

  describe "a handler's child spec" do
    test "at concurrency 1 starts the handler module itself" do
      assert %{start: {OneHandler, :start_link, [opts]}, type: :worker} =
               OneHandler.child_spec([])

      assert Keyword.fetch!(opts, :name) == "PublicApiTest.OneHandler"
    end

    test "above concurrency 1 starts Decree.Event.Handler.Supervisor, naming the module" do
      assert %{start: {Handler.Supervisor, :start_link, [opts]}, type: :supervisor} =
               OneHandler.child_spec(concurrency: 2)

      assert Keyword.fetch!(opts, :module) == OneHandler
      assert Keyword.fetch!(opts, :concurrency) == 2
      assert Keyword.fetch!(opts, :name) == "PublicApiTest.OneHandler"
    end
  end

  describe "with BankApp running" do
    setup do
      start_supervised!(BankApp)
      start_supervised!(CommandAuditMiddleware)
      :ok
    end

    test "Handler.name/2 is the name a running handler is registered under" do
      pid = start_supervised!(OneHandler)

      assert Registration.whereis_name(BankApp, Handler.name(BankApp, "PublicApiTest.OneHandler")) ==
               pid

      assert Registration.whereis_name(BankApp, Handler.name(BankApp, "no such handler")) ==
               :undefined
    end

    test "Handler.name/3 names each instance of a supervised handler by its index" do
      supervisor = start_supervised!(OneHandler.child_spec(concurrency: 2))

      instances =
        for {_id, pid, :worker, [OneHandler]} <- Supervisor.which_children(supervisor),
            do: pid

      assert length(instances) == 2

      for index <- [0, 1] do
        pid =
          Registration.whereis_name(
            BankApp,
            Handler.name(BankApp, "PublicApiTest.OneHandler", index)
          )

        assert pid in instances
      end
    end

    test "Aggregate.name/3 is the name a resident aggregate is registered under" do
      account_number = open_account()

      assert is_pid(
               Registration.whereis_name(
                 BankApp,
                 Aggregate.name(BankApp, BankAccount, account_number)
               )
             )

      :ok = Aggregate.shutdown(BankApp, BankAccount, account_number)

      assert Registration.whereis_name(
               BankApp,
               Aggregate.name(BankApp, BankAccount, account_number)
             ) ==
               :undefined
    end

    test "Aggregate.durable_state/3 answers {:error, :unknown_event_type} for a stream it " <>
           "cannot fold" do
      account_number = open_account()
      :ok = Aggregate.shutdown(BankApp, BankAccount, account_number)

      :ok =
        EventStore.append_to_stream(BankApp, account_number, 1, [
          %EventData{
            event_type: "Elixir.Decree.PublicApiTest.NotYetReleasedEvent",
            data: %{"account_number" => account_number},
            metadata: %{}
          }
        ])

      assert Aggregate.durable_state(BankApp, BankAccount, account_number) ==
               {:error, :unknown_event_type}
    end
  end

  describe "with DefaultApp snapshotting ExampleAggregate every 10 events" do
    setup do
      start_supervised!({DefaultApp, snapshotting: %{ExampleAggregate => [snapshot_every: 10]}})
      :ok
    end

    test "Aggregate.aggregate_version/3 is the resident process's version" do
      uuid = UUID.uuid4()
      append_items(uuid, 3)

      assert Aggregate.aggregate_version(DefaultApp, ExampleAggregate, uuid) == 3
      assert Aggregate.aggregate_version(DefaultApp, ExampleAggregate, uuid, 1_000) == 3
    end

    test "Aggregate.aggregate_version/3 exits when no process runs, and starts none" do
      uuid = UUID.uuid4()

      assert {:noproc, {GenServer, :call, _args}} =
               catch_exit(Aggregate.aggregate_version(DefaultApp, ExampleAggregate, uuid))

      assert Registration.whereis_name(
               DefaultApp,
               Aggregate.name(DefaultApp, ExampleAggregate, uuid)
             ) ==
               :undefined
    end

    for {label, count} <- [
          {"from events alone", 9},
          {"from its snapshot", 10},
          {"from its snapshot and the events after it", 11}
        ] do
      test "Aggregate.durable_state/3 folds the stored state #{label}" do
        uuid = UUID.uuid4()
        count = unquote(count)
        append_items(uuid, count)
        :ok = Aggregate.shutdown(DefaultApp, ExampleAggregate, uuid)

        assert Aggregate.durable_state(DefaultApp, ExampleAggregate, uuid) ==
                 {:ok, count, %ExampleAggregate{items: Enum.to_list(1..count), last_index: count}}

        # It folds in the caller: no aggregate process is started.
        assert Registration.whereis_name(
                 DefaultApp,
                 Aggregate.name(DefaultApp, ExampleAggregate, uuid)
               ) == :undefined
      end
    end

    test "Aggregate.durable_state/3 answers version 0 and the empty struct for a stream " <>
           "with no events" do
      assert Aggregate.durable_state(DefaultApp, ExampleAggregate, UUID.uuid4()) ==
               {:ok, 0, %ExampleAggregate{}}
    end

    test "Aggregate.durable_state/3 answers the state the resident process holds" do
      uuid = UUID.uuid4()
      append_items(uuid, 12)

      resident = Aggregate.aggregate_state(DefaultApp, ExampleAggregate, uuid)
      assert {:ok, 12, ^resident} = Aggregate.durable_state(DefaultApp, ExampleAggregate, uuid)
    end
  end

  describe "Decree.Aggregate.declared/1" do
    test "answers the snapshot options the module's definition declares" do
      assert Decree.Aggregate.declared(Declared) == [snapshot_every: 4, snapshot_version: 2]

      assert Decree.Aggregate.declared(DeclaredDefaultVersion) ==
               [snapshot_every: 7, snapshot_version: 1]
    end

    test "answers nil for a module that declares none or does not use Decree.Aggregate" do
      assert Decree.Aggregate.declared(NoSnapshot) == nil
      assert Decree.Aggregate.declared(NotAnAggregate) == nil
      assert Decree.Aggregate.declared(Decree.PublicApiTest.NoSuchModule) == nil
    end

    test "reads no application config" do
      # No application is running here, so snapshot_options/2 would have no config to read.
      assert Decree.Aggregate.declared(Declared) == [snapshot_every: 4, snapshot_version: 2]
    end
  end

  defp open_account do
    account_number = UUID.uuid4()

    :ok =
      BankApp.dispatch(%OpenAccount{
        command_id: UUID.uuid4(),
        account_number: account_number,
        initial_balance: 1_000
      })

    account_number
  end

  defp append_items(uuid, count) do
    context = %ExecutionContext{
      command: %AppendItems{count: count},
      handler: AppendItemsHandler,
      function: :handle
    }

    {:ok, ^uuid} = AggregateSupervisor.open_aggregate(DefaultApp, ExampleAggregate, uuid)

    {:ok, _version, _events, _state} =
      Aggregate.execute(DefaultApp, ExampleAggregate, uuid, context)
  end
end
