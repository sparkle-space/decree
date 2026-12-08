defmodule Decree.AggregateControlApiTest do
  # Public API for driving an aggregate's process and its snapshots from outside decree, each
  # function documented with a spec and its contract pinned here:
  #
  #   * stopping an aggregate's running process (`Aggregate.shutdown/3`);
  #   * reading the state a running aggregate process holds, given its pid
  #     (`Aggregate.running_state/1,2`);
  #   * reading and recording an aggregate's snapshot row (`Decree.Snapshotting`: `new/3`,
  #     `read_snapshot/1`, `take_snapshot/3`).
  use Decree.PostgresCase

  alias Decree.Aggregates.{Aggregate, AppendItemsHandler, ExampleAggregate}
  alias Decree.Aggregates.Supervisor, as: AggregateSupervisor
  alias Decree.Aggregates.ExampleAggregate.Commands.AppendItems
  alias Decree.Aggregates.ExecutionContext
  alias Decree.DefaultApp
  alias Decree.EventStore.SnapshotData
  alias Decree.{Registration, Snapshotting, UUID}

  describe "the public API" do
    for {module, name, arity} <- [
          {Aggregate, :shutdown, 3},
          {Aggregate, :running_state, 2},
          {Snapshotting, :new, 3},
          {Snapshotting, :read_snapshot, 1},
          {Snapshotting, :take_snapshot, 3}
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

    test "Aggregate.running_state/1, an arity with a default, is exported, with a spec" do
      assert function_exported?(Aggregate, :running_state, 1)

      assert {:ok, specs} = Code.Typespec.fetch_specs(Aggregate)
      assert List.keymember?(specs, {:running_state, 1}, 0)
    end

    test "Decree.Snapshotting defines the type t/0 its specs name" do
      assert {:ok, types} = Code.Typespec.fetch_types(Snapshotting)
      assert Enum.any?(types, &match?({kind, {:t, _ast, []}} when kind in [:type, :opaque], &1))
    end

    test "Snapshotting.snapshot_required?/2 stays internal" do
      assert {:docs_v1, _anno, _lang, _format, _moduledoc, _meta, docs} =
               Code.fetch_docs(Snapshotting)

      assert {_key, _anno, _signature, :hidden, _meta} =
               Enum.find(docs, &match?({{:function, :snapshot_required?, 2}, _, _, _, _}, &1))
    end
  end

  describe "with DefaultApp snapshotting ExampleAggregate every 10 events" do
    setup do
      start_supervised!({DefaultApp, snapshotting: %{ExampleAggregate => [snapshot_every: 10]}})
      :ok
    end

    test "Aggregate.shutdown/3 stops the running process, and the next open folds from the store" do
      uuid = UUID.uuid4()
      append_items(uuid, 3)
      pid = whereis(uuid)
      ref = Process.monitor(pid)

      assert :ok = Aggregate.shutdown(DefaultApp, ExampleAggregate, uuid)

      assert_receive {:DOWN, ^ref, :process, ^pid, :normal}
      assert whereis(uuid) == :undefined

      {:ok, ^uuid} = AggregateSupervisor.open_aggregate(DefaultApp, ExampleAggregate, uuid)

      assert Aggregate.aggregate_state(DefaultApp, ExampleAggregate, uuid) ==
               %ExampleAggregate{items: [1, 2, 3], last_index: 3}
    end

    test "Aggregate.shutdown/3 exits with :noproc when no process runs" do
      assert {:noproc, {GenServer, :stop, _args}} =
               catch_exit(Aggregate.shutdown(DefaultApp, ExampleAggregate, UUID.uuid4()))
    end

    test "Aggregate.running_state/1,2 answers the state the process at the pid holds" do
      uuid = UUID.uuid4()
      append_items(uuid, 3)
      pid = whereis(uuid)

      expected = %ExampleAggregate{items: [1, 2, 3], last_index: 3}

      assert Aggregate.running_state(pid) == expected
      assert Aggregate.running_state(pid, 1_000) == expected
    end

    test "Aggregate.running_state/1 asks that process only, and never folds from the store" do
      uuid = UUID.uuid4()
      append_items(uuid, 3)
      pid = whereis(uuid)
      :ok = Aggregate.shutdown(DefaultApp, ExampleAggregate, uuid)

      assert {:noproc, {GenServer, :call, _args}} = catch_exit(Aggregate.running_state(pid))

      # The stream is still there, and no process is started for it.
      assert whereis(uuid) == :undefined
      assert {:ok, 3, _state} = Aggregate.durable_state(DefaultApp, ExampleAggregate, uuid)
    end

    test "Aggregate.running_state/1 refuses anything but a pid" do
      uuid = UUID.uuid4()
      append_items(uuid, 1)

      # A registered name is not a pid; `apply/3` keeps the compiler's type check out of it.
      name = Aggregate.name(DefaultApp, ExampleAggregate, uuid)

      assert_raise FunctionClauseError, fn -> apply(Aggregate, :running_state, [name]) end
    end

    test "Snapshotting records a snapshot and reads it back" do
      uuid = UUID.uuid4()
      append_items(uuid, 3)
      state = Aggregate.aggregate_state(DefaultApp, ExampleAggregate, uuid)

      snapshotting = snapshotting(uuid)

      assert {:error, :snapshot_not_found} = Snapshotting.read_snapshot(snapshotting)
      assert {:ok, _snapshotting} = Snapshotting.take_snapshot(snapshotting, 3, state)

      assert {:ok, %SnapshotData{source_uuid: ^uuid, source_version: 3, data: ^state}} =
               Snapshotting.read_snapshot(snapshotting(uuid))
    end

    test "Snapshotting reads and records each snapshot version's own row" do
      uuid = UUID.uuid4()
      append_items(uuid, 3)
      %ExampleAggregate{} = state = Aggregate.aggregate_state(DefaultApp, ExampleAggregate, uuid)

      # A sentinel state, which no fold of the stream gives.
      sentinel = %ExampleAggregate{state | last_index: 99}
      version_2 = Snapshotting.new(DefaultApp, uuid, snapshot_every: 10, snapshot_version: 2)
      assert {:ok, _snapshotting} = Snapshotting.take_snapshot(version_2, 3, sentinel)

      assert {:error, :snapshot_not_found} = Snapshotting.read_snapshot(snapshotting(uuid))

      assert {:ok, %SnapshotData{source_version: 3, data: ^sentinel}} =
               Snapshotting.read_snapshot(version_2)

      # The aggregate, at version 1, folds from its own version's row only.
      :ok = Aggregate.shutdown(DefaultApp, ExampleAggregate, uuid)
      assert {:ok, 3, ^state} = Aggregate.durable_state(DefaultApp, ExampleAggregate, uuid)
    end

    test "Snapshotting.read_snapshot/1 answers :snapshotting_not_configured with no :snapshot_every" do
      uuid = UUID.uuid4()
      append_items(uuid, 3)

      assert {:error, :snapshotting_not_configured} =
               Snapshotting.read_snapshot(Snapshotting.new(DefaultApp, uuid, []))

      assert {:error, :snapshotting_not_configured} =
               Snapshotting.read_snapshot(Snapshotting.new(DefaultApp, uuid, snapshot_every: 0))
    end

    test "Snapshotting.take_snapshot/3 takes a non-negative integer version only" do
      uuid = UUID.uuid4()
      append_items(uuid, 3)
      snapshotting = snapshotting(uuid)

      # `apply/3` keeps the compiler's type check out of the refused versions.
      for version <- [-1, 1.5] do
        assert_raise FunctionClauseError, fn ->
          apply(Snapshotting, :take_snapshot, [snapshotting, version, %ExampleAggregate{}])
        end
      end

      assert {:error, :snapshot_not_found} = Snapshotting.read_snapshot(snapshotting)
    end

    test "Snapshotting.take_snapshot/3 answers :stream_not_found for a source with no stream" do
      assert {:error, :stream_not_found} =
               Snapshotting.take_snapshot(snapshotting(UUID.uuid4()), 1, %ExampleAggregate{})
    end
  end

  defp snapshotting(uuid) do
    Snapshotting.new(
      DefaultApp,
      uuid,
      Decree.Aggregate.snapshot_options(DefaultApp, ExampleAggregate)
    )
  end

  defp whereis(uuid),
    do: Registration.whereis_name(DefaultApp, Aggregate.name(DefaultApp, ExampleAggregate, uuid))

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
