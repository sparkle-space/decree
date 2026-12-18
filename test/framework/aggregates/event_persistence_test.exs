defmodule Decree.Aggregates.EventPersistenceTest do
  use Decree.PostgresCase

  import Decree.Enumerable, only: [pluck: 2]

  alias Decree.Aggregates.{Aggregate, AppendItemsHandler, ExampleAggregate, ExecutionContext}
  alias Decree.Aggregates.ExampleAggregate.Commands.{AppendItems, NoOp}
  alias Decree.{DefaultApp, EventStore}
  alias Decree.Helpers.ProcessHelper
  alias Decree.UUID

  # A loaded host reloaded 201 events in up to 8.7 s, past the calls' 5 s default, so each call
  # here waits up to 30 s.
  @timeout 30_000

  # decree's own test build does not consolidate protocols, and an unconsolidated protocol asks
  # the code server for a type's implementation on every dispatch that finds none. Each event
  # appended dispatches `Decree.Event.Tags` and `Decree.Event.PersonalFields`, and each event
  # read back `Decree.Serialization.JsonDecoder` (data and metadata) and `Decree.Event.Upcaster`,
  # none of which `ExampleAggregate`'s events implement. On a loaded host each lookup took 12 to
  # 39 ms, so a 100-event append took 3.0 to 7.8 s and the reload of 201 events 14 to 22 s, near
  # the calls' 30 s bound. A consumer's build consolidates them, so dispatch asks nobody, as here.
  # Loaded once for the module (this file is not async), as consolidating scans the code path.
  setup_all do
    Enum.each(
      [
        Decree.Event.Tags,
        Decree.Event.PersonalFields,
        Decree.Serialization.JsonDecoder,
        Decree.Event.Upcaster
      ],
      &Decree.ConsolidatedUpcasters.consolidate!/1
    )
  end

  setup do
    start_supervised!(DefaultApp)
    :ok
  end

  defp execute(aggregate_uuid, context),
    do: Aggregate.execute(DefaultApp, ExampleAggregate, aggregate_uuid, context, @timeout)

  test "should persist pending events in order applied" do
    aggregate_uuid = UUID.uuid4()

    {:ok, ^aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    {:ok, 10, events, _aggregate_state} =
      execute(aggregate_uuid, %ExecutionContext{
        command: %AppendItems{count: 10},
        handler: AppendItemsHandler,
        function: :handle
      })

    assert length(events) == 10

    recorded_events = EventStore.stream_forward(DefaultApp, aggregate_uuid, 0) |> Enum.to_list()

    assert recorded_events |> pluck(:data) |> pluck(:index) == Enum.to_list(1..10)
    assert pluck(recorded_events, :event_number) == Enum.to_list(1..10)

    Enum.each(recorded_events, fn recorded_event ->
      assert recorded_event.stream_id == aggregate_uuid
    end)
  end

  test "should not persist events when command returns no events" do
    aggregate_uuid = UUID.uuid4()

    {:ok, ^aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    {:ok, 1, events, _aggregate_state} =
      execute(aggregate_uuid, %ExecutionContext{
        command: %AppendItems{count: 1},
        handler: AppendItemsHandler,
        function: :handle
      })

    assert length(events) == 1

    {:ok, 1, events, _aggregate_state} =
      execute(aggregate_uuid, %ExecutionContext{
        command: %NoOp{},
        handler: ExampleAggregate,
        function: :noop
      })

    assert events == []

    recorded_events = EventStore.stream_forward(DefaultApp, aggregate_uuid, 0) |> Enum.to_list()
    assert length(recorded_events) == 1
  end

  test "should persist event metadata" do
    aggregate_uuid = UUID.uuid4()

    {:ok, ^aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    metadata = %{"ip_address" => "127.0.0.1"}

    context = %ExecutionContext{
      command: %AppendItems{count: 10},
      metadata: metadata,
      handler: AppendItemsHandler,
      function: :handle
    }

    {:ok, 10, events, _aggregate_state} =
      execute(aggregate_uuid, context)

    assert length(events) == 10

    recorded_events = EventStore.stream_forward(DefaultApp, aggregate_uuid, 0) |> Enum.to_list()

    Enum.each(recorded_events, fn recorded_event ->
      assert recorded_event.metadata == metadata
    end)
  end

  test "should reload persisted events when restarting aggregate process" do
    aggregate_uuid = UUID.uuid4()

    {:ok, ^aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    {:ok, 10, events, _aggregate_state} =
      execute(aggregate_uuid, %ExecutionContext{
        command: %AppendItems{count: 10},
        handler: AppendItemsHandler,
        function: :handle
      })

    assert length(events) == 10

    ProcessHelper.shutdown_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    {:ok, ^aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    assert Aggregate.aggregate_version(DefaultApp, ExampleAggregate, aggregate_uuid, @timeout) ==
             10

    assert Aggregate.aggregate_state(DefaultApp, ExampleAggregate, aggregate_uuid, @timeout) ==
             %ExampleAggregate{
               items: 1..10 |> Enum.to_list(),
               last_index: 10
             }
  end

  test "should reload persisted events in batches when restarting aggregate process" do
    aggregate_uuid = UUID.uuid4()

    {:ok, ^aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    {:ok, 100, _events, _aggregate_state} =
      execute(aggregate_uuid, %ExecutionContext{
        command: %AppendItems{count: 100},
        handler: AppendItemsHandler,
        function: :handle
      })

    {:ok, 200, _events, _aggregate_state} =
      execute(aggregate_uuid, %ExecutionContext{
        command: %AppendItems{count: 100},
        handler: AppendItemsHandler,
        function: :handle
      })

    {:ok, 201, _events, _aggregate_state} =
      execute(aggregate_uuid, %ExecutionContext{
        command: %AppendItems{count: 1},
        handler: AppendItemsHandler,
        function: :handle
      })

    ProcessHelper.shutdown_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    {:ok, ^aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    assert Aggregate.aggregate_version(DefaultApp, ExampleAggregate, aggregate_uuid, @timeout) ==
             201

    assert Aggregate.aggregate_state(DefaultApp, ExampleAggregate, aggregate_uuid, @timeout) ==
             %ExampleAggregate{
               items: 1..201 |> Enum.to_list(),
               last_index: 201
             }
  end

  test "should prefix stream UUID with aggregate identity prefix" do
    aggregate_uuid = UUID.uuid4()
    prefix = "example-prefix-"
    prefixed_aggregate_uuid = prefix <> aggregate_uuid

    {:ok, ^prefixed_aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(
        DefaultApp,
        ExampleAggregate,
        prefixed_aggregate_uuid
      )

    context = %ExecutionContext{
      command: %AppendItems{count: 1},
      handler: AppendItemsHandler,
      function: :handle
    }

    {:ok, 1, events, _aggregate_state} =
      execute(prefixed_aggregate_uuid, context)

    assert length(events) == 1

    recorded_events =
      EventStore.stream_forward(DefaultApp, prefixed_aggregate_uuid, 0) |> Enum.to_list()

    assert length(recorded_events) == 1

    assert {:error, :stream_not_found} == EventStore.stream_forward(DefaultApp, aggregate_uuid, 0)
  end
end
