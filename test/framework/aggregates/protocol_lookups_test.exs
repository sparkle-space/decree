defmodule Decree.Aggregates.ProtocolLookupsTest do
  # Not async: the module counts code-server lookups by tracing, and
  # `Decree.Aggregates.EventPersistenceTest` swaps in consolidated protocols while it runs.
  use Decree.PostgresCase

  alias Decree.Aggregates.{Aggregate, AppendItemsHandler, ExampleAggregate, ExecutionContext}
  alias Decree.Aggregates.ExampleAggregate.Commands.AppendItems
  alias Decree.Aggregates.ExampleAggregate.Events.ItemAppended
  alias Decree.DefaultApp
  alias Decree.Helpers.ProcessHelper
  alias Decree.Registration
  alias Decree.UUID

  # decree's test build does not consolidate protocols, as a consumer's build that turns
  # consolidation off does not. Unconsolidated, a protocol looks a value's implementation up with
  # `Code.ensure_compiled/1`, and a lookup that finds none (a type that falls back to `Any`) asks
  # the code server, every time. `ItemAppended` implements none of the protocols an append or a
  # rehydration dispatches on, and its metadata decodes to a map, which has no decoder either.
  @append_misses [
    Module.concat(Decree.Event.Tags, ItemAppended),
    Module.concat(Decree.Event.PersonalFields, ItemAppended)
  ]

  @reload_misses [
    Module.concat(Decree.Serialization.JsonDecoder, ItemAppended),
    Module.concat(Decree.Serialization.JsonDecoder, Map),
    Module.concat(Decree.Event.Upcaster, ItemAppended)
  ]

  @misses @append_misses ++ @reload_misses

  @protocols [
    Decree.Event.Tags,
    Decree.Event.PersonalFields,
    Decree.Serialization.JsonDecoder,
    Decree.Event.Upcaster
  ]

  # One more than `Decree.Aggregates.AggregateStateBuilder`'s read batch of 1,000, so the
  # rehydration reads two batches.
  @events 1_001

  # An unloaded host appends and reloads this in seconds; the bound is for a loaded one.
  @timeout 60_000

  setup do
    start_supervised!(DefaultApp)
    :ok
  end

  test "an aggregate's append and rehydration look each implementation up once, not once an event" do
    for protocol <- @protocols, do: refute(protocol.__protocol__(:consolidated?))
    for impl <- @misses, do: refute(Code.ensure_loaded?(impl))

    # The probe sees a lookup: each protocol called once looks up once.
    test = self()
    event = %ItemAppended{index: 1}

    assert %{^test => control} =
             lookups(fn ->
               Decree.Event.Tags.tags(event, %Decree.Event.TagContext{})
               Decree.Event.PersonalFields.declaration(event)
               Decree.Serialization.JsonDecoder.decode(event)
               Decree.Serialization.JsonDecoder.decode(%{})
               Decree.Event.Upcaster.upcast(event, %{})
             end)

    assert control == Map.new(@misses, &{&1, 1})

    aggregate_uuid = UUID.uuid4()

    {:ok, ^aggregate_uuid} =
      Decree.Aggregates.Supervisor.open_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    appender = aggregate_pid(aggregate_uuid)

    # One append of `@events` events, in the aggregate's own process.
    appended =
      lookups(fn ->
        assert {:ok, @events, _events, _state} =
                 Aggregate.execute(
                   DefaultApp,
                   ExampleAggregate,
                   aggregate_uuid,
                   %ExecutionContext{
                     command: %AppendItems{count: @events},
                     handler: AppendItemsHandler,
                     function: :handle
                   },
                   @timeout
                 )
      end)

    # The memo lives for one append, never in the aggregate's process after.
    refute memo?(appender)

    ProcessHelper.shutdown_aggregate(DefaultApp, ExampleAggregate, aggregate_uuid)

    # One rehydration of the same events, in the new aggregate's process.
    reloaded =
      lookups(fn ->
        {:ok, ^aggregate_uuid} =
          Decree.Aggregates.Supervisor.open_aggregate(
            DefaultApp,
            ExampleAggregate,
            aggregate_uuid
          )

        assert Aggregate.aggregate_version(
                 DefaultApp,
                 ExampleAggregate,
                 aggregate_uuid,
                 @timeout
               ) == @events
      end)

    reloader = aggregate_pid(aggregate_uuid)
    assert reloader != appender

    # Both in one assertion, so a failure shows the append's and the rehydration's counts.
    assert {Map.get(appended, appender), Map.get(reloaded, reloader)} ==
             {Map.new(@append_misses, &{&1, 1}), Map.new(@reload_misses, &{&1, 1})}

    assert %ExampleAggregate{last_index: @events} =
             Aggregate.aggregate_state(DefaultApp, ExampleAggregate, aggregate_uuid, @timeout)

    # The memo lives for one rehydration, never in the aggregate's process after.
    refute memo?(reloader)
  end

  defp memo?(pid) do
    {:dictionary, dictionary} = Process.info(pid, :dictionary)

    List.keymember?(dictionary, {Decree.ProtocolCache, :impls}, 0)
  end

  defp aggregate_pid(aggregate_uuid) do
    pid =
      Registration.whereis_name(DefaultApp, {DefaultApp, ExampleAggregate, aggregate_uuid})

    assert is_pid(pid)
    pid
  end

  # The lookups `fun` made of each of `@misses` through `Code.ensure_compiled/1`, the lookup an
  # unconsolidated protocol makes, counted per process and implementation. A process cannot
  # receive its own trace, so a collector does.
  defp lookups(fun) do
    collector = spawn_link(fn -> collect_lookups(%{}) end)
    session = :trace.session_create(:aggregate_protocol_lookups, collector, [])

    try do
      spec = for impl <- @misses, do: {[impl], [], []}
      1 = :trace.function(session, {Code, :ensure_compiled, 1}, spec, [:local])
      :trace.process(session, :all, true, [:call])

      fun.()

      :trace.process(session, :all, false, [:call])
      ref = :trace.delivered(session, :all)

      receive do
        {:trace_delivered, :all, ^ref} -> :ok
      end

      send(collector, {:lookups, self()})

      receive do
        {:lookups, lookups} -> lookups
      end
    after
      :trace.session_destroy(session)
    end
  end

  defp collect_lookups(acc) do
    receive do
      {:trace, pid, :call, {Code, :ensure_compiled, [impl]}} ->
        acc
        |> Map.update(pid, %{impl => 1}, &Map.update(&1, impl, 1, fn n -> n + 1 end))
        |> collect_lookups()

      {:lookups, pid} ->
        send(pid, {:lookups, acc})
    end
  end
end
