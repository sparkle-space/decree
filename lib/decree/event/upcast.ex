defmodule Decree.Event.Upcast do
  @moduledoc false

  alias Decree.Event.Upcaster
  alias Decree.EventStore.RecordedEvent
  alias Decree.ProtocolCache

  def upcast_event_stream(event_stream, opts \\ [])

  def upcast_event_stream(%Stream{} = event_stream, opts),
    do: Stream.map(event_stream, &upcast_event(&1, opts))

  def upcast_event_stream(event_stream, opts),
    do: Enum.map(event_stream, &upcast_event(&1, opts))

  def upcast_event(%RecordedEvent{} = event, opts) do
    %RecordedEvent{data: data} = event

    enriched_metadata = RecordedEvent.enrich_metadata(event, opts)

    # `Upcaster.upcast/2`, its implementation looked up through `Decree.ProtocolCache`.
    upcaster = ProtocolCache.impl_for!(Upcaster, data)

    %RecordedEvent{event | data: upcaster.upcast(data, enriched_metadata)}
  end
end
