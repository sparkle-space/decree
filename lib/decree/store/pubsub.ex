defmodule Decree.Store.PubSub do
  @moduledoc """
  Pub/sub using Elixir's local `Registry` module.

  Each registrant chooses the shape of the messages it is sent (`subscribe/3`): the
  publisher broadcasts one message per batch, and each registrant is sent it in the shape it
  registered for. The registry is local to the node, so a publisher and the processes it
  sends to always run the same release.
  """

  @doc """
  Return the child spec.
  """
  @spec child_spec(Decree.Store.t()) :: [:supervisor.child_spec()]
  def child_spec(event_store) do
    registry_name = registry_name(event_store)

    [
      Supervisor.child_spec(
        {
          Registry,
          keys: :duplicate, name: registry_name, partitions: System.schedulers_online()
        },
        id: registry_name
      )
    ]
  end

  @doc """
  Subscribes the caller to the given topic.

  The caller is sent each batch the publisher broadcasts on the topic as `{:events, events}`.

  `notices: true` also sends the caller `{:events_pending, event_number}` when the publisher
  stops a batch before an event whose type this instance does not know. A subscription
  process registers with it; an aggregate or a transient subscriber does not.

  `stream_id: true` sends each batch as `{:stream_batch, events, stream_id}` and each notice
  as `{:stream_pending, event_number, stream_id}`, with the `stream_id` the publisher read the
  batch by. Their tags differ from `:events` and `:events_pending`, so a pattern on the shapes
  above never matches them. A subscription process to a single stream registers with it, to
  tell a late batch of a stream hard deleted since from a batch of the stream created again
  under its uuid; every other caller is sent the shapes above.

  The publisher cuts each notification's batch on its own: an event appended after the
  unknown one, in a later append, is still broadcast. A subscriber without notices checks
  `stream_version` or `event_number` continuity itself.
  """
  @spec subscribe(
          Decree.Store.t(),
          binary,
          selector: (Decree.Store.RecordedEvent.t() -> any()),
          mapper: (Decree.Store.RecordedEvent.t() -> any()),
          notices: boolean(),
          stream_id: boolean()
        ) :: :ok | {:error, term}
  def subscribe(event_store, topic, opts \\ [])

  def subscribe(event_store, topic, opts) do
    registry_name = registry_name(event_store)

    with {:ok, _} <- Registry.register(registry_name, topic, opts) do
      :ok
    end
  end

  @doc """
  Broadcasts message on given topic.
  """
  @spec broadcast(Decree.Store.t(), binary, term) :: :ok
  def broadcast(event_store, topic, message) do
    registry_name = registry_name(event_store)

    Registry.dispatch(registry_name, topic, fn entries ->
      for {pid, opts} <- entries do
        notify_subscriber(pid, message, opts)
      end
    end)
  end

  defp notify_subscriber(_pid, {:events, []}, _), do: nil
  defp notify_subscriber(_pid, {:stream_batch, [], _stream_id}, _), do: nil

  defp notify_subscriber(pid, {:events, events}, opts) do
    send(pid, {:events, select(events, opts)})
  end

  # The publisher's batch, with the `stream_id` it was read by. Only a registrant with
  # `stream_id: true` (a stream subscription's process) is sent it so; every other
  # subscriber is sent `{:events, events}`, as for a batch broadcast without one. The tag
  # differs from `:events`, so no pattern on an `{:events, ...}` message matches it.
  defp notify_subscriber(pid, {:stream_batch, events, stream_id}, opts) do
    events = select(events, opts)

    if Keyword.get(opts, :stream_id, false),
      do: send(pid, {:stream_batch, events, stream_id}),
      else: send(pid, {:events, events})
  end

  # A position notice broadcast without a `stream_id` (the publisher's own carries one, as
  # `{:stream_pending, ...}` below): the events of its batch from `event_number` on were not
  # broadcast, as the first is of a type this instance does not know. Only a subscription
  # process registers for it (`notices: true`); every other subscriber sees the events before
  # it, and a later batch's events still, so it checks continuity itself.
  defp notify_subscriber(pid, {:events_pending, _event_number} = message, opts) do
    if Keyword.get(opts, :notices, false), do: send(pid, message)
  end

  # A position notice with the `stream_id` its batch was read by: so only to a registrant with
  # `stream_id: true`, and to every other registrant with notices as `{:events_pending, n}`.
  defp notify_subscriber(pid, {:stream_pending, event_number, stream_id}, opts) do
    if Keyword.get(opts, :notices, false) do
      if Keyword.get(opts, :stream_id, false),
        do: send(pid, {:stream_pending, event_number, stream_id}),
        else: send(pid, {:events_pending, event_number})
    end
  end

  defp notify_subscriber(pid, message, _opts) do
    send(pid, message)
  end

  defp select(events, opts) do
    events
    |> filter(Keyword.get(opts, :selector))
    |> map(Keyword.get(opts, :mapper))
  end

  defp filter(events, selector) when is_function(selector, 1), do: Enum.filter(events, selector)
  defp filter(events, _selector), do: events

  defp map(events, mapper) when is_function(mapper, 1), do: Enum.map(events, mapper)
  defp map(events, _mapper), do: events

  defp registry_name(event_store), do: Module.concat([event_store, Decree.Store.PubSub])
end
