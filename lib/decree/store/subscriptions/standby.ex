defmodule Decree.Store.Subscriptions.Standby do
  @moduledoc false

  # A standby is a persistent subscription waiting for another instance to release the
  # advisory lock of its `subscriptions` row (sparkle-space/sparklespace#9037). It is
  # registered under `{:standby, subscription_id}` in its event store instance's
  # subscriptions registry, so that the announced release of that lock reaches it alone,
  # in one lookup (`released/2`).
  #
  # A subscription registers as soon as it knows the row's id, before its lock attempt
  # (`register/2`), so a release announced while the attempt is under way lands in its
  # mailbox and is handled once the attempt has answered. After each event the
  # subscription keeps the registration only while it is parked as a standby (`sync/2`).

  @doc """
  The registry the standbys of the event store instance `event_store` register in.
  """
  def registry(event_store), do: Module.concat([event_store, Decree.Store.Subscriptions.Registry])

  @doc """
  Register the calling process as the standby for `subscription_id`. A key another
  process holds, or a registry that is not running (the instance is stopping), leaves
  it unregistered: it then waits its retry interval, as with no announcement.
  """
  def register(event_store, subscription_id) when is_integer(subscription_id) do
    _result = Registry.register(registry(event_store), key(subscription_id), nil)

    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc """
  Keep the calling process registered as the standby for `subscription_id` only (or for
  none, given `nil`), dropping any other standby key it holds. Returns the id it is
  registered under, or `nil`.
  """
  def sync(event_store, subscription_id) do
    registry = registry(event_store)

    registered =
      for {:standby, id} = key <- Registry.keys(registry, self()), reduce: nil do
        acc ->
          if id == subscription_id do
            id
          else
            :ok = Registry.unregister(registry, key)
            acc
          end
      end

    case {registered, subscription_id} do
      {nil, id} when is_integer(id) ->
        case Registry.register(registry, key(id), nil) do
          {:ok, _owner} -> id
          {:error, {:already_registered, _pid}} -> nil
        end

      {registered, _id} ->
        registered
    end
  rescue
    ArgumentError -> nil
  end

  @doc """
  The announced release of the subscription lock `payload` (its `subscription_id`, in
  decimal, as `Decree.Store.Storage.Lock.notify_released/3` sends it): send
  `{:standby_released, subscription_id}` to the standby registered for it in
  `registry`, if there is one. Any other payload does nothing.
  """
  def released(registry, payload) when is_binary(payload) do
    with {subscription_id, ""} <- Integer.parse(payload),
         [{pid, _value}] <- Registry.lookup(registry, key(subscription_id)) do
      send(pid, {:standby_released, subscription_id})
    end

    :ok
  rescue
    # The registry is not running: the instance is stopping.
    ArgumentError -> :ok
  end

  defp key(subscription_id), do: {:standby, subscription_id}
end
