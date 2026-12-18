defmodule Decree.ProtocolCache do
  @moduledoc false

  # A protocol that is not consolidated looks a value's implementation up with
  # `Code.ensure_compiled/1` on every dispatch, and a lookup that finds none, for a type that
  # falls back to `Any`, asks the code server each time. A build that does not consolidate
  # protocols (decree's own test build, or a consumer's that turns consolidation off) then
  # pays one code-server call per event and protocol on a read, which under load takes
  # seconds for a page of a paged fold, inside its transaction.
  #
  # `cached/1` runs `fun` with a memo, in the calling process, of each protocol's
  # implementation per type, so what it reads looks each type up once. `impl_for!/2` answers
  # what the protocol's own `impl_for!/1` answers: from the memo inside `cached/1` when the
  # protocol is not consolidated, and from the protocol itself otherwise. A consolidated
  # protocol dispatches with no lookup, so it is never memoized.
  #
  # The paths that run under `cached/1`, each for one call:
  #
  #   * a decision's or rule's read, `Decree.EventStore.read_query_narrow/4`, and a paged
  #     fold's page, `Decree.EventStore.read_bodies_narrow/4`: their decoding
  #     (`Decree.Serialization.JsonDecoder`, data and metadata) and upcasting
  #     (`Decree.Event.Upcaster`);
  #   * an append's preparation, `Decree.Event.Append.prepare/4`, which every framework append
  #     reaches: each event's `Decree.Event.PersonalFields` declaration and `Decree.Event.Tags`;
  #   * an aggregate's rehydration, the fold in `Decree.Aggregates.AggregateStateBuilder` over
  #     `Decree.EventStore.stream_forward/4`'s stream. That stream is lazy: the store decodes a
  #     batch, and the stream upcasts an event, only as it is enumerated, so the memo wraps the
  #     fold that enumerates it, not the call that builds it. A caller enumerating
  #     `stream_forward/4` itself dispatches with no memo, as the protocol does.
  #
  # The memo lives only for `fun`, never past it: code can load an implementation, or purge
  # one, between two reads (a recompile in a shell, a test that defines one), and a memo held
  # longer would answer the old one.

  @key {__MODULE__, :impls}

  @doc """
  Runs `fun` with the memo, and answers what it answers. Inside another `cached/1` it shares
  the outer memo.
  """
  @spec cached((-> result)) :: result when result: term()
  def cached(fun) when is_function(fun, 0) do
    case Process.get(@key) do
      nil ->
        Process.put(@key, %{})

        try do
          fun.()
        after
          Process.delete(@key)
        end

      _impls ->
        fun.()
    end
  end

  @doc """
  The implementation of `protocol` for `value`, as `protocol.impl_for!(value)` answers it.
  """
  @spec impl_for!(module(), term()) :: module()
  def impl_for!(protocol, value) do
    case Process.get(@key) do
      nil ->
        protocol.impl_for!(value)

      impls ->
        if protocol.__protocol__(:consolidated?),
          do: protocol.impl_for!(value),
          else: memoized(impls, protocol, value)
    end
  end

  defp memoized(impls, protocol, value) do
    key = {protocol, type(value)}

    case impls do
      %{^key => impl} ->
        impl

      _impls ->
        impl = protocol.impl_for!(value)
        Process.put(@key, Map.put(impls, key, impl))
        impl
    end
  end

  # What an unconsolidated protocol dispatches on: a struct's module, or the built-in type of
  # any other value. Every value is exactly one of these, so two values of one key have one
  # implementation.
  defp type(%module{}) when is_atom(module), do: module
  defp type(value) when is_tuple(value), do: Tuple
  defp type(value) when is_atom(value), do: Atom
  defp type(value) when is_list(value), do: List
  defp type(value) when is_bitstring(value), do: BitString
  defp type(value) when is_integer(value), do: Integer
  defp type(value) when is_float(value), do: Float
  defp type(value) when is_function(value), do: Function
  defp type(value) when is_pid(value), do: PID
  defp type(value) when is_map(value), do: Map
  defp type(value) when is_port(value), do: Port
  defp type(value) when is_reference(value), do: Reference
end
