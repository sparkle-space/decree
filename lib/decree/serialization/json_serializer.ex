if Code.ensure_loaded?(Jason) do
  defmodule Decree.Serialization.JsonSerializer do
    @moduledoc """
    A serializer that uses the JSON format and Jason library.
    """

    alias Decree.EventStore.TypeProvider
    alias Decree.ProtocolCache
    alias Decree.Serialization.JsonDecoder
    alias Decree.Serialization.Serializer

    @behaviour Serializer

    @doc """
    Serialize given term to JSON binary data.
    """
    @impl Serializer
    def serialize(term) do
      Jason.encode!(term)
    end

    @doc """
    Deserialize given JSON binary data to the expected type.

    With a `:type`, the top-level keys that name a field of the type's struct map onto that
    field, and an unknown top-level key is dropped, as before. Nested maps keep string keys.
    No atom is created from payload data. Without a `:type` (metadata), every key stays a
    string.
    """
    @impl Serializer
    def deserialize(binary, config \\ [])

    def deserialize(binary, config) do
      type =
        case Keyword.get(config, :type) do
          nil -> nil
          type -> TypeProvider.to_struct(type)
        end

      binary
      |> Jason.decode!()
      |> top_level_fields(type)
      |> to_struct(type)
      |> decode()
    end

    # `JsonDecoder.decode/1`, its implementation looked up through `Decree.ProtocolCache`.
    defp decode(data), do: ProtocolCache.impl_for!(JsonDecoder, data).decode(data)

    defp top_level_fields(data, nil), do: data

    defp top_level_fields(data, struct) when is_map(data) do
      by_name =
        struct
        |> Map.keys()
        |> Enum.reject(&(&1 == :__struct__))
        |> Map.new(&{Atom.to_string(&1), &1})

      for {key, value} <- data, Map.has_key?(by_name, key), into: %{} do
        {Map.fetch!(by_name, key), value}
      end
    end

    defp top_level_fields(data, _struct), do: data

    @doc """
    Whether the configured `Decree.EventStore.TypeProvider` can build the type, as
    `deserialize/2` asks it to. Used by the event store as its serializer's
    `c:Decree.Store.Serializer.known_type?/1`.

    Answers `false`, so the event holds, when the provider cannot map the type name: when it
    raises `ArgumentError` (the default provider, for a name that is no existing atom),
    `UndefinedFunctionError` (a name that is no struct module) or a `FunctionClauseError`
    from the provider's own `to_struct/1` (a custom provider with clauses only for the names
    it knows, meeting a newer one). Any other exception the provider raises, including a
    `FunctionClauseError` from a function it calls, is a crash, not an unknown type, and is
    raised.
    """
    def known_type?(type) when is_binary(type) do
      _struct = TypeProvider.to_struct(type)

      true
    rescue
      _error in [ArgumentError, UndefinedFunctionError] ->
        false

      error in FunctionClauseError ->
        if missing_to_struct_clause?(error), do: false, else: reraise(error, __STACKTRACE__)
    end

    defp missing_to_struct_clause?(%FunctionClauseError{} = error) do
      provider = TypeProvider.type_provider()

      match?(%FunctionClauseError{module: ^provider, function: :to_struct, arity: 1}, error)
    end

    defp to_struct(data, nil), do: data
    defp to_struct(data, struct), do: struct(struct, data)
  end

  require Protocol

  Protocol.derive(Jason.Encoder, Decree.EventStore.SnapshotData)
end
