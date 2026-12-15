defprotocol Decree.Serialization.JsonDecoder do
  @doc """
  Protocol to allow additional decoding of a value that has been deserialized
  using the `Decree.Serialization.JsonSerializer`.

  The protocol is optional. The default behaviour is to return the value if
  an explicit protocol is not defined.

  An implementation must not read the store when a `Decree.Decision` declared with
  `paged_fold: true` reads its type: it then runs while the attempt holds its connection (see
  "Paged fold" in `Decree.Decision`).
  """
  @fallback_to_any true
  def decode(data)
end

defimpl Decree.Serialization.JsonDecoder, for: Any do
  @moduledoc """
  Null decoder for values that require no additional decoding.

  Returns the data exactly as provided.
  """
  def decode(data), do: data
end
