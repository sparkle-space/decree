defmodule Decree.ConsolidatedUpcasters do
  @moduledoc false

  # decree's own test build does not consolidate protocols (`consolidate_protocols:` in
  # `mix.exs`), so `Decree.Event.Upcaster.__protocol__(:impls)` answers `:not_consolidated`
  # and a query subscription reads every event. `consolidate!/0`, called from the setup of an
  # `async: false` test, loads a consolidated `Decree.Event.Upcaster` for that test, as a
  # consumer's build has it, and restores the unconsolidated one when the test exits.
  # `consolidate!/1` does the same for another protocol.
  #
  # The consolidated protocol lists every implementation, on the code path and loaded (a
  # test's own `defimpl` included), so dispatch is unchanged for any other process.

  import ExUnit.Callbacks, only: [on_exit: 1]

  def consolidate!(protocol \\ Decree.Event.Upcaster) do
    {^protocol, unconsolidated, file} = :code.get_object_code(protocol)
    {:ok, consolidated} = Protocol.consolidate(protocol, impl_types(protocol))

    load!(protocol, consolidated, file)
    on_exit(fn -> load!(protocol, unconsolidated, file) end)

    :ok
  end

  defp impl_types(protocol) do
    on_path = Protocol.extract_impls(protocol, :code.get_path())

    loaded =
      for {module, _file} <- :code.all_loaded(),
          function_exported?(module, :__impl__, 1),
          module.__impl__(:protocol) == protocol,
          do: module.__impl__(:for)

    Enum.uniq(on_path ++ loaded)
  end

  defp load!(protocol, binary, file) do
    :code.purge(protocol)
    {:module, ^protocol} = :code.load_binary(protocol, file, binary)
  end
end
