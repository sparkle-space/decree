defmodule Decree.Registration do
  @moduledoc """
  Use the process registry configured for a Decree application.
  """

  alias Decree.Application

  @type application :: Decree.Application.t()
  @type config :: Keyword.t()

  @doc false
  def supervisor_child_spec(application, module, arg) do
    {adapter, adapter_meta} = Application.registry_adapter(application)

    adapter.supervisor_child_spec(adapter_meta, module, arg)
  end

  @doc false
  def start_link(application, name, module, args, start_opts) do
    {adapter, adapter_meta} = Application.registry_adapter(application)

    if function_exported?(adapter, :start_link, 5) do
      adapter.start_link(adapter_meta, name, module, args, start_opts)
    else
      adapter.start_link(adapter_meta, name, module, args)
    end
  end

  @doc false
  def start_child(application, name, supervisor, child_spec) do
    {adapter, adapter_meta} = Application.registry_adapter(application)

    adapter.start_child(adapter_meta, name, supervisor, child_spec)
  end

  @doc """
  The pid registered under `name` in `application`'s process registry, or `:undefined` when
  none is.

  decree registers its processes through a `{:via, ...}` tuple, so `Process.whereis/1` does
  not find them. Take `name` from `Decree.Aggregates.Aggregate.name/3` for an aggregate, or
  from `Decree.Event.Handler.name/3` for an event handler. The lookup is the registry
  adapter's (`Decree.Registration.Adapter`): with the default local registry it finds
  processes on this node only.
  """
  @spec whereis_name(application, term()) :: pid() | :undefined
  def whereis_name(application, name) do
    {adapter, adapter_meta} = Application.registry_adapter(application)

    adapter.whereis_name(adapter_meta, name)
  end

  @doc false
  def via_tuple(application, name) do
    {adapter, adapter_meta} = Application.registry_adapter(application)

    adapter.via_tuple(adapter_meta, name)
  end

  @doc """
  Get the configured process registry.

  Defaults to a local registry, restricted to running on a single node.
  """
  @spec adapter(application, config) :: {module, config}
  def adapter(application, config) do
    case config do
      :local ->
        {Decree.Registration.LocalRegistry, []}

      :global ->
        raise ArgumentError,
              "the :global registry of application " <>
                inspect(application) <>
                " was removed: use `registry: :local`, or name a custom registry module"

      adapter when is_atom(adapter) ->
        {adapter, []}

      config ->
        if Keyword.keyword?(config) do
          Keyword.pop(config, :adapter)
        else
          raise ArgumentError,
                "invalid :registry option for Decree application " <> inspect(application)
        end
    end
  end

  @doc """
  Use the `Decree.Registration` module to import the registry adapter and
  via tuple functions.
  """
  defmacro __using__(_opts) do
    quote location: :keep do
      @before_compile unquote(__MODULE__)

      alias unquote(__MODULE__)

      @doc false
      def handle_call(request, from, state) do
        adapter = registry_adapter(state)

        adapter.handle_call(request, from, state)
      end

      @doc false
      def handle_cast(request, state) do
        adapter = registry_adapter(state)

        adapter.handle_cast(request, state)
      end

      defoverridable(handle_call: 3, handle_cast: 2)
    end
  end

  @doc """
  Allow a registry adapter to handle the standard `GenServer` callback
  functions.
  """
  defmacro __before_compile__(_env) do
    quote generated: true, location: :keep do
      @doc false
      def handle_info(msg, state) do
        adapter = registry_adapter(state)

        adapter.handle_info(msg, state)
      end

      defp registry_adapter(state) do
        application = Map.get(state, :application)

        {adapter, _adapter_meta} = Application.registry_adapter(application)

        adapter
      end
    end
  end
end
