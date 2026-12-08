defmodule Decree.Event.Handler.Supervisor do
  @moduledoc """
  Supervises the instances of an event handler started at a concurrency above 1.

  A handler's `child_spec/1` answers this module's spec when its `:concurrency` is above 1
  (see `Decree.Event.Handler`), with `opts[:module]` the handler module. This supervisor
  starts one worker per instance, `opts[:concurrency]` of them, under `:one_for_one`. Each
  instance's spec starts the handler module itself, `{module, :start_link, [opts]}`, with
  `opts` the supervisor's own less `:module` and with the instance's `:index`, from 0, so
  the instance's child entry lists `[module]` as its modules. Each instance registers under
  `Decree.Event.Handler.name/3` with its index.

  The shapes above are a contract: code that reads a handler's spec, or a supervisor's
  children, may match them. Start a handler through its own `child_spec/1`, not through this
  module.
  """
  use Supervisor

  @doc """
  Starts the supervisor and its handler instances. `opts` is the handler's options, with
  `:module` the handler module and `:concurrency` the number of instances.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    Supervisor.start_link(__MODULE__, opts)
  end

  @doc """
  The supervisor's child spec: `%{id: {Decree.Event.Handler.Supervisor, opts}, start:
  {Decree.Event.Handler.Supervisor, :start_link, [opts]}, restart: :permanent, type:
  :supervisor}`.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: {__MODULE__, opts},
      start: {__MODULE__, :start_link, [opts]},
      restart: :permanent,
      type: :supervisor
    }
  end

  @impl Supervisor
  def init(opts) do
    concurrency = Keyword.fetch!(opts, :concurrency)

    {module, opts} = Keyword.pop(opts, :module)

    children =
      for index <- 0..(concurrency - 1) do
        opts = Keyword.put(opts, :index, index)

        %{
          id: {module, opts},
          start: {module, :start_link, [opts]},
          restart: :permanent,
          type: :worker
        }
      end

    Supervisor.init(children, strategy: :one_for_one)
  end
end
