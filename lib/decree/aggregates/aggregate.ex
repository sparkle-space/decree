defmodule Decree.Aggregates.Aggregate do
  use TelemetryRegistry
  use GenServer, restart: :temporary
  use Decree.Registration

  telemetry_event(%{
    event: [:decree, :aggregate, :execute, :start],
    description: "Emitted when an aggregate starts executing a command",
    measurements: "%{system_time: integer()}",
    metadata: """
    %{application: Decree.Application.t(),
      aggregate_uuid: String.t(),
      aggregate_state: struct(),
      aggregate_version: non_neg_integer(),
      caller: pid(),
      execution_context: Decree.Aggregates.ExecutionContext.t()}
    """
  })

  telemetry_event(%{
    event: [:decree, :aggregate, :execute, :stop],
    description: "Emitted when an aggregate stops executing a command",
    measurements: "%{duration: non_neg_integer()}",
    metadata: """
    %{application: Decree.Application.t(),
      aggregate_uuid: String.t(),
      aggregate_state: struct(),
      aggregate_version: non_neg_integer(),
      caller: pid(),
      execution_context: Decree.Aggregates.ExecutionContext.t(),
      events: [map()],
      error: nil | any()}
    """
  })

  telemetry_event(%{
    event: [:decree, :aggregate, :execute, :exception],
    description: "Emitted when an aggregate raises an exception",
    measurements: "%{duration: non_neg_integer()}",
    metadata: """
    %{application: Decree.Application.t(),
      aggregate_uuid: String.t(),
      aggregate_state: struct(),
      aggregate_version: non_neg_integer(),
      caller: pid(),
      execution_context: Decree.Aggregates.ExecutionContext.t(),
      kind: :throw | :error | :exit,
      reason: any(),
      stacktrace: list()}
    """
  })

  @moduledoc """
  Aggregate is a `GenServer` process used to provide access to an
  instance of an event sourced aggregate.

  It allows execution of commands against an aggregate instance, and handles
  persistence of created events to the configured event store. Concurrent
  commands sent to an aggregate instance are serialized and executed in the
  order received.

  The `Decree.Commands.Router` module will locate, or start, an aggregate
  instance when a command is dispatched. By default, an aggregate process will
  run indefinitely once started. Its lifespan may be controlled by using the
  `Decree.Aggregates.AggregateLifespan` behaviour.

  A running aggregate appends at the version of the state it holds, so a process that lives
  through a restore of the store can append on a history the store no longer holds. Stop the
  application before a restore: see "Restoring a store" in `Decree.Store`.

  ## Snapshotting

  By default snapshots are *not* taken for an aggregate. An aggregate declares them on its
  definition:

      defmodule MyApp.ExampleAggregate do
        use Decree.Aggregate, snapshot: [every: 10, version: 1]

        # ...
      end

    - `every` - snapshot the aggregate state every so many events, a positive integer.

    - `version` - a non-negative integer, 1 when left out: the version of the snapshot's
      shape. Increment it when the state struct changes in a way an older snapshot can't be
      read into.

  `Decree.Aggregate` checks both when the module compiles.

  ### The `snapshotting:` config, a fallback

  An aggregate that declares no `snapshot:` still takes its options from the application's
  `snapshotting:` config, as before. A later release removes this fallback.

      config :my_app, MyApp.App,
        snapshotting: %{
          MyApp.ExampleAggregate => [
            snapshot_every: 10,
            snapshot_version: 1
          ]
        }

  The definition wins: a module that declares `snapshot:` and is also in the config logs a
  warning when the application starts, and its config entry is ignored.
  `Decree.Aggregate.snapshot_options/2` answers the options in force.

  ### One row per version

  The store keeps one snapshot row per stream and version. Code at version 1 and code at
  version 2 each read and write their own row, so during a rollout neither overwrites the
  other's, and a rollback finds its own row as it left it. A version bump therefore folds
  each aggregate from its events, for the new version only, until a row exists for it:
  `Decree.Aggregate.warm_snapshot/3` records that row without starting the aggregate, and
  `Decree.Aggregate.prune_snapshots/2` deletes the older versions' rows once no running code
  reads them. A hard delete of a stream deletes its rows at every version, in any pod: a
  row's foreign key to its stream cascades the delete.

  ## Personal fields

  An aggregate's fold can read an event's personal fields, listed with
  `Decree.PersonalFields.Aggregate`. When one can't be read the aggregate does not guess. It
  stops under `{:shutdown, :key_unknown}`, which prints no crash report, and the caller gets
  `{:error, :key_unknown}`. That covers populating on dispatch, the rebuild after a
  `:wrong_expected_version`, and an event appended to its stream by another process. A cold
  `aggregate_state/4` exits with the tuple a call to a stopping aggregate exits with.

  A plain `{:error, :key_unknown}` from preparing an append does not stop the aggregate: its
  state is still good.

  ## Unknown event types

  An aggregate whose stream holds an event of a type this release does not know (one appended
  by a newer release, during a rolling deploy) refuses rather than fold past it. It stops under
  `{:shutdown, :unknown_event_type}` and the caller gets `{:error, :unknown_event_type}`, in
  the same places as `:key_unknown`: populating on dispatch, the rebuild after a
  `:wrong_expected_version`, and a cold `aggregate_state/4`. A running aggregate never receives
  such an event: the event store's publisher stops a batch before it. A command it runs
  meanwhile fails to append with `:wrong_expected_version` and refuses on the rebuild. A later
  event, from a later append, is still sent, and the aggregate stops on the gap it leaves: a
  command already queued in its mailbox at that moment answers
  `{:error, :aggregate_execution_failed}`, as for any gap, and the next command refuses with
  `{:error, :unknown_event_type}`.

  `format_status/1` keeps the state, and the dispatch metadata a command carries, out of crash
  reports and `:sys.get_status/1`. An aggregate that uses `Decree.PersonalFields.Aggregate` can
  hold decrypted state, so what leaves `apply/2`, `execute/2` or `before_execute` on one is
  redacted, as that module says. There a throw leaves as an exit, `{:nocatch, reduced}`, whether
  it comes while executing a command, rebuilding the state or applying an event another process
  appended, and on a rule route it does while executing a command: `gen_server` reads a term
  thrown from a callback as its return, and a reduced `{:noreply, _}` is a valid one. The
  aggregate stops, and a caller waiting on a command gets
  `{:error, :aggregate_execution_failed}`. A throw from a `Decree.Event.Tags` implementation on
  an event with a declaration leaves the same way on any aggregate.

  ## Rules

  A route with a `Decree.Decision.Rule` reads in this process, in `execute_command`, after
  `before_execute` and before `execute/2`, so the reads hold up the mailbox as a rebuild does.
  What they answer lives in one local variable for one `execute/2` call, on a copy of the
  command, and the append goes in under a condition. Both retry loops come back through there,
  so each attempt reads afresh. See `Decree.Decision.Rule`. A route with no rule, on an
  aggregate with no command window, does none of this: it is the same append, with no
  statement added.

  ## Command window

  An aggregate that declares `use Decree.Aggregate, command_window: [ms: n]` reads the command
  index in `execute_command` too: after `before_execute`, it calls the aggregate's
  `authorize/2` on an existing stream, then reads the command item with the rule's items, if
  the route has a rule, in one read, classifies the match, and appends under the condition on
  every command. A duplicate or a reused id never reaches `execute/2`. See "Command window" in
  `Decree.Aggregate`.

  ## Telemetry

  #{telemetry_docs()}

  """

  require Logger

  alias Decree.Aggregate.Multi
  alias Decree.Aggregates.Aggregate
  alias Decree.Aggregates.AggregateStateBuilder
  alias Decree.Aggregates.ExecutionContext
  alias Decree.Decision.Dispatch
  alias Decree.Event.Append
  alias Decree.Event.Upcast
  alias Decree.EventStore
  alias Decree.EventStore.RecordedEvent
  alias Decree.PersonalFields
  alias Decree.PersonalFields.RedactedError
  alias Decree.Registration
  alias Decree.Snapshotting
  alias Decree.Store.AppendError
  alias Decree.Store.AppendResult
  alias Decree.Store.LogTerms
  alias Decree.Telemetry

  @type state :: struct()
  @type uuid :: String.t()
  @type return_event :: struct() | list(struct()) | {:ok, struct()} | {:ok, list(struct())}
  @type no_return_event :: :ok | {:ok, []} | nil | []

  @doc """
  Optionally execute a command against the aggregate. Returns either no event, one event,
  a list of events, or an error tuple.
  """
  @callback execute(aggregate :: state(), command :: struct()) ::
              return_event() | no_return_event() | {:error, term()}

  @doc """
  Apply an event to the aggregate state. Returns the updated aggregate.
  """
  @callback apply(aggregate :: state(), event :: struct()) :: state()

  @optional_callbacks execute: 2

  defstruct [
    :application,
    :aggregate_module,
    :aggregate_uuid,
    :aggregate_state,
    :snapshotting,
    # Why this aggregate must stop once it has replied, when its state can't be trusted.
    :stop_reason,
    # Its definition's command window, in milliseconds, or nil for none.
    :command_window_ms,
    aggregate_version: 0,
    lifespan_timeout: :infinity
  ]

  def start_link(config, opts) do
    {start_opts, aggregate_opts} =
      Keyword.split(opts, [:debug, :name, :timeout, :spawn_opt, :hibernate_after])

    aggregate_module = Keyword.fetch!(aggregate_opts, :aggregate_module)
    aggregate_uuid = Keyword.fetch!(aggregate_opts, :aggregate_uuid)

    unless is_atom(aggregate_module),
      do: raise(ArgumentError, message: "aggregate module must be an atom")

    unless is_binary(aggregate_uuid),
      do: raise(ArgumentError, message: "aggregate identity must be a string")

    application = Keyword.fetch!(config, :application)

    snapshot_options =
      Decree.Aggregate.resolve_snapshot_options(
        aggregate_module,
        Keyword.get(config, :snapshotting)
      )

    state = %Aggregate{
      application: application,
      aggregate_module: aggregate_module,
      aggregate_uuid: aggregate_uuid,
      snapshotting: Snapshotting.new(application, aggregate_uuid, snapshot_options),
      command_window_ms: Decree.Aggregate.command_window_ms(aggregate_module)
    }

    GenServer.start_link(__MODULE__, state, start_opts)
  end

  @doc """
  The name the aggregate process for `aggregate_uuid` registers under in `application`'s
  process registry.

  Pass it to `Decree.Registration.whereis_name/2` to find the aggregate's process, if one is
  running on this node's registry. The name is a term to pass on, not to build or match:
  its shape is not part of the contract.
  """
  @spec name(Decree.Application.t(), module(), uuid()) :: term()
  def name(application, aggregate_module, aggregate_uuid)
      when is_atom(application) and is_atom(aggregate_module) and is_binary(aggregate_uuid),
      do: {application, aggregate_module, aggregate_uuid}

  @doc """
  Execute the given command against the aggregate.

    - `aggregate_module` - the aggregate's module (e.g. `BankAccount`).
    - `aggregate_uuid` - uniquely identifies an instance of the aggregate.
    - `context` - includes command execution arguments
      (see `Decree.Aggregates.ExecutionContext` for details).
    - `timeout` - a non-negative integer which specifies how many milliseconds
      to wait for a reply, or the atom :infinity to wait indefinitely.
      The default value is five seconds (5,000ms).

  ## Return values

  Returns `{:ok, aggregate_version, events}` on success, or `{:error, error}`
  on failure.

    - `aggregate_version` - the updated version of the aggregate after executing
       the command.
    - `events` - events produced by the command, can be an empty list.

  """
  def execute(
        application,
        aggregate_module,
        aggregate_uuid,
        %ExecutionContext{} = context,
        timeout \\ 5_000
      )
      when is_atom(aggregate_module) and is_binary(aggregate_uuid) and
             (is_number(timeout) or timeout == :infinity) do
    name = via_name(application, aggregate_module, aggregate_uuid)

    try do
      GenServer.call(name, {:execute_command, context}, timeout)
    catch
      :exit, {:noproc, {GenServer, :call, [^name, {:execute_command, ^context}, ^timeout]}} ->
        {:exit, {:normal, :aggregate_stopped}}

      :exit, {:normal, {GenServer, :call, [^name, {:execute_command, ^context}, ^timeout]}} ->
        {:exit, {:normal, :aggregate_stopped}}

      # A command queued behind one whose append outcome was unknown: the
      # dispatcher retries it on a fresh aggregate.
      :exit,
      {{:shutdown, :append_outcome_unknown},
       {GenServer, :call, [^name, {:execute_command, ^context}, ^timeout]}} ->
        {:exit, {:normal, :aggregate_stopped}}

      # A command queued behind a stop, or that opened the aggregate that stopped.
      :exit,
      {{:shutdown, :key_unknown},
       {GenServer, :call, [^name, {:execute_command, ^context}, ^timeout]}} ->
        {:error, :key_unknown}

      :exit,
      {{:shutdown, :unknown_event_type},
       {GenServer, :call, [^name, {:execute_command, ^context}, ^timeout]}} ->
        {:error, :unknown_event_type}

      # An exit reason holds the call, and the call holds the context: its command and its
      # metadata. Leaving here as an exit would print them in the task's crash report. These
      # are the two answers the dispatcher gives for such an exit.
      :exit,
      {{:nodedown, _node}, {GenServer, :call, [^name, {:execute_command, ^context}, ^timeout]}} ->
        {:error, :remote_node_down}

      :exit, {_reason, {GenServer, :call, [^name, {:execute_command, ^context}, ^timeout]}} ->
        {:error, :aggregate_execution_failed}
    end
  end

  @doc false
  def aggregate_state(application, aggregate_module, aggregate_uuid, timeout \\ 5_000) do
    name = via_name(application, aggregate_module, aggregate_uuid)

    try do
      GenServer.call(name, :aggregate_state, timeout)
    catch
      :exit, {reason, {GenServer, :call, [^name, :aggregate_state, ^timeout]}}
      when reason in [:normal, :noproc] ->
        task =
          Task.async(fn -> durable_state(application, aggregate_module, aggregate_uuid) end)

        case Task.yield(task, timeout) || Task.shutdown(task) do
          {:ok, {:ok, _aggregate_version, aggregate_state}} ->
            aggregate_state

          {:ok, {:error, :key_unknown}} ->
            exit(
              {{:shutdown, :key_unknown}, {GenServer, :call, [name, :aggregate_state, timeout]}}
            )

          {:ok, {:error, :unknown_event_type}} ->
            exit(
              {{:shutdown, :unknown_event_type},
               {GenServer, :call, [name, :aggregate_state, timeout]}}
            )

          nil ->
            exit({:timeout, {GenServer, :call, [name, :aggregate_state, timeout]}})
        end
    end
  end

  @doc """
  The version of the aggregate process running for `aggregate_uuid`: the number of the last
  event its state has applied.

  It asks the running process only, and starts none. When no process is running for the
  aggregate it exits as `GenServer.call/3` does, with `{:noproc, {GenServer, :call, args}}`,
  and with `{:timeout, ...}` when the process does not answer within `timeout` milliseconds
  (5 000 by default). Compare it with the stream's version to tell whether a running
  process has applied every stored event; `durable_state/3` folds the state from the store
  instead.
  """
  @spec aggregate_version(Decree.Application.t(), module(), uuid()) :: non_neg_integer()
  @spec aggregate_version(Decree.Application.t(), module(), uuid(), timeout()) ::
          non_neg_integer()
  def aggregate_version(application, aggregate_module, aggregate_uuid, timeout \\ 5_000) do
    name = via_name(application, aggregate_module, aggregate_uuid)
    GenServer.call(name, :aggregate_version, timeout)
  end

  @doc """
  Fold the state of the aggregate `aggregate_uuid` from the event store, without its process.

  The fold runs in the caller, as a process that opens the aggregate would: it reads the
  aggregate's snapshot, at the snapshot options in force for `aggregate_module`
  (`Decree.Aggregate.snapshot_options/2`), when one exists at that version, and then applies
  each event after it. It never reads from, or starts, a running aggregate process, and takes
  no snapshot.

  Answers `{:ok, aggregate_version, aggregate_state}`, where the version is the number of the
  last event folded: `0`, with the aggregate's empty struct, for a stream with no events.
  Answers `{:error, :key_unknown}` when a personal value its snapshot or a folded event holds
  can't be read, and `{:error, :unknown_event_type}` when the stream holds an event of a type
  this release does not know; it never folds past either. A failure to read the store raises
  or exits.
  """
  @spec durable_state(Decree.Application.t(), module(), uuid()) ::
          {:ok, non_neg_integer(), state()} | {:error, :key_unknown | :unknown_event_type}
  def durable_state(application, aggregate_module, aggregate_uuid)
      when is_atom(aggregate_module) and is_binary(aggregate_uuid) do
    snapshot_options = Decree.Aggregate.snapshot_options(application, aggregate_module)

    %Aggregate{
      application: application,
      aggregate_module: aggregate_module,
      aggregate_uuid: aggregate_uuid,
      snapshotting: Snapshotting.new(application, aggregate_uuid, snapshot_options)
    }
    |> AggregateStateBuilder.populate()
    |> case do
      %Aggregate{aggregate_version: aggregate_version, aggregate_state: aggregate_state} ->
        {:ok, aggregate_version, aggregate_state}

      {:error, :key_unknown} = error ->
        error

      {:error, :unknown_event_type} = error ->
        error
    end
  end

  @doc false
  def take_snapshot(application, aggregate_module, aggregate_uuid, timeout \\ 5_000) do
    name = via_name(application, aggregate_module, aggregate_uuid)
    GenServer.call(name, :take_snapshot, timeout)
  end

  @doc """
  The state the running aggregate process `pid` holds.

  It asks that process only. It never folds the state from the store, and starts no process:
  use it when the caller has already found the process, for instance with `name/3` and
  `Decree.Registration.whereis_name/2`, and must read the state of that process and no other,
  even when another one is started under the same name meanwhile. `aggregate_state/4` reads by
  the aggregate's identity instead, and folds from the store when no process runs.

  When the process has stopped it exits as `GenServer.call/3` does, with
  `{:noproc, {GenServer, :call, args}}`, and with `{:timeout, ...}` when the process does not
  answer within `timeout` milliseconds (5 000 by default). As any call to the process does,
  the read restarts the timeout its lifespan set (`Decree.Aggregates.AggregateLifespan`).

  `pid` must be the pid of a `Decree.Aggregates.Aggregate` process: nothing checks that it
  is. The state may hold decrypted personal values (`Decree.PersonalFields`).
  """
  @spec running_state(pid()) :: state()
  @spec running_state(pid(), timeout()) :: state()
  def running_state(pid, timeout \\ 5_000)
      when is_pid(pid) and ((is_integer(timeout) and timeout >= 0) or timeout == :infinity) do
    GenServer.call(pid, :aggregate_state, timeout)
  end

  @doc """
  Stop the running aggregate process for `aggregate_uuid`, and wait until it has stopped.

  The process stops with the reason `:normal`, as its lifespan stops it. The next command to
  the aggregate opens a new process, which folds its state from the store (snapshot first),
  and `aggregate_state/4` folds from the store until then. A command sent to the process while
  it stops is retried by the dispatcher, within the command's retry attempts, as for an
  aggregate its lifespan stopped.

  Answers `:ok`. When no process is running for the aggregate on this node's registry it
  exits with `{:noproc, {GenServer, :stop, args}}`, as `GenServer.stop/3` does.
  """
  @spec shutdown(Decree.Application.t(), module(), uuid()) :: :ok
  def shutdown(application, aggregate_module, aggregate_uuid) do
    name = via_name(application, aggregate_module, aggregate_uuid)
    GenServer.stop(name)
  end

  @doc false
  @impl GenServer
  def init(%Aggregate{} = state) do
    # Initial aggregate state is populated by loading its state snapshot and/or
    # events from the event store.
    {:ok, state, {:continue, :populate_aggregate_state}}
  end

  @doc false
  @impl GenServer
  def handle_continue(:populate_aggregate_state, %Aggregate{} = state) do
    case AggregateStateBuilder.populate(state) do
      %Aggregate{} = state ->
        # Subscribe to aggregate's events to catch any events appended to its stream
        # by another process, such as directly appended to the event store.
        {:noreply, state, {:continue, :subscribe_to_events}}

      {:error, :key_unknown} ->
        Logger.warning(describe(state) <> " stopping: a personal field can't be read")

        {:stop, {:shutdown, :key_unknown}, state}

      {:error, :unknown_event_type} ->
        Logger.warning(describe(state) <> " stopping: its stream holds an unknown event type")

        {:stop, {:shutdown, :unknown_event_type}, state}
    end
  end

  @doc false
  @impl GenServer
  def handle_continue(:subscribe_to_events, %Aggregate{} = state) do
    %Aggregate{application: application, aggregate_uuid: aggregate_uuid} = state

    :ok = EventStore.subscribe(application, aggregate_uuid)

    {:noreply, state}
  end

  @doc false
  @impl GenServer
  def handle_call(:take_snapshot, _from, %Aggregate{} = state) do
    case do_take_snapshot(state) do
      {:ok, state} ->
        {:reply, :ok, state}

      {:error, _reason} = error ->
        {:reply, error, state}
    end
  end

  @doc false
  @impl GenServer
  def handle_call({:execute_command, %ExecutionContext{} = context}, from, %Aggregate{} = state) do
    %ExecutionContext{lifespan: lifespan, command: command} = context

    telemetry_metadata = telemetry_metadata(context, from, state)
    start_time = telemetry_start(telemetry_metadata)

    {result, state} = execute_command(context, state)

    lifespan_timeout =
      case result do
        {:ok, []} ->
          aggregate_lifespan_timeout(lifespan, :after_command, command)

        {:ok, events} ->
          aggregate_lifespan_timeout(lifespan, :after_event, events)

        {:error, error} ->
          aggregate_lifespan_timeout(lifespan, :after_error, error)

        {:error, error, _stacktrace} ->
          aggregate_lifespan_timeout(lifespan, :after_error, error)
      end

    formatted_reply = ExecutionContext.format_reply(result, context, state)

    %Aggregate{aggregate_version: aggregate_version, snapshotting: snapshotting} = state

    response =
      cond do
        state.stop_reason != nil ->
          # Its rebuild failed: the state kept here is behind the stream, and the next
          # command must open a fresh aggregate.
          {:stop, state.stop_reason, formatted_reply, state}

        append_outcome_unknown?(result) ->
          # The append may have been written while the state kept here is the one
          # before it. Stop, whatever the lifespan says, so the next command opens
          # a fresh aggregate that rebuilds its state from the stream.
          Logger.debug(describe(state) <> " stopping: the outcome of its append is unknown")

          {:stop, {:shutdown, :append_outcome_unknown}, formatted_reply, state}

        Snapshotting.snapshot_required?(snapshotting, aggregate_version) ->
          send(self(), {:take_snapshot, lifespan_timeout})

          # Don't reply with a lifetime because we just asked for a snapshot to
          # be taken. When it finishes, it will set the timeout.
          {:reply, formatted_reply, state}

        true ->
          state = %{state | lifespan_timeout: lifespan_timeout}

          reply_with_lifespan(formatted_reply, state)
      end

    telemetry_metadata = telemetry_metadata(context, from, state)
    telemetry_stop(start_time, telemetry_metadata, result)

    response
  end

  @doc false
  @impl GenServer
  def handle_call(:aggregate_state, _from, %Aggregate{} = state) do
    %Aggregate{aggregate_state: aggregate_state} = state

    reply_with_lifespan(aggregate_state, state)
  end

  @doc false
  @impl GenServer
  def handle_call(:aggregate_version, _from, %Aggregate{} = state) do
    %Aggregate{aggregate_version: aggregate_version} = state

    reply_with_lifespan(aggregate_version, state)
  end

  @doc false
  @impl GenServer
  def handle_info({:events, events}, %Aggregate{} = state) do
    %Aggregate{application: application, aggregate_module: aggregate_module} = state

    Logger.debug(
      describe(state) <> " received events: " <> inspect(Enum.map(events, & &1.stream_version))
    )

    try do
      fold = PersonalFields.fold_events(aggregate_module)

      {state, _answers} =
        events
        |> Enum.reject(&event_already_seen?(&1, state))
        |> Upcast.upcast_event_stream(additional_metadata: %{application: application})
        |> Enum.reduce({state, %{}}, &handle_event(&1, &2, fold))

      noreply_with_lifespan(state)
    catch
      {:error, error} ->
        Logger.debug(
          describe(state) <> " stopping due to: " <> inspect(RedactedError.reduce(error))
        )

        # Stop after event handling returned an error
        {:stop, error, state}
    end
  end

  @doc false
  @impl GenServer
  def handle_info({:take_snapshot, lifespan_timeout}, %Aggregate{} = state) do
    state = %Aggregate{state | lifespan_timeout: lifespan_timeout}

    case do_take_snapshot(state) do
      {:ok, state} ->
        noreply_with_lifespan(state)

      {:error, _error} ->
        noreply_with_lifespan(state)
    end
  end

  @doc false
  @impl GenServer
  def handle_info(:timeout, %Aggregate{} = state) do
    Logger.debug(describe(state) <> " stopping due to inactivity timeout")

    {:stop, :normal, state}
  end

  @doc false
  @impl GenServer
  def handle_info(message, %Aggregate{} = state) do
    Logger.debug(
      "received unexpected message in handle_info/2: " <> inspect(RedactedError.reduce(message))
    )

    noreply_with_lifespan(state)
  end

  defp event_already_seen?(%RecordedEvent{} = event, %Aggregate{} = state) do
    %RecordedEvent{stream_version: stream_version} = event
    %Aggregate{aggregate_version: aggregate_version} = state

    stream_version <= aggregate_version
  end

  # Handle events appended to the aggregate's stream, received by its
  # event store subscription, by applying any missed events to its state.
  defp handle_event(%RecordedEvent{} = event, {%Aggregate{} = state, answers}, fold) do
    %RecordedEvent{stream_version: stream_version} = event
    %Aggregate{aggregate_version: aggregate_version} = state

    if stream_version == aggregate_version + 1 do
      # Apply event to aggregate's state
      case AggregateStateBuilder.apply_event(event, state, fold, answers) do
        {:ok, state, answers} ->
          {state, answers}

        {:error, :key_unknown} ->
          Logger.warning(describe(state) <> " stopping: a personal field can't be read")

          # A shutdown, so no crash report prints the state
          throw({:error, {:shutdown, :key_unknown}})
      end
    else
      %RecordedEvent{data: data} = event

      Logger.debug(
        describe(state) <>
          " received an unexpected event: " <> inspect(RedactedError.module_or_reduce(data))
      )

      # Throw an error when an unexpected event is received
      throw({:error, :unexpected_event_received})
    end
  end

  # An `:unavailable` append error does not say whether the events were written.
  # A `:retryable` or `:rejected` one is a statement Postgres rolled back, so the
  # state kept here is still the stream's.
  defp append_outcome_unknown?({:error, %AppendError{class: :unavailable}}), do: true
  defp append_outcome_unknown?(_result), do: false

  defp aggregate_lifespan_timeout(lifespan, function_name, args) do
    # Take the last event or the command or error
    args = args |> List.wrap() |> Enum.take(-1)

    case apply(lifespan, function_name, args) do
      timeout when timeout in [:infinity, :hibernate] ->
        timeout

      :stop ->
        {:stop, :normal}

      {:stop, _reason} = reply ->
        reply

      timeout when is_integer(timeout) and timeout >= 0 ->
        timeout

      invalid ->
        Logger.warning(
          "Invalid timeout for aggregate lifespan " <>
            inspect(lifespan) <>
            ", expected a non-negative integer, `:infinity`, `:hibernate`, `:stop`, or `{:stop, reason}` but got: " <>
            inspect(RedactedError.reduce(invalid))
        )

        :infinity
    end
  end

  defp before_execute_command(_aggregate_state, %ExecutionContext{before_execute: nil}), do: :ok

  defp before_execute_command(aggregate_state, %ExecutionContext{} = context) do
    %ExecutionContext{handler: handler, before_execute: before_execute} = context

    Kernel.apply(handler, before_execute, [aggregate_state, context])
  end

  # A windowed aggregate's admission, ownership and authorization guards, on an existing stream
  # and before the window is read, so a refusal is never answered as a duplicate. An empty stream
  # has nothing to own yet.
  defp authorize(%Aggregate{command_window_ms: nil}, _command), do: :ok
  defp authorize(%Aggregate{aggregate_version: 0}, _command), do: :ok

  defp authorize(%Aggregate{} = state, command) do
    %Aggregate{aggregate_module: aggregate_module, aggregate_state: aggregate_state} = state

    case aggregate_module.authorize(aggregate_state, command) do
      :ok -> :ok
      {:error, _reason} = error -> error
    end
  end

  # The command `execute/2` gets, and what the append needs of the reads: a rule's, the window's,
  # or both. A rule's result stays on this copy of the command: nothing after the one call below
  # may hold it.
  defp rule_read(%ExecutionContext{rule: nil, command: command}, %Aggregate{
         command_window_ms: nil
       }),
       do: {:ok, command, nil}

  defp rule_read(%ExecutionContext{rule: rule, command: command} = context, state) do
    %Aggregate{
      application: application,
      aggregate_module: aggregate_module,
      command_window_ms: window_ms
    } = state

    case Dispatch.read_aggregate(application, aggregate_module, window_ms, context) do
      {:ok, result, rule_read} -> {:ok, ride(command, rule, result), rule_read}
      # Its own tag, so no other step's answer is read as one.
      {:retry, reason} -> {:read_again, reason}
      {:error, _reason} = error -> error
    end
  end

  defp ride(command, nil, _result), do: command
  defp ride(command, _rule, result), do: %{command | rule_result: result}

  defp execute_command(%ExecutionContext{} = context, %Aggregate{} = state) do
    %ExecutionContext{command: command, handler: handler, function: function} = context
    %Aggregate{aggregate_state: aggregate_state} = state

    Logger.debug(
      describe(state) <>
        " executing command: " <> inspect(RedactedError.module_or_reduce(command))
    )

    with :ok <- before_execute_command(aggregate_state, context),
         :ok <- authorize(state, command),
         {:ok, command, rule_read} <- rule_read(context, state) do
      case Kernel.apply(handler, function, [aggregate_state, command]) do
        {:error, _error} = reply ->
          {reply, state}

        none when none in [:ok, nil, []] ->
          {{:ok, []}, state}

        %Multi{} = multi ->
          case Multi.run(multi) do
            {:error, _error} = reply ->
              {reply, state}

            {aggregate_state, pending_events} ->
              persist_events(pending_events, aggregate_state, rule_read, context, state)
          end

        {:ok, pending_events} ->
          apply_and_persist_events(pending_events, rule_read, context, state)

        pending_events ->
          apply_and_persist_events(pending_events, rule_read, context, state)
      end
    else
      {:error, _error} = reply ->
        {reply, state}

      {:read_again, reason} ->
        retry_rule(context, state, reason)
    end
  rescue
    error ->
      {error, stacktrace} = reported_exception(context, error, __STACKTRACE__, state)

      Logger.error(
        describe(state) <>
          " raised executing a command: " <> RedactedError.format_reduced(error, stacktrace)
      )

      {{:error, error, stacktrace}, state}
  catch
    kind, value -> leave_with(kind, value, __STACKTRACE__, context, state)
  end

  # A rule route has read what any subject's events hold, so it is redacted adopted or not.
  defp reported_exception(%ExecutionContext{rule: nil}, error, stacktrace, state) do
    PersonalFields.reported_exception(state.aggregate_module, error, stacktrace)
  end

  defp reported_exception(%ExecutionContext{}, error, stacktrace, _state) do
    {RedactedError.redact(error), RedactedError.scrub_stacktrace(stacktrace)}
  end

  # An exit or a throw from the same code, and nothing rescues those. Where a decrypted value may
  # be in hand, the value is reduced and the stacktrace scrubbed, and a throw leaves as an exit.
  # Thrown out of `handle_call/3`, a term is read by `gen_server` as the callback's return, and a
  # reduced `{:noreply, _}` is a valid one: the aggregate would carry on with its state set to
  # `:redacted`, and the caller would get no reply. `{:nocatch, reduced}` is the reason an
  # uncaught throw exits with, and it is none of the reasons `execute/5` reads as a stop to
  # retry. `Decree.PersonalFields.RedactedError.leave_throw/2` is the one place that does this.
  # Elsewhere a throw reaches `gen_server` as it is, and is read as a return.
  defp leave_with(kind, value, stacktrace, %ExecutionContext{rule: rule}, state) do
    %Aggregate{aggregate_module: aggregate_module} = state

    if rule != nil or PersonalFields.adopted?(aggregate_module) do
      leave_redacted(kind, value, stacktrace)
    else
      :erlang.raise(kind, value, stacktrace)
    end
  end

  defp leave_redacted(:throw, value, stacktrace), do: RedactedError.leave_throw(value, stacktrace)

  defp leave_redacted(kind, value, stacktrace) do
    :erlang.raise(kind, RedactedError.reduce(value), RedactedError.scrub_stacktrace(stacktrace))
  end

  defp apply_and_persist_events(pending_events, rule_read, context, %Aggregate{} = state) do
    %Aggregate{aggregate_module: aggregate_module, aggregate_state: aggregate_state} = state

    pending_events = List.wrap(pending_events)
    aggregate_state = apply_events(aggregate_module, aggregate_state, pending_events)

    persist_events(pending_events, aggregate_state, rule_read, context, state)
  end

  defp apply_events(aggregate_module, aggregate_state, events) do
    Enum.reduce(events, aggregate_state, &aggregate_module.apply(&2, &1))
  end

  # An error from preparing the events is answered here, ahead of the arms below: those
  # read the event store's answer, and a `Decree.Event.Tags` implementation's is not one.
  defp persist_events(pending_events, aggregate_state, rule_read, context, state) do
    case prepare_events(pending_events, context, state) do
      {:ok, event_data} ->
        store_events(pending_events, event_data, aggregate_state, rule_read, context, state)

      {:error, _error} = reply ->
        {reply, state}
    end
  end

  defp prepare_events(pending_events, %ExecutionContext{} = context, %Aggregate{} = state) do
    %Aggregate{application: application, aggregate_uuid: aggregate_uuid} = state

    Append.prepare_events(application, aggregate_uuid, pending_events, context)
  end

  defp store_events(pending_events, event_data, aggregate_state, rule_read, context, state) do
    %Aggregate{aggregate_version: expected_version} = state

    with :ok <- append_to_stream(event_data, rule_read, state) do
      aggregate_version = expected_version + length(pending_events)

      state = %Aggregate{
        state
        | aggregate_state: aggregate_state,
          aggregate_version: aggregate_version
      }

      {{:ok, pending_events}, state}
    else
      {:error, :wrong_expected_version} ->
        # Fetch missing events from event store
        case AggregateStateBuilder.rebuild_from_events(state) do
          %Aggregate{} = state ->
            retry_command(context, state)

          {:error, :key_unknown} = reply ->
            Logger.warning(describe(state) <> " stopping: a personal field can't be read")

            {reply, %Aggregate{state | stop_reason: {:shutdown, :key_unknown}}}

          {:error, :unknown_event_type} = reply ->
            Logger.warning(describe(state) <> " stopping: its stream holds an unknown event type")

            {reply, %Aggregate{state | stop_reason: {:shutdown, :unknown_event_type}}}
        end

      {:error, :append_condition_failed} ->
        retry_rule(context, state, :append_condition_failed)

      {:error, _error} = reply ->
        {reply, state}
    end
  end

  # Only a rule route's append, or a windowed aggregate's, carries a condition, and only a
  # rule's second read on a windowed aggregate can find a command match its first did not. The
  # stream did not move, or the store would have said so first, so the state stands, and the
  # attempt reads again.
  defp retry_rule(%ExecutionContext{rule: rule} = context, %Aggregate{} = state, reason) do
    case ExecutionContext.retry_rule(context) do
      {:ok, retried} ->
        Dispatch.rule_retried(state.application, rule || state.aggregate_module, context, reason)

        execute_command(retried, state)

      reply ->
        {reply, state}
    end
  end

  # Retry command if there are any attempts left
  defp retry_command(context, %Aggregate{} = state) do
    case ExecutionContext.retry(context) do
      {:ok, context} ->
        Logger.debug(describe(state) <> " wrong expected version, retrying command")

        execute_command(context, state)

      reply ->
        Logger.debug(describe(state) <> " wrong expected version, but not retrying command")

        {reply, state}
    end
  end

  defp append_to_stream([], _rule_read, _state), do: :ok

  defp append_to_stream(event_data, rule_read, %Aggregate{} = state) do
    case store_append(event_data, rule_read, state) do
      # A store configured with `returning: :append_result` answers this for every append, and
      # the write has committed.
      {:ok, %AppendResult{}} -> :ok
      answer -> answer
    end
  end

  defp store_append(event_data, nil, %Aggregate{} = state) do
    %Aggregate{
      application: application,
      aggregate_uuid: aggregate_uuid,
      aggregate_version: expected_version
    } = state

    EventStore.append_to_stream(application, aggregate_uuid, expected_version, event_data)
  end

  defp store_append(event_data, rule_read, %Aggregate{} = state) do
    %Aggregate{
      aggregate_module: aggregate_module,
      aggregate_uuid: aggregate_uuid,
      aggregate_version: expected_version
    } = state

    Dispatch.append_rule(
      rule_read,
      aggregate_module,
      aggregate_uuid,
      expected_version,
      event_data
    )
  end

  defp do_take_snapshot(%Aggregate{} = state) do
    %Aggregate{
      aggregate_state: aggregate_state,
      aggregate_version: aggregate_version,
      snapshotting: snapshotting
    } = state

    Logger.debug(describe(state) <> " recording snapshot")

    case Snapshotting.take_snapshot(snapshotting, aggregate_version, aggregate_state) do
      {:ok, snapshotting} ->
        {:ok, %Aggregate{state | snapshotting: snapshotting}}

      {:error, reason} = error ->
        Logger.warning(
          describe(state) <> " snapshot failed due to: " <> inspect(RedactedError.reduce(reason))
        )

        error
    end
  end

  # A crash report and `:sys.get_status/1` print this. The state can hold decrypted values,
  # and a command's context holds its dispatch metadata.
  @doc false
  @impl GenServer
  def format_status(status) do
    status
    |> redact_status(:state, fn
      %Aggregate{} = state -> %Aggregate{state | aggregate_state: :redacted}
      state -> state
    end)
    |> redact_status(:message, fn
      {:execute_command, %ExecutionContext{}} -> {:execute_command, :redacted}
      message -> message
    end)
    |> redact_status(:log, fn _log -> [] end)
  end

  defp redact_status(status, key, redact) do
    case status do
      %{^key => value} -> %{status | key => redact.(value)}
      %{} -> status
    end
  end

  defp telemetry_start(telemetry_metadata) do
    Telemetry.start([:decree, :aggregate, :execute], telemetry_metadata)
  end

  defp telemetry_stop(start_time, telemetry_metadata, result) do
    event_prefix = [:decree, :aggregate, :execute]

    case result do
      {:ok, events} ->
        Telemetry.stop(event_prefix, start_time, Map.put(telemetry_metadata, :events, events))

      {:error, error} ->
        Telemetry.stop(event_prefix, start_time, Map.put(telemetry_metadata, :error, error))

      {:error, error, stacktrace} ->
        Telemetry.exception(
          event_prefix,
          start_time,
          :error,
          error,
          stacktrace,
          telemetry_metadata
        )
    end
  end

  defp telemetry_metadata(%ExecutionContext{} = context, from, %Aggregate{} = state) do
    %Aggregate{
      application: application,
      aggregate_uuid: aggregate_uuid,
      aggregate_state: aggregate_state,
      aggregate_version: aggregate_version
    } = state

    {pid, _ref} = from

    %{
      application: application,
      aggregate_uuid: aggregate_uuid,
      aggregate_state: aggregate_state,
      aggregate_version: aggregate_version,
      caller: pid,
      execution_context: context
    }
  end

  defp via_name(application, aggregate_module, aggregate_uuid) do
    name = name(application, aggregate_module, aggregate_uuid)

    Registration.via_tuple(application, name)
  end

  # The aggregate as its log lines name it: its module, the last eight characters of its id
  # (`Decree.Store.LogTerms.suffix/1`) and its version (sparkle-space/sparklespace#8358).
  defp describe(%Aggregate{} = aggregate) do
    %Aggregate{
      aggregate_module: aggregate_module,
      aggregate_uuid: aggregate_uuid,
      aggregate_version: aggregate_version
    } = aggregate

    "#{inspect(aggregate_module)}<#{LogTerms.suffix(aggregate_uuid)}@#{aggregate_version}>"
  end

  defp reply_with_lifespan(reply, state) do
    %Aggregate{lifespan_timeout: lifespan_timeout} = state

    case lifespan_timeout do
      {:stop, reason} -> {:stop, reason, reply, state}
      lifespan_timeout -> {:reply, reply, state, lifespan_timeout}
    end
  end

  defp noreply_with_lifespan(state) do
    %Aggregate{lifespan_timeout: lifespan_timeout} = state

    case lifespan_timeout do
      {:stop, reason} -> {:stop, reason, state}
      lifespan_timeout -> {:noreply, state, lifespan_timeout}
    end
  end
end
