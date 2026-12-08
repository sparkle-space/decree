defmodule Decree.Snapshotting do
  @moduledoc """
  Read and record an aggregate's snapshot row, through the path an aggregate's own snapshots
  take.

  An aggregate process reads its snapshot when it opens and records one every so many events
  (see "Snapshotting" in `Decree.Aggregates.Aggregate`). These functions do the same for a
  caller outside the process, such as a tool that checks or prepares the rows: a snapshot is
  recorded with its personal state encrypted (`Decree.PersonalFields`), and read back only at
  the snapshot version asked for. `Decree.EventStore.read_snapshot/3` and
  `Decree.EventStore.record_snapshot/2` read and write a row as it is stored, with neither.

  Build one with `new/3`, for an application and a source (the aggregate's stream), with the
  snapshot options in force for its module, as `Decree.Aggregate.snapshot_options/2` answers
  them, or options of the caller's own:

      snapshotting =
        Decree.Snapshotting.new(
          MyApp,
          aggregate_uuid,
          Decree.Aggregate.snapshot_options(MyApp, MyApp.ExampleAggregate)
        )

      {:ok, _snapshotting} = Decree.Snapshotting.take_snapshot(snapshotting, version, state)
      {:ok, %Decree.EventStore.SnapshotData{}} = Decree.Snapshotting.read_snapshot(snapshotting)

  `Decree.Aggregate.warm_snapshot/3` records the row an aggregate would, from a fold of its
  stream, when the caller does not hold the state.
  """

  alias Decree.EventStore
  alias Decree.EventStore.{SnapshotData, TypeProvider}
  alias Decree.PersonalFields
  alias Decree.Snapshotting

  defstruct [
    :application,
    :source_uuid,
    :snapshot_every,
    :snapshot_module_version,
    snapshot_version: 0
  ]

  @typedoc """
  The snapshot settings for one source, as `new/3` builds them. Its fields are not part of the
  contract.
  """
  @opaque t :: %__MODULE__{
            application: Decree.Application.t(),
            source_uuid: String.t(),
            snapshot_every: pos_integer() | nil,
            snapshot_module_version: non_neg_integer(),
            snapshot_version: non_neg_integer()
          }

  @doc """
  The snapshot settings for the source `source_uuid` in `application`.

  `opts` are the options `Decree.Aggregate.snapshot_options/2` answers:

    - `:snapshot_every` - a positive integer. With none, or with anything else, snapshotting
      is not configured: `read_snapshot/1` answers `{:error, :snapshotting_not_configured}`.

    - `:snapshot_version` - the version of the snapshot's shape, 1 when left out. The store
      keeps one row per source and version, and these settings read and record the row at
      this version only.
  """
  @spec new(Decree.Application.t(), String.t(), keyword()) :: t()
  def new(application, source_uuid, opts) do
    %Snapshotting{
      application: application,
      source_uuid: source_uuid,
      snapshot_every: Keyword.get(opts, :snapshot_every),
      snapshot_module_version: Keyword.get(opts, :snapshot_version, 1)
    }
  end

  @doc """
  Read the source's snapshot at the settings' snapshot version. A row of another version is
  another row, and never read here.

  Answers `{:ok, snapshot}`, where `snapshot.data` is the state as recorded: personal state
  stays encrypted, as `take_snapshot/3` recorded it. Answers `{:error, :snapshotting_not_configured}` when the settings have no
  `:snapshot_every`, `{:error, :snapshot_not_found}` when there is no row at this version,
  `{:error, :outdated_snapshot}` when the row says it was taken at another version, or the
  error the store answers.
  """
  @spec read_snapshot(t()) ::
          {:ok, SnapshotData.t()}
          | {:error, :snapshotting_not_configured | :snapshot_not_found | :outdated_snapshot}
          | {:error, term()}
  def read_snapshot(%Snapshotting{} = snapshotting) do
    %Snapshotting{
      application: application,
      source_uuid: source_uuid,
      snapshot_module_version: snapshot_module_version
    } = snapshotting

    with :ok <- validate_configured(snapshotting),
         {:ok, snapshot} <-
           EventStore.read_snapshot(application, source_uuid, snapshot_module_version),
         :ok <- validate_snapshot(snapshotting, snapshot) do
      {:ok, snapshot}
    end
  end

  @doc """
  Record `source_state` as the source's snapshot at `source_version`, the number of the last
  event the state has applied: a non-negative integer. The guard is the one it has always
  had, and takes any number; a version that is not a non-negative integer is outside this
  contract.

  Recorded as the source's row at the settings' snapshot version, replacing only that
  version's row. It records whether or not the settings have a `:snapshot_every`, and
  whatever the version: the caller chooses what to record. Answers `{:ok, snapshotting}`, the
  settings with the version recorded, or `{:error, reason}`: the store answers
  `{:error, :stream_not_found}` for a source with no stream.

  The state an aggregate lists with `Decree.PersonalFields.Aggregate` is encrypted on a copy.
  Anything that stops that records no snapshot, and there is no plaintext fallback: the error
  it answers is returned, such as `{:error, :key_unknown}`. A state the serializer cannot
  encode raises, as it would in the aggregate.
  """
  @spec take_snapshot(t(), non_neg_integer(), struct()) :: {:ok, t()} | {:error, term()}
  def take_snapshot(%Snapshotting{} = snapshotting, source_version, source_state)
      when is_number(source_version) do
    %Snapshotting{
      application: application,
      source_uuid: source_uuid,
      snapshot_module_version: snapshot_module_version
    } = snapshotting

    with {:ok, protected_state} <-
           PersonalFields.encrypt_state(application, source_uuid, source_state) do
      snapshot = %SnapshotData{
        source_uuid: source_uuid,
        source_version: source_version,
        source_type: TypeProvider.to_string(source_state),
        snapshot_version: snapshot_module_version,
        data: protected_state,
        metadata: %{"snapshot_module_version" => snapshot_module_version}
      }

      case EventStore.record_snapshot(application, snapshot) do
        :ok -> {:ok, %Snapshotting{snapshotting | snapshot_version: source_version}}
        {:error, error} -> {:error, error}
      end
    end
  end

  # Take a snapshot now?
  @doc false
  def snapshot_required?(%Snapshotting{} = snapshotting, source_version)
      when is_integer(source_version) do
    %Snapshotting{snapshot_every: snapshot_every, snapshot_version: snapshot_version} =
      snapshotting

    enabled?(snapshotting) && source_version - snapshot_version >= snapshot_every
  end

  defp validate_configured(%Snapshotting{} = snapshotting) do
    if enabled?(snapshotting) do
      :ok
    else
      {:error, :snapshotting_not_configured}
    end
  end

  # Is snapshotting configured?
  defp enabled?(%Snapshotting{snapshot_every: snapshot_every}),
    do: is_integer(snapshot_every) && snapshot_every > 0

  # Was the snapshot taken at the expected module version?
  defp validate_snapshot(%Snapshotting{} = snapshotting, %SnapshotData{} = snapshot) do
    %Snapshotting{snapshot_module_version: snapshot_module_version} = snapshotting
    %SnapshotData{metadata: metadata} = snapshot

    if Map.get(metadata, "snapshot_module_version", 1) == snapshot_module_version do
      :ok
    else
      {:error, :outdated_snapshot}
    end
  end
end
