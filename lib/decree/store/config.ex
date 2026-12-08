defmodule Decree.Store.Config do
  @moduledoc """
  Provides access to the Decree.Store configuration.
  """

  @doc """
  Get the event store configuration for the environment.
  """
  def get(event_store, otp_app) do
    Application.get_env(otp_app, event_store, [])
  end

  @doc """
  Get the connection pool module for postgrex.
  """
  def get_pool do
    case Code.ensure_loaded?(DBConnection.ConnectionPool) do
      true -> DBConnection.ConnectionPool
      false -> DBConnection.Poolboy
    end
  end

  @doc """
  Get the event store configuration for the environment.
  """
  def parsed(event_store, otp_app) do
    get(event_store, otp_app) |> parse()
  end

  @doc """
  Normalizes the event store configuration.
  """
  defdelegate parse(config), to: Decree.Store.Config.Parser

  @doc false
  defdelegate all, to: Decree.Store.Config.Store

  @doc false
  defdelegate associate(name, pid, event_store, config), to: Decree.Store.Config.Store

  @doc false
  defdelegate lookup(name), to: Decree.Store.Config.Store, as: :get

  @doc false
  defdelegate lookup(name, setting), to: Decree.Store.Config.Store, as: :get

  @doc """
  Get the data type used to store event data and metadata.

  Supported data types are:

    - "bytea" - Allows storage of binary strings.
    - "jsonb" - Native JSON type, data is stored in a decomposed binary format
      that makes it slightly slower to input due to added conversion overhead,
      but significantly faster to process, since no reparsing is needed.
  """
  def column_data_type(event_store, config) do
    case Keyword.get(config, :column_data_type, "bytea") do
      valid when valid in ["bytea", "jsonb"] ->
        valid

      invalid ->
        raise ArgumentError,
              inspect(event_store) <>
                " `:column_data_type` expects either \"bytea\" or \"jsonb\" but got: " <>
                inspect(invalid)
    end
  end

  @doc """
  Get the column type used to store the correlation identifier.

  Supported types are:

    - "uuid" - Enforces UUID format. The identifier must be a valid UUID.
    - "text" - Allows any string value as an identifier.
  """
  def correlation_id_type(event_store, config) do
    case Keyword.get(config, :correlation_id_type, "uuid") do
      valid when valid in ["uuid", "text"] ->
        valid

      invalid ->
        raise ArgumentError,
              inspect(event_store) <>
                " `:correlation_id_type` expects either \"uuid\" or \"text\" but got: " <>
                inspect(invalid)
    end
  end

  @doc """
  Get the column type used to store the causation identifier.

  Supported types are:

    - "uuid" - Enforces UUID format. The identifier must be a valid UUID.
    - "text" - Allows any string value as an identifier.
  """
  def causation_id_type(event_store, config) do
    case Keyword.get(config, :causation_id_type, "uuid") do
      valid when valid in ["uuid", "text"] ->
        valid

      invalid ->
        raise ArgumentError,
              inspect(event_store) <>
                " `:causation_id_type` expects either \"uuid\" or \"text\" but got: " <>
                inspect(invalid)
    end
  end

  @postgrex_connection_opts [
    :after_connect,
    :after_connect_timeout,
    :backoff_max,
    :backoff_min,
    :backoff_type,
    :configure,
    :connect_timeout,
    :connection_listeners,
    :database,
    :disconnect_on_error_codes,
    :endpoints,
    :handshake_timeout,
    :hostname,
    :idle_interval,
    :max_restarts,
    :max_seconds,
    :parameters,
    :password,
    :ping_timeout,
    :pool,
    :pool_size,
    :port,
    :prepare,
    :queue_interval,
    :queue_target,
    :search_path,
    :show_sensitive_data_on_connection_error,
    :socket,
    :socket_dir,
    :socket_options,
    :ssl,
    :ssl_opts,
    :timeout,
    :transactions,
    :types,
    :username
  ]

  @doc """
  The options of `config`, an event store's parsed config, that `Postgrex.start_link/1` takes
  to connect to the store's database: host, credentials, SSL and the like.

  Use it to open a connection of the caller's own to the store's database. It keeps the
  config's own pool options, such as `:pool_size`, and sets no name. It does not apply the
  session-mode endpoint: for a session that holds advisory locks, use
  `advisory_locks_postgrex_opts/1`.
  """
  @spec default_postgrex_opts(keyword()) :: keyword()
  def default_postgrex_opts(config) do
    Keyword.take(config, @postgrex_connection_opts)
  end

  def postgrex_opts(config, name) do
    [
      pool_size: 10,
      queue_target: 50,
      queue_interval: 1_000
    ]
    |> Keyword.merge(config)
    |> Keyword.take(@postgrex_connection_opts)
    |> Keyword.put(:backoff_type, :exp)
    |> Keyword.put(:name, name)
  end

  def postgrex_notifications_opts(config, name) do
    config
    |> session_mode_pool_config()
    |> default_postgrex_opts()
    |> Keyword.put(:auto_reconnect, true)
    |> Keyword.put(:backoff_type, :exp)
    |> Keyword.put(:pool_size, 1)
    |> Keyword.put(:sync_connect, false)
    |> Keyword.put(:name, name)
  end

  @doc """
  The options of `config`, an event store's parsed config, that `Postgrex.start_link/1` takes
  to open a session for advisory locks: the connection the store takes its own locks on.

  It is a single session (`pool_size: 1`), on the session-mode endpoint when the config names
  one (`session_mode_url`), so that a lock is taken and released on the same database
  session even when the store's main URL goes through a transaction pooler. The Postgrex
  process stops when the database connection is lost, instead of connecting again: the
  session's locks are lost with it, and the holder learns so. Open the session a caller passes
  to `Decree.Store.Locks` with it.
  """
  @spec advisory_locks_postgrex_opts(keyword()) :: keyword()
  def advisory_locks_postgrex_opts(config) do
    config
    |> session_mode_pool_config()
    |> default_postgrex_opts()
    |> Keyword.put(:backoff_type, :stop)
    |> Keyword.put(:pool_size, 1)
  end

  # Get the optional session mode pool to be used for persistent Postgres
  # connections (advisory locks and notifications). Uses the default Postgres
  # configuration if not specified.
  defp session_mode_pool_config(config) do
    config
    |> Keyword.merge(Keyword.get(config, :session_mode_pool, []))
  end
end
