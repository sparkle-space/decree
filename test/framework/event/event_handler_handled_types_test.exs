defmodule Decree.Event.EventHandlerHandledTypesTest do
  use Decree.PostgresCase

  # `subscribe_to: :handled_types` (sparkle-space/sparklespace#9636): a handler subscribes to
  # `{:query, [Decree.Query.types(modules)]}` for the modules its `__handled_types__/0` closes
  # over, so its catch-up reads only those types. A handler with an open head, or none naming
  # an event, cannot opt in.
  #
  # The proof the read is filtered is the behaviour only a filtered read has (the design's
  # section 3.4): a corrupt event of a type the handler does not consume no longer holds it.
  # decree's test build does not consolidate protocols, so the handler hands the upcaster
  # lookup's answer to the facade through `subscription_opts: [upcaster_impls: ...]`, the one
  # seam; without it the subscription is unfiltered, and holds.

  import ExUnit.CaptureLog
  import ExUnit.CaptureIO

  alias Decree.FrameworkStorage
  alias Decree.Store.{Config, RecordedEvent}
  alias Decree.Store.Storage.Appender
  alias Decree.UUID

  @marker "handled-types-corrupt-payload-marker"
  @sink :event_handler_handled_types_test

  defmodule Wanted do
    @derive Jason.Encoder
    defstruct [:note]
  end

  defmodule Other do
    @derive Jason.Encoder
    defstruct [:note]
  end

  defmodule Consumer do
    @moduledoc false

    use Decree.Event.Handler,
      application: Decree.DefaultApp,
      name: __MODULE__,
      subscribe_to: :handled_types

    alias Decree.Event.EventHandlerHandledTypesTest.Wanted

    def handle(%Wanted{}, %{event_number: event_number}) do
      send(:event_handler_handled_types_test, {:handled, event_number})

      :ok
    end
  end

  defmodule OpenHandler do
    @moduledoc false

    use Decree.Event.Handler,
      application: Decree.DefaultApp,
      name: __MODULE__,
      personal_fields: :opaque

    def handle(%_{}, _metadata), do: :ok
  end

  defmodule Headless do
    @moduledoc false

    use Decree.Event.Handler, application: Decree.DefaultApp, name: __MODULE__
  end

  setup do
    Process.register(self(), @sink)

    conn = start_supervised!({Postgrex, Config.default_postgrex_opts(FrameworkStorage.config())})
    start_supervised!(Decree.DefaultApp)

    stream = "handled-types-" <> UUID.uuid4()

    events = [
      event(stream, 1, Wanted, Jason.encode!(%Wanted{note: "first"})),
      event(stream, 2, Other, @marker),
      event(stream, 3, Wanted, Jason.encode!(%Wanted{note: "third"}))
    ]

    :ok = Appender.append(conn, nil, events, schema: "public")

    :ok
  end

  describe "a handler subscribed to its handled types" do
    test "reads past a corrupt event of a type it does not handle" do
      start_supervised!(
        {Consumer,
         start_from: :origin, subscription_opts: [upcaster_impls: {:consolidated, [Any]}]}
      )

      assert_receive {:handled, 1}
      assert_receive {:handled, 3}
    end

    test "reads every event, and holds on the corrupt one, when upcasters are not consolidated" do
      log =
        capture_log(fn ->
          start_supervised!({Consumer, start_from: :origin})

          assert_receive {:handled, 1}
          refute_receive {:handled, 3}, 1_000
        end)

      assert log =~ "not consolidated"
    end

    test "takes no answer for the upcaster lookup through its subscription options" do
      log =
        capture_log(fn ->
          start_supervised!(
            {Consumer,
             start_from: :origin, subscription_opts: [upcaster_impls: {:consolidated, [Any]}]}
          )

          assert_receive {:handled, 1}
          refute_receive {:handled, 3}, 1_000
        end)

      assert log =~ "not consolidated"
    end

    test "cannot be started with an open head" do
      error =
        assert_raise ArgumentError, fn ->
          OpenHandler.start_link(subscribe_to: :handled_types)
        end

      assert error.message =~ inspect(OpenHandler)
      assert error.message =~ "handled types"
    end

    test "cannot be started when its heads name no event" do
      error =
        assert_raise ArgumentError, fn ->
          Headless.start_link(subscribe_to: :handled_types)
        end

      assert error.message =~ inspect(Headless)
      assert error.message =~ "names no event"
    end
  end

  describe "`subscribe_to: :handled_types` on `use`" do
    test "is a CompileError naming the module and the line of an open head" do
      {name, source} =
        handler_source("""
          def handle(%#{inspect(Wanted)}{}, _metadata), do: :ok
          def handle(%{note: _note}, _metadata), do: :ok
        """)

      error = assert_raise CompileError, fn -> compile(source) end

      assert error.description =~ name
      assert error.description =~ "line 4"
    end

    test "is a CompileError for a `handle_batch/1` handler" do
      {name, source} =
        handler_source("  def handle_batch(_events), do: :ok", ", batch_size: 2")

      error = assert_raise CompileError, fn -> compile(source) end

      assert error.description =~ name
      assert error.description =~ "line 3"
    end

    test "is a CompileError for a handler whose heads name no event" do
      for body <- ["", "  def handle(_event, _metadata), do: :ok"] do
        {name, source} = handler_source(body)

        error = assert_raise CompileError, fn -> compile(source) end

        assert error.description =~ name
        assert error.description =~ "names no event"
      end
    end
  end

  defp handler_source(body, options \\ "") do
    name = "Decree.Event.EventHandlerHandledTypesTest.H#{System.unique_integer([:positive])}"

    source = """
    defmodule #{name} do
      use Decree.Event.Handler, application: Decree.DefaultApp, name: "#{name}", personal_fields: :opaque, subscribe_to: :handled_types#{options}
    #{body}
    end
    """

    {name, source}
  end

  defp compile(source), do: with_io(:stderr, fn -> Code.compile_string(source) end)

  defp event(stream, number, module, data) do
    %RecordedEvent{
      event_id: UUID.uuid4(),
      event_number: number,
      stream_uuid: stream,
      stream_version: number,
      correlation_id: nil,
      causation_id: nil,
      event_type: Atom.to_string(module),
      data: data,
      metadata: "{}",
      created_at: DateTime.utc_now()
    }
  end
end
