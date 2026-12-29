defmodule Decree.Event.EventHandlerCrashReportTest do
  @moduledoc """
  A reader's crash report leaves out its last message, as an aggregate's does.
  """
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Decree.Event.Handler
  alias Decree.EventStore.RecordedEvent

  defmodule Event do
    defstruct [:value]
  end

  defmodule StoppingHandler do
    def handle(%Event{}, %{mode: :error}), do: {:error, :failed}
    def handle(%Event{}, %{mode: :raise}), do: raise("failed")
    def handle(%Event{}, %{mode: :exit}), do: exit(:failed)
    def handle(%Event{}, %{mode: :throw}), do: throw(:failed)

    def error({:error, reason}, _event, _context), do: {:stop, reason}
  end

  @value "the event's own value"

  for mode <- [:error, :raise, :exit, :throw] do
    test "a reader that stops on #{mode} logs a crash report with the event's number only" do
      log = capture_log([level: :debug], fn -> crash(unquote(mode)) end)

      assert log =~ "terminating"
      assert log =~ "Last message: {:events, [event_number: 42]}"
      refute log =~ @value
    end
  end

  describe "format_status/1" do
    test "shows only the numbers of a delivery's events, and empties the log" do
      status = %{
        state: %Handler{},
        message: {:events, [event(:raise), event(:raise)]},
        log: [:entry]
      }

      assert %{message: {:events, [event_number: 42, event_number: 42]}, log: []} =
               Handler.format_status(status)
    end

    test "shows other messages and the state as they stand" do
      state = %Handler{handler_state: :state}

      assert Handler.format_status(%{state: state, message: :flush_batch_timeout}) ==
               %{state: state, message: :flush_batch_timeout}
    end

    test "still hides a handler state that can hold a decrypted value" do
      status = %{state: %Handler{handler_state: :state, sensitive_state: true}}

      assert %{state: %Handler{handler_state: :redacted}} = Handler.format_status(status)
    end
  end

  # The handler's own process loop, without a store or an application around it.
  defp crash(mode) do
    state = %Handler{
      application: __MODULE__,
      handler_callback: :event,
      handler_name: "crash_report",
      handler_module: StoppingHandler
    }

    pid = :proc_lib.spawn(fn -> :gen_server.enter_loop(Handler, [], state) end)
    ref = Process.monitor(pid)
    send(pid, {:events, [event(mode)]})
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 5_000
  end

  defp event(mode) do
    %RecordedEvent{
      event_id: "4f1c2d7e-0000-4000-8000-000000000001",
      event_number: 42,
      stream_id: "stream",
      stream_version: 1,
      event_type: "Event",
      data: %Event{value: @value},
      metadata: %{mode: mode},
      created_at: ~U[2026-12-28 12:00:00Z]
    }
  end
end
