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
    def handle(%Event{}, %{mode: :retry}), do: {:error, :failed}

    def handle_batch(_events), do: {:error, :failed}

    def error({:error, _reason}, _event, %{metadata: %{mode: :retry}, context: context})
        when context == %{},
        do: {:retry, 1, %{retried: true}}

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

  test "a reader that stops when its batch is flushed on time logs the numbers of the batch" do
    state = %{callback(:batch) | batch_size: 10, batch_timeout: 1, batch_buffer: []}

    log =
      capture_log([level: :debug], fn -> crash(state, [[event(:error)], [event(:error, 43)]]) end)

    assert log =~ "Last message: :flush_batch_timeout"
    assert log =~ "batch_buffer: [event_number: 42, event_number: 43]"
    refute log =~ @value
  end

  test "a reader that stops on a retry logs the numbers of the events that wait behind it" do
    deliveries = [[event(:retry), event(:error, 43)], [event(:error, 44)]]

    log = capture_log([level: :debug], fn -> crash(callback(:event), deliveries) end)

    assert log =~ "Last message: {:retry_wait, "
    assert log =~ "rest: [event_number: 43]"
    assert log =~ "deferred: [events: [event_number: 44]]"
    refute log =~ @value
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

  # The handler's own process loop, without a store or an application around it. All the
  # deliveries are in its mailbox before it starts, so a timer it sets comes after them.
  defp crash(mode) when is_atom(mode), do: crash(callback(:event), [[event(mode)]])

  defp crash(%Handler{} = state, deliveries) do
    pid =
      :proc_lib.spawn(fn ->
        for events <- deliveries, do: send(self(), {:events, events})
        :gen_server.enter_loop(Handler, [], state)
      end)

    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 5_000
  end

  defp callback(callback) do
    %Handler{
      application: __MODULE__,
      handler_callback: callback,
      handler_name: "crash_report",
      handler_module: StoppingHandler
    }
  end

  defp event(mode, number \\ 42) do
    %RecordedEvent{
      event_id: "4f1c2d7e-0000-4000-8000-000000000001",
      event_number: number,
      stream_id: "stream",
      stream_version: 1,
      event_type: "Event",
      data: %Event{value: @value},
      metadata: %{mode: mode},
      created_at: ~U[2026-12-28 12:00:00Z]
    }
  end
end
