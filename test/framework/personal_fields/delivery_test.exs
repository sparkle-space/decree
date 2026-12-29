defmodule Decree.PersonalFields.DeliveryTest do
  use Decree.PersonalFields.Case

  import ExUnit.CaptureLog

  alias Decree.Event.FailureContext
  alias Decree.PersonalFields.Fixtures.{Handler, Leaky, LeakyReporting, OpaqueHandler}
  alias Decree.PersonalFields.Fixtures.{RetryingErrors, SkippingErrors}
  alias Decree.PersonalFields.Fixtures.Events.{Leak, Plain, Registered}
  alias Decree.PersonalFields.RedactedError

  @handler_name inspect(Handler)

  describe "a handler that names an event" do
    setup do
      start_supervised!(App)

      :ok
    end

    test "receives plaintext, and its metadata enriched from the copy", context do
      %{stream: stream, subject: subject} = context

      dispatch!(stream, %Registered{user_id: subject, email: email()},
        metadata: %{"email" => email(), "password_hash" => "hash", "who" => "alice"}
      )

      start_supervised!({Handler, start_from: :origin})

      assert_receive {:handled, %Registered{email: "alice@secret.example"}, metadata}

      assert %{
               :stream_id => ^stream,
               :handler_name => @handler_name,
               "email" => "alice@secret.example",
               "password_hash" => "hash",
               "who" => "alice"
             } = metadata
    end

    test "one lookup per subject per delivered event", context do
      %{stream: stream, subject: subject, conn: conn} = context

      dispatch!(stream, %Registered{user_id: subject, email: email()},
        metadata: %{"email" => email(), "password_hash" => "hash"}
      )

      before = Keys.lookups(subject)

      start_supervised!({Handler, start_from: :origin})
      assert_receive {:handled, %Registered{}, _metadata}
      Wait.until(fn -> assert acked(conn, @handler_name) == 1 end)

      assert Keys.lookups(subject) == before + 1
    end

    test "an event it does not name reaches the catch-all stored, unlooked up", context do
      %{conn: conn, stream: stream, subject: subject} = context

      dispatch!(stream, %Leak{user_id: subject, email: email()})
      Keys.set(subject, :unknown)
      before = Keys.lookups(subject)

      start_supervised!({Handler, start_from: :origin})

      Wait.until(fn -> assert acked(conn, @handler_name) == 1 end)

      assert Keys.lookups(subject) == before
      refute_received {:handled, _event, _metadata}
    end

    test "`:opaque` decrypts nothing", %{conn: conn, stream: stream, subject: subject} do
      dispatch!(stream, %Registered{user_id: subject, email: email()},
        metadata: %{"password_hash" => "hash"}
      )

      Keys.set(subject, :unknown)
      before = Keys.lookups(subject)

      start_supervised!({OpaqueHandler, start_from: :origin})

      # A decoded nested map keeps string keys (no atom is made from payload keys).
      assert_receive {:opaque, %Registered{email: %{"$pf" => 1}}, metadata}
      assert %{"$pf" => 1} = metadata["password_hash"]
      assert Keys.lookups(subject) == before

      Wait.until(fn -> assert acked(conn, inspect(OpaqueHandler)) == 1 end)
    end
  end

  describe "a sustained unknown key" do
    test "holds the handler past its own `error/3`, and loses nothing", context do
      %{conn: conn, stream: stream, subject: subject} = context

      start_supervised!({App, on_event_handler_error: RetryingErrors})

      dispatch!(stream, %Registered{user_id: subject, email: nil},
        metadata: %{"password_hash" => "hash"}
      )

      stored = rows(conn, "events", "data, metadata")
      Keys.set(subject, :unknown)

      start_supervised!({Handler, start_from: :origin})

      for attempt <- 1..7 do
        assert_receive {:held, ^attempt, {:error, :key_unknown}}
        assert acked(conn, @handler_name) == 0
      end

      refute_received {:handled, _event, _metadata}
      refute_received {:module_error, _error}

      Keys.set(subject, :key)

      assert_receive {:handled, %Registered{}, %{"password_hash" => "hash"}}
      Wait.until(fn -> assert acked(conn, @handler_name) == 1 end)

      refute_receive {:handled, _event, _metadata}
      refute_received {:module_error, _error}
      assert rows(conn, "events", "data, metadata") == stored
    end

    for posture <- [nil, :stop, :backoff] do
      test "under `#{inspect(posture)}` stops the handler with nothing acked", context do
        %{conn: conn, stream: stream, subject: subject} = context

        start_supervised!({App, on_event_handler_error: unquote(posture)})

        dispatch!(stream, %Registered{user_id: subject, email: email()})
        Keys.set(subject, :unknown)
        Process.flag(:trap_exit, true)

        {:ok, handler} = Handler.start_link(start_from: :origin)

        assert_receive {:EXIT, ^handler, :key_unknown}
        assert acked(conn, @handler_name) == 0
        refute_received {:module_error, _error}
        refute_received {:handled, _event, _metadata}
      end
    end

    test "under a module that answers `:skip` stops the handler", context do
      %{conn: conn, stream: stream, subject: subject} = context

      start_supervised!({App, on_event_handler_error: SkippingErrors})

      dispatch!(stream, %Registered{user_id: subject, email: email()})
      Keys.set(subject, :unknown)
      Process.flag(:trap_exit, true)

      {:ok, handler} = Handler.start_link(start_from: :origin)

      assert_receive {:asked_to_skip, {:error, :key_unknown}}
      assert_receive {:EXIT, ^handler, :key_unknown}
      assert acked(conn, @handler_name) == 0
    end

    test "logs at warning, without the event", %{stream: stream, subject: subject} do
      start_supervised!({App, on_event_handler_error: RetryingErrors})

      dispatch!(stream, %Registered{user_id: subject, email: email()})
      Keys.set(subject, :unknown)

      attach_telemetry([[:decree, :event, :handle, :stop]])

      log =
        capture_log([level: :warning], fn ->
          start_supervised!({Handler, start_from: :origin})
          assert_receive {:held, 2, {:error, :key_unknown}}
        end)

      assert log =~ "can't read a personal field of event #1"
      refute log =~ "[error]"
      refute log =~ "$pf"
      refute log =~ "failed to handle event"

      assert [{:telemetry, _event, _measurements, metadata} | _rest] = flush_telemetry()
      assert metadata.error == :key_unknown
    end
  end

  describe "the set derived from the heads" do
    setup do
      start_supervised!(App)
      Code.put_compiler_option(:ignore_module_conflict, true)
      on_exit(fn -> Code.put_compiler_option(:ignore_module_conflict, false) end)

      :ok
    end

    @with_clause """
    defmodule Decree.PersonalFields.DeliveryTest.Compiled do
      use Decree.Event.Handler,
        application: Decree.PersonalFields.Fixtures.App,
        name: "compiled"

      alias Decree.PersonalFields.Fixtures.Events.{Plain, Registered}
      alias Decree.PersonalFields.Fixtures.Keys

      def handle(%Plain{}, _metadata), do: :ok

      def handle(%Registered{} = event, _metadata) do
        Keys.notify({:compiled, event})
        :ok
      end
    end
    """

    @without_clause """
    defmodule Decree.PersonalFields.DeliveryTest.Compiled do
      use Decree.Event.Handler,
        application: Decree.PersonalFields.Fixtures.App,
        name: "compiled"

      alias Decree.PersonalFields.Fixtures.Events.Plain

      def handle(%Plain{}, _metadata), do: :ok
    end
    """

    # Compiled at runtime by these tests, so the compiler can't see these calls.
    defp compiled, do: Decree.PersonalFields.DeliveryTest.Compiled

    defp personal_fields, do: apply(compiled(), :__personal_fields__, [])

    defp deliver(name) do
      {:ok, handler} = apply(compiled(), :start_link, [[name: name, start_from: :origin]])

      handler
    end

    test "a removed clause leaves that event undecrypted, and restoring it decrypts", context do
      %{conn: conn, stream: stream, subject: subject} = context

      dispatch!(stream, %Registered{user_id: subject, email: email()})

      Code.compile_string(@with_clause)

      assert personal_fields() == %{Plain => true, Registered => true}

      deliver("with-clause")
      assert_receive {:compiled, %Registered{email: "alice@secret.example"}}
      Wait.until(fn -> assert acked(conn, "with-clause") == 1 end)

      Code.compile_string(@without_clause)
      assert personal_fields() == %{Plain => true}

      before = Keys.lookups(subject)

      deliver("without-clause")
      Wait.until(fn -> assert acked(conn, "without-clause") == 1 end)

      assert Keys.lookups(subject) == before
      refute_received {:compiled, _event}

      Code.compile_string(@with_clause)
      deliver("restored")

      assert_receive {:compiled, %Registered{email: "alice@secret.example"}}
      assert Keys.lookups(subject) == before + 1
    end
  end

  describe "a failure on a decrypted event" do
    setup %{stream: stream, subject: subject} do
      start_supervised!(App)

      attach_telemetry([
        [:decree, :event, :handle, :stop],
        [:decree, :event, :handle, :exception]
      ])

      [
        plaintext: email(),
        leak: fn mode ->
          dispatch!(stream, %Leak{user_id: subject, email: email(), mode: mode})
        end
      ]
    end

    defp failing_run(handler, opts \\ []) do
      Process.flag(:trap_exit, true)

      capture_log(fn ->
        {:ok, pid} = handler.start_link([start_from: :origin] ++ opts)

        assert_receive {:EXIT, ^pid, reason}
        send(self(), {:stopped_with, reason})

        # A crash report is written after the exit.
        Process.sleep(50)
      end)
    end

    defp assert_nothing_shown(log, plaintext) do
      telemetry = flush_telemetry()

      refute log =~ plaintext
      refute log =~ "secret.example"
      refute inspect(telemetry, limit: :infinity, printable_limit: :infinity) =~ "secret.example"

      assert_received {:stopped_with, reason}
      refute inspect(reason, limit: :infinity) =~ "secret.example"

      reason
    end

    for {mode, type} <- [
          {"match", MatchError},
          {"clause", FunctionClauseError},
          {"database", Decree.PersonalFields.Fixtures.UniqueViolation}
        ] do
      test "a raise (#{mode}) carries nothing", %{leak: leak, plaintext: plaintext} do
        leak.(unquote(mode))

        log = failing_run(Leaky)

        assert_nothing_shown(log, plaintext)
        assert log =~ inspect(unquote(type))
        assert log =~ "details redacted"
      end
    end

    test "an `{:error, reason}` return shows reduced", %{leak: leak, plaintext: plaintext} do
      leak.("error")

      log = failing_run(Leaky)

      assert {:bad, :redacted} = assert_nothing_shown(log, plaintext)
    end

    test "an invalid return does not show its value", %{leak: leak, plaintext: plaintext} do
      leak.("invalid")

      log = failing_run(Leaky)

      assert :invalid_return_value = assert_nothing_shown(log, plaintext)
    end

    test "an exit carries nothing", %{leak: leak, plaintext: plaintext} do
      leak.("exit")

      log = failing_run(Leaky)

      assert {:gave_up, :redacted} = assert_nothing_shown(log, plaintext)
    end

    test "a throw carries nothing", %{leak: leak, plaintext: plaintext} do
      leak.("throw")

      log = failing_run(Leaky)

      assert {:nocatch, {:error, :redacted}} = assert_nothing_shown(log, plaintext)
    end

    # Read as a return, the throw would leave the handler running with its state set to
    # `:redacted`, for the next event to meet.
    for {shape, mode} <- [{"{:noreply, secret}", "noreply"}, {"{:reply, :ok, secret}", "reply"}] do
      test "a throw of `#{shape}` stops the handler", %{leak: leak, plaintext: plaintext} do
        leak.(unquote(mode))

        log = failing_run(Leaky)

        assert assert_nothing_shown(log, plaintext) ==
                 {:nocatch, {unquote(String.to_atom(mode)), :redacted}}

        # The event was not acknowledged, so the next handler meets it again, and stops the same.
        log = failing_run(Leaky)

        assert assert_nothing_shown(log, plaintext) ==
                 {:nocatch, {unquote(String.to_atom(mode)), :redacted}}
      end
    end

    test "`error/3` gets a return as it stands, and ciphertext for the event", context do
      %{leak: leak, plaintext: plaintext, stream: stream} = context
      leak.("error")

      log = failing_run(LeakyReporting)

      assert_received {:error_handed, {:error, {:bad, ^plaintext}}, event, failure_context}
      # A decoded nested map keeps string keys (no atom is made from payload keys).
      assert %Leak{email: %{"$pf" => 1}} = event
      assert %FailureContext{metadata: %{stream_id: ^stream}} = failure_context
      refute inspect(event, limit: :infinity) =~ "secret.example"

      assert_nothing_shown(log, plaintext)
    end

    test "`error/3` gets a raise redacted, with a scrubbed stacktrace", context do
      %{leak: leak, plaintext: plaintext} = context
      leak.("clause")

      log = failing_run(LeakyReporting)

      assert_received {:error_handed, {:error, %RedactedError{type: type} = error}, _event,
                       %FailureContext{stacktrace: stacktrace}}

      assert type == FunctionClauseError
      assert [{_module, _function, arity, _location} | _frames] = stacktrace
      assert is_integer(arity)
      refute inspect({error, stacktrace}, limit: :infinity) =~ "secret.example"

      assert_nothing_shown(log, plaintext)
    end

    for {mode, pg_code, class} <- [
          {"admin_shutdown", "57P01", :unavailable},
          {"unique_violation", "23505", :rejected}
        ] do
      test "`error/3` gets a database error's SQLSTATE and class (#{mode}), and nothing else",
           context do
        %{leak: leak, plaintext: plaintext} = context
        leak.(unquote(mode))

        log = failing_run(LeakyReporting)

        assert_received {:error_handed, {:error, %RedactedError{} = error}, _event,
                         %FailureContext{stacktrace: stacktrace}}

        assert Map.from_struct(error) == %{
                 __exception__: true,
                 type: Postgrex.Error,
                 pg_code: unquote(pg_code),
                 class: unquote(class)
               }

        shown =
          inspect({error, stacktrace}, limit: :infinity, printable_limit: :infinity) <>
            Exception.message(error) <> log

        for leaked <-
              [plaintext, "secret.example", "pg_message_of_", "Key (email)"] ++
                ["pg_table_of_", "pg_column_of_", "pg_constraint_of_", "pg_hint_of_"] ++
                ["pg_query_of_"] do
          refute shown =~ leaked
        end

        assert_nothing_shown(log, plaintext)
      end
    end
  end

  describe "a handler that keeps a decrypted value as its state" do
    alias Decree.PersonalFields.Fixtures.{StatefulHandler, StatefulReporting}

    @handle_events [
      [:decree, :event, :handle, :start],
      [:decree, :event, :handle, :stop],
      [:decree, :event, :handle, :exception]
    ]

    setup %{stream: stream, subject: subject} do
      start_supervised!(App)
      attach_telemetry(@handle_events)

      dispatch!(stream, %Registered{user_id: subject, email: email()})

      :ok
    end

    defp status(pid),
      do: inspect(:sys.get_status(pid), limit: :infinity, printable_limit: :infinity)

    test "the telemetry shows `:redacted`, and the handler still gets the state", context do
      %{conn: conn, stream: stream} = context

      dispatch!(stream, [%Plain{note: "ok"}, %Plain{note: "keep"}, %Plain{note: "ok"}])

      pid = start_supervised!({StatefulHandler, start_from: :origin})

      assert_receive {:state_given, "alice@secret.example"}
      assert_receive {:state_given, "alice@secret.example"}
      Wait.until(fn -> assert acked(conn, inspect(StatefulHandler)) == 4 end)

      telemetry = flush_telemetry()

      refute inspect(telemetry, limit: :infinity) =~ "secret.example"

      assert [{:telemetry, [:decree, :event, :handle, :stop], _, first} | _rest] =
               Enum.reverse(Enum.filter(telemetry, &(elem(&1, 1) == Enum.at(@handle_events, 1))))

      assert first.handler_state == :redacted

      assert status(pid) =~ "handler_state: :redacted"
      refute status(pid) =~ "secret.example"
    end

    for {mode, type} <- [
          {"match", "MatchError"},
          {"clause", "FunctionClauseError"},
          {"database", "UniqueViolation"}
        ] do
      test "a later raise (#{mode}) on an undeclared event shows nothing", %{stream: stream} do
        dispatch!(stream, %Plain{note: unquote(mode)})
        Process.flag(:trap_exit, true)

        log =
          capture_log([level: :info], fn ->
            {:ok, pid} = StatefulHandler.start_link(start_from: :origin)

            assert_receive {:EXIT, ^pid, reason}
            refute inspect(reason, limit: :infinity) =~ "secret.example"

            Process.sleep(50)
          end)

        assert log =~ unquote(type)
        refute log =~ "secret.example"
        refute inspect(flush_telemetry(), limit: :infinity) =~ "secret.example"
      end
    end

    for mode <- ["error", "invalid", "exit", "throw"] do
      test "a later #{mode} on an undeclared event shows nothing", %{stream: stream} do
        dispatch!(stream, %Plain{note: unquote(mode)})
        Process.flag(:trap_exit, true)

        log =
          capture_log([level: :info], fn ->
            {:ok, pid} = StatefulHandler.start_link(start_from: :origin)

            assert_receive {:EXIT, ^pid, reason}
            refute inspect(reason, limit: :infinity) =~ "secret.example"

            Process.sleep(50)
          end)

        refute log =~ "secret.example"
        refute inspect(flush_telemetry(), limit: :infinity) =~ "secret.example"
      end
    end

    test "a crash report holds neither the state nor anything else", %{stream: stream} do
      dispatch!(stream, %Plain{note: "ok"})
      Process.flag(:trap_exit, true)

      {:ok, pid} = StatefulHandler.start_link(start_from: :origin)
      assert_receive {:state_given, "alice@secret.example"}

      log =
        capture_log(fn ->
          ref = Process.monitor(pid)
          dispatch!(UUID.uuid4(), %Plain{note: "clause"})

          assert_receive {:DOWN, ^ref, :process, ^pid, _reason}

          Process.sleep(50)
        end)

      assert log =~ "terminating"
      assert log =~ "handler_state: :redacted"
      refute log =~ "secret.example"
    end

    test "format_status/1 clears the log" do
      state = %Decree.Event.Handler{handler_state: email(), sensitive_state: true}

      assert %{state: %Decree.Event.Handler{handler_state: :redacted}, log: []} =
               Decree.Event.Handler.format_status(%{state: state, log: [{:in, email()}]})
    end

    test "`error/3` gets the state as it stands", %{stream: stream} do
      dispatch!(stream, %Plain{note: "error"})
      Process.flag(:trap_exit, true)

      log =
        capture_log([level: :info], fn ->
          {:ok, pid} = StatefulReporting.start_link(start_from: :origin)

          assert_receive {:EXIT, ^pid, :handed}
        end)

      assert_received {:error_state, "alice@secret.example"}
      refute log =~ "secret.example"
    end
  end

  describe "a handler keeping state from an event not decrypted for it" do
    alias Decree.PersonalFields.Fixtures.PlainStateHandler

    setup do
      start_supervised!(App)
      attach_telemetry([[:decree, :event, :handle, :stop]])

      :ok
    end

    test "shows it everywhere, as before", %{conn: conn, stream: stream} do
      dispatch!(stream, %Plain{note: "ok"})

      pid = start_supervised!({PlainStateHandler, start_from: :origin})

      Wait.until(fn -> assert acked(conn, inspect(PlainStateHandler)) == 1 end)

      assert [{:telemetry, _event, _measurements, %{handler_state: "kept-state"}}] =
               flush_telemetry()

      assert inspect(:sys.get_status(pid), limit: :infinity) =~ ~s(handler_state: "kept-state")
    end

    test "format_status/1 answers the state it was given, and an empty log" do
      status = %{state: %Decree.Event.Handler{handler_state: "kept"}, log: [:kept]}

      assert Decree.Event.Handler.format_status(status) == %{status | log: []}
    end

    test "a later failure shows its reason as before", %{stream: stream} do
      dispatch!(stream, [%Plain{note: "ok"}, %Plain{note: "error"}])
      Process.flag(:trap_exit, true)

      log =
        capture_log(fn ->
          {:ok, pid} = PlainStateHandler.start_link(start_from: :origin)

          assert_receive {:EXIT, ^pid, {:bad, "kept-state"}}
        end)

      assert log =~ ~s({:bad, "kept-state"})
    end
  end

  describe "a failure on an event that was not decrypted" do
    defmodule Failing do
      use Decree.Event.Handler,
        application: Decree.PersonalFields.Fixtures.App,
        name: __MODULE__

      alias Decree.PersonalFields.Fixtures.Events.Plain

      def handle(%Plain{note: "raise"}, _metadata), do: raise(ArgumentError, "shown")
      def handle(%Plain{note: note}, _metadata), do: {:error, {:bad, note}}
    end

    setup do
      start_supervised!(App)

      :ok
    end

    test "keeps today's shapes", %{stream: stream} do
      dispatch!(stream, %Plain{note: "visible"})
      Process.flag(:trap_exit, true)

      log =
        capture_log(fn ->
          {:ok, pid} = Failing.start_link(start_from: :origin)

          assert_receive {:EXIT, ^pid, {:bad, "visible"}}
        end)

      assert log =~ ~s({:bad, "visible"})
    end

    test "a raise stays that exception", %{stream: stream} do
      dispatch!(stream, %Plain{note: "raise"})
      Process.flag(:trap_exit, true)

      log =
        capture_log(fn ->
          {:ok, pid} = Failing.start_link(start_from: :origin)

          assert_receive {:EXIT, ^pid, %ArgumentError{message: "shown"}}
        end)

      assert log =~ "shown"
    end
  end

  describe "the failure context `error/3` is handed" do
    # It says whether decree decrypted the failed event for this handler, so `error/3` can tell
    # whether the reason may hold a personal value. Read with `Map.get/2`: the field is checked,
    # not pattern-matched.
    alias Decree.PersonalFields.Fixtures.{BatchReporting, OpaqueReporting, UndecryptedReporting}

    setup %{stream: stream, subject: subject} do
      start_supervised!(App)

      [
        leak: fn mode ->
          dispatch!(stream, %Leak{user_id: subject, email: email(), mode: mode})
        end
      ]
    end

    defp handed_failure_context(handler) do
      Process.flag(:trap_exit, true)

      capture_log(fn ->
        {:ok, pid} = handler.start_link(start_from: :origin)

        assert_receive {:EXIT, ^pid, _reason}
      end)

      assert_received {:error_handed, _error, _event, failure_context}

      failure_context
    end

    for mode <- ["error", "clause", "invalid"] do
      test "is decrypted for a declaring event a head names (#{mode})", %{leak: leak} do
        leak.(unquote(mode))

        assert Map.get(handed_failure_context(LeakyReporting), :decrypted?) == true
      end
    end

    for mode <- ["error", "clause"] do
      test "is not decrypted for an `:opaque` handler (#{mode})", %{leak: leak} do
        leak.(unquote(mode))

        assert Map.get(handed_failure_context(OpaqueReporting), :decrypted?) == false
      end
    end

    for mode <- ["error", "clause", "invalid"] do
      test "is not decrypted for an event that declares nothing (#{mode})", %{stream: stream} do
        dispatch!(stream, %Plain{note: unquote(mode)})

        assert Map.get(handed_failure_context(UndecryptedReporting), :decrypted?) == false
      end
    end

    test "is not decrypted for a declaring event that reaches the catch-all", %{leak: leak} do
      leak.("error")

      assert Map.get(handed_failure_context(UndecryptedReporting), :decrypted?) == false
    end

    test "is not decrypted for a batch", %{stream: stream} do
      dispatch!(stream, [%Plain{note: "one"}, %Plain{note: "two"}])

      assert Map.get(handed_failure_context(BatchReporting), :decrypted?) == false
    end
  end
end
