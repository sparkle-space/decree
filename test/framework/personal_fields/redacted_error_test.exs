defmodule Decree.PersonalFields.RedactedErrorTest do
  use ExUnit.Case, async: true

  alias Decree.PersonalFields.RedactedError

  # Every value a database error can carry, each distinct, so a leak names its field.
  @sentinels %{
    message: "alice@example.com",
    detail: "Key (email)=(secret-value) already exists.",
    table: "secret_table_users",
    column: "secret_column_email",
    constraint: "secret_constraint_users_email_index",
    hint: "secret-hint-bob@example.com",
    query: "SELECT secret_query FROM users WHERE email = 'carol@example.com'",
    error_message: "secret-error-message-dave@example.com"
  }

  defp postgrex_error(code, severity \\ "ERROR") do
    error =
      Postgrex.Error.exception(
        postgres: %{
          code: code,
          severity: severity,
          message: @sentinels.message,
          detail: @sentinels.detail,
          table: @sentinels.table,
          column: @sentinels.column,
          constraint: @sentinels.constraint,
          hint: @sentinels.hint
        },
        connection_id: 4242
      )

    %{error | query: @sentinels.query}
  end

  defp stacktrace do
    [{Decree.Fixture, :fail, [@sentinels.message], [file: ~c"lib/fixture.ex", line: 7]}]
  end

  # The redacted error is exactly `expected`, so no other field can carry a value, and no
  # sentinel reaches its inspected form, its message or its log banner.
  defp assert_redacted(error, expected, forged \\ []) do
    redacted = RedactedError.redact(error)

    assert Map.from_struct(redacted) == Map.put(expected, :__exception__, true)

    shown = [
      inspect(redacted, limit: :infinity, printable_limit: :infinity),
      Exception.message(redacted),
      RedactedError.format_reduced(redacted, stacktrace())
    ]

    for text <- shown, sentinel <- Map.values(@sentinels) ++ forged do
      refute text =~ sentinel
    end

    for text <- shown, do: refute(text =~ "4242")

    redacted
  end

  describe "redact/1 of a database error" do
    test "keeps an admin shutdown's SQLSTATE, as unavailable" do
      redacted =
        assert_redacted(postgrex_error("57P01", "FATAL"), %{
          type: Postgrex.Error,
          pg_code: "57P01",
          class: :unavailable
        })

      assert Exception.message(redacted) ==
               "Postgrex.Error (57P01) raised with a decrypted personal field in hand, " <>
                 "details redacted"
    end

    test "keeps a unique violation's SQLSTATE, as rejected" do
      assert_redacted(postgrex_error("23505"), %{
        type: Postgrex.Error,
        pg_code: "23505",
        class: :rejected
      })
    end

    test "keeps a deadlock's SQLSTATE, as retryable" do
      assert_redacted(postgrex_error("40P01"), %{
        type: Postgrex.Error,
        pg_code: "40P01",
        class: :retryable
      })
    end

    test "classifies a code that overrides its class as Decree.Store.AppendError does" do
      assert_redacted(postgrex_error("25006"), %{
        type: Postgrex.Error,
        pg_code: "25006",
        class: :unavailable
      })

      assert_redacted(postgrex_error("40002"), %{
        type: Postgrex.Error,
        pg_code: "40002",
        class: :rejected
      })
    end

    test "answers a mid-query disconnect, which has no SQLSTATE, as unavailable" do
      error = %Postgrex.Error{
        postgres: nil,
        message: @sentinels.error_message,
        connection_id: 4242,
        query: @sentinels.query
      }

      redacted =
        assert_redacted(error, %{type: Postgrex.Error, pg_code: nil, class: :unavailable})

      assert Exception.message(redacted) ==
               "Postgrex.Error raised with a decrypted personal field in hand, details redacted"
    end

    test "answers a connection error as unavailable" do
      error = %DBConnection.ConnectionError{message: @sentinels.error_message}

      assert_redacted(error, %{
        type: DBConnection.ConnectionError,
        pg_code: nil,
        class: :unavailable
      })
    end

    test "keeps no code that is not a SQLSTATE, and never its name" do
      error = %Postgrex.Error{
        postgres: %{pg_code: @sentinels.message, code: String.to_atom(@sentinels.message)},
        message: @sentinels.error_message
      }

      assert_redacted(error, %{type: Postgrex.Error, pg_code: nil, class: :rejected})
    end

    for {name, postgres} <- [
          {"a list", [1]},
          {"an integer", 57},
          {"an empty map", %{}},
          {"a map without pg_code", %{code: :admin_shutdown, message: "alice@example.com"}},
          {"an integer code", %{pg_code: 57}},
          {"a lowercase code", %{pg_code: "57p01"}},
          {"a six-character code", %{pg_code: "57P011"}},
          {"a four-character code", %{pg_code: "57P0"}},
          {"a code ending in a newline", %{pg_code: "57P01\n"}},
          {"a code holding a newline", %{pg_code: "57P0\n"}},
          {"five non-ASCII characters", %{pg_code: "ÄÖÜÉÈ"}},
          {"a charlist code", %{pg_code: ~c"57P01"}}
        ] do
      test "answers #{name} under `postgres` as rejected, without raising" do
        error = %Postgrex.Error{postgres: unquote(Macro.escape(postgres)), message: "x"}

        assert_redacted(error, %{type: Postgrex.Error, pg_code: nil, class: :rejected})
      end
    end

    test "looks at the raised exception only, never inside it" do
      error = %MatchError{term: postgrex_error("57P01")}

      assert_redacted(error, %{type: MatchError, pg_code: nil, class: nil})
    end
  end

  describe "redact/1 of any other exception" do
    test "keeps its type only" do
      assert_redacted(%ArgumentError{message: @sentinels.message}, %{
        type: ArgumentError,
        pg_code: nil,
        class: nil
      })
    end
  end

  describe "redact/1 of a redacted error" do
    for {name, error} <- [
          {"a database error", quote(do: postgrex_error("57P01"))},
          {"a retryable database error", quote(do: postgrex_error("40P01"))},
          {"a rejected database error", quote(do: postgrex_error("23505"))},
          {"a disconnect", quote(do: %Postgrex.Error{postgres: nil, message: "x"})},
          {"a database error with no valid code", quote(do: %Postgrex.Error{postgres: %{}})},
          {"a connection error", quote(do: %DBConnection.ConnectionError{message: "x"})},
          {"any other exception", quote(do: %MatchError{term: "alice@example.com"})}
        ] do
      test "answers it unchanged (#{name})" do
        redacted = RedactedError.redact(unquote(error))

        assert RedactedError.redact(redacted) == redacted
      end
    end
  end

  # A `RedactedError` raised by hand reaches `redact/1` from a rescue like any other, so each of
  # its fields is checked again on its own: a `type` that is not an atom becomes this module, as
  # the old redaction made it, and a `pg_code` or `class` that is not one redaction gives is
  # cleared.
  describe "redact/1 of a hand-built redacted error" do
    for {name, fields, expected} <- [
          {"a value as its code and class",
           [type: Postgrex.Error, pg_code: "alice@example.com", class: :"alice@example.com"],
           %{type: Postgrex.Error, pg_code: nil, class: nil}},
          {"an integer code", [type: Postgrex.Error, pg_code: 57, class: :unavailable],
           %{type: Postgrex.Error, pg_code: nil, class: :unavailable}},
          {"a lowercase code", [type: Postgrex.Error, pg_code: "57p01", class: :unavailable],
           %{type: Postgrex.Error, pg_code: nil, class: :unavailable}},
          {"a six-character code", [type: Postgrex.Error, pg_code: "57P011", class: :rejected],
           %{type: Postgrex.Error, pg_code: nil, class: :rejected}},
          {"a class outside the three", [type: Postgrex.Error, pg_code: "57P01", class: :maybe],
           %{type: Postgrex.Error, pg_code: "57P01", class: nil}},
          {"a string class", [type: Postgrex.Error, pg_code: "57P01", class: "unavailable"],
           %{type: Postgrex.Error, pg_code: "57P01", class: nil}},
          {"a type that is not an atom",
           [type: "alice@example.com", pg_code: "57P01", class: :unavailable],
           %{type: RedactedError, pg_code: "57P01", class: :unavailable}},
          {"a map as its type", [type: %{email: "alice@example.com"}],
           %{type: RedactedError, pg_code: nil, class: nil}}
        ] do
      test "keeps only what redaction would give (#{name})" do
        error = struct!(RedactedError, unquote(Macro.escape(fields)))

        assert_redacted(error, unquote(Macro.escape(expected)))
      end
    end

    test "passes a valid one unchanged" do
      error = %RedactedError{type: Postgrex.Error, pg_code: "57P01", class: :unavailable}

      assert RedactedError.redact(error) == error
    end
  end

  # A code of the right shape is not one Postgres defines: an error built by hand can hold any
  # five capitals or digits. Its class still comes from the shape, so a code a newer server
  # defines and Postgrex does not list classes by its two-character prefix.
  describe "redact/1 of a forged SQLSTATE" do
    test "keeps no code Postgres does not define" do
      error = %Postgrex.Error{postgres: %{pg_code: "EMAIL"}, message: "x"}

      assert_redacted(error, %{type: Postgrex.Error, pg_code: nil, class: :rejected}, ["EMAIL"])
    end

    test "classes an unknown code by its prefix, and keeps no code" do
      error = %Postgrex.Error{postgres: %{pg_code: "57ZZ9"}, message: "x"}

      assert_redacted(error, %{type: Postgrex.Error, pg_code: nil, class: :unavailable}, [
        "57ZZ9"
      ])
    end

    test "keeps no such code of a hand-built redacted error" do
      error = %RedactedError{type: Postgrex.Error, pg_code: "EMAIL", class: :rejected}

      assert_redacted(error, %{type: Postgrex.Error, pg_code: nil, class: :rejected}, ["EMAIL"])

      refute Exception.message(error) =~ "EMAIL"
      refute RedactedError.format_reduced(error, stacktrace()) =~ "EMAIL"
    end
  end

  defmodule LocalError do
    defexception [:detail]

    @impl true
    def message(%__MODULE__{detail: detail}), do: detail
  end

  # An atom is not an exception module: an error built or raised by hand can name any.
  describe "redact/1 of a forged exception type" do
    @forged_type :"alice@example.com"

    test "keeps no type that is not an exception module, of a hand-built redacted error" do
      assert_redacted(%RedactedError{type: @forged_type}, %{
        type: RedactedError,
        pg_code: nil,
        class: nil
      })

      refute Exception.message(%RedactedError{type: @forged_type}) =~ "alice@example.com"

      refute RedactedError.format_reduced(%RedactedError{type: @forged_type}, stacktrace()) =~
               "alice@example.com"
    end

    test "keeps no type that is not an exception module, of a raised map" do
      forged = %{__struct__: @forged_type, __exception__: true}

      raised =
        try do
          :erlang.error(forged)
        rescue
          error -> error
        end

      assert raised == forged

      assert_redacted(raised, %{type: RedactedError, pg_code: nil, class: nil})
    end

    for {name, error, type} <- [
          {"MatchError", quote(do: %MatchError{term: "alice@example.com"}), MatchError},
          {"ArgumentError", quote(do: %ArgumentError{message: "alice@example.com"}),
           ArgumentError},
          {"FunctionClauseError", quote(do: %FunctionClauseError{}), FunctionClauseError},
          {"RuntimeError", quote(do: %RuntimeError{message: "alice@example.com"}), RuntimeError},
          {"a test-defined exception", quote(do: %LocalError{detail: "alice@example.com"}),
           LocalError},
          {"the redacted error itself", quote(do: %RedactedError{type: RedactedError}),
           RedactedError}
        ] do
      test "keeps a real exception's type (#{name})" do
        assert_redacted(unquote(error), %{type: unquote(type), pg_code: nil, class: nil})
      end
    end

    for {code, class} <- [{"57P01", :unavailable}, {"23505", :rejected}] do
      test "keeps Postgrex.Error's type and a defined code (#{code})" do
        assert_redacted(postgrex_error(unquote(code)), %{
          type: Postgrex.Error,
          pg_code: unquote(code),
          class: unquote(class)
        })
      end
    end

    test "keeps DBConnection.ConnectionError's type" do
      assert_redacted(%DBConnection.ConnectionError{message: "x"}, %{
        type: DBConnection.ConnectionError,
        pg_code: nil,
        class: :unavailable
      })
    end
  end

  # A `:logger` handler that tells the test process of a log event whose report names
  # `sentinel`. It runs in the process that logs, the code server's for a loader error, so it
  # uses BIFs only and never needs a module loaded.
  defmodule LoaderLog do
    @moduledoc false

    def log(%{msg: {:report, %{report: report}}}, %{config: %{pid: pid, sentinel: sentinel}})
        when is_list(report) do
      case :unicode.characters_to_binary(report) do
        text when is_binary(text) ->
          if :binary.match(text, sentinel) != :nomatch, do: send(pid, {:logged, sentinel})

        _other ->
          :ok
      end
    end

    def log(_event, _config), do: :ok
  end

  # Asked to load a module, the code server logs a file error naming it when the name makes no
  # file name: one too long, or holding a NUL. A forged type must not get that far. The code
  # server logs after it answers, so the test waits for the line rather than reading a log.
  describe "redact/1 of a type the code loader would name in a log" do
    defp padded_atom(prefix),
      do: String.to_atom(prefix <> String.duplicate("a", 255 - byte_size(prefix)))

    defp watch_loader_log(sentinel) do
      id = String.to_atom("loader_log_" <> sentinel)
      config = %{config: %{pid: self(), sentinel: sentinel}, level: :all}

      :ok = :logger.add_handler(id, LoaderLog, config)
      on_exit(fn -> :logger.remove_handler(id) end)
    end

    test "a name too long for a file, on a hand-built redacted error" do
      watch_loader_log("loadersecretlong")
      type = padded_atom("loadersecretlong")

      assert RedactedError.redact(%RedactedError{type: type}).type == RedactedError

      refute_receive {:logged, _sentinel}, 500
    end

    test "a name holding a NUL, on a raised map" do
      watch_loader_log("loadersecretnul")
      forged = %{__struct__: :"loadersecretnul\0secret", __exception__: true}

      redacted =
        try do
          :erlang.error(forged)
        rescue
          error -> RedactedError.redact(error)
        end

      assert redacted.type == RedactedError

      refute_receive {:logged, _sentinel}, 500
    end

    test "a name too long for a file, in message/1" do
      watch_loader_log("loadersecretmessage")
      type = padded_atom("loadersecretmessage")

      refute Exception.message(%RedactedError{type: type}) =~ "loadersecretmessage"

      refute_receive {:logged, _sentinel}, 500
    end

    test "a real exception whose module is not loaded keeps its type" do
      module = Decree.PersonalFields.Fixtures.UnloadedError
      error = %Decree.PersonalFields.Fixtures.UnloadedError{message: "alice@example.com"}

      :code.purge(module)
      :code.delete(module)
      :code.purge(module)
      refute :erlang.module_loaded(module)

      assert_redacted(error, %{type: module, pg_code: nil, class: nil})
    end
  end

  describe "message/1 of a hand-built redacted error" do
    test "names no code that is not a SQLSTATE" do
      error = %RedactedError{type: Postgrex.Error, pg_code: "alice@example.com"}

      assert Exception.message(error) ==
               "Postgrex.Error raised with a decrypted personal field in hand, details redacted"

      refute RedactedError.format_reduced(error, stacktrace()) =~ "alice@example.com"
    end

    test "names no type that is not an atom" do
      error = %RedactedError{type: "alice@example.com", pg_code: "57P01"}

      assert Exception.message(error) ==
               "Decree.PersonalFields.RedactedError (57P01) raised with a decrypted personal " <>
                 "field in hand, details redacted"

      refute RedactedError.format_reduced(error, stacktrace()) =~ "alice@example.com"
    end
  end

  describe "reduce/1" do
    test "keeps an atom" do
      assert RedactedError.reduce(:email_taken) == :email_taken
    end

    test "answers an exception's type" do
      assert RedactedError.reduce(%ArgumentError{message: "x"}) == ArgumentError
    end

    test "answers a redacted error's type, not its code" do
      assert RedactedError.reduce(RedactedError.redact(postgrex_error("57P01"))) ==
               RedactedError
    end

    test "answers :redacted for an exception map whose struct is not an atom" do
      assert RedactedError.reduce(%{__exception__: true, __struct__: "secret@example.com"}) ==
               :redacted
    end
  end
end
