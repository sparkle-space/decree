defmodule Decree.PersonalFields.RedactedError do
  @moduledoc """
  Stands in for an exception raised while a decrypted value was in hand.

  An exception can carry the value it failed on: `MatchError` holds its term, a database error
  its detail, `FunctionClauseError`'s stack frame the arguments. So it never reaches a log or
  telemetry from such a path. This one holds the module of the original, as `type`, and for a
  database error two fields that hold no value, so a caller can tell a failure worth retrying
  from one that will fail again:

    - `pg_code` — the SQLSTATE of a `Postgrex.Error`, such as `"57P01"` (`admin_shutdown`) or
      `"23505"` (`unique_violation`), kept only when it is five characters, each `0`-`9` or
      `A`-`Z`, and a code Postgrex knows, so an error built by hand cannot pass a value of that
      shape through. Otherwise `nil`, as it is for any other exception. The code's name is not
      kept, nor the error's message, detail, table, column, constraint, hint, query or
      connection id.
    - `class` — the error's class as `Decree.Store.AppendError` gives it: `:unavailable`,
      `:retryable` or `:rejected`. It is read from a code of the right shape whether Postgrex
      knows it or not, so a code a newer server adds still classes by its two-character prefix.
      A `Postgrex.Error` with no SQLSTATE fields (Postgrex's disconnect when the connection
      breaks mid-query) and a `DBConnection.ConnectionError` are `:unavailable`, and a
      `Postgrex.Error` whose SQLSTATE fields hold no code of that shape is `:rejected`. `nil`
      for any other exception.

  `type` is kept only when it is an exception module, one that exports `exception/1` and
  `__struct__/0`, already loaded or loaded by a name of at most 200 ASCII letters, digits, `_`
  and `.` (the code loader logs a name it cannot open as a file), and is
  `Decree.PersonalFields.RedactedError` otherwise. Only the raised
  exception is read, never one it holds: a `MatchError` on a `Postgrex.Error` keeps its type and
  nothing else.

  `scrub_stacktrace/1` and `reduce/1` do the same for a stacktrace and for an error reason.
  `reduce/1` of this exception answers its module, never what it holds.
  """

  alias Decree.Store.AppendError

  defexception [:type, :pg_code, :class]

  @type t :: %__MODULE__{
          type: module,
          pg_code: String.t() | nil,
          class: AppendError.class() | nil
        }

  defguardp sqlstate_char(char) when char in ?0..?9 or char in ?A..?Z

  @classes [:unavailable, :retryable, :rejected]

  # It names a `type` or a `pg_code` only as `redact/1` would keep it, because a hand-built one
  # reaches `Exception.message/1` without `redact/1`.
  @impl true
  def message(%__MODULE__{type: type, pg_code: pg_code}) do
    shown_code =
      case defined_code(pg_code) do
        nil -> ""
        code -> " (" <> code <> ")"
      end

    "#{inspect(usable_type(type))}#{shown_code} raised with a decrypted personal field in hand, " <>
      "details redacted"
  end

  @doc """
  Answers the stand-in for `exception`. A `Decree.PersonalFields.RedactedError` is answered with
  each field checked again, so one decree built is answered unchanged and an error redacted
  twice keeps what the first redaction kept: a `type` that is not an exception module becomes
  `Decree.PersonalFields.RedactedError`, and a `pg_code` that is not a code Postgrex knows, or a
  `class` redaction would not give, is cleared. Any other exception keeps its module as `type`
  only when that is an exception module.
  """
  @spec redact(Exception.t()) :: t
  def redact(%__MODULE__{type: type, pg_code: pg_code, class: class}) do
    %__MODULE__{
      type: usable_type(type),
      pg_code: defined_code(pg_code),
      class: if(class in @classes, do: class)
    }
  end

  def redact(%Postgrex.Error{postgres: nil}),
    do: %__MODULE__{type: Postgrex.Error, class: :unavailable}

  def redact(%Postgrex.Error{} = error) do
    case sqlstate(pg_code(error)) do
      # SQLSTATE fields with no valid code, as only a hand-built error has.
      nil ->
        %__MODULE__{type: Postgrex.Error, class: :rejected}

      pg_code ->
        %__MODULE__{
          type: Postgrex.Error,
          pg_code: defined_code(pg_code),
          class: database_class(pg_code)
        }
    end
  end

  def redact(%DBConnection.ConnectionError{}),
    do: %__MODULE__{type: DBConnection.ConnectionError, class: :unavailable}

  def redact(%{__struct__: type}), do: %__MODULE__{type: usable_type(type)}

  # An exception module, as `defexception` defines one. An atom alone is not: a struct built or
  # raised by hand can name any.
  defp usable_type(type) when is_atom(type) do
    if loaded?(type) and function_exported?(type, :exception, 1) and
         function_exported?(type, :__struct__, 0),
       do: type,
       else: __MODULE__
  end

  defp usable_type(_type), do: __MODULE__

  # Loaded already, or loaded only by a safe module name: the code loader logs a file error
  # naming a module it cannot open, so a forged name would reach the log before redaction.
  defp loaded?(module) do
    :erlang.module_loaded(module) or
      (safe_module_name?(Atom.to_string(module)) and Code.ensure_loaded?(module))
  end

  defp safe_module_name?(name) when byte_size(name) in 1..200, do: module_name_chars?(name)
  defp safe_module_name?(_name), do: false

  defp module_name_chars?(<<char, rest::binary>>)
       when char in ?A..?Z or char in ?a..?z or char in ?0..?9 or char in [?_, ?.],
       do: module_name_chars?(rest)

  defp module_name_chars?(<<>>), do: true
  defp module_name_chars?(_name), do: false

  defp pg_code(%{postgres: %{pg_code: pg_code}}), do: pg_code
  defp pg_code(_error), do: nil

  # A SQLSTATE: five characters, each `0`-`9` or `A`-`Z`.
  defp sqlstate(<<a, b, c, d, e>> = pg_code)
       when sqlstate_char(a) and sqlstate_char(b) and sqlstate_char(c) and sqlstate_char(d) and
              sqlstate_char(e),
       do: pg_code

  defp sqlstate(_pg_code), do: nil

  # A SQLSTATE Postgrex knows. One of the right shape is not enough: a hand-built error can hold
  # any five capitals or digits.
  defp defined_code(pg_code) do
    with code when is_binary(code) <- sqlstate(pg_code),
         name when is_atom(name) and not is_nil(name) <- Postgrex.ErrorCode.code_to_name(code) do
      code
    else
      _unknown -> nil
    end
  end

  # Classified from the code alone, so `Decree.Store.AppendError` sees no other field.
  defp database_class(pg_code) do
    %AppendError{class: class} =
      AppendError.from_error(%Postgrex.Error{postgres: %{pg_code: pg_code}})

    class
  end

  @doc """
  Answers `stacktrace` with each frame's argument list reduced to its arity, and each frame's
  location reduced to its file and line.
  """
  @spec scrub_stacktrace(Exception.stacktrace()) :: Exception.stacktrace()
  def scrub_stacktrace(stacktrace) when is_list(stacktrace) do
    Enum.map(stacktrace, &scrub_frame/1)
  end

  defp scrub_frame({module, function, arguments, location}) do
    {module, function, arity(arguments), scrub_location(location)}
  end

  defp scrub_frame({function, arguments, location}) do
    {function, arity(arguments), scrub_location(location)}
  end

  defp scrub_frame(_frame), do: :redacted

  defp arity(arguments) when is_list(arguments), do: length(arguments)
  defp arity(arity), do: arity

  defp scrub_location(location) when is_list(location) do
    Keyword.take(location, [:file, :line])
  end

  defp scrub_location(_location), do: []

  @doc """
  Reduces an error reason to what decree's own logs and telemetry may show: an atom stays, an
  exception becomes its type, a tuple with an atom head becomes `{head, :redacted}`, and
  anything else `:redacted`.
  """
  @spec reduce(term) :: atom | {atom, :redacted}
  def reduce(reason) when is_atom(reason), do: reason
  def reduce(%{__exception__: true, __struct__: type}) when is_atom(type), do: type

  def reduce(reason) when is_tuple(reason) and is_atom(elem(reason, 0)),
    do: {elem(reason, 0), :redacted}

  def reduce(_reason), do: :redacted

  @doc """
  What decree's own log lines may show of a command or an event: a struct's module, and
  `reduce/1` of any other term.
  """
  @spec module_or_reduce(term) :: atom | {atom, :redacted}
  def module_or_reduce(%{__struct__: module}) when is_atom(module), do: module
  def module_or_reduce(term), do: reduce(term)

  @doc """
  What decree's own log lines may show of an exception raised with `stacktrace`:
  `** (Module)` and the stacktrace scrubbed by `scrub_stacktrace/1`, never the exception's
  message or fields. A `Decree.PersonalFields.RedactedError` keeps its own message, which
  names the module it stands in for and, for a database error, its SQLSTATE (`pg_code`); a
  term that is not an exception is shown by `reduce/1`.
  """
  @spec format_reduced(term, Exception.stacktrace()) :: String.t()
  def format_reduced(exception, stacktrace) when is_list(stacktrace) do
    "** " <>
      banner(exception) <> "\n" <> Exception.format_stacktrace(scrub_stacktrace(stacktrace))
  end

  defp banner(%__MODULE__{} = exception),
    do: "(" <> inspect(__MODULE__) <> ") " <> message(exception)

  defp banner(exception), do: "(" <> inspect(reduce(exception)) <> ")"

  @doc false
  # How a throw leaves code that held a decrypted value: as the exit `{:nocatch, reduced}`, the
  # stacktrace scrubbed. Thrown on out of a `gen_server` callback, a reduced term is read as the
  # callback's return, and a reduced `{:noreply, _}` is a valid one: the process would carry on
  # with its state set to `:redacted`.
  @spec leave_throw(term, Exception.stacktrace()) :: no_return
  def leave_throw(value, stacktrace) do
    :erlang.raise(:exit, {:nocatch, reduce(value)}, scrub_stacktrace(stacktrace))
  end
end
