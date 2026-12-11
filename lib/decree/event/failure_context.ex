defmodule Decree.Event.FailureContext do
  @moduledoc """
  Data related to an event handling failure.

  The available fields are:

    - `:application` - the associated `Decree.Application`.

    - `:handler_name` - the name of the event handler.

    - `:handler_state` - optional event handler state.

    - `:context` - a map that is passed between each failure. Use it to store
      any transient state between failures. As an example it could be used to
      count error failures and stop or skip the problematic event after too
      many.

    - `:metadata` - the metadata associated with the failed event.

    - `:stacktrace` - the stacktrace if the error was an unhandled exception.

    - `:decrypted?` - `true` when decree decrypted the failed event's declared personal
      fields for this handler before calling it: the event declares personal fields
      (`Decree.Event.PersonalFields`), a head of the handler's `handle/2` names its struct,
      and the handler is not `personal_fields: :opaque` (see "Personal fields" in
      `Decree.Event.Handler`). An `{:error, reason}` return `error/3` is handed can then
      hold a decrypted value; a raise reaches it redacted. It is the decision decree
      makes for the event, so it is also `true` when the decrypt itself failed. It is `false` for any other event, and for a batch, which is
      never decrypted. It says nothing of the handler's state, which can hold a value
      decrypted from an earlier event.

  """

  @type t :: %__MODULE__{
          application: Decree.Application.t(),
          handler_name: String.t(),
          handler_state: nil | any(),
          context: map(),
          metadata: map(),
          stacktrace: Exception.stacktrace() | nil,
          decrypted?: boolean()
        }

  defstruct [
    :application,
    :handler_name,
    :handler_state,
    :context,
    :metadata,
    :stacktrace,
    decrypted?: false
  ]
end
