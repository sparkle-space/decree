defmodule Decree.Commands.Route do
  @moduledoc """
  One route of a router's route table: where a dispatch sends a command, as
  `Decree.Commands.Router.routes/1` answers it.

  The fields are the values a dispatch resolves from the route's options, with the router's
  `identify/2` for the aggregate or the decision applied:

    - `:command` - the command module.
    - `:aggregate` - the aggregate the command executes on, or `nil` on a `decide` route.
    - `:decision` - the decision on a `decide` route, or `nil` on an aggregate's route.
    - `:handler` - the module that receives the command: the `to:` of the route. It is the
      aggregate itself when the route names no `aggregate:`, a command handler when it does,
      and the decision on a `decide` route.
    - `:function` - the function called on `:handler`: `:execute` on an aggregate, `:handle`
      on a command handler, `:decide` on a decision, or the route's `function:`.
    - `:rule` - the route's `rule:` (a `Decree.Decision.Rule`), or `nil`.
    - `:identity` - the command's field that holds the identity, or the one-arity function
      (`identify/2`'s `by:`) that reads it from the command; a dispatch checks what it
      answers.
    - `:identity_prefix` - the prefix of the stream's name, a string or a function, or `nil`
      for none.
    - `:identity_opaque` - whether the identity is opaque (any non-empty binary) rather than a
      canonical UUID.
    - `:stream_tag` - the route's `stream_tag:`, the kind of the stream's entity tag, or
      `nil` when the route declares none. The stream's tag then takes its kind from the
      identity field's name (see `Decree.Commands.Router`, "Stream tag").
  """

  @enforce_keys [:command]
  defstruct [
    :command,
    :aggregate,
    :decision,
    :handler,
    :function,
    :rule,
    :identity,
    :identity_prefix,
    identity_opaque: false,
    stream_tag: nil
  ]

  @type t :: %__MODULE__{
          command: module(),
          aggregate: module() | nil,
          decision: module() | nil,
          handler: module(),
          function: atom(),
          rule: module() | nil,
          identity: atom() | (struct() -> term()) | nil,
          identity_prefix: String.t() | (-> String.t()) | nil,
          identity_opaque: boolean(),
          stream_tag: atom() | nil
        }
end
