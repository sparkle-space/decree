defmodule Decree.Query do
  @moduledoc """
  Builds the items a `Decree.Decision.Rule` or a `Decree.Decision` reads, from event modules
  and finished tags.

  Each step answers a plain keyword-list item, the one you would write by hand, so what it
  builds goes wherever an item goes: `c:Decree.Decision.Rule.query/2`,
  `c:Decree.Decision.query/2`, either's `followup_query/3`, `Decree.Store.Query` and a
  condition's `items`. Nothing downstream knows the builder: keyword-list and map items written
  by hand stay accepted everywhere, and a built item meets the same bounds and refusals.

      iex> import Decree.Query
      iex> types([MyApp.UserRegistered, MyApp.OAuthUserRegistered]) |> probe("user:6f1c")
      [types: ["Elixir.MyApp.UserRegistered", "Elixir.MyApp.OAuthUserRegistered"], tags: ["user:6f1c"]]

  A query is a list of items, and it matches an event when any item does. Within an item, an
  event matches when its type is one of the item's types and it carries every one of its tags.

  ## Types are modules

  `types/1` takes event modules and names each by the configured type provider
  (`config :decree, :type_provider`, `Decree.Serialization.ModuleNameTypeProvider` by
  default), the name the event is stored under. A module that is not loaded, or that defines no
  struct, raises an `ArgumentError` when the item is built, before anything is read: a typo
  fails the first test that builds the item, where a type string written by hand matches
  nothing and fails no test. decree has no mark of an event module, so a struct that is never
  stored, a command's for one, passes and matches nothing, as its name written by hand would.

  The builder runs when it is called, so call it where the items are answered: in `query/2` and
  `followup_query/3`. An option read when a module compiles, such as `create:` on
  `use Decree.Decision`, takes the item written by hand.

  ## The probe

  An item's first tag is the one the index searches, and its other tags are checked against
  each hit ("The first tag" in `Decree.Store.Query`). What a condition costs under the `$all`
  lock is that tag's hits after `after`. `probe/2` names that tag, and `tags/2` adds the ones
  checked per hit, after it, so the choice is in the code where a reviewer reads it:

      iex> import Decree.Query
      iex> types([MyApp.UserRegistered])
      ...> |> probe("user:6f1c")
      ...> |> tags(["tenant:acme"])
      [types: ["Elixir.MyApp.UserRegistered"], tags: ["user:6f1c", "tenant:acme"]]

  Lead with the tag that narrows most. That is a property of the tag's kind and value, not of
  its tag-index family: every kind that is not a named or a digest family is in the `entity`
  family, and `user:<uuid>`, one entity's tag, is as narrow a probe as there is. So the
  builder refuses no family, and checks nothing a tag holds.

  A tag is a finished string: the application's own derivation of it, the one its events'
  `Decree.Event.Tags` implementation uses, never put together from a kind and a value in the
  query. Share the derivation with the event, as the README's `MyApp.AccountRegistered.handle_tag/1`
  does, so the read and the write cannot drift apart.

  ## One item per tag

  A derivation that answers several tags, such as a digest under a rotating key, answers one
  item per tag, each its own probe, with a `for`:

      iex> import Decree.Query
      iex> for tag <- ["email:key1:aa", "email:key2:bb"] do
      ...>   types([MyApp.UserRegistered]) |> probe(tag) |> key(:email)
      ...> end
      [
        [types: ["Elixir.MyApp.UserRegistered"], tags: ["email:key1:aa"], key: :email],
        [types: ["Elixir.MyApp.UserRegistered"], tags: ["email:key2:bb"], key: :email]
      ]

  A `for` over no tags answers `[]`. From `query/2`, a rule reads it as nothing to check, and a
  decision refuses it unless it is a create. From `followup_query/3` it skips the second read.

  ## Rule and decision options

  `key/2` adds the `key:` of a rule or of a decision that folds with
  `c:Decree.Decision.evolve/3`, and `replay/1` a decision's `replay: true`. The builder passes
  both through and checks neither against the route: a rule refuses a `replay: true` item, and a
  decision that folds with `c:Decree.Decision.evolve/2` a keyed one, with
  `{:error, :invalid_query}`, as for the item by hand.

  ## What the builder refuses

  It raises an `ArgumentError` for an argument of the wrong shape: a module that is not loaded
  or defines no struct, an empty `types/1` list, a tag that is not a string, a second `types/1`, probe, `key/2` or
  `replay/1` on one item, tags before the probe, and an item it did not build that is not a
  keyword list of `:types`, `:tags`, `:key` and `:replay`. Raised in `query/2` or
  `followup_query/3`, that is a raise in the callback, answered as any raise there is.

  It checks no bound and no tag's content. An item over `max_items`, a type list over
  `max_probes`, a tag over `Decree.Store.EventData.max_tag_bytes/0` and an item naming no types
  get the answers they get by hand, from the rule, the decision or the store.

  ## The item it answers

  The keys come in the order `:types`, `:tags`, `:key`, `:replay`, whatever order the steps ran
  in, and only those a step set. Types and tags keep the order and the repeats they were given,
  the probe first.
  """

  alias Decree.EventStore.TypeProvider

  @typedoc """
  An item the builder answers: a keyword list of `:types`, `:tags`, `:key` and `:replay`, each
  at most once. See `t:Decree.Decision.item/0`.
  """
  @type item :: keyword()

  @keys [:types, :tags, :key, :replay]

  @doc """
  An item naming `modules`' event types, each as the configured type provider names it.

  Raises an `ArgumentError` for an empty list, and for an entry that is not a loaded module
  defining a struct.
  """
  @spec types([module()]) :: item()
  def types(modules), do: types([], modules)

  @doc """
  Adds `modules`' event types to `item`, as `types/1` names them.

  Raises as `types/1` does, and for an item that already names types.
  """
  @spec types(item(), [module()]) :: item()
  def types(item, modules) do
    fields = fields!(item)

    if Map.has_key?(fields, :types) do
      raise ArgumentError,
            "the item already names types, #{inspect(fields.types)}: name every module in one types/2"
    end

    emit(Map.put(fields, :types, type_names!(modules)))
  end

  @doc """
  An item whose first tag, the one the index searches, is `tag`.

  `tag` is a finished tag, any string. Raises an `ArgumentError` for anything else.
  """
  @spec probe(String.t()) :: item()
  def probe(tag), do: probe([], tag)

  @doc """
  Makes `tag` the first tag of `item`, the one the index searches.

  Raises an `ArgumentError` for a tag that is not a string, and for an item that already names
  a tag: its first tag is its probe. An item written by hand with `tags: []` has no probe yet.
  """
  @spec probe(item(), String.t()) :: item()
  def probe(item, tag) do
    fields = fields!(item)

    if not is_binary(tag) do
      raise ArgumentError, "a probe is a finished tag, a string, got: #{inspect(tag)}"
    end

    case fields do
      %{tags: [probe | _rest]} ->
        raise ArgumentError,
              "the item already has its probe, #{inspect(probe)}: name one probe per item"

      %{tags: tags} when tags != [] ->
        raise ArgumentError, "the item's tags are not a list of tags, got: #{inspect(tags)}"

      # No tags, or `tags: []` written by hand: no probe yet, as `tags/2` reads it.
      _no_probe ->
        emit(Map.put(fields, :tags, [tag]))
    end
  end

  @doc """
  Adds `tags` after `item`'s probe, in order. An event the probe finds matches only when it
  carries each of them as well.

  Raises an `ArgumentError` for anything but a list of strings, and for an item with no probe:
  name its first tag with `probe/2`.
  """
  @spec tags(item(), [String.t()]) :: item()
  def tags(item, tags) do
    fields = fields!(item)

    if not (is_list(tags) and not List.improper?(tags) and Enum.all?(tags, &is_binary/1)) do
      raise ArgumentError, "tags are a list of finished tags, strings, got: #{inspect(tags)}"
    end

    case fields do
      %{tags: [_probe | _rest] = existing} ->
        emit(Map.put(fields, :tags, existing ++ tags))

      _no_probe ->
        raise ArgumentError, "the item has no probe: name its first tag with probe/2 first"
    end
  end

  @doc """
  Adds a `key:` to `item`, any term, `nil` included: a `Decree.Decision.Rule`'s, or that of a
  decision that folds with `c:Decree.Decision.evolve/3` (see "Item keys" in
  `Decree.Decision`). A decision that folds with `c:Decree.Decision.evolve/2` refuses a keyed
  item.

  Raises an `ArgumentError` for an item that already has a key.
  """
  @spec key(item(), term()) :: item()
  def key(item, key) do
    fields = fields!(item)

    if Map.has_key?(fields, :key) do
      raise ArgumentError, "the item already has its key, #{inspect(fields.key)}"
    end

    emit(Map.put(fields, :key, key))
  end

  @doc """
  Marks `item` `replay: true`, a `Decree.Decision`'s item that finds this command's own earlier
  work ("Replay safety" there). A rule refuses it.

  Raises an `ArgumentError` for an item already marked.
  """
  @spec replay(item()) :: item()
  def replay(item) do
    fields = fields!(item)

    if Map.has_key?(fields, :replay) do
      raise ArgumentError, "the item is already marked replay: true"
    end

    emit(Map.put(fields, :replay, true))
  end

  # The item's keys, each at most once. An item written by hand may be piped in, so it is
  # checked as one the builder made.
  defp fields!(item) do
    if is_list(item) and Keyword.keyword?(item) and Enum.all?(Keyword.keys(item), &(&1 in @keys)) and
         length(Keyword.keys(item)) == length(Enum.uniq(Keyword.keys(item))) do
      Map.new(item)
    else
      raise ArgumentError,
            "an item is a keyword list of #{inspect(@keys)}, each at most once, got: #{inspect(item)}"
    end
  end

  defp emit(fields), do: for(key <- @keys, Map.has_key?(fields, key), do: {key, fields[key]})

  defp type_names!([_module | _modules] = modules) do
    if List.improper?(modules), do: not_modules!(modules)

    Enum.map(modules, &type_name!/1)
  end

  defp type_names!(modules), do: not_modules!(modules)

  defp not_modules!(modules) do
    raise ArgumentError, "types are a non-empty list of event modules, got: #{inspect(modules)}"
  end

  defp type_name!(module) when is_atom(module) do
    if Code.ensure_loaded?(module) and function_exported?(module, :__struct__, 0) do
      case TypeProvider.to_string(module.__struct__()) do
        type when is_binary(type) ->
          type

        other ->
          raise ArgumentError,
                "the type provider named #{inspect(module)} #{inspect(other)}, not a string"
      end
    else
      raise ArgumentError,
            "#{inspect(module)} is not a loaded module that defines an event struct"
    end
  end

  defp type_name!(other) do
    raise ArgumentError, "a type is an event module, got: #{inspect(other)}"
  end
end
