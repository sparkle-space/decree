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

  ## Reading items

  A caller that folds a decision's state outside its dispatch reads the decision's items as the
  dispatch's own read does: `parse/2` checks them and takes each item's `key:` and `replay:`
  off, `item_tags/1` reads an item's tags, and `Decree.Store.Query.tag_kind/1` tells a tag's
  kind. They are the functions the dispatch itself runs, so the two cannot drift apart.

      iex> {:ok, [%{item: item, replay: false, key: {:ok, :email}}]} =
      ...>   Decree.Query.parse([[types: ["UserRegistered"], tags: ["user:6f1c"], key: :email]],
      ...>     keys: true
      ...>   )
      iex> item
      [types: ["UserRegistered"], tags: ["user:6f1c"]]
      iex> item |> Decree.Query.item_tags() |> Enum.map(&Decree.Store.Query.tag_kind/1)
      ["user"]
  """

  alias Decree.Decision.Read
  alias Decree.EventStore.TypeProvider

  @typedoc """
  An item the builder answers: a keyword list of `:types`, `:tags`, `:key` and `:replay`, each
  at most once. See `t:Decree.Decision.item/0`.
  """
  @type item :: keyword()

  @typedoc """
  An item `parse/2` accepted: `item` is the item with its `:key` and `:replay` taken off, as the
  store reads it, `replay` its `replay:` flag (`false` when it names none) and `key` its
  `key:`, `{:ok, key}`, or `:none` when it names none.
  """
  @type parsed_item :: %{
          item: keyword() | map(),
          replay: boolean(),
          key: {:ok, term()} | :none
        }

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

  @doc """
  Checks `items` as a dispatch checks its `query/2` and `followup_query/3` answers, with no
  `key:` allowed: `parse(items, keys: false)`.
  """
  @spec parse(term()) :: {:ok, [parsed_item()]} | {:error, :invalid_query}
  def parse(items), do: parse(items, keys: false)

  @doc """
  Checks `items` as the dispatch of a `Decree.Decision` or a `Decree.Decision.Rule` checks its
  `query/2` and `followup_query/3` answers, and answers each item parsed, in order: see
  `t:parsed_item/0`.

  The only option is `keys:`, `false` by default. Set it as the dispatch does: `true` for a
  `Decree.Decision.Rule` and for a decision that folds with `c:Decree.Decision.evolve/3`,
  `false` for one that folds with `c:Decree.Decision.evolve/2`.

  `items` is accepted when it is a non-empty proper list, and each item is a keyword list or a
  map (not a struct) that:

    * names `:types`, a non-empty list;
    * names no key but `:types`, `:tags` and `:replay`, and `:key` with `keys: true`;
    * names `:replay` at most once, a boolean. A `replay: true` item names a `command_kind:` tag
      and at least one other tag;
    * names `:key` at most once, any term, `nil` included, and only with `keys: true`.

  Anything else answers `{:error, :invalid_query}`, as the dispatch answers it. An empty list
  is refused too, as a decision that is not a create refuses `[]` from `query/2`. Where `[]`
  means nothing to read (a rule's `query/2`, either's `followup_query/3`), the dispatch reads
  it so before it parses.

  It leaves the rest to the store and to the dispatch: a repeated `:types` or `:tags`, a type
  or tag that is not a string and a tag over the store's limit are the store's to refuse when
  it reads, and the dispatch alone checks that a `replay: true` item names one of the command's
  scope tags, and that a rule's item holds no `replay: true`.

  Raises an `ArgumentError` for an option other than `keys:`, and for a `keys:` that is not a
  boolean.

      iex> Decree.Query.parse([[types: ["A"], tags: ["a:1"]], %{types: ["B"]}])
      {:ok,
       [
         %{item: [types: ["A"], tags: ["a:1"]], replay: false, key: :none},
         %{item: %{types: ["B"]}, replay: false, key: :none}
       ]}

      iex> Decree.Query.parse([[types: ["A"], key: :k]], keys: false)
      {:error, :invalid_query}

      iex> Decree.Query.parse([[tags: ["a:1"]]])
      {:error, :invalid_query}
  """
  @spec parse(term(), keys: boolean()) :: {:ok, [parsed_item()]} | {:error, :invalid_query}
  def parse(items, opts) do
    case Keyword.validate!(opts, keys: false) |> Keyword.fetch!(:keys) do
      keys? when is_boolean(keys?) ->
        Read.parse(items, keys: keys?)

      other ->
        raise ArgumentError, "keys: is a boolean, got: #{inspect(other)}"
    end
  end

  @doc """
  The tags an item names, its `:tags` as written, or `[]` when it names none. Of a keyword list
  that names `:tags` twice, the first.

  `item` is a keyword list or a map, as written or as `parse/2` answers it in `t:parsed_item/0`'s
  `item`. The tags are not checked: for an item the store accepts they are a list of strings,
  and anything else is answered as it is.

      iex> Decree.Query.item_tags(types: ["A"], tags: ["user:6f1c", "tenant:acme"])
      ["user:6f1c", "tenant:acme"]

      iex> Decree.Query.item_tags(%{types: ["A"]})
      []
  """
  @spec item_tags(keyword() | map()) :: term()
  defdelegate item_tags(item), to: Read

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
