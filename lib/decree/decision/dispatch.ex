defmodule Decree.Decision.Dispatch do
  @moduledoc false

  # One dispatch of a decision, in the dispatcher's task. The steps are those of
  # `Decree.Decision`'s moduledoc, and each is named below by its number there.
  #
  # `read_aggregate/4` and `append_rule/5` are the same steps in an aggregate's process, for a
  # `Decree.Decision.Rule`, an aggregate's command window, or both in one read. A rule on an
  # aggregate with no window is a dispatch with no command tag, so no command item and no scope:
  # its one framework item is the index item. A window adds the command item, the route's stream
  # tag as the scope and step 7, with the aggregate's own length, and nothing else of a
  # decision's: no fold, no `admit/2`, no `decide/2`.

  alias Decree.Aggregates.ExecutionContext
  alias Decree.Command
  alias Decree.Commands.Router
  alias Decree.Decision.{Index, Read}
  alias Decree.Decision.Read.Merged
  alias Decree.Decision.Rule.Result
  alias Decree.Event.{Append, RequiredTags, TagContext}
  alias Decree.EventStore
  alias Decree.EventStore.EventData
  alias Decree.PersonalFields
  alias Decree.PersonalFields.RedactedError
  alias Decree.Store.{AppendResult, ReadResult, UnknownEventTypeError}
  alias Decree.Telemetry
  alias Decree.UUID

  require Logger

  @execute [:decree, :decision, :execute]
  @read [:decree, :decision, :read]
  @retry [:decree, :decision, :retry]
  @refused [:decree, :decision, :refused]

  defstruct [
    :application,
    :decision,
    :stream_uuid,
    :identity_prefix,
    :context,
    :tag_context,
    :command_tag,
    :kind_tag,
    :stream_tag,
    :scope,
    :bounds,
    :fold,
    # A rule's condition, once its reads have answered.
    :condition,
    # On a read in an aggregate's process, the aggregate's module, and its command window's
    # length when it declares one. `decision` is then the route's rule, or nil.
    :aggregate,
    :window_ms,
    attempt: 1
  ]

  @doc """
  Runs the dispatch. Answers `{:decided, outcome, reply}`, `reply` being a
  `ExecutionContext.format_reply/3` tuple, or `{:error, reason}`, or
  `{:error, error, stacktrace}` for a raise. An exit or a throw does not leave: this runs in a
  task with the context in its arguments, and a crash report prints those.
  """
  def execute(application, decision, stream_uuid, identity_prefix, %ExecutionContext{} = context) do
    metadata = %{
      application: application,
      decision: decision,
      stream_uuid: stream_uuid,
      execution_context: context
    }

    start_time = Telemetry.start(@execute, metadata)

    dispatch = %__MODULE__{
      application: application,
      decision: decision,
      stream_uuid: stream_uuid,
      identity_prefix: identity_prefix,
      context: context
    }

    {result, attempts} = run(dispatch)

    telemetry_stop(result, start_time, Map.put(metadata, :attempts, attempts))
    answer(result, context)
  end

  @doc """
  An aggregate's reads, for one attempt at a command, in its process: the route's rule, the
  aggregate's command window (`window_ms`, nil for none), or both in one read and one
  condition. Answers `{:ok, result, read}`, where `read` is what `append_rule/5` takes,
  `{:retry, :new_command_match}` for a command match only a rule's second read has, or
  `{:error, reason}`. With a window, a match inside it answers `{:error, :duplicate_command}`
  or `{:error, :reused_command_id}`. After `[]` from a rule's `query/2` on an aggregate with no
  window it holds no condition, and keeps the rule's bounds for the batch. A raise, an exit or
  a throw is the aggregate's to catch.
  """
  def read_aggregate(application, aggregate, window_ms, %ExecutionContext{} = context) do
    with {:ok, dispatch} <- aggregate_dispatch(application, aggregate, window_ms, context) do
      started = System.monotonic_time()

      case reads(dispatch, started) do
        {:ok, merged, reads, answers, tags} ->
          read_time = System.monotonic_time() - started

          with {:ok, result, dispatch} <- filter(dispatch, merged, reads, read_time, answers),
               :ok <- window(dispatch, merged, tags) do
            {:ok, result, dispatch}
          end

        :nothing_to_read ->
          {:ok, %Result{}, dispatch}

        {:retry, _reason} = retry ->
          retry

        {:error, _reason} = error ->
          error
      end
    end
  end

  defp aggregate_dispatch(application, aggregate, nil, %ExecutionContext{rule: rule} = context)
       when not is_nil(rule) do
    {:ok,
     %__MODULE__{
       application: application,
       decision: rule,
       aggregate: aggregate,
       context: context,
       tag_context: %TagContext{metadata: context.metadata, command: context.command},
       scope: [],
       bounds: rule.__rule__(),
       fold: PersonalFields.fold_events(rule),
       attempt: context.attempt
     }}
  end

  # A backstop for a call that bypassed the router: its middleware has already answered a bad
  # `command_id`, and the application's start an identity that gives no stream tag. With no
  # stream tag the scope would be empty, and the same kind's id on another stream a duplicate.
  defp aggregate_dispatch(application, aggregate, window_ms, %ExecutionContext{} = context)
       when is_integer(window_ms) do
    %ExecutionContext{command: command, rule: rule} = context

    with :ok <- Command.check_id(Map.get(command, :command_id)),
         {:ok, stream_tag} <- window_scope(context) do
      {:ok,
       %__MODULE__{
         application: application,
         decision: rule,
         aggregate: aggregate,
         window_ms: window_ms,
         context: context,
         tag_context: %TagContext{metadata: context.metadata, command: command},
         command_tag: Append.command_tag(command),
         kind_tag: Append.kind_tag(command),
         stream_tag: stream_tag,
         scope: [stream_tag],
         bounds: window_bounds(aggregate, rule),
         fold: rule && PersonalFields.fold_events(rule),
         attempt: context.attempt
       }}
    end
  end

  defp window_scope(%ExecutionContext{} = context) do
    case Append.stream_tag(context) do
      nil -> {:error, :invalid_aggregate_identity}
      stream_tag -> {:ok, stream_tag}
    end
  end

  # A rule's bounds count the command item too. A route with no rule takes a rule's defaults.
  defp window_bounds(aggregate, nil), do: Decree.Decision.Rule.__window__(aggregate)
  defp window_bounds(_aggregate, rule), do: rule.__rule__()

  # Step 7 for an aggregate's window, with the same classifier as a decision's.
  defp window(%__MODULE__{window_ms: nil}, _merged, _tags), do: :ok

  defp window(%__MODULE__{} = dispatch, %Merged{} = merged, tags) do
    case classify(dispatch, merged, tags) do
      {:ok, :open} ->
        :ok

      {:ok, :duplicate} ->
        shape(:duplicate)

      # A rule refuses a `replay: true` item and a window's read has none, so no match here is
      # a replay's. Were one, nothing could answer what its first run decided: it fails closed.
      {:ok, :replay} ->
        {:error, :reused_command_id}

      {:error, _reason} = error ->
        error
    end
  end

  @doc """
  A rule's append, on the aggregate's stream at its expected version: conditional, or after
  `[]` from `query/2` a plain one, as a route with no rule makes, under the batch bound alone.
  The store's answer, or a refusal with nothing sent.
  """
  def append_rule(
        %__MODULE__{condition: nil} = dispatch,
        _target,
        stream_uuid,
        expected_version,
        event_data
      ) do
    %__MODULE__{application: application} = dispatch

    with :ok <- within_batch(dispatch, event_data) do
      EventStore.append_to_stream(application, stream_uuid, expected_version, event_data)
    end
  end

  def append_rule(%__MODULE__{} = dispatch, target, stream_uuid, expected_version, event_data) do
    %__MODULE__{application: application, condition: condition} = dispatch

    appends = [{stream_uuid, expected_version, event_data}]

    with :ok <- within_batch(dispatch, event_data),
         {:ok, [{_stream_uuid, _version, required}]} <-
           checked(dispatch, appends, condition[:items]) do
      EventStore.append_to_stream(application, stream_uuid, expected_version, required,
        condition: Keyword.put(condition, :target, target)
      )
    end
  end

  @doc """
  Says an aggregate's read or condition failed and the attempt runs again. `decision` is the
  route's rule, or the aggregate's module on a windowed route with none.
  """
  def rule_retried(application, decision, %ExecutionContext{attempt: attempt}, reason) do
    :telemetry.execute(@retry, %{attempt: attempt}, %{
      application: application,
      decision: decision,
      reason: reason
    })
  end

  @doc """
  What a `decide/2` answer means, with no store and no route in it.
  """
  def shape(:duplicate), do: {:error, :duplicate_command}
  def shape({:error, _reason} = error), do: error
  def shape(none) when none in [[], :ok, nil, {:streams, []}], do: no_events()
  def shape({:streams, [_ | _] = members}), do: members(members)

  def shape(events) when is_struct(events) or is_list(events) do
    with {:ok, events} <- events(events), do: {:ok, {:route, events}}
  end

  def shape(_invalid), do: {:error, :invalid_decision_return}

  @doc """
  The events of a `shape/1`, in the order they append.
  """
  def events_of({:route, events}), do: events

  def events_of({:streams, members}) do
    Enum.flat_map(members, fn {_kind, _identity, events} -> events end)
  end

  defp no_events, do: {:error, :decision_returned_no_events}

  defp events(events) do
    case List.wrap(events) do
      [] ->
        no_events()

      [_event | _] = events ->
        if not List.improper?(events) and Enum.all?(events, &is_struct/1) do
          {:ok, events}
        else
          {:error, :invalid_decision_return}
        end
    end
  end

  defp members(members) do
    members
    |> Enum.reduce_while([], fn member, members ->
      case member(member) do
        {:ok, member} -> {:cont, [member | members]}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:error, _reason} = error -> error
      members -> {:ok, {:streams, Enum.reverse(members)}}
    end
  end

  defp member({kind, identity, events}) do
    cond do
      not Router.stream_tag_kind?(kind) ->
        {:error, :invalid_decision_stream}

      not UUID.canonical?(identity) ->
        {:error, :invalid_decision_identity}

      true ->
        with {:ok, events} <- events(events), do: {:ok, {kind, identity, events}}
    end
  end

  defp member(_member), do: {:error, :invalid_decision_stream}

  # Everything a raise can come from runs under this, as in an aggregate's `execute_command`.
  defp run(%__MODULE__{decision: decision} = dispatch) do
    with {:ok, dispatch} <- ready(dispatch) do
      attempt(dispatch)
    else
      {:error, _reason} = error -> {error, 0}
    end
  rescue
    error ->
      {error, stacktrace} = reported_exception(decision, error, __STACKTRACE__)

      Logger.error(
        "#{inspect(decision)} raised: " <> RedactedError.format_reduced(error, stacktrace)
      )

      {{:error, error, stacktrace}, nil}
  catch
    kind, value ->
      reduced = RedactedError.reduce(value)
      Logger.error(fn -> "#{inspect(decision)} left by #{kind}: #{inspect(reduced)}" end)

      {{:left, kind, reduced, RedactedError.scrub_stacktrace(__STACKTRACE__)}, nil}
  end

  # A decision on `evolve/3` folds with its items' keys, which may name an id, and a raise can
  # carry them in a stack frame's arguments. So its raise is redacted adopted or not, as a rule
  # route's is in `Decree.Aggregates.Aggregate`. The rest report as
  # `Decree.PersonalFields.reported_exception/3` says.
  defp reported_exception(decision, error, stacktrace) do
    if keyed_fold?(decision) do
      {RedactedError.redact(error), RedactedError.scrub_stacktrace(stacktrace)}
    else
      PersonalFields.reported_exception(decision, error, stacktrace)
    end
  end

  # Read off the module, because the rescue has the dispatch from before `ready/1` set its
  # bounds. `__decision__/0` calls the decision's `index_families/0`, so a switch it cannot answer
  # redacts.
  defp keyed_fold?(decision) do
    Map.get(decision.__decision__(), :evolve_keys?, false)
  rescue
    _error -> true
  catch
    _kind, _value -> true
  end

  # Step 0. A backstop: on a routed dispatch the default middleware has already answered a bad
  # `command_id` (`Decree.Middleware.CommandId`) and a non-canonical identity
  # (`Decree.Middleware.ExtractAggregateIdentity`), with the same rule.
  defp ready(%__MODULE__{context: context} = dispatch) do
    %ExecutionContext{command: command, aggregate_identity: identity} = context

    case {Command.check_id(Map.get(command, :command_id)), UUID.canonical?(identity),
          Append.stream_tag(context)} do
      {{:error, _reason} = refusal, _canonical?, _stream_tag} ->
        refusal

      {:ok, false, _stream_tag} ->
        {:error, :invalid_decision_identity}

      {:ok, true, nil} ->
        {:error, :invalid_decision_identity}

      {:ok, true, stream_tag} ->
        command_tag = Append.command_tag(command)

        with {:ok, scope_tags} <- scope_tags(dispatch) do
          {:ok,
           %__MODULE__{
             dispatch
             | tag_context: %TagContext{metadata: context.metadata, command: command},
               command_tag: command_tag,
               kind_tag: Append.kind_tag(command),
               stream_tag: stream_tag,
               scope: Enum.uniq([stream_tag | scope_tags]),
               bounds: dispatch.decision.__decision__(),
               fold: PersonalFields.fold_events(dispatch.decision)
           }}
        end
    end
  end

  defp scope_tags(%__MODULE__{decision: decision, context: context}) do
    scope_tags = decision.scope_tags(context.command)

    if is_list(scope_tags) and not List.improper?(scope_tags) and
         Enum.all?(scope_tags, &(is_binary(&1) and &1 != "")) do
      {:ok, scope_tags}
    else
      {:error, :invalid_scope_tags}
    end
  end

  defp attempt(%__MODULE__{attempt: attempt} = dispatch) do
    case cycle(dispatch) do
      {:retry, reason} -> retry(dispatch, reason)
      result -> {result, attempt}
    end
  end

  # From step 1, on what the store holds now.
  defp retry(%__MODULE__{context: context, attempt: attempt} = dispatch, reason) do
    case ExecutionContext.retry(context) do
      {:ok, context} ->
        :telemetry.execute(@retry, %{attempt: attempt}, %{
          application: dispatch.application,
          decision: dispatch.decision,
          reason: reason
        })

        attempt(%__MODULE__{dispatch | context: context, attempt: attempt + 1})

      {:error, :too_many_attempts} = error ->
        {error, attempt}
    end
  end

  # Steps 1 to 8, once. Key lookups are remembered for this attempt and no longer, so a retry
  # sees a key erased since.
  defp cycle(%__MODULE__{} = dispatch) do
    started = System.monotonic_time()

    with {:ok, merged, reads, answers, tags} <- reads(dispatch, started),
         read_time = System.monotonic_time() - started,
         {:ok, state} <- fold(dispatch, merged, reads, read_time, answers),
         :ok <- admit(dispatch, state),
         {:ok, mode} <- classify(dispatch, merged, tags) do
      decide(mode, dispatch, state, merged, reads)
    end
  end

  # Steps 1 to 3, the part a rule shares.
  defp reads(%__MODULE__{} = dispatch, started) do
    with {:ok, read} <- first_read(dispatch),
         {:ok, result} <- read_query(dispatch, read),
         merged = Read.first(read, result),
         :ok <- within_events(dispatch, merged, [read], started),
         {:ok, merged, reads, answers} <- second_read(dispatch, merged, read, started),
         tags = framework_tags(merged),
         :ok <- check_tag_index(dispatch, merged, reads, tags),
         :ok <- Index.activated(merged) do
      {:ok, merged, reads, answers, tags}
    end
  end

  # Step 1, up to the read. A windowed aggregate's route with no rule reads the framework's
  # items alone.
  defp first_read(%__MODULE__{decision: nil} = dispatch) do
    bounded(dispatch, [], layout(dispatch, []))
  end

  defp first_read(%__MODULE__{decision: decision, context: context} = dispatch) do
    case decision.query(context.command, dispatch.tag_context) do
      {:error, _reason} = error ->
        error

      [] when is_nil(dispatch.command_tag) ->
        :nothing_to_read

      # A rule with nothing to check, on a windowed aggregate: the window still reads.
      [] when not is_nil(dispatch.aggregate) ->
        bounded(dispatch, [], layout(dispatch, []))

      items ->
        with {:ok, parsed} <- Read.parse(own_items(dispatch, items), keys: keys?(dispatch)),
             :ok <- replays_in_scope(dispatch, parsed) do
          bounded(dispatch, [], layout(dispatch, parsed))
        end
    end
  end

  defp layout(%__MODULE__{command_tag: nil} = dispatch, parsed) do
    Read.layout_rule(parsed, framework_items(dispatch))
  end

  defp layout(%__MODULE__{} = dispatch, parsed) do
    Read.layout(parsed, framework_items(dispatch))
  end

  # A read in an aggregate's process is a rule's, windowed or not, and its items may carry keys.
  # A decision's may only when it folds with `evolve/3`: one on `evolve/2` refuses a keyed item.
  defp keys?(%__MODULE__{} = dispatch), do: rule_read?(dispatch) or evolve_keys?(dispatch)

  defp rule_read?(%__MODULE__{aggregate: aggregate}), do: not is_nil(aggregate)

  # Only `__decision__/0` holds the switch: a rule's and a window's bounds do not.
  defp evolve_keys?(%__MODULE__{bounds: bounds}), do: Map.get(bounds, :evolve_keys?, false)

  # A create's fact item is the decision's own, in the first read only. Anything but a list
  # makes an improper one here, which `Read.parse/2` refuses as it refuses anything else.
  defp own_items(%__MODULE__{bounds: %{create: false}}, items), do: items

  defp own_items(%__MODULE__{bounds: %{create: types}, stream_tag: stream_tag}, items) do
    [[types: types, tags: [stream_tag]] | items]
  end

  # A read in an aggregate's process holds no replay item, windowed or not: a rule has no
  # scope of its own to hold one to, and an aggregate keeps its own replay cases.
  defp replays_in_scope(%__MODULE__{aggregate: aggregate}, parsed) when not is_nil(aggregate) do
    if Enum.any?(parsed, & &1.replay), do: {:error, :invalid_query}, else: :ok
  end

  # Past the window step 7 checks nothing, so a replay item's own scope tag is what keeps
  # another entity's gate out of it. On a create the stream tag is the fact's, and a replay item
  # may not name it, so its scope tag comes from `scope_tags/1`.
  defp replays_in_scope(%__MODULE__{bounds: %{create: create}} = dispatch, parsed) do
    %__MODULE__{stream_tag: stream_tag, scope: scope} = dispatch

    if Read.replays_outside?(parsed, scope) or
         (create != false and Read.replays_tag?(parsed, stream_tag)) do
      {:error, :invalid_query}
    else
      :ok
    end
  end

  # Step 2.
  defp second_read(%__MODULE__{bounds: %{followup_query?: false}}, merged, read, _started) do
    {:ok, merged, [read], %{}}
  end

  defp second_read(%__MODULE__{} = dispatch, %Merged{} = merged, first, started) do
    %__MODULE__{decision: decision, context: context, tag_context: tag_context} = dispatch

    with {:ok, business_events, answers} <- readable(dispatch, merged, %{}) do
      case decision.followup_query(context.command, tag_context, business_events) do
        [] ->
          {:ok, merged, [first], answers}

        {:error, _reason} = error ->
          callback_answer(dispatch, error)

        items ->
          with {:ok, parsed} <- Read.parse(items, keys: keys?(dispatch)),
               :ok <- replays_in_scope(dispatch, parsed),
               read = layout(dispatch, parsed),
               {:ok, read} <- bounded(dispatch, [first], read) do
            reads = [first, read]

            with {:ok, result} <- read_query(dispatch, read),
                 :ok <- no_new_command_match(merged, read, result) do
              merged = Read.merge(merged, read, result)

              with :ok <- within_events(dispatch, merged, reads, started) do
                {:ok, merged, reads, answers}
              end
            end
          end
      end
    end
  end

  defp no_new_command_match(%Merged{} = merged, %Read{} = read, %ReadResult{} = result) do
    if Read.new_command_match?(merged, read, result) do
      {:retry, :new_command_match}
    else
      :ok
    end
  end

  # The command item, then the index item, then any activation item. A rule has the index item
  # alone.
  defp framework_items(%__MODULE__{command_tag: nil}), do: [Read.index_item()]

  defp framework_items(%__MODULE__{command_tag: command_tag, bounds: bounds}) do
    [[tags: [command_tag]], Read.index_item() | activation_items(bounds)]
  end

  defp activation_items(%{activation: [_ | _] = activation}), do: [activation]
  defp activation_items(_bounds), do: []

  # Each read answers the tags of the positions its own framework items matched, in its own
  # statement, by those items' indexes in that read. The index item is its `position_items`:
  # a fact only it matched comes as a position and its tags, with no event, so the facts are
  # neither cut by `count` nor counted by `max_events`, and every one of them reaches step 3.
  # The command and activation items are not, so their matches are events, and counted.
  #
  # A matched event of a type this release does not know refuses the dispatch with
  # `{:error, :unknown_event_type}`: nothing is decided on a read that cannot be folded. A fact
  # only the index item matched has no body to deserialize, so its type never refuses.
  defp read_query(%__MODULE__{command_tag: nil} = dispatch, %Read{items: items} = read) do
    %__MODULE__{application: application, bounds: bounds} = dispatch

    EventStore.read_query(application, items,
      count: bounds.max_events + 1,
      tag_items: read.framework_indexes,
      position_items: List.wrap(read.index_index)
    )
  rescue
    _error in UnknownEventTypeError -> {:error, :unknown_event_type}
  end

  defp read_query(%__MODULE__{} = dispatch, %Read{items: items} = read) do
    %__MODULE__{application: application, bounds: bounds, command_tag: command_tag} = dispatch

    EventStore.read_query(application, items,
      count: bounds.max_events + 1,
      command_tag: command_tag,
      tag_items: read.framework_indexes,
      position_items: List.wrap(read.index_index)
    )
  rescue
    _error in UnknownEventTypeError -> {:error, :unknown_event_type}
  end

  # The tags of every position a framework item matched, as the reads answered them, with no
  # statement of their own.
  defp framework_tags(%Merged{} = merged) do
    Map.take(merged.tags, Read.framework_positions(merged))
  end

  # Step 3: the facts the index item found, against what every read's own items require, then
  # the activation item. Before filter, fold, admit and classify, so a disabled index refuses a
  # resend as it refuses a new command.
  defp check_tag_index(%__MODULE__{} = dispatch, %Merged{} = merged, reads, tags) do
    %__MODULE__{command_tag: command_tag, bounds: %{index_families: families}} = dispatch

    Index.check(not is_nil(command_tag), reads, merged, tags, families)
  end

  # Steps 4 and 5.
  defp fold(%__MODULE__{} = dispatch, %Merged{} = merged, reads, read_time, answers) do
    %__MODULE__{decision: decision} = dispatch
    started = System.monotonic_time()

    recorded = Read.business_events(merged)

    with {:ok, business_events, _answers} <- readable_events(dispatch, recorded, answers) do
      state = fold_read(dispatch, merged, recorded, business_events, decision.initial_state())

      telemetry_read(dispatch, merged, reads, read_time, System.monotonic_time() - started)

      {:ok, state}
    end
  end

  # An `evolve/3` decision's fold takes each event with the keys of the items that matched it,
  # read off the recorded event it was decrypted from, as `filter/5` builds a rule's.
  defp fold_read(%__MODULE__{decision: decision} = dispatch, merged, recorded, events, state) do
    if evolve_keys?(dispatch) do
      recorded
      |> Enum.zip(events)
      |> Enum.reduce(state, fn {recorded_event, event}, state ->
        decision.evolve(state, event, Read.matched_keys(merged, recorded_event))
      end)
    else
      Enum.reduce(events, state, &decision.evolve(&2, &1))
    end
  end

  # What a rule keeps of its reads. The condition's `after` is the first read's, as a
  # decision's is. `matched_keys` is built from the events `events` is, one entry each.
  defp filter(%__MODULE__{} = dispatch, %Merged{} = merged, reads, read_time, answers) do
    started = System.monotonic_time()
    business_events = Read.business_events(merged)

    with {:ok, events, _answers} <- readable_events(dispatch, business_events, answers) do
      telemetry_read(dispatch, merged, reads, read_time, System.monotonic_time() - started)

      condition = [items: Read.condition_items(reads), after: merged.after]
      matched_keys = Enum.map(business_events, &Read.matched_keys(merged, &1))

      {:ok, %Result{events: events, matched_keys: matched_keys},
       %__MODULE__{dispatch | condition: condition}}
    end
  end

  # The events the decision's own items matched, as a callback may see them. `fold` is nil for
  # a decision that lists none.
  defp readable(%__MODULE__{} = dispatch, %Merged{} = merged, answers) do
    readable_events(dispatch, Read.business_events(merged), answers)
  end

  defp readable_events(%__MODULE__{fold: nil}, events, answers) do
    {:ok, Enum.map(events, & &1.data), answers}
  end

  defp readable_events(%__MODULE__{application: application, fold: fold}, events, answers) do
    events
    |> Enum.reduce_while({[], answers}, fn event, {readable, answers} ->
      case PersonalFields.readable_event(application, event, fold, answers) do
        {:ok, data, answers} -> {:cont, {[data | readable], answers}}
        {:error, :key_unknown} = error -> {:halt, error}
      end
    end)
    |> case do
      {:error, :key_unknown} = error -> error
      {readable, answers} -> {:ok, Enum.reverse(readable), answers}
    end
  end

  # Step 6.
  defp admit(%__MODULE__{decision: decision, context: context} = dispatch, state) do
    case decision.admit(state, context.command) do
      :ok -> :ok
      {:error, _reason} = error -> callback_answer(dispatch, error)
    end
  end

  # An answer from a callback that saw decrypted events or state: its reason is returned to the
  # caller and goes to `after_failure` and telemetry, so an adopted decision's is reduced, as an
  # exit's is. In the steps, not in `shape/1`: `Decree.Decision.Assertions` shares that, with no
  # logs or telemetry to keep a value from. A rule's is reduced whatever it lists, as its raises
  # are, because it can read another subject's plaintext. So is a decision's on `evolve/3`, as
  # its raises are, because its state can hold its items' keys, and a key may name an id.
  defp callback_answer(
         %__MODULE__{fold: nil, command_tag: tag, aggregate: nil, bounds: %{evolve_keys?: false}},
         answer
       )
       when not is_nil(tag) do
    answer
  end

  defp callback_answer(%__MODULE__{}, {:error, reason}) do
    {:error, RedactedError.reduce(reason)}
  end

  defp callback_answer(%__MODULE__{}, answer), do: answer

  # Step 7: the mode is what step 8 takes. The window is read per attempt, and only for a match:
  # a decision's from its callback, an aggregate's from its definition.
  defp classify(%__MODULE__{} = dispatch, %Merged{} = merged, tags) do
    case Read.command_positions(merged) do
      [] ->
        {:ok, :open}

      [_position | _] ->
        with {:ok, window_ms} <- command_window(dispatch) do
          %__MODULE__{kind_tag: kind_tag, scope: scope} = dispatch

          case Read.classify(merged, tags, kind_tag, scope, window_ms) do
            :reused -> {:error, :reused_command_id}
            mode -> {:ok, mode}
          end
        end
    end
  end

  defp command_window(%__MODULE__{window_ms: window_ms}) when is_integer(window_ms) do
    {:ok, window_ms}
  end

  defp command_window(%__MODULE__{decision: decision}) do
    case decision.command_window_ms() do
      window_ms when is_integer(window_ms) and window_ms > 0 -> {:ok, window_ms}
      _invalid -> {:error, :invalid_command_window}
    end
  end

  # Step 8.
  defp decide(:duplicate, %__MODULE__{}, _state, _merged, _reads), do: shape(:duplicate)

  # A replay exit may answer only a refusal: an event at or before `after` escapes the
  # condition, so anything appended here could commit one `command_id` twice.
  defp decide(:replay, %__MODULE__{decision: decision} = dispatch, state, _merged, _reads) do
    answer = callback_answer(dispatch, decision.decide(state, dispatch.context.command))

    with {:ok, _shape} <- shape(answer), do: {:error, :reused_command_id}
  end

  defp decide(:open, %__MODULE__{decision: decision} = dispatch, state, merged, reads) do
    with {:ok, shape} <-
           shape(callback_answer(dispatch, decision.decide(state, dispatch.context.command))),
         events = events_of(shape),
         :ok <- within_batch(dispatch, events),
         # Before anything commits: a raise here has to leave the store as it was.
         state = fold_decided(dispatch, events, state),
         {:ok, appends} <- prepare_members(dispatch, shape),
         state = fold_decided(dispatch, events, appends, reads, state),
         :ok <- within_scope(dispatch, appends),
         :ok <- lands_fact(dispatch, appends) do
      append(dispatch, appends, merged, reads, events, state)
    end
  end

  # The new events, folded into the state the caller gets as `aggregate_state`. An `evolve/2`
  # decision folds them before preparing. An `evolve/3` decision folds them after it, each with
  # the keys this dispatch's own condition items give it, matched on the type and the tags
  # preparing derived: what a read of the same items would answer once they land. A follow-up
  # item the new events would add on such a read is not run. Preparing commits nothing, so a
  # raise in either fold still leaves the store as it was.
  defp fold_decided(%__MODULE__{decision: decision} = dispatch, events, state) do
    if evolve_keys?(dispatch),
      do: state,
      else: Enum.reduce(events, state, &decision.evolve(&2, &1))
  end

  defp fold_decided(%__MODULE__{decision: decision} = dispatch, events, appends, reads, state) do
    if evolve_keys?(dispatch) do
      keyed_items = Read.condition_keys(reads)
      prepared = for {_stream_uuid, _version, prepared} <- appends, data <- prepared, do: data

      events
      |> Enum.zip_with(prepared, fn event, %EventData{event_type: type, tags: tags} ->
        {event, Read.keys_matching(keyed_items, type, tags)}
      end)
      |> Enum.reduce(state, fn {event, keys}, state -> decision.evolve(state, event, keys) end)
    else
      state
    end
  end

  # What step 7 asks of a resend, asked of the batch that lands: each scope tag on some event.
  defp within_scope(%__MODULE__{scope: scope}, appends) do
    carried =
      for {_stream_uuid, _version, prepared} <- appends,
          %EventStore.EventData{tags: tags} <- prepared,
          tag <- tags,
          into: MapSet.new(),
          do: tag

    if Enum.all?(scope, &MapSet.member?(carried, &1)) do
      :ok
    else
      {:error, :batch_lacks_scope_tag}
    end
  end

  # What a create's fact item reads, asked of one event that lands: its type and the stream tag
  # together, or a racing create reads nothing and commits too.
  defp lands_fact(%__MODULE__{bounds: %{create: false}}, _appends), do: :ok

  defp lands_fact(%__MODULE__{bounds: %{create: types}, stream_tag: stream_tag}, appends) do
    facts =
      for {_stream_uuid, _version, prepared} <- appends,
          %EventStore.EventData{event_type: event_type, tags: tags} <- prepared,
          event_type in types and stream_tag in tags,
          do: event_type

    if facts == [], do: {:error, :batch_lacks_fact}, else: :ok
  end

  # The one prepare step, per member, each with its own stream. Its error is answered here, ahead
  # of `append/6`'s arms: those read the store's answer, and this is not one. So it never retries.
  defp prepare_members(%__MODULE__{application: application} = dispatch, shape) do
    dispatch
    |> members_of(shape)
    |> Enum.reduce_while([], fn {stream_uuid, context, events}, appends ->
      case Append.prepare_events(application, stream_uuid, events, context) do
        {:ok, prepared} -> {:cont, [{stream_uuid, :any_version, prepared} | appends]}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:error, _reason} = error -> error
      appends -> {:ok, Enum.reverse(appends)}
    end
  end

  defp members_of(%__MODULE__{stream_uuid: stream_uuid, context: context}, {:route, events}) do
    [{stream_uuid, context, events}]
  end

  defp members_of(%__MODULE__{identity_prefix: prefix} = dispatch, {:streams, members}) do
    %__MODULE__{context: %ExecutionContext{} = context} = dispatch

    for {kind, identity, events} <- members do
      member_context = %ExecutionContext{context | aggregate_identity: identity, stream_tag: kind}

      {prefix <> identity, member_context, events}
    end
  end

  defp append(%__MODULE__{} = dispatch, appends, %Merged{} = merged, reads, events, state) do
    items = Read.condition_items(reads)
    condition = [items: items, after: merged.after]
    opts = [condition: condition, returning: :append_result]

    with {:ok, required} <- checked(dispatch, appends, items) do
      case EventStore.append_to_streams(dispatch.application, required, opts) do
        {:ok, %AppendResult{} = result} ->
          decided(dispatch, appends, result, events, state)

        {:error, :append_condition_failed} ->
          {:retry, :append_condition_failed}

        {:error, _reason} = error ->
          error
      end
    end
  end

  # What both append paths ask of a batch before the store: a decision's `appends`, and a rule's
  # one stream as a list of one. Its answer is `appends` with each event's required kinds.
  defp checked(%__MODULE__{} = dispatch, appends, items) do
    with :ok <- check_digests(dispatch, appends, items) do
      {:ok, required(appends, asked(dispatch, items))}
    end
  end

  # A condition on a digest says nothing about an event carrying another. An empty batch side
  # is an erased subject's dropped value. The answer is an atom, because a reason goes to logs
  # and telemetry and a digest may not.
  defp check_digests(%__MODULE__{bounds: %{index_families: families}}, appends, items) do
    batch =
      for {_stream, _version, prepared} <- appends, data <- prepared, tag <- data.tags, do: tag

    on_batch =
      for {kind, :digest} <- families,
          batch_tags = Read.tags_of_kind(batch, kind),
          MapSet.size(batch_tags) > 0,
          do: {kind, batch_tags}

    if digests_read?(on_batch, items), do: :ok, else: {:error, :digest_tag_mismatch}
  end

  defp digests_read?([], _items), do: true

  defp digests_read?(on_batch, items) do
    read = Enum.flat_map(items, &Read.item_tags/1)

    Enum.all?(on_batch, fn {kind, batch_tags} -> batch_tags == Read.tags_of_kind(read, kind) end)
  end

  # What `required/2` asks from. A create's fact item heads the condition, since `own_items/2`
  # puts it first in the first read. The decision never wrote it, and the route's member carries
  # its kind anyway, so another member is not asked that kind.
  defp asked(%__MODULE__{bounds: %{create: false}}, items), do: items
  defp asked(%__MODULE__{}, [_fact_item | items]), do: items

  defp required(appends, items) do
    for {stream_uuid, expected_version, prepared} <- appends do
      {stream_uuid, expected_version, Enum.map(prepared, &require_kinds(&1, items))}
    end
  end

  # The `--` takes conditional kinds from what the items ask, and from nothing else: a
  # conditional kind the event answers stays required, which is its "if and only if". The
  # event's own list comes last, because the store refuses it if it is not a proper list.
  defp require_kinds(%EventData{data: %module{}} = data, items) do
    %EventData{event_type: type, required_tag_kinds: own} = data
    asked = Read.kinds_naming(items, type) -- RequiredTags.conditional_kinds(module)

    %EventData{data | required_tag_kinds: RequiredTags.always() ++ asked ++ own}
  end

  defp decided(%__MODULE__{}, [{stream_uuid, _, _} | _], result, events, state) do
    %AppendResult{position: position, stream_versions: stream_versions} = result

    {:ok,
     %{
       aggregate_uuid: stream_uuid,
       aggregate_state: state,
       aggregate_version: Map.fetch!(stream_versions, stream_uuid),
       position: position,
       stream_versions: stream_versions
     }, events}
  end

  defp answer({:ok, outcome, events}, %ExecutionContext{} = context) do
    {:decided, outcome, ExecutionContext.format_reply({:ok, events}, context, outcome)}
  end

  defp answer({:error, _reason} = error, _context), do: error
  defp answer({:error, _error, _stacktrace} = error, _context), do: error

  # What the dispatcher answers for a task that died.
  defp answer({:left, _kind, _value, _stacktrace}, _context) do
    {:error, :decision_execution_failed}
  end

  # Steps 1 and 2: what the condition holds so far, with this read not yet sent. One count per
  # step, which the read keeps for `telemetry_read/5`.
  defp bounded(%__MODULE__{} = dispatch, earlier_reads, %Read{} = read) do
    reads = earlier_reads ++ [read]

    with :ok <- within_items(dispatch, reads),
         read = %Read{read | probes: Read.count_probes(reads)},
         :ok <- within_probes(dispatch, read) do
      {:ok, read}
    end
  end

  defp within_items(%__MODULE__{bounds: %{max_items: limit}} = dispatch, reads) do
    within(dispatch, :items, Read.condition_count(reads), limit)
  end

  # The read answers what would not compile, as it would with no bound here.
  defp within_probes(%__MODULE__{}, %Read{probes: nil}), do: :ok

  defp within_probes(%__MODULE__{bounds: %{max_probes: limit}} = dispatch, %Read{probes: probes}) do
    within(dispatch, :probes, probes, limit)
  end

  defp within_events(%__MODULE__{bounds: %{max_events: limit}} = dispatch, merged, reads, started) do
    matched = Read.matched_count(merged)

    if matched > limit do
      telemetry_read(dispatch, merged, reads, System.monotonic_time() - started, 0)
    end

    within(dispatch, :events, matched, limit)
  end

  defp within_batch(%__MODULE__{bounds: %{max_batch_events: limit}} = dispatch, events) do
    within(dispatch, :batch_events, length(events), limit)
  end

  defp within(_dispatch, _bound, value, limit) when value <= limit, do: :ok

  defp within(%__MODULE__{application: application} = dispatch, bound, value, limit) do
    decision = named(dispatch)

    Logger.error(fn ->
      "#{inspect(decision)} refused on the #{bound} bound: #{value} over #{limit}"
    end)

    :telemetry.execute(@refused, %{value: value, limit: limit}, %{
      application: application,
      decision: decision,
      bound: bound
    })

    {:error, refusal(bound)}
  end

  defp refusal(:batch_events), do: :decision_batch_too_large
  defp refusal(_bound), do: :decision_query_too_large

  defp telemetry_read(%__MODULE__{} = dispatch, %Merged{} = merged, reads, read_time, fold_time) do
    measurements = %{
      items: Read.condition_count(reads),
      probes: Read.condition_probes(reads),
      matched_events: Read.matched_count(merged),
      read_time: read_time,
      fold_time: fold_time
    }

    :telemetry.execute(@read, measurements, %{
      application: dispatch.application,
      decision: named(dispatch),
      attempt: dispatch.attempt
    })
  end

  # What logs and telemetry name: the decision or the rule, or on a windowed aggregate's route
  # with no rule, the aggregate's module.
  defp named(%__MODULE__{decision: nil, aggregate: aggregate}), do: aggregate
  defp named(%__MODULE__{decision: decision}), do: decision

  defp telemetry_stop({:ok, _outcome, events}, start_time, metadata) do
    Telemetry.stop(@execute, start_time, Map.put(metadata, :events, events))
  end

  defp telemetry_stop({:error, error}, start_time, metadata) do
    Telemetry.stop(@execute, start_time, Map.put(metadata, :error, error))
  end

  defp telemetry_stop({:error, error, stacktrace}, start_time, metadata) do
    metadata = Map.delete(metadata, :attempts)

    Telemetry.exception(@execute, start_time, :error, error, stacktrace, metadata)
  end

  defp telemetry_stop({:left, kind, value, stacktrace}, start_time, metadata) do
    metadata = Map.delete(metadata, :attempts)

    Telemetry.exception(@execute, start_time, kind, value, stacktrace, metadata)
  end
end
