defmodule Decree.Decision.Assertions do
  @moduledoc """
  Test helpers for a `Decree.Decision`, for an application to import.

      use ExUnit.Case

      import Decree.Decision.Assertions

      test "a claimed email refuses a second claim" do
        assert_refuses(ClaimEmail, [%EmailClaimed{digest: "d"}], %ClaimEmailCommand{digest: "d"},
          :email_taken
        )
      end

      test "a free email is claimed" do
        assert_decides(ClaimEmail, [], command, %EmailClaimed{digest: "d"})
      end

  They run `c:Decree.Decision.evolve/2` or `c:Decree.Decision.evolve/3`,
  `c:Decree.Decision.admit/2` and `c:Decree.Decision.decide/2` with no store: the given events
  stand for what the reads would answer, decrypted where the decision lists them, so they never
  read time or a database. What only a store can answer, such
  as a retry or a command match, needs a dispatch. So do a batch's scope and fact checks, which
  run on prepared tags, and what a dispatch reduces: on a decision that lists its fold, a reason
  here is the callback's whole. They check no tag index and no activation.

  ## A decision on `evolve/3`

  Its given events are `{event, keys}`, each event with the keys of the items a read would
  match it with, `[]` for none:

      assert_refuses(ClaimEmail, [{%EmailClaimed{digest: "d"}, [:email]}], command, :email_taken)

  A bare event there raises an `ArgumentError`, because it would fold as if no item matched it,
  and so does `{event, keys}` given to a decision on `evolve/2`. Neither is ever an
  `{:error, reason}`, which `assert_refuses/5` would read as the decision's answer.

  The keys of a new event come from the dispatch's items and the tags preparing derives, and
  there is neither here. So the new events are not folded at all: `returning: :aggregate_state`
  raises an `ArgumentError`, naming a dispatch as the place to check the state it returns, and
  `assert_decides/5` answers `:ok`. `returning: :events` and `assert_refuses/5` answer as for
  any decision.

  A failure is an `ExUnit.AssertionError`, which is why ExUnit has to be running, as it is
  under `mix test`.
  """

  alias Decree.Decision.Dispatch
  alias Decree.Event.TagContext

  @doc """
  Folds `given_events`, then admits and decides `command`, answering as a dispatch would.

    - `{:ok, events}`, every new event in append order, as a dispatch with
      `returning: :events` answers, or `{:ok, state}`, the fold with the new events applied,
      with `returning: :aggregate_state`, which raises an `ArgumentError` for a decision on
      `evolve/3` (see "A decision on `evolve/3`").
    - `{:error, reason}`, the refusal a dispatch answers. `:duplicate` from
      `c:Decree.Decision.decide/2` is `{:error, :duplicate_command}`.

  ## Options

    - `:returning` - `:events`, the default, or `:aggregate_state`.
    - `:state` - the state to start from, instead of `c:Decree.Decision.initial_state/0`.

  """
  @spec decision_result(module(), [struct() | {struct(), [term()]}], struct(), keyword()) ::
          {:ok, [struct()]} | {:ok, term()} | {:error, term()}
  def decision_result(decision, given_events, command, opts \\ []) do
    returning = Keyword.get(opts, :returning, :events)

    check_returning!(decision, returning)

    with {:ok, shape, state} <- run(decision, given_events, command, opts) do
      case returning do
        :events -> {:ok, Dispatch.events_of(shape)}
        :aggregate_state -> {:ok, folded(state)}
      end
    end
  end

  @doc """
  Asserts that the decision decides `expected`: an event, a list of events, or
  `{:streams, members}`, as `c:Decree.Decision.decide/2` would answer it. Answers the state
  the fold reached with the new events applied, or `:ok` for a decision on `evolve/3`, whose
  new events it does not fold.

  Takes the options of `decision_result/4`.
  """
  @spec assert_decides(module(), [struct() | {struct(), [term()]}], struct(), term(), keyword()) ::
          term()
  def assert_decides(decision, given_events, command, expected, opts \\ []) do
    {:ok, expected_shape} = Dispatch.shape(expected)

    case run(decision, given_events, command, opts) do
      {:ok, ^expected_shape, state} ->
        folded(state)

      {:ok, shape, _state} ->
        flunk(
          "expected #{inspect(decision)} to decide:\n\n  #{inspect(expected_shape)}\n\n" <>
            "but it decided:\n\n  #{inspect(shape)}"
        )

      {:error, reason} ->
        flunk(
          "expected #{inspect(decision)} to decide:\n\n  #{inspect(expected_shape)}\n\n" <>
            "but it refused with:\n\n  #{inspect(reason)}"
        )
    end
  end

  @doc """
  Asserts that the decision refuses with `reason`.

  Takes the options of `decision_result/4`.
  """
  @spec assert_refuses(module(), [struct() | {struct(), [term()]}], struct(), term(), keyword()) ::
          :ok
  def assert_refuses(decision, given_events, command, reason, opts \\ []) do
    case run(decision, given_events, command, opts) do
      {:error, ^reason} ->
        :ok

      {:error, other} ->
        flunk(
          "expected #{inspect(decision)} to refuse with:\n\n  #{inspect(reason)}\n\n" <>
            "but it refused with:\n\n  #{inspect(other)}"
        )

      {:ok, shape, _state} ->
        flunk(
          "expected #{inspect(decision)} to refuse with:\n\n  #{inspect(reason)}\n\n" <>
            "but it decided:\n\n  #{inspect(shape)}"
        )
    end
  end

  @doc """
  Asserts that `c:Decree.Decision.query/2` answers `expected` for the command.

  ## Options

    - `:metadata` - the dispatch metadata the tag context holds. Defaults to `%{}`.
    - `:business_events` - check `c:Decree.Decision.followup_query/3` instead, given these
      events.

  """
  @spec assert_query_items(module(), struct(), term(), keyword()) :: :ok
  def assert_query_items(decision, command, expected, opts \\ []) do
    tag_context = %TagContext{metadata: Keyword.get(opts, :metadata, %{}), command: command}

    items =
      case Keyword.fetch(opts, :business_events) do
        {:ok, events} -> decision.followup_query(command, tag_context, events)
        :error -> decision.query(command, tag_context)
      end

    if items == expected do
      :ok
    else
      flunk(
        "expected #{inspect(decision)} to query:\n\n  #{inspect(expected)}\n\n" <>
          "but it queried:\n\n  #{inspect(items)}"
      )
    end
  end

  defp run(decision, given_events, command, opts) do
    keys? = decision.__decision__().evolve_keys?
    state = Keyword.get_lazy(opts, :state, &decision.initial_state/0)
    state = given_events |> List.wrap() |> Enum.reduce(state, &given(decision, keys?, &2, &1))

    with :ok <- decision.admit(state, command),
         {:ok, shape} <- Dispatch.shape(decision.decide(state, command)),
         events = Dispatch.events_of(shape),
         :ok <- within_batch(decision, events) do
      {:ok, shape, decided_state(decision, keys?, events, state)}
    end
  end

  # A raise, never `{:error, _}`, which `assert_refuses/5` would read as the decision's answer.
  # A bare event standing for a keyed one would fold as if no item had matched it.
  defp given(decision, true, state, {event, keys}) when is_list(keys) do
    decision.evolve(state, event, keys)
  end

  defp given(decision, true, _state, event) do
    raise ArgumentError,
          "#{inspect(decision)} folds with `evolve/3`, so each given event is " <>
            "`{event, keys}`, the keys of the items a read would match it with, got: " <>
            inspect(event)
  end

  defp given(decision, false, _state, {_event, _keys} = given) do
    raise ArgumentError,
          "#{inspect(decision)} folds with `evolve/2`, so a given event takes no keys, got: " <>
            inspect(given)
  end

  defp given(decision, false, state, event), do: decision.evolve(state, event)

  # With no items and no prepared tags there are no keys to give a decided event, so a decision
  # on `evolve/3` folds none of them here.
  defp decided_state(decision, false, events, state) do
    {:folded, Enum.reduce(events, state, &decision.evolve(&2, &1))}
  end

  defp decided_state(_decision, true, _events, _state), do: :unfolded

  # What `assert_decides/5` answers: the state, or `:ok` for a decision on `evolve/3`.
  defp folded({:folded, state}), do: state
  defp folded(:unfolded), do: :ok

  # Raised before any callback runs, so a refusal raises too: no state is answered either way.
  defp check_returning!(decision, :aggregate_state) do
    if decision.__decision__().evolve_keys? do
      raise ArgumentError,
            "#{inspect(decision)} folds with `evolve/3`, and with no store there are no keys " <>
              "to fold its new events with, so `returning: :aggregate_state` answers nothing " <>
              "here: check the state a dispatch returns instead"
    end
  end

  defp check_returning!(_decision, _returning), do: :ok

  defp within_batch(decision, events) do
    if length(events) > decision.__decision__().max_batch_events do
      {:error, :decision_batch_too_large}
    else
      :ok
    end
  end

  # ExUnit is not a dependency of an application's release, so nothing here may name it at
  # compile time.
  defp flunk(message), do: apply(ExUnit.Assertions, :flunk, [message])
end
