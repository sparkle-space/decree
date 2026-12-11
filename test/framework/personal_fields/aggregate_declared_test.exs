defmodule Decree.PersonalFields.AggregateDeclaredTest do
  use ExUnit.Case, async: true

  # `Decree.PersonalFields.declared/1`: what a module that uses
  # `Decree.PersonalFields.Aggregate` declares, its fold and its state, or nil for one that
  # does not. Called through `apply/3`, so this file compiles whether it exists.

  alias Decree.DecisionFixtures.{BareDecision, PersonalDecision}
  alias Decree.PersonalFields.Fixtures.Events.{Registered, Renamed, Tagged}
  alias Decree.PersonalFields.Fixtures.{PlainLedger, StateOnly}

  defmodule Linked do
    defstruct [:user_id, :provider_uid]
  end

  defmodule Profile do
    use Decree.PersonalFields.Aggregate

    @personal_fold [Registered, Linked]
    @personal_state [links: :provider_uid, email: :self]
    @personal_state_subject :user_id

    defstruct [:user_id, :email, links: []]
  end

  defmodule FoldOnly do
    use Decree.PersonalFields.Aggregate

    @personal_fold [Registered]

    defstruct [:user_id]
  end

  defmodule Bare do
    use Decree.PersonalFields.Aggregate

    defstruct [:id]
  end

  defp declared(module), do: apply(Decree.PersonalFields, :declared, [module])

  test "answers an aggregate's fold and state, in the order it lists them" do
    assert declared(Profile) == %{
             fold: [Registered, Linked],
             state: [links: :provider_uid, email: :self]
           }
  end

  test "answers an empty list for what an adopting module leaves out" do
    assert declared(FoldOnly) == %{fold: [Registered], state: []}
    assert declared(StateOnly) == %{fold: [], state: [email: :self]}
    assert declared(Bare) == %{fold: [], state: []}
  end

  test "answers a decision's fold, with no state" do
    assert declared(PersonalDecision) == %{fold: [Registered, Renamed, Tagged], state: []}
  end

  test "answers nil for a module that does not adopt it, or does not load" do
    assert declared(PlainLedger) == nil
    assert declared(BareDecision) == nil
    assert declared(Linked) == nil
    assert declared(Decree.PersonalFields.AggregateDeclaredTest.NotLoaded) == nil
  end

  test "agrees with what the fold and a snapshot read" do
    for module <- [Profile, FoldOnly, StateOnly, PersonalDecision] do
      assert %{fold: fold, state: state} = declared(module)
      assert fold == Decree.PersonalFields.fold_events(module)
      assert state == module.__personal_state__()
    end

    assert Decree.PersonalFields.fold_events(PlainLedger) == nil
  end
end
