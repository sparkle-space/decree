defmodule Decree.Decision.DecisionQueryBuilderTest do
  # A decision route dispatching `Decree.Query` items: a built replay item does what the
  # classification tests' gate written by hand does, and a built keyed item is refused as a
  # keyed item by hand is.
  use Decree.DecisionStoreCase

  alias Decree.Event.Append
  alias Decree.Query

  @read_query [:decree, :event_store, :read_query, :start]

  defp stream(command), do: "scripted-" <> command.claim_id

  defp data(recorded), do: Enum.map(recorded, & &1.data)

  defp claimed(command, note),
    do: %Claimed{claim_id: command.claim_id, scope: command.scope, note: note}

  # `classification_test.exs`'s gate, built.
  defp gate(command) do
    Query.types([Claimed])
    |> Query.probe("scope:" <> command.scope)
    |> Query.tags(["claim:" <> command.claim_id, Append.kind_tag(command)])
    |> Query.replay()
  end

  test "a built replay item is the gate by hand" do
    command = scripted()

    assert gate(command) == [
             types: [Atom.to_string(Claimed)],
             tags: [
               "scope:" <> command.scope,
               "claim:" <> command.claim_id,
               Append.kind_tag(command)
             ],
             replay: true
           ]
  end

  test "CC-10 through a built replay item: a recorded refusal with its reply lost" do
    decide = fn
      [], command -> claimed(command, "refused")
      [_landed | _], _command -> {:error, :recorded_refusal}
    end

    command = scripted(query: fn command, _context -> [gate(command)] end, decide: decide)

    assert :ok = App.dispatch(command)
    assert {:error, :recorded_refusal} = App.dispatch(command)

    assert [%Claimed{note: "refused"}] = data(stored(stream(command)))
  end

  test "a built keyed item is `:invalid_query`, with no statement, as by hand" do
    attach_telemetry([@read_query])

    built = fn command, _context ->
      [Query.types([Claimed]) |> Query.probe("scope:" <> command.scope) |> Query.key(:k)]
    end

    by_hand = fn command, _context ->
      [[types: [Atom.to_string(Claimed)], tags: ["scope:" <> command.scope], key: :k]]
    end

    for query <- [built, by_hand] do
      command = scripted(query: query)

      assert {:error, :invalid_query} = App.dispatch(command)
      assert stored(stream(command)) == []
    end

    refute_received {:telemetry, @read_query, _, _}
  end

  test "a built item with no types is `:invalid_query`, as by hand" do
    for query <- [
          fn command, _context -> [Query.probe("scope:" <> command.scope)] end,
          fn command, _context -> [[tags: ["scope:" <> command.scope]]] end
        ] do
      assert {:error, :invalid_query} = App.dispatch(scripted(query: query))
    end
  end
end
