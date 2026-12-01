defmodule Decree.Decision.RuleQueryBuilderTest do
  # A rule route dispatching `Decree.Query` items: what rides, the condition the store gets,
  # and the refusals and bounds, each as for the same items written by hand
  # (`rule_conformance_test.exs`, "UF-1, item keys", and `rule_refusals_test.exs`).
  use Decree.RuleCase

  alias Decree.Query

  setup do
    Process.register(self(), :rule_recorder)
    :ok
  end

  defp riding(test) do
    fn %RuledAggregate{}, %{id: id, rule_result: %Result{} = result} ->
      send(test, {:rode, result})

      %Noted{id: id, note: "built"}
    end
  end

  defp rode do
    assert_received {:rode, %Result{events: events, matched_keys: matched_keys}}

    {Enum.map(events, & &1.note), matched_keys}
  end

  defp keyed(tags, key), do: [types: [Atom.to_string(Read)], tags: tags, key: key]

  # The condition's items of one dispatch whose rule answers `first`, then `second`.
  defp condition(first, second, execute) do
    script = [query: fn _command, _context -> first end, followup: fn _, _, _ -> second end]
    script = if execute, do: [{:execute, execute} | script], else: script
    command = ruled(script)

    assert :ok = App.dispatch(command)

    stream = ruled_stream(command)
    assert_received {:append_to_stream, ^stream, 0, 1, opts}

    opts |> Keyword.fetch!(:condition) |> Keyword.fetch!(:items)
  end

  test "built items ride the keys, and give the condition, of the same items by hand" do
    email = "email:" <> scope()
    uid = "uid:" <> scope()
    release = "release:" <> scope()

    seed(%Read{note: "both"}, [email, uid], App)
    seed(%Read{note: "email"}, [email], App)
    seed(%Read{note: "uid"}, [uid], App)
    seed(%Read{note: "release"}, [release], App)

    built_first = [
      Query.types([Read]) |> Query.probe(email) |> Query.key(:email),
      Query.types([Read]) |> Query.probe(uid) |> Query.key(:oauth_uid)
    ]

    built_second = [Query.types([Read]) |> Query.probe(release) |> Query.key({:release, "r"})]

    by_hand_first = [keyed([email], :email), keyed([uid], :oauth_uid)]
    by_hand_second = [keyed([release], {:release, "r"})]

    assert built_first == by_hand_first
    assert built_second == by_hand_second

    built = condition(built_first, built_second, riding(self()))
    built_rode = rode()

    by_hand = condition(by_hand_first, by_hand_second, riding(self()))
    by_hand_rode = rode()

    assert built == by_hand
    assert built_rode == by_hand_rode

    assert built_rode ==
             {["both", "email", "uid", "release"],
              [[:email, :oauth_uid], [:email], [:oauth_uid], [{:release, "r"}]]}
  end

  test "one keyed item per tag, from a for, reads each tag" do
    tags = ["email:" <> scope(), "email:" <> scope()]

    seed(%Read{note: "old key"}, [Enum.at(tags, 0)], App)
    seed(%Read{note: "new key"}, [Enum.at(tags, 1)], App)

    query = fn _command, _context ->
      for tag <- tags, do: Query.types([Read]) |> Query.probe(tag) |> Query.key(:email)
    end

    assert :ok = App.dispatch(ruled(query: query, execute: riding(self())))

    assert rode() == {["old key", "new key"], [[:email], [:email]]}
  end

  test "a built item with tags after the probe matches only events carrying all of them" do
    probe = "user:" <> scope()
    tenant = "tenant:" <> scope()

    seed(%Read{note: "both"}, [probe, tenant], App)
    seed(%Read{note: "probe only"}, [probe], App)

    query = fn _command, _context ->
      [Query.types([Read]) |> Query.probe(probe) |> Query.tags([tenant])]
    end

    assert :ok = App.dispatch(ruled(query: query, execute: riding(self())))

    assert rode() == {["both"], [[]]}
  end

  test "a built `replay: true` item is refused, as by hand" do
    replay =
      Query.types([Read])
      |> Query.probe("scope:x")
      |> Query.tags(["command_kind:Decree.RuleFixtures.Ruled"])
      |> Query.replay()

    command = ruled(query: fn _command, _context -> [replay] end)

    assert {:error, :invalid_query} = App.dispatch(command)
    refute_received {:read_query, _items, _opts}
    assert stored(ruled_stream(command), App) == []
  end

  test "built items count against `max_items` as by hand: 16 refuse, 15 pass" do
    # Never `Noted`, which the dispatch appends: an item naming its type requires its tag kinds.
    types = [Read, Registered, Erased, Removed]

    items = fn count ->
      for index <- 1..count do
        Query.types([Enum.at(types, rem(index, 4))]) |> Query.probe("scope:#{index}")
      end
    end

    refused = ruled(query: fn _command, _context -> items.(16) end)

    assert {:error, :decision_query_too_large} = App.dispatch(refused)
    assert stored(ruled_stream(refused), App) == []

    assert :ok = App.dispatch(ruled(query: fn _command, _context -> items.(15) end))
  end

  test "a built tag over the bound answers the store's `:tag_too_long`" do
    long = "scope:" <> String.duplicate("x", Decree.Store.EventData.max_tag_bytes())

    command =
      ruled(query: fn _command, _context -> [Query.types([Read]) |> Query.probe(long)] end)

    assert {:error, :tag_too_long} = App.dispatch(command)
    assert stored(ruled_stream(command), App) == []
  end
end
