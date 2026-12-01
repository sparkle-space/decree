defmodule Decree.QueryTest do
  # The builder alone, with no store: what each step makes, what it refuses, and that what it
  # makes is the item a caller writes by hand today, which every consumer answers the same.
  # The dispatches are in `decision/rule_query_builder_test.exs` and
  # `decision/decision_query_builder_test.exs`. Not async: one test swaps the type provider.
  use ExUnit.Case, async: false

  alias Decree.Decision.Index
  alias Decree.Decision.Read, as: DecisionRead
  alias Decree.DecisionFixtures.Claimed
  alias Decree.Event.Append
  alias Decree.Query
  alias Decree.RuleFixtures.{Read, Registered}
  alias Decree.Store.{AppendCondition, EventData, TagIndex}
  alias Decree.Store.Query, as: StoreQuery

  # Names every type `v1:` and the module's last segment, so a test tells the configured
  # provider from `Atom.to_string/1`.
  defmodule PrefixProvider do
    @behaviour Decree.EventStore.TypeProvider

    @impl true
    def to_string(%module{}), do: "v1:" <> (module |> Module.split() |> List.last())

    @impl true
    def to_struct(_type), do: raise("not used")
  end

  defmodule NotAStruct do
    def hello, do: :world
  end

  defp read_type, do: Atom.to_string(Read)
  defp registered_type, do: Atom.to_string(Registered)

  describe "types/1 and types/2" do
    test "resolve modules through the type provider" do
      assert Query.types([Read]) == [types: [read_type()]]
      assert Query.types([Read, Registered]) == [types: [read_type(), registered_type()]]
    end

    test "use the configured type provider, not the module's name" do
      previous = Application.fetch_env(:decree, :type_provider)
      Application.put_env(:decree, :type_provider, PrefixProvider)

      on_exit(fn ->
        case previous do
          {:ok, provider} -> Application.put_env(:decree, :type_provider, provider)
          :error -> Application.delete_env(:decree, :type_provider)
        end
      end)

      assert Query.types([Read, Registered]) == [types: ["v1:Read", "v1:Registered"]]
    end

    test "keep the caller's order and repeats" do
      assert Query.types([Registered, Read, Registered]) ==
               [types: [registered_type(), read_type(), registered_type()]]
    end

    test "raise for a module that does not exist, before any read" do
      error = assert_raise ArgumentError, fn -> Query.types([Read, Decree.NoSuchEvent]) end
      assert error.message =~ "Decree.NoSuchEvent"
    end

    test "raise for a module that defines no struct" do
      error = assert_raise ArgumentError, fn -> Query.types([NotAStruct]) end
      assert error.message =~ inspect(NotAStruct)
    end

    test "raise for a type string: types are modules" do
      assert_raise ArgumentError, fn -> Query.types([read_type()]) end
      assert_raise ArgumentError, fn -> Query.types([nil]) end
    end

    test "raise for an empty list or anything but a list" do
      assert_raise ArgumentError, fn -> Query.types([]) end
      assert_raise ArgumentError, fn -> Query.types(Read) end
      assert_raise ArgumentError, fn -> Query.types([Read | Registered]) end
    end

    test "raise for an item that already names types" do
      assert_raise ArgumentError, fn -> Query.types([Read]) |> Query.types([Registered]) end
    end
  end

  describe "probe/1 and probe/2" do
    test "make the tag the item's first, the one the index searches" do
      assert Query.probe("user:1") == [tags: ["user:1"]]

      assert Query.types([Read]) |> Query.probe("user:1") ==
               [types: [read_type()], tags: ["user:1"]]
    end

    test "make the same item whichever comes first, the types or the probe" do
      assert Query.probe("user:1") |> Query.types([Read]) ==
               Query.types([Read]) |> Query.probe("user:1")
    end

    test "take any finished tag: no family is refused" do
      # An entity tag on one id is the narrowest probe some rules have.
      for tag <- [
            "user:" <> Decree.UUID.uuid4(),
            "handle:ada",
            "email:fp1:digest",
            "tag_index:fact",
            "no-colon"
          ] do
        assert Query.probe(tag) == [tags: [tag]]
      end
    end

    test "check no bound: a tag the store refuses reaches the store as given" do
      long = "user:" <> String.duplicate("x", EventData.max_tag_bytes())

      assert Query.probe(long) == [tags: [long]]
    end

    test "raise for anything but a string" do
      for tag <- [nil, :user, {"user", "1"}, ["user:1"], 1] do
        assert_raise ArgumentError, fn -> Query.probe(tag) end
      end
    end

    test "raise for a second probe" do
      assert_raise ArgumentError, fn -> Query.probe("a:1") |> Query.probe("b:1") end
    end

    test "raise for an item that already names tags by hand" do
      assert_raise ArgumentError, fn ->
        [types: [read_type()], tags: ["a:1"]] |> Query.probe("b:1")
      end
    end

    test "take a hand-written item with an empty tag list as one with no probe, as tags/2 does" do
      item = [types: [read_type()], tags: []]

      assert Query.probe(item, "a:1") == [types: [read_type()], tags: ["a:1"]]
      assert_raise ArgumentError, ~r/no probe/, fn -> Query.tags(item, ["b:1"]) end
    end
  end

  describe "tags/2" do
    test "adds tags after the probe, in order, each checked against the probe's hits" do
      item = Query.types([Read]) |> Query.probe("user:1") |> Query.tags(["tenant:a", "team:b"])

      assert item == [types: [read_type()], tags: ["user:1", "tenant:a", "team:b"]]
    end

    test "adds to what an earlier call added" do
      assert Query.probe("a:1") |> Query.tags(["b:1"]) |> Query.tags(["c:1"]) ==
               [tags: ["a:1", "b:1", "c:1"]]
    end

    test "raise with no probe: the first tag is named with probe/2" do
      assert_raise ArgumentError, fn -> Query.types([Read]) |> Query.tags(["user:1"]) end
      assert_raise ArgumentError, fn -> [] |> Query.tags(["user:1"]) end
    end

    test "raise for anything but a list of strings" do
      for tags <- ["b:1", [nil], [:b], ["b:1" | "c:1"]] do
        assert_raise ArgumentError, fn -> Query.probe("a:1") |> Query.tags(tags) end
      end
    end
  end

  describe "key/2 and replay/1" do
    test "pass the rule-only `key:` through, any term, `nil` included" do
      for key <- [:email, {:release, "r"}, nil, "id"] do
        assert Query.types([Read]) |> Query.probe("a:1") |> Query.key(key) ==
                 [types: [read_type()], tags: ["a:1"], key: key]
      end
    end

    test "pass the decision-only `replay: true` through" do
      assert Query.types([Read]) |> Query.probe("a:1") |> Query.replay() ==
               [types: [read_type()], tags: ["a:1"], replay: true]
    end

    test "make the same item in any call order" do
      expected = [types: [read_type()], tags: ["a:1", "b:1"], key: :k]

      assert Query.probe("a:1") |> Query.key(:k) |> Query.tags(["b:1"]) |> Query.types([Read]) ==
               expected
    end

    test "raise for a second key, which would replace the first" do
      assert_raise ArgumentError, fn -> Query.probe("a:1") |> Query.key(:a) |> Query.key(:b) end
    end

    test "raise for a second replay" do
      assert_raise ArgumentError, fn -> Query.probe("a:1") |> Query.replay() |> Query.replay() end
    end

    test "leave both on one item to the consumer, which refuses it" do
      item = Query.types([Read]) |> Query.probe("a:1") |> Query.key(:k) |> Query.replay()

      assert item == [types: [read_type()], tags: ["a:1"], key: :k, replay: true]
    end

    test "raise for anything but a keyword item" do
      # A map item is one a consumer takes by hand; the builder answers keyword lists only.
      map = %{types: [read_type()]}
      assert_raise ArgumentError, fn -> apply(Query, :key, [map, :k]) end
      assert_raise ArgumentError, fn -> Query.replay([:types]) end
      assert_raise ArgumentError, fn -> Query.replay(nope: true) end
    end
  end

  describe "equivalence with the items written by hand" do
    test "the rule tests' keyed and unkeyed items" do
      keyed = fn tags, key -> [types: [read_type()], tags: tags, key: key] end
      unkeyed = fn tags -> [types: [read_type()], tags: tags] end

      assert Query.types([Read]) |> Query.probe("email:d") |> Query.key(:email) ==
               keyed.(["email:d"], :email)

      assert Query.types([Read])
             |> Query.probe("a:1")
             |> Query.tags(["b:1"])
             |> Query.key({:release, "r"}) ==
               keyed.(["a:1", "b:1"], {:release, "r"})

      assert Query.types([Read]) |> Query.probe("scope:x") == unkeyed.(["scope:x"])
    end

    test "one item per digest tag, each keyed, as a rule over a rotating key builds them" do
      tags = ["email:fp1:aaa", "email:fp2:bbb"]
      types = [Read, Registered]

      by_hand =
        for tag <- tags,
            do: [types: [read_type(), registered_type()], tags: [tag], key: :email]

      built = for tag <- tags, do: Query.types(types) |> Query.probe(tag) |> Query.key(:email)

      assert built == by_hand
    end

    test "a decision's replay item, the classification tests' gate" do
      command = %Decree.DecisionFixtures.Scripted{
        command_id: Decree.UUID.uuid4(),
        claim_id: "c",
        scope: "s"
      }

      by_hand = [
        types: [Atom.to_string(Claimed)],
        tags: ["scope:s", "claim:c", Append.kind_tag(command)],
        replay: true
      ]

      built =
        Query.types([Claimed])
        |> Query.probe("scope:s")
        |> Query.tags(["claim:c", Append.kind_tag(command)])
        |> Query.replay()

      assert built == by_hand
    end
  end

  describe "what the consumers answer for a built item, as for the item by hand" do
    defp built,
      do: Query.types([Read, Registered]) |> Query.probe("user:1") |> Query.tags(["t:a"])

    defp by_hand, do: [types: [read_type(), registered_type()], tags: ["user:1", "t:a"]]

    test "Decree.Store.Query.compile/1 compiles the same query, the probe first" do
      assert {:ok, compiled} = StoreQuery.compile([built()])
      assert StoreQuery.compile([by_hand()]) == {:ok, compiled}

      assert StoreQuery.compile([
               %{types: [read_type(), registered_type()], tags: ["user:1", "t:a"]}
             ]) ==
               {:ok, compiled}

      assert compiled.probe_tags == ["user:1", "user:1"]
      assert compiled.rest_tags == ["t:a"]
    end

    test "Decree.Store.Query.compile/1 refuses a keyed or a replay item, as by hand" do
      keyed = built() |> Query.key(:k)
      replay = built() |> Query.replay()

      assert StoreQuery.compile([keyed]) == {:error, :invalid_query}
      assert StoreQuery.compile([by_hand() ++ [key: :k]]) == {:error, :invalid_query}
      assert StoreQuery.compile([replay]) == {:error, :invalid_query}
    end

    test "Decree.Store.Query.compile/1 refuses a tag over the bound, as by hand" do
      long = "user:" <> String.duplicate("x", EventData.max_tag_bytes())

      assert StoreQuery.compile([Query.types([Read]) |> Query.probe(long)]) ==
               {:error, :tag_too_long}

      assert StoreQuery.compile([[types: [read_type()], tags: [long]]]) == {:error, :tag_too_long}
    end

    test "Decree.Store.AppendCondition.compile/1 compiles the same condition" do
      assert {:ok, condition} = AppendCondition.compile(items: [built()], after: 7)
      assert AppendCondition.compile(items: [by_hand()], after: 7) == {:ok, condition}
    end

    test "a decision's parse refuses a keyed item and takes a replay item, as by hand" do
      tags = ["scope:s", "command_kind:Elixir.A"]
      keyed = Query.types([Read]) |> Query.probe("scope:s") |> Query.key(:k)

      replay =
        Query.types([Read]) |> Query.probe("scope:s") |> Query.tags(tl(tags)) |> Query.replay()

      assert DecisionRead.parse([keyed]) == {:error, :invalid_query}

      assert DecisionRead.parse([keyed]) ==
               DecisionRead.parse([[types: [read_type()], tags: ["scope:s"], key: :k]])

      assert {:ok, [%{replay: true}]} = parsed = DecisionRead.parse([replay])
      assert parsed == DecisionRead.parse([[types: [read_type()], tags: tags, replay: true]])
    end

    test "a rule's parse takes a keyed item, and parses a replay item, as by hand" do
      keyed = Query.types([Read]) |> Query.probe("scope:s") |> Query.key(:k)

      replay =
        Query.types([Read])
        |> Query.probe("scope:s")
        |> Query.tags(["command_kind:Elixir.A"])
        |> Query.replay()

      assert {:ok, [%{key: {:ok, :k}}]} = parsed = DecisionRead.parse([keyed], keys: true)

      assert parsed ==
               DecisionRead.parse([[types: [read_type()], tags: ["scope:s"], key: :k]],
                 keys: true
               )

      # The parse leaves the replay flag; the rule route refuses it, as by hand.
      assert DecisionRead.parse([replay], keys: true) ==
               DecisionRead.parse(
                 [
                   [
                     types: [read_type()],
                     tags: ["scope:s", "command_kind:Elixir.A"],
                     replay: true
                   ]
                 ],
                 keys: true
               )
    end

    test "an item with no types is refused by a decision's parse, as by hand" do
      assert DecisionRead.parse([Query.probe("scope:s")]) == {:error, :invalid_query}
      assert DecisionRead.parse([[tags: ["scope:s"]]]) == {:error, :invalid_query}
    end

    test "Decree.Decision.Index.requirements/3 answers the same families" do
      digest = "email:" <> TagIndex.fingerprint("key material") <> ":aaa"
      families = %{"email" => :digest}

      built = [
        Query.types([Read]) |> Query.probe("user:1") |> Query.key(:user),
        Query.types([Registered]) |> Query.probe(digest) |> Query.key(:email)
      ]

      by_hand = [
        [types: [read_type()], tags: ["user:1"], key: :user],
        [types: [registered_type()], tags: [digest], key: :email]
      ]

      assert {:ok, [_ | _]} = Index.requirements(false, built, families)

      assert Index.requirements(false, built, families) ==
               Index.requirements(false, by_hand, families)
    end
  end
end
