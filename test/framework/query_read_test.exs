defmodule Decree.QueryReadTest do
  # The public read side of an item: `Decree.Query.parse/1,2` and `Decree.Query.item_tags/1`,
  # and the store's `Decree.Store.Query.tag_kind/1`. A caller that folds a decision's state
  # outside its dispatch parses the decision's items, reads each item's tags and tells a tag's
  # kind as the dispatch's own read does, so these answer exactly what that read answers: the
  # same implementation, documented, with its contract and its refusals pinned here.
  use ExUnit.Case, async: true

  alias Decree.Decision.Read

  @kind "command_kind:k"

  describe "the public API" do
    for {module, name, arity} <- [
          {Decree.Query, :parse, 1},
          {Decree.Query, :parse, 2},
          {Decree.Query, :item_tags, 1},
          {Decree.Store.Query, :tag_kind, 1}
        ] do
      test "#{inspect(module)}.#{name}/#{arity} is documented, with a spec" do
        module = unquote(module)
        name = unquote(name)
        arity = unquote(arity)

        assert {:docs_v1, _anno, _lang, _format, moduledoc, _meta, docs} =
                 Code.fetch_docs(module)

        refute moduledoc in [:hidden, :none], "#{inspect(module)}'s moduledoc is hidden"

        assert {_key, _anno, _signature, doc, _meta} =
                 Enum.find(docs, &match?({{:function, ^name, ^arity}, _, _, _, _}, &1)),
               "no doc entry for #{name}/#{arity}"

        assert %{"en" => text} = doc, "#{name}/#{arity} is not documented"
        assert String.trim(text) != ""

        assert {:ok, specs} = Code.Typespec.fetch_specs(module)
        assert List.keymember?(specs, {name, arity}, 0), "no @spec for #{name}/#{arity}"
      end
    end
  end

  describe "Decree.Query.parse/1" do
    test "parses keyword and map items, each with its replay flag and no key" do
      assert Decree.Query.parse([[types: ["A"], tags: ["a:1"]], %{types: ["B"]}]) ==
               {:ok,
                [
                  %{item: [types: ["A"], tags: ["a:1"]], replay: false, key: :none},
                  %{item: %{types: ["B"]}, replay: false, key: :none}
                ]}
    end

    test "takes replay off the item and keeps it as the flag" do
      assert Decree.Query.parse([[types: ["A"], tags: ["a:1", @kind], replay: true]]) ==
               {:ok, [%{item: [types: ["A"], tags: ["a:1", @kind]], replay: true, key: :none}]}

      assert Decree.Query.parse([[types: ["A"], replay: false]]) ==
               {:ok, [%{item: [types: ["A"]], replay: false, key: :none}]}
    end

    test "is parse/2 with keys: false" do
      assert Decree.Query.parse([[types: ["A"], key: :k]]) == {:error, :invalid_query}

      assert Decree.Query.parse([[types: ["A"], key: :k]]) ==
               Decree.Query.parse([[types: ["A"], key: :k]], keys: false)
    end
  end

  describe "Decree.Query.parse/2" do
    test "with keys: true takes a key off its item, any term, nil included" do
      assert Decree.Query.parse([[types: ["A"], tags: ["a:1"], key: nil], [types: ["B"]]],
               keys: true
             ) ==
               {:ok,
                [
                  %{item: [types: ["A"], tags: ["a:1"]], replay: false, key: {:ok, nil}},
                  %{item: [types: ["B"]], replay: false, key: :none}
                ]}

      assert Decree.Query.parse([%{types: ["A"], key: {:email, 1}}], keys: true) ==
               {:ok, [%{item: %{types: ["A"]}, replay: false, key: {:ok, {:email, 1}}}]}
    end

    test "with no option, or keys: false, is parse/1" do
      items = [[types: ["A"], tags: ["a:1"]]]

      assert Decree.Query.parse(items, []) == Decree.Query.parse(items)
      assert Decree.Query.parse(items, keys: false) == Decree.Query.parse(items)
    end

    test "refuses what the dispatch's read refuses, with {:error, :invalid_query}" do
      for {items, keys?} <- [
            # Not a non-empty proper list of items.
            {[], false},
            {nil, false},
            {%{types: ["A"]}, false},
            {[[types: ["A"]] | :improper], false},
            # An item that is not a keyword list or a plain map.
            {[:not_an_item], false},
            {[[{"types", ["A"]}]], false},
            {[%URI{}], false},
            # An item naming no types, or no type.
            {[[tags: ["a:1"]]], false},
            {[[types: []]], false},
            {[%{tags: ["a:1"]}], false},
            # A key it does not know.
            {[[types: ["A"], typo: 1]], false},
            {[%{types: ["A"], typo: 1}], true},
            # A replay flag that is repeated or not a boolean.
            {[[types: ["A"], replay: false, replay: false]], false},
            {[[types: ["A"], replay: :yes]], false},
            # A replay item without a command_kind tag and another.
            {[[types: ["A"], replay: true]], false},
            {[[types: ["A"], tags: ["a:1"], replay: true]], false},
            {[[types: ["A"], tags: [@kind], replay: true]], false},
            # A key with keys: false, and a repeated key with keys: true.
            {[[types: ["A"], key: :k]], false},
            {[%{types: ["A"], key: :k}], false},
            {[[types: ["A"], key: :a, key: :b]], true}
          ] do
        assert Decree.Query.parse(items, keys: keys?) == {:error, :invalid_query},
               "#{inspect(items)} with keys: #{keys?}"
      end
    end

    test "leaves what the store checks to the store" do
      # A repeated :types or :tags, and a tag that is not a string, are the store's to refuse.
      assert {:ok, [_parsed]} = Decree.Query.parse([[types: ["A"], types: ["B"]]])
      assert {:ok, [_parsed]} = Decree.Query.parse([[types: ["A"], tags: [1]]])
    end

    test "raises an ArgumentError for an unknown option or a keys: that is not a boolean" do
      assert_raise ArgumentError, fn -> Decree.Query.parse([[types: ["A"]]], other: true) end
      assert_raise ArgumentError, fn -> Decree.Query.parse([[types: ["A"]]], keys: :yes) end
    end

    test "answers what the dispatch's own read answers" do
      for items <- [
            [[types: ["A"], tags: ["a:1"], key: :k], %{types: ["B"], replay: false}],
            [[types: ["A"], tags: ["a:1", @kind], replay: true]],
            [[types: ["A"], key: :a, key: :b]],
            [],
            [[tags: ["a:1"]]]
          ],
          keys? <- [false, true] do
        assert Decree.Query.parse(items, keys: keys?) == Read.parse(items, keys: keys?)
      end
    end
  end

  describe "Decree.Query.item_tags/1" do
    test "answers an item's tags, and [] for an item naming none" do
      assert Decree.Query.item_tags(types: ["A"], tags: ["a:1", "b:2"]) == ["a:1", "b:2"]
      assert Decree.Query.item_tags(%{types: ["A"], tags: ["a:1"]}) == ["a:1"]
      assert Decree.Query.item_tags(types: ["A"]) == []
      assert Decree.Query.item_tags(%{types: ["A"]}) == []
    end

    test "reads a parsed item's tags" do
      {:ok, [%{item: item}]} =
        Decree.Query.parse([[types: ["A"], tags: ["a:1", @kind], replay: true]])

      assert Decree.Query.item_tags(item) == ["a:1", @kind]
    end

    test "answers the tags as written, unchecked, the first :tags of a keyword list" do
      assert Decree.Query.item_tags(types: ["A"], tags: ["a:1"], tags: ["b:2"]) == ["a:1"]
      assert Decree.Query.item_tags(types: ["A"], tags: [1, "a:1"]) == [1, "a:1"]
      assert Decree.Query.item_tags(types: ["A"], tags: "a:1") == "a:1"
    end

    test "answers what the dispatch's own read answers" do
      for item <- [[types: ["A"], tags: ["a:1"]], %{tags: ["b:2"]}, [types: ["A"]]] do
        assert Decree.Query.item_tags(item) == Read.item_tags(item)
      end
    end
  end
end
