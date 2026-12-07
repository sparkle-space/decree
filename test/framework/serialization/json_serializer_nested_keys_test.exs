defmodule Decree.Serialization.JsonSerializerNestedKeysTest do
  # Decoding stored JSON creates no atom from a payload key. Every novel key here is built at
  # runtime, so the only way it can exist as an atom is if the decode made one.
  # Async: it only reads the global `:type_provider` app env, and every test that sets it is
  # in a sync module, which ExUnit runs after the async ones.
  use ExUnit.Case, async: true

  alias Decree.Serialization.JsonSerializer
  alias Decree.Store.Snapshots.SnapshotData, as: StoredSnapshotData

  defmodule Recorded do
    @derive Jason.Encoder
    defstruct [:id, :count, :details, :entries]
  end

  defmodule AccountState do
    @derive Jason.Encoder
    defstruct [:account_id, :balance, :links]
  end

  defp novel_key(prefix), do: "#{prefix}_#{System.unique_integer([:positive])}"

  defp type(module), do: Atom.to_string(module)

  defp refute_atom(key) do
    assert_raise ArgumentError, fn -> String.to_existing_atom(key) end
  end

  describe "a typed decode" do
    test "creates no atom from a nested map's key, in a map or in a list of maps" do
      in_map = novel_key("novel_nested")
      in_list = novel_key("novel_listed")

      json =
        Jason.encode!(%{
          "id" => "r-1",
          "details" => %{in_map => 1, "inner" => %{in_map => "deep"}},
          "entries" => [%{in_list => true}]
        })

      assert %Recorded{details: details, entries: [entry]} =
               JsonSerializer.deserialize(json, type: type(Recorded))

      refute_atom(in_map)
      refute_atom(in_list)

      assert %{^in_map => 1, "inner" => %{^in_map => "deep"}} = details
      assert Map.has_key?(entry, in_list)
    end

    test "creates no atom from an unknown top-level key, and drops it" do
      unknown = novel_key("novel_top_level")

      json = Jason.encode!(%{"id" => "r-1", "count" => 2, unknown => "ignored"})

      assert JsonSerializer.deserialize(json, type: type(Recorded)) ==
               %Recorded{id: "r-1", count: 2}

      refute_atom(unknown)
    end

    test "maps known top-level fields onto the struct's fields; nested maps keep string keys" do
      recorded = %Recorded{
        id: "r-1",
        count: 3,
        details: %{"plan" => "pro", "limits" => %{"seats" => 5}},
        entries: [%{"name" => "a"}, %{"name" => "b"}]
      }

      assert recorded
             |> JsonSerializer.serialize()
             |> JsonSerializer.deserialize(type: type(Recorded)) == recorded
    end

    test "a nested map serialized from atom keys comes back string-keyed" do
      recorded = %Recorded{id: "r-1", count: 1, details: %{plan: "pro"}}

      assert %Recorded{id: "r-1", count: 1, details: %{"plan" => "pro"}} =
               recorded
               |> JsonSerializer.serialize()
               |> JsonSerializer.deserialize(type: type(Recorded))
    end
  end

  describe "an untyped decode" do
    test "keeps string keys at every depth" do
      top = novel_key("novel_metadata")
      nested = novel_key("novel_metadata_nested")

      json = Jason.encode!(%{top => %{nested => [%{nested => 1}]}})

      assert JsonSerializer.deserialize(json, []) == %{top => %{nested => [%{nested => 1}]}}
      assert JsonSerializer.deserialize(json) == %{top => %{nested => [%{nested => 1}]}}

      refute_atom(top)
      refute_atom(nested)
    end
  end

  describe "a snapshot decode" do
    test "decodes the state through the same typed path" do
      novel = novel_key("novel_snapshot")

      state = %AccountState{
        account_id: "a-1",
        balance: 10,
        links: [%{"provider" => "p", novel => "x"}]
      }

      stored = %StoredSnapshotData{
        source_uuid: "a-1",
        source_version: 1,
        source_type: type(AccountState),
        data:
          Jason.encode!(%{
            "account_id" => "a-1",
            "balance" => 10,
            "links" => [%{"provider" => "p", novel => "x"}],
            novel => 1
          }),
        metadata: JsonSerializer.serialize(%{})
      }

      assert %StoredSnapshotData{data: decoded, metadata: %{}} =
               StoredSnapshotData.deserialize(stored, JsonSerializer)

      refute_atom(novel)
      assert decoded == state
    end
  end
end
