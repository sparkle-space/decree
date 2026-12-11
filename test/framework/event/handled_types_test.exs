defmodule Decree.Event.HandledTypesTest do
  use ExUnit.Case

  # `__handled_types__/0` (sparkle-space/sparklespace#9636): the event types a handler's
  # `handle/2` heads can match, reduced at compile time, `{:closed, modules}`, or the kinds of
  # its heads that cannot be reduced, `{:open, kinds}`. The closed cases are the ones
  # sparkle.space's `mix verify.handler_events` reduces, moved here so that its lint can read
  # this answer instead of keeping a reducer of its own.

  import ExUnit.CaptureIO

  defmodule Events.A do
    defstruct [:id, :tenant_id]
  end

  defmodule Events.B do
    defstruct [:id, :tenant_id, :kind]
  end

  defmodule Events.C do
    defstruct [:id]
  end

  @a inspect(Events.A)
  @b inspect(Events.B)
  @c inspect(Events.C)

  defp handled_types(body, options \\ ", personal_fields: :opaque") do
    name = "Decree.Event.HandledTypesTest.H#{System.unique_integer([:positive])}"
    module = Module.concat([name])

    source = """
    defmodule #{name} do
      use Decree.Event.Handler, application: Decree.DefaultApp, name: "#{name}"#{options}
      alias #{@a}
      alias #{@b}
      alias #{@c}
    #{body}
    end
    """

    # Some heads are unreachable or bind unused variables, and the compiler says so.
    {modules, _warnings} = with_io(:stderr, fn -> Code.compile_string(source) end)
    assert List.keymember?(modules, module, 0)

    module.__handled_types__()
  end

  describe "closed heads reduce to a type set" do
    test "a literal struct, a field-pinned one and a guarded one are each their module" do
      assert handled_types("def handle(%A{}, _metadata), do: :ok", "") ==
               {:closed, [Events.A]}

      assert handled_types(~s|def handle(%B{kind: "pinned"} = _event, _metadata), do: :ok|, "") ==
               {:closed, [Events.B]}

      assert handled_types(
               "def handle(%A{tenant_id: t}, _metadata) when is_binary(t), do: :ok",
               ""
             ) == {:closed, [Events.A]}
    end

    test "several heads are the union of their modules, each once, in order" do
      assert handled_types(
               """
               def handle(%B{}, _metadata), do: :ok
               def handle(%A{}, _metadata), do: :ok
               def handle(%B{kind: "x"}, _metadata), do: :ok
               """,
               ""
             ) == {:closed, Enum.sort([Events.A, Events.B])}
    end

    test "a struct-name variable narrowed by `in`, a one-element `in` and `in ... and` is closed" do
      assert handled_types(
               "def handle(%module{} = _event, _metadata) when module in [A, B], do: :ok"
             ) ==
               {:closed, Enum.sort([Events.A, Events.B])}

      assert handled_types(
               "def handle(%{__struct__: module}, _metadata) when module in [C], do: :ok"
             ) ==
               {:closed, [Events.C]}

      assert handled_types("""
             def handle(%module{tenant_id: tenant_id}, _metadata)
                 when module in [A, B] and not is_nil(tenant_id),
                 do: :ok
             """) == {:closed, Enum.sort([Events.A, Events.B])}
    end

    test "a struct-name variable compared with `==` or `===`, either side, is closed" do
      assert handled_types("def handle(%module{}, _metadata) when module == A, do: :ok") ==
               {:closed, [Events.A]}

      assert handled_types("def handle(%module{}, _metadata) when B === module, do: :ok") ==
               {:closed, [Events.B]}
    end

    test "several `when` guards that each narrow the variable are their union" do
      assert handled_types("""
             def handle(%module{}, _metadata)
                 when module in [A]
                 when module in [B],
                 do: :ok
             """) == {:closed, Enum.sort([Events.A, Events.B])}
    end

    test "a bare catch-all whose body is :ok handles nothing" do
      assert handled_types(
               """
               def handle(%A{}, _metadata), do: :ok
               def handle(_event, _metadata), do: :ok
               """,
               ""
             ) == {:closed, [Events.A]}

      assert handled_types("""
             def handle(%A{}, _metadata), do: :ok
             def handle(event, _metadata), do: :ok
             """) == {:closed, [Events.A]}
    end

    test "a handler with no `handle/2` head handles nothing" do
      assert handled_types("", "") == {:closed, []}
    end
  end

  describe "open heads are never narrowed by guessing" do
    test "`not in` leaves the struct-name variable open to every event" do
      assert handled_types("def handle(%module{}, _metadata) when module not in [A], do: :ok") ==
               {:open, [:all]}
    end

    test "a guard on another variable does not narrow the struct-name variable" do
      assert handled_types("def handle(%_module{id: id}, _metadata) when id in [A], do: :ok") ==
               {:open, [{:fields, [:id]}]}
    end

    test "an `or` with an unknown side leaves the head open" do
      assert handled_types("""
             def handle(%module{tenant_id: tenant_id}, _metadata)
                 when module in [A] or is_binary(tenant_id),
                 do: :ok
             """) == {:open, [{:fields, [:tenant_id]}]}
    end

    test "one `when` guard that does not narrow leaves the head open" do
      assert handled_types("""
             def handle(%module{tenant_id: tenant_id}, _metadata)
                 when module in [A]
                 when is_binary(tenant_id),
                 do: :ok
             """) == {:open, [{:fields, [:tenant_id]}]}
    end

    test "`%module{tenant_id: t}` is open by its field keys" do
      assert handled_types("""
             def handle(%module{tenant_id: tenant_id}, _metadata) when is_binary(tenant_id) do
               _ = module
               :ok
             end
             """) == {:open, [{:fields, [:tenant_id]}]}
    end

    test "`%_{}` is open to every event" do
      assert handled_types("def handle(%_{} = _event, _metadata), do: :ok") == {:open, [:all]}
    end

    test "a map pattern without __struct__ is open by its keys" do
      assert handled_types("def handle(%{tenant_id: _tenant_id}, _metadata), do: :ok") ==
               {:open, [{:fields, [:tenant_id]}]}
    end

    test "a bare catch-all whose body is anything but :ok is open to every event" do
      assert handled_types(
               """
               def handle(%A{}, _metadata), do: :ok
               def handle(_event, _metadata), do: Function.identity(:ok)
               """,
               ""
             ) == {:open, [:all]}
    end

    test "a guarded bare head is open to every event" do
      assert handled_types("def handle(event, _metadata) when is_struct(event), do: :ok") ==
               {:open, [:all]}
    end

    test "a handler with closed and open heads answers its open kinds, each once" do
      assert handled_types("""
             def handle(%A{}, _metadata), do: :ok
             def handle(%{tenant_id: _tenant_id}, _metadata), do: :ok
             def handle(%_{} = _event, _metadata), do: :ok
             def handle(%module{tenant_id: _t}, _metadata) when module not in [B], do: :ok
             """) == {:open, [:all, {:fields, [:tenant_id]}]}
    end

    test "a `handle_batch/1` handler is open to every event" do
      assert handled_types(
               "def handle_batch(_events), do: :ok",
               ", batch_size: 2, personal_fields: :opaque"
             ) ==
               {:open, [:all]}
    end
  end

  # `Decree.Event.Handler.handled_types/1` answers the same for a handler module, as decree
  # itself resolves it. Called through `apply/3`, so this file compiles whether it exists.
  describe "Decree.Event.Handler.handled_types/1" do
    defp public_handled_types(module), do: apply(Decree.Event.Handler, :handled_types, [module])

    defp compiled(name, source) do
      module = Module.concat([name])
      {modules, _warnings} = with_io(:stderr, fn -> Code.compile_string(source) end)
      assert List.keymember?(modules, module, 0)

      module
    end

    defp handler(body, options \\ ", personal_fields: :opaque") do
      name = "Decree.Event.HandledTypesTest.P#{System.unique_integer([:positive])}"

      compiled(name, """
      defmodule #{name} do
        use Decree.Event.Handler, application: Decree.DefaultApp, name: "#{name}"#{options}
        alias #{@a}
        alias #{@b}
        alias #{@c}
      #{body}
      end
      """)
    end

    test "answers the types of explicit heads, and of a guarded struct-name variable" do
      module =
        handler("""
        def handle(%A{}, _metadata), do: :ok
        def handle(%module{} = _event, _metadata) when module in [B, C], do: :ok
        """)

      assert public_handled_types(module) == {:closed, [Events.A, Events.B, Events.C]}
      assert public_handled_types(module) == module.__handled_types__()
    end

    test "drops a trailing no-op catch-all, as decree does" do
      module =
        handler(
          """
          def handle(%A{}, _metadata), do: :ok
          def handle(_event, _metadata), do: :ok
          """,
          ""
        )

      assert public_handled_types(module) == {:closed, [Events.A]}
    end

    test "answers the kinds of open heads, never narrowed" do
      module =
        handler("""
        def handle(%A{}, _metadata), do: :ok
        def handle(%module{tenant_id: _t}, _metadata) when module not in [B], do: :ok
        def handle(_event, _metadata), do: {:error, :unexpected}
        """)

      assert public_handled_types(module) == {:open, [:all, {:fields, [:tenant_id]}]}
      assert public_handled_types(module) == module.__handled_types__()
    end

    test "answers a handler with no head of its own as handling nothing" do
      assert public_handled_types(handler("", "")) == {:closed, []}
    end

    test "answers a `handle_batch/1` handler as open to every event" do
      module =
        handler("def handle_batch(_events), do: :ok", ", batch_size: 2, personal_fields: :opaque")

      assert public_handled_types(module) == {:open, [:all]}
    end

    test "answers a `Decree.Projections.Ecto` projector's projected types" do
      name = "Decree.Event.HandledTypesTest.P#{System.unique_integer([:positive])}"

      module =
        compiled(name, """
        defmodule #{name} do
          use Decree.Projections.Ecto,
            application: Decree.DefaultApp,
            name: "#{name}",
            repo: Decree.Projections.Repo

          project %#{@b}{}, fn multi -> multi end
          project %#{@a}{}, fn multi -> multi end
        end
        """)

      assert public_handled_types(module) == {:closed, [Events.A, Events.B]}
    end

    test "raises an ArgumentError for a module that is not an event handler" do
      assert_raise ArgumentError, ~r/not an event handler/, fn ->
        public_handled_types(Events.A)
      end

      assert_raise ArgumentError, ~r/not an event handler/, fn ->
        public_handled_types(Decree.Event.HandledTypesTest.NotLoaded)
      end
    end
  end
end
