defmodule Decree.FormatterExportTest do
  # A project that imports decree's formatter config (`import_deps: [:decree]`) formats its
  # routers and projections without parentheses around decree's DSL calls. Each public macro
  # of a DSL module must be in the exported `locals_without_parens`, or `mix format` adds
  # parentheses to that call.
  use ExUnit.Case, async: true

  @dsl_modules [
    Decree.Commands.Router,
    Decree.Commands.CompositeRouter,
    Decree.Projections.Ecto
  ]

  test "every public DSL macro is exported in locals_without_parens" do
    {formatter, _binding} = Code.eval_file(".formatter.exs")
    exported = formatter |> Keyword.fetch!(:export) |> Keyword.fetch!(:locals_without_parens)

    for module <- @dsl_modules,
        {name, arity} <- module.__info__(:macros),
        not String.starts_with?(Atom.to_string(name), "__") do
      assert {name, arity} in exported,
             "#{inspect(module)}.#{name}/#{arity} is missing from .formatter.exs's exported " <>
               "locals_without_parens"
    end
  end
end
