defmodule MyApp.UserRegistered do
  @moduledoc false

  # The event modules `Decree.Query`'s examples name. The README test's `MyApp` names none.
  defstruct [:user_id, :email]
end

defmodule MyApp.OAuthUserRegistered do
  @moduledoc false
  defstruct [:user_id, :email]
end

defmodule Decree.QueryDocTest do
  # `Decree.Query`'s examples run as written.
  use ExUnit.Case, async: true

  doctest Decree.Query
end
