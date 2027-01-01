defmodule Decree.Application.ConfigRestartTest do
  # DF-444: an application that restarts and is associated again under its name before
  # the config has handled the old process's `:DOWN` must stay findable, and so must
  # every other application in the config's table.
  use ExUnit.Case, async: true

  alias Decree.Application.Config
  alias Decree.Helpers.Wait

  @server Decree.Application.Config

  # A wait for a positive signal ends on the signal, so its bound is spent only when the test
  # fails. It takes the suite's bound for such waits (`config/test.exs`).
  @positive_wait Application.compile_env!(:ex_unit, :assert_receive_timeout)

  test "an application associated again under its name while the old one runs stays findable after the old one ends" do
    application = unique_name()
    other = unique_name()
    server = Process.whereis(@server)

    old = spawn_idle()
    new = spawn_idle()
    bystander = spawn_idle()

    :ok = Config.associate(bystander, other, tag: :bystander)
    :ok = Config.associate(old, application, tag: :old)
    :ok = Config.associate(new, application, tag: :new)

    end_and_await_down(server, old)

    assert Process.whereis(@server) == server
    assert Config.get(application, :tag) == :new
    assert Config.get(other, :tag) == :bystander

    end_and_await_down(server, new)

    assert_raise RuntimeError, ~r/could not lookup #{inspect(application)}/, fn ->
      Config.get(application, :tag)
    end

    assert Config.get(other, :tag) == :bystander

    end_and_await_down(server, bystander)
  end

  defp unique_name, do: :"#{inspect(__MODULE__)}.#{System.unique_integer([:positive])}"

  defp spawn_idle, do: spawn(fn -> Process.sleep(:infinity) end)

  # Kills `pid` and returns once `server` has handled its `:DOWN` for it, or has died.
  # A monitor leaves the server's monitors when its `:DOWN` is queued, so a call sent
  # after that is handled after the `:DOWN`.
  defp end_and_await_down(server, pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, @positive_wait

    Wait.until(@positive_wait, fn -> refute {:process, pid} in monitors(server) end)

    try do
      :sys.get_state(server)
    catch
      :exit, _reason -> :server_down
    end
  end

  defp monitors(server) do
    case Process.info(server, :monitors) do
      {:monitors, monitors} -> monitors
      nil -> []
    end
  end
end
