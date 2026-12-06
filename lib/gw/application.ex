defmodule Gw.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    models = Gw.Config.load!()
    Gw.Auth.load!()

    children =
      [
        {Finch, name: Gw.Finch, pools: %{default: [size: 50, count: 1]}},
        {Registry, keys: :unique, name: Gw.Pools},
        {Task.Supervisor, name: Gw.Tasks}
      ] ++
        Enum.map(models, &Gw.Pool.child_spec/1) ++
        [{Bandit, plug: Gw.Router, ip: Application.fetch_env!(:gw, :ip), port: Application.fetch_env!(:gw, :port)}]

    Supervisor.start_link(children, strategy: :one_for_one, name: Gw.Supervisor)
  end
end
