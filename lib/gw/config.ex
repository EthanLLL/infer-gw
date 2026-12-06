defmodule Gw.Config do
  @moduledoc "models.json, read at start: one entry per model. Absent fields take the defaults below."

  @defaults %{
    "port" => 8000,
    "health" => "/health",
    "routes" => [],
    "defaults" => %{},
    "capacity" => ["spot", "on-demand"],
    "max_instances" => 1,
    "slots_per_instance" => 1,
    "queue_timeout_s" => 300,
    "request_timeout_s" => 120,
    "boot_timeout_s" => 600,
    "idle_ttl_s" => 1200,
    "health_interval_s" => 5,
    "health_failures" => 3,
    "warmup" => nil
  }
  @required ~w(id instance_types)

  def load! do
    models =
      Application.fetch_env!(:gw, :models_file)
      |> File.read!()
      |> Jason.decode!()
      |> Enum.map(&model!/1)

    :persistent_term.put({__MODULE__, :models}, Map.new(models, &{&1.id, &1}))
    models
  end

  def model(id), do: :persistent_term.get({__MODULE__, :models}) |> Map.get(id)

  defp model!(raw) do
    for k <- @required, not Map.has_key?(raw, k), do: raise("models.json: #{inspect(raw["id"])} has no #{k}")
    m = Map.merge(@defaults, raw)

    routes =
      for r <- m["routes"] do
        [method, path] = String.split(r, " ", parts: 2)
        {String.upcase(method), path}
      end

    m |> Map.delete("routes") |> Map.new(fn {k, v} -> {String.to_atom(k), v} end) |> Map.put(:routes, routes)
  end
end
