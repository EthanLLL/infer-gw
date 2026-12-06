defmodule Gw.Fleet do
  @moduledoc """
  Blocking EC2 calls for one model's workers; the Pool runs them in Tasks.
  Workers are tagged `infer-gw=1` and `infer-model=<id>`; that is how `list/1` finds them again.
  """
  alias Gw.EC2

  defp aws, do: Application.fetch_env!(:gw, :aws)

  @doc """
  One instance of the model, via CreateFleet instant: each entry of `capacity` ("spot", "on-demand")
  in turn, over every instance type × subnet not in `exclude` (a set of `{type, subnet}`).
  `{:ok, worker}` or `{:error, ice}`, where `ice` lists the `{type, subnet}` that had no capacity.
  """
  def launch(m, exclude) do
    Enum.reduce_while(m.capacity, {:error, []}, fn kind, {:error, ice} ->
      case create_fleet(m, kind, exclude) do
        {:ok, id} -> {:halt, wait_described(id, 30)}
        {:error, more} -> {:cont, {:error, ice ++ more}}
      end
    end)
  end

  defp create_fleet(m, kind, exclude) do
    a = aws()

    overrides =
      for {t, ti} <- Enum.with_index(m.instance_types), s <- a.subnets, {t, s} not in exclude, do: {t, s, ti}

    o =
      overrides
      |> Enum.with_index(1)
      |> Enum.flat_map(fn {{t, s, prio}, i} ->
        p = "LaunchTemplateConfigs.1.Overrides.#{i}."
        [{p <> "InstanceType", t}, {p <> "SubnetId", s}, {p <> "Priority", "#{prio}"}]
      end)

    strategy =
      if kind == "spot",
        do: [{"SpotOptions.AllocationStrategy", "capacity-optimized-prioritized"}],
        else: [{"OnDemandOptions.AllocationStrategy", "prioritized"}]

    tags =
      [{"Name", "infer-gw-#{m.id}"}, {"project", "infer"}, {"infer-gw", "1"}, {"infer-model", m.id}]
      |> Enum.with_index(1)
      |> Enum.flat_map(fn {{k, v}, i} ->
        [{"TagSpecification.1.Tag.#{i}.Key", k}, {"TagSpecification.1.Tag.#{i}.Value", v}]
      end)

    params =
      Map.new(
        [
          {"Type", "instant"},
          {"ClientToken", "gw-" <> Base.encode16(:crypto.strong_rand_bytes(12), case: :lower)},
          {"TargetCapacitySpecification.TotalTargetCapacity", "1"},
          {"TargetCapacitySpecification.DefaultTargetCapacityType", kind},
          {"LaunchTemplateConfigs.1.LaunchTemplateSpecification.LaunchTemplateName", a.launch_template},
          {"LaunchTemplateConfigs.1.LaunchTemplateSpecification.Version", a.launch_template_version},
          {"TagSpecification.1.ResourceType", "instance"}
        ] ++ strategy ++ o ++ tags
      )

    if overrides == [] do
      {:error, []}
    else
      case EC2.call(a.region, "CreateFleet", params) do
        {:ok, r} ->
          ids = r |> list("fleetInstanceSet") |> Enum.flat_map(&list(&1, "instanceIds"))
          ice = r |> list("errorSet") |> Enum.map(&ice/1) |> Enum.reject(&is_nil/1)
          if ids != [], do: {:ok, hd(ids)}, else: {:error, ice}

        {:error, e} ->
          raise "CreateFleet: #{inspect(e)}"
      end
    end
  end

  defp ice(err) do
    o = get_in(err, ["launchTemplateAndOverrides", "overrides"]) || %{}
    if o["instanceType"], do: {o["instanceType"], o["subnetId"]}
  end

  # A fresh id isn't visible to DescribeInstances right away.
  defp wait_described(id, tries) do
    case describe(%{"InstanceId.1" => id}) do
      [w] -> {:ok, w}
      [] when tries > 0 -> Process.sleep(1_000); wait_described(id, tries - 1)
      [] -> {:ok, %{id: id, ip: nil, type: nil, az: nil, lifecycle: nil}}
    end
  end

  @doc "The model's pending or running instances."
  def list(model) do
    describe(%{
      "Filter.1.Name" => "tag:infer-model", "Filter.1.Value.1" => model,
      "Filter.2.Name" => "tag:infer-gw", "Filter.2.Value.1" => "1",
      "Filter.3.Name" => "instance-state-name", "Filter.3.Value.1" => "pending", "Filter.3.Value.2" => "running"
    })
  end

  def terminate(ids) when ids != [] do
    params = ids |> Enum.with_index(1) |> Map.new(fn {id, i} -> {"InstanceId.#{i}", id} end)
    {:ok, _} = EC2.call(aws().region, "TerminateInstances", params)
    :ok
  end

  defp describe(params) do
    case EC2.call(aws().region, "DescribeInstances", params) do
      {:ok, r} ->
        for res <- list(r, "reservationSet"), i <- list(res, "instancesSet") do
          %{
            id: i["instanceId"],
            ip: blank(i["privateIpAddress"]),
            type: i["instanceType"],
            az: get_in(i, ["placement", "availabilityZone"]),
            lifecycle: blank(i["instanceLifecycle"]) || "on-demand"
          }
        end

      {:error, {_, "InvalidInstanceID.NotFound" <> _}} -> []
      {:error, e} -> raise "DescribeInstances: #{inspect(e)}"
    end
  end

  # Empty sets parse as "".
  defp list(m, k) do
    case m[k] do
      l when is_list(l) -> l
      _ -> []
    end
  end

  defp blank(""), do: nil
  defp blank(v), do: v
end
