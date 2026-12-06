defmodule Gw.Pool do
  @moduledoc """
  One per model: the sole owner of that model's machines and of the requests waiting for them.

  A machine is an entry in `workers` (`state`: `:booting` until its health check passes, then
  `:warming` while the model's `warmup` request runs, if it has one, then `:ready`). A request process checks out a slot (`checkout/1`, a call that is answered once a slot
  is free), proxies to the worker itself and checks the slot back in. The caller is monitored, so a
  request that dies frees its slot or leaves the queue. AWS calls and health checks run in Tasks and
  report back as messages; `reconcile` against EC2 tags is the whole recovery story.
  """
  use GenServer
  require Logger
  alias Gw.Fleet

  @tick 1_000
  @reconcile_every 60_000
  @ice_ttl 300_000
  @retry_after 60_000
  # EC2 may not list a fresh instance yet; don't drop a worker for that.
  @list_grace 120_000

  def start_link(m), do: GenServer.start_link(__MODULE__, m, name: via(m.id))
  def child_spec(m), do: %{id: {__MODULE__, m.id}, start: {__MODULE__, :start_link, [m]}}
  defp via(id), do: {:via, Registry, {Gw.Pools, id}}

  @doc "`{:ok, %{ip, port}, ref}` once a slot is free, or `{:error, :timeout}`."
  def checkout(m), do: GenServer.call(via(m.id), :checkout, m.queue_timeout_s * 1_000 + 5_000)
  def checkin(m, ref), do: GenServer.cast(via(m.id), {:checkin, ref})
  def warm(m), do: GenServer.call(via(m.id), :warm)
  def status(m), do: GenServer.call(via(m.id), :status)

  @impl true
  def init(m) do
    Process.send_after(self(), :tick, @tick)
    send(self(), :reconcile)

    # Monotonic time can be negative: every timestamp starts at now(), never 0.
    t = now()

    {:ok,
     %{
       m: m,
       workers: %{},
       queue: :queue.new(),
       # monitor ref => {worker id, request pid, started}
       leases: %{},
       launching: nil,
       retry_at: t,
       ice: %{},
       dying: MapSet.new(),
       # not "active" at start, so a restart doesn't count as a warm
       active_at: t - m.idle_ttl_s * 1_000 - 1,
       health: nil,
       health_at: t,
       reconcile: nil
     }}
  end

  # --- requests ---------------------------------------------------------------

  @impl true
  def handle_call(:checkout, {pid, _} = from, s) do
    s = %{s | active_at: now()}
    mref = Process.monitor(pid)

    case free(s) do
      {:ok, id} ->
        s = lease(s, id, mref, pid)
        {:reply, {:ok, addr(s, id), mref}, s}

      :none ->
        q = :queue.in({from, mref, now() + s.m.queue_timeout_s * 1_000}, s.queue)
        {:noreply, maybe_launch(%{s | queue: q})}
    end
  end

  def handle_call(:warm, _from, s) do
    {:reply, :ok, maybe_launch(%{s | active_at: now()})}
  end

  def handle_call(:status, _from, s) do
    t = now()

    workers =
      for {id, w} <- s.workers do
        %{
          id: id, state: w.state, type: w.type, az: w.az, lifecycle: w.lifecycle, ip: w.ip,
          inflight: w.inflight, slots: s.m.slots_per_instance, up_s: div(t - w.since, 1000),
          idle_s: if(w.inflight == 0, do: div(t - max(w.idle_since, s.active_at), 1000))
        }
      end

    {:reply, %{model: s.m.id, queued: :queue.len(s.queue), launching: s.launching != nil, workers: workers}, s}
  end

  @impl true
  def handle_cast({:checkin, ref}, s) do
    Process.demonitor(ref, [:flush])
    {:noreply, s |> release(ref) |> dispatch()}
  end

  # --- Task results -----------------------------------------------------------

  @impl true
  def handle_info({ref, result}, %{launching: {ref, _}} = s) do
    Process.demonitor(ref, [:flush])
    s = %{s | launching: nil}

    s =
      case result do
        {:ok, w} ->
          Logger.info("#{s.m.id}: launched #{w.id} #{w.type} #{w.az} #{w.lifecycle}")
          add_worker(s, w)

        {:error, ice} ->
          Logger.warning("#{s.m.id}: no capacity #{inspect(ice)}; retry in #{div(@retry_after, 1000)}s")
          exp = now() + @ice_ttl
          %{s | ice: Enum.reduce(ice, s.ice, &Map.put(&2, &1, exp)), retry_at: now() + @retry_after}
      end

    {:noreply, s}
  end

  def handle_info({ref, results}, %{health: ref} = s) do
    Process.demonitor(ref, [:flush])
    {:noreply, %{s | health: nil} |> apply_health(results) |> dispatch()}
  end

  def handle_info({ref, instances}, %{reconcile: ref} = s) do
    Process.demonitor(ref, [:flush])
    {:noreply, %{s | reconcile: nil} |> apply_list(instances) |> maybe_launch()}
  end

  def handle_info({ref, result}, s) when is_reference(ref) do
    case Enum.find(s.workers, fn {_, w} -> w[:warm_ref] == ref end) do
      nil -> {:noreply, s}
      {id, w} ->
        Process.demonitor(ref, [:flush])

        if result == :ok do
          Logger.info("#{s.m.id}: #{id} warmed up, ready after #{div(now() - w.since, 1000)}s")
          {:noreply, put_in(s.workers[id], %{w | state: :ready, idle_since: now(), warm_ref: nil}) |> dispatch()}
        else
          {:noreply, drop(s, id, "warmup failed: #{inspect(result)}")}
        end
    end
  end

  def handle_info({:DOWN, ref, :process, _, reason}, s) do
    cond do
      match?({^ref, _}, s.launching) ->
        Logger.error("#{s.m.id}: launch crashed: #{inspect(reason)}")
        {:noreply, %{s | launching: nil, retry_at: now() + @retry_after}}

      ref == s.health ->
        Logger.error("#{s.m.id}: health check crashed: #{inspect(reason)}")
        {:noreply, %{s | health: nil}}

      ref == s.reconcile ->
        Logger.error("#{s.m.id}: reconcile crashed: #{inspect(reason)}")
        {:noreply, %{s | reconcile: nil}}

      reason not in [:normal, :noproc] and not Map.has_key?(s.leases, ref) and
          not Enum.any?(s.queue |> :queue.to_list(), fn {_, r, _} -> r == ref end) ->
        Logger.error("#{s.m.id}: task crashed: #{inspect(reason)}")
        {:noreply, s}
      Map.has_key?(s.leases, ref) -> {:noreply, s |> release(ref) |> dispatch()}
      true -> {:noreply, %{s | queue: :queue.filter(fn {_, r, _} -> r != ref end, s.queue)}}
    end
  end

  # --- timers -----------------------------------------------------------------

  def handle_info(:tick, s) do
    Process.send_after(self(), :tick, @tick)
    {:noreply, s |> expire_queue() |> kill_overdue() |> boot_timeouts() |> idle_out() |> health() |> maybe_launch()}
  end

  def handle_info(:reconcile, s) do
    Process.send_after(self(), :reconcile, @reconcile_every)
    s = expire_ice(s)

    if s.reconcile do
      {:noreply, s}
    else
      id = s.m.id
      {:noreply, %{s | reconcile: task(fn -> Fleet.list(id) end)}}
    end
  end

  # --- slots ------------------------------------------------------------------

  defp free(s) do
    s.workers
    |> Enum.filter(fn {_, w} -> w.state == :ready and w.inflight < s.m.slots_per_instance end)
    |> Enum.min_by(fn {_, w} -> w.inflight end, fn -> nil end)
    |> case do
      nil -> :none
      {id, _} -> {:ok, id}
    end
  end

  defp lease(s, id, mref, pid) do
    s
    |> put_in([:leases, mref], {id, pid, now()})
    |> update_in([:workers, id, :inflight], &(&1 + 1))
  end

  defp release(s, ref) do
    case Map.pop(s.leases, ref) do
      {nil, _} -> s
      {{id, _, _}, leases} ->
        s = %{s | leases: leases}

        case s.workers[id] do
          nil -> s
          w -> put_in(s.workers[id], %{w | inflight: w.inflight - 1, idle_since: now()})
        end
    end
  end

  defp dispatch(s) do
    with {{:value, {from, mref, _}}, q} <- :queue.out(s.queue), {:ok, id} <- free(s) do
      {pid, _} = from
      s = lease(%{s | queue: q}, id, mref, pid)
      GenServer.reply(from, {:ok, addr(s, id), mref})
      dispatch(s)
    else
      _ -> s
    end
  end

  defp addr(s, id), do: %{ip: s.workers[id].ip, port: s.m.port, id: id}

  defp expire_queue(s) do
    t = now()
    {late, keep} = s.queue |> :queue.to_list() |> Enum.split_with(fn {_, _, dl} -> dl <= t end)

    for {from, mref, _} <- late do
      Process.demonitor(mref, [:flush])
      GenServer.reply(from, {:error, :timeout})
    end

    %{s | queue: :queue.from_list(keep)}
  end

  defp kill_overdue(s) do
    limit = now() - s.m.request_timeout_s * 1_000

    for {_, {id, pid, started}} <- s.leases, started < limit do
      Logger.warning("#{s.m.id}: request on #{id} over #{s.m.request_timeout_s}s, killed")
      Process.exit(pid, :kill)
    end

    s
  end

  # --- machines ---------------------------------------------------------------

  defp add_worker(s, w) do
    if Map.has_key?(s.workers, w.id) or w.id in s.dying do
      s
    else
      t = now()
      put_in(s.workers[w.id], Map.merge(w, %{state: :booting, since: t, idle_since: t, inflight: 0, fails: 0}))
    end
  end

  # Wanted: someone is queued (or warmed recently) and there is not enough free or coming capacity.
  defp maybe_launch(s) do
    coming = s.workers |> Map.values() |> Enum.count(&(&1.state in [:booting, :warming]))
    free_slots = s.workers |> Map.values() |> Enum.filter(&(&1.state == :ready)) |> Enum.map(&(s.m.slots_per_instance - &1.inflight)) |> Enum.sum()
    want = max(:queue.len(s.queue), if(warm?(s), do: 1, else: 0))

    cond do
      s.launching != nil -> s
      now() < s.retry_at -> s
      map_size(s.workers) >= s.m.max_instances -> s
      want <= free_slots + coming * s.m.slots_per_instance -> s
      true ->
        m = s.m
        exclude = Map.keys(s.ice)
        Logger.info("#{m.id}: launching (queued #{:queue.len(s.queue)})")
        %{s | launching: {task(fn -> Fleet.launch(m, exclude) end), now()}}
    end
  end

  # A warm keeps one machine wanted until the idle timeout passes with no activity.
  defp warm?(s), do: map_size(s.workers) == 0 and now() - s.active_at < s.m.idle_ttl_s * 1_000

  defp boot_timeouts(s) do
    limit = now() - s.m.boot_timeout_s * 1_000
    late = for {id, w} <- s.workers, w.state in [:booting, :warming], w.since < limit, do: id
    Enum.reduce(late, s, &drop(&2, &1, "not healthy after #{s.m.boot_timeout_s}s"))
  end

  defp idle_out(s) do
    limit = now() - s.m.idle_ttl_s * 1_000
    idle = for {id, w} <- s.workers, w.state == :ready, w.inflight == 0, max(w.idle_since, s.active_at) < limit, do: id
    Enum.reduce(idle, s, &drop(&2, &1, "idle #{s.m.idle_ttl_s}s"))
  end

  defp drop(s, id, why) do
    Logger.info("#{s.m.id}: terminating #{id}: #{why}")
    task(fn -> Fleet.terminate([id]) end)
    %{s | workers: Map.delete(s.workers, id), dying: MapSet.put(s.dying, id)}
  end

  defp health(s) do
    if s.health == nil and now() - s.health_at >= s.m.health_interval_s * 1_000 and map_size(s.workers) > 0 do
      targets = for {id, w} <- s.workers, w.ip, do: {id, "http://#{w.ip}:#{s.m.port}#{s.m.health}"}

      ref =
        task(fn ->
          targets
          |> Task.async_stream(fn {id, url} -> {id, healthy?(url)} end, timeout: 5_000, on_timeout: :kill_task)
          |> Enum.flat_map(fn {:ok, r} -> [r]; _ -> [] end)
          |> Map.new()
        end)

      %{s | health: ref, health_at: now()}
    else
      s
    end
  end

  # The first request after a start is slow (lazy loads, compiles); one real request takes that hit.
  defp warmup(m, w) do
    url = "http://#{w.ip}:#{m.port}#{m.warmup["path"]}"
    body = Jason.encode!(m.warmup["body"])

    task(fn ->
      case Finch.build(:post, url, [{"content-type", "application/json"}], body)
           |> Finch.request(Gw.Finch, receive_timeout: m.boot_timeout_s * 1_000) do
        {:ok, %{status: 200}} -> :ok
        {:ok, %{status: st, body: b}} -> {:error, st, String.slice(b, 0, 200)}
        {:error, e} -> {:error, e}
      end
    end)
  end

  defp healthy?(url) do
    match?({:ok, %{status: 200}}, Finch.build(:get, url) |> Finch.request(Gw.Finch, receive_timeout: 2_000, pool_timeout: 2_000))
  end

  defp apply_health(s, results) do
    Enum.reduce(results, s, fn {id, ok}, s ->
      case {s.workers[id], ok} do
        {nil, _} -> s
        {%{state: :booting} = w, true} when s.m.warmup != nil ->
          Logger.info("#{s.m.id}: #{id} healthy after #{div(now() - w.since, 1000)}s, warming up")
          put_in(s.workers[id], Map.merge(w, %{state: :warming, warm_ref: warmup(s.m, w)}))
        {%{state: :booting} = w, true} ->
          Logger.info("#{s.m.id}: #{id} ready after #{div(now() - w.since, 1000)}s")
          put_in(s.workers[id], %{w | state: :ready, idle_since: now(), fails: 0})
        {%{state: :warming}, _} -> s
        {%{state: :booting}, false} -> s
        {w, true} -> put_in(s.workers[id], %{w | fails: 0})
        {w, false} when w.fails + 1 >= s.m.health_failures -> drop(s, id, "#{w.fails + 1} failed health checks")
        {w, false} -> put_in(s.workers[id], %{w | fails: w.fails + 1})
      end
    end)
  end

  # EC2 is the truth about which machines exist; the Pool, about what they are doing.
  defp apply_list(s, instances) do
    ids = MapSet.new(instances, & &1.id)
    t = now()

    s =
      Enum.reduce(instances, s, fn i, s ->
        cond do
          i.id in s.dying ->
            task(fn -> Fleet.terminate([i.id]) end)
            s
          Map.has_key?(s.workers, i.id) -> s
          true ->
            Logger.info("#{s.m.id}: adopting #{i.id}")
            add_worker(s, i)
        end
      end)

    gone = for {id, w} <- s.workers, id not in ids, t - w.since > @list_grace, do: id
    for id <- gone, do: Logger.info("#{s.m.id}: #{id} no longer in EC2")
    %{s | workers: Map.drop(s.workers, gone), dying: MapSet.intersection(s.dying, ids)}
  end

  defp expire_ice(s), do: %{s | ice: Map.reject(s.ice, fn {_, exp} -> exp <= now() end)}

  defp task(fun), do: Task.Supervisor.async_nolink(Gw.Tasks, fun).ref
  defp now, do: System.monotonic_time(:millisecond)
end
