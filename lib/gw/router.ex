defmodule Gw.Router do
  @moduledoc """
  The vLLM-Omni routes each model lists in `routes`, plus `/gw/warm` and `/gw/status`.
  A POST names its model in the JSON body, a GET in `?model=`. Errors use OpenAI's error shape.
  """
  use Plug.Router
  require Logger
  alias Gw.{Auth, Config, Pool}

  plug :auth
  plug :match
  plug :dispatch

  post "/gw/warm" do
    with {:ok, body, conn} <- json_body(conn), {:ok, m} <- model(body["model"]) do
      :ok = Pool.warm(m)
      json(conn, 200, %{ok: true})
    else
      e -> fail(conn, e)
    end
  end

  get "/gw/status" do
    conn = fetch_query_params(conn)

    case model(conn.query_params["model"]) do
      {:ok, m} -> json(conn, 200, Pool.status(m))
      e -> fail(conn, e)
    end
  end

  match "/v1/*_rest" do
    t0 = now()

    with {:ok, body, conn} <- request_body(conn),
         {:ok, m} <- model(body_model(conn, body)),
         :ok <- route(m, conn) do
      forward(conn, m, body && deep_merge(m.defaults, body), t0)
    else
      e -> fail(conn, e)
    end
  end

  match _ do
    fail(conn, {:not_found, "no such route"})
  end

  # --- proxy ------------------------------------------------------------------

  defp forward(conn, m, body, t0) do
    case Pool.checkout(m) do
      {:ok, w, ref} ->
        t1 = now()

        try do
          case stream(conn, m, w, body) do
            {:ok, conn, status, bytes, ttfb} ->
              log(conn, m, w, status, t0, t1, ttfb, bytes)
              conn

            # Mid-stream the status is already sent; the client sees a cut-off body.
            {:error, conn, e} ->
              log(conn, m, w, 502, t0, t1, nil, 0)
              Logger.warning("#{m.id}: #{w.id} failed: #{inspect(e)}")
              if conn.state == :chunked, do: conn, else: fail(conn, {:bad_gateway, "worker failed"})
          end
        after
          Pool.checkin(m, ref)
        end

      {:error, :timeout} ->
        log(conn, m, nil, 503, t0, nil, nil, 0)

        conn
        |> put_resp_header("retry-after", "30")
        |> fail({:unavailable, "no worker became ready within #{m.queue_timeout_s}s", "queue_timeout"})
    end
  end

  @hop ~w(connection keep-alive transfer-encoding content-length te trailer upgrade)

  defp stream(conn, m, w, body) do
    url = "http://#{w.ip}:#{w.port}#{conn.request_path}" <> if(conn.query_string != "", do: "?" <> conn.query_string, else: "")
    payload = if body == nil, do: nil, else: Jason.encode!(body)
    headers = if payload, do: [{"content-type", "application/json"}], else: []
    req = Finch.build(String.to_atom(String.downcase(conn.method)), url, headers, payload)
    t = now()

    acc = {conn, nil, [], 0, nil}

    fun = fn
      {:status, s}, {c, _, h, n, f} -> {:cont, {c, s, h, n, f}}
      {:headers, hs}, {c, s, h, n, f} -> {:cont, {c, s, h ++ hs, n, f}}
      {:data, d}, {c, s, h, n, f} ->
        c = if c.state == :chunked, do: c, else: start(c, s, h)
        f = f || now() - t

        case chunk(c, d) do
          {:ok, c} -> {:cont, {c, s, h, n + byte_size(d), f}}
          {:error, _} -> {:halt, {c, s, h, n, f}}
        end
      _, acc -> {:cont, acc}
    end

    case Finch.stream_while(req, Gw.Finch, acc, fun, receive_timeout: m.request_timeout_s * 1_000, pool_timeout: 5_000) do
      {:ok, {c, s, h, n, f}} ->
        c = if c.state == :chunked, do: c, else: start(c, s, h)
        {:ok, c, s, n, f}

      {:error, e, {c, _, _, _, _}} ->
        {:error, c, e}
    end
  end

  defp start(conn, status, headers) do
    headers
    |> Enum.reject(fn {k, _} -> String.downcase(k) in @hop end)
    |> Enum.reduce(conn, fn {k, v}, c -> put_resp_header(c, String.downcase(k), v) end)
    |> send_chunked(status)
  end

  # --- request helpers ----------------------------------------------------------

  defp auth(%{request_path: _} = conn, _) do
    case Auth.name(conn) do
      nil -> conn |> fail({:unauthorized, "invalid API key"}) |> halt()
      name -> assign(conn, :key, name)
    end
  end

  defp request_body(%{method: "GET"} = conn), do: {:ok, nil, fetch_query_params(conn)}
  defp request_body(conn), do: json_body(conn)

  defp json_body(conn) do
    case read_body(conn, length: 32_000_000) do
      {:ok, raw, conn} ->
        case Jason.decode(raw) do
          {:ok, %{} = b} -> {:ok, b, conn}
          _ -> {:bad_request, "body must be a JSON object"}
        end

      _ -> {:bad_request, "body too large"}
    end
  end

  defp body_model(conn, nil), do: conn.query_params["model"]
  defp body_model(_, body), do: body["model"]

  defp model(nil), do: {:bad_request, "model is required"}
  defp model(id) do
    case Config.model(id) do
      nil -> {:not_found, "unknown model #{id}"}
      m -> {:ok, m}
    end
  end

  defp route(m, conn) do
    if {conn.method, conn.request_path} in m.routes, do: :ok, else: {:not_found, "#{m.id} has no #{conn.method} #{conn.request_path}"}
  end

  defp deep_merge(d, b) when is_map(d) and is_map(b), do: Map.merge(d, b, fn _, dv, bv -> deep_merge(dv, bv) end)
  defp deep_merge(_, b), do: b

  # --- responses ----------------------------------------------------------------

  @codes %{bad_request: 400, unauthorized: 401, not_found: 404, bad_gateway: 502, unavailable: 503}

  defp fail(conn, {kind, msg}), do: fail(conn, {kind, msg, Atom.to_string(kind)})
  defp fail(conn, {kind, msg, code}) do
    json(conn, Map.fetch!(@codes, kind), %{error: %{message: msg, type: Atom.to_string(kind), code: code}})
  end

  defp json(conn, status, body) do
    conn |> put_resp_content_type("application/json") |> send_resp(status, Jason.encode!(body))
  end

  defp log(conn, m, w, status, t0, t1, ttfb, bytes) do
    Logger.info(
      Jason.encode!(%{
        key: conn.assigns[:key], model: m.id, route: "#{conn.method} #{conn.request_path}",
        worker: w && w.id, status: status, queued_ms: t1 && t1 - t0, first_byte_ms: ttfb,
        total_ms: now() - t0, bytes: bytes
      })
    )
  end

  defp now, do: System.monotonic_time(:millisecond)
end
