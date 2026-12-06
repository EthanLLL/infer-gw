defmodule Gw.Auth do
  @moduledoc "Bearer API keys. The keys file maps a name to the key's sha256 (hex); returns the name."

  def load! do
    keys =
      Application.fetch_env!(:gw, :keys_file)
      |> File.read!()
      |> Jason.decode!()
      |> Map.new(fn {name, hash} -> {String.downcase(hash), name} end)

    :persistent_term.put({__MODULE__, :keys}, keys)
  end

  def name(conn) do
    with ["Bearer " <> key] <- Plug.Conn.get_req_header(conn, "authorization") do
      hash = :crypto.hash(:sha256, String.trim(key)) |> Base.encode16(case: :lower)
      Map.get(:persistent_term.get({__MODULE__, :keys}), hash)
    else
      _ -> nil
    end
  end
end
