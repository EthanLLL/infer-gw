defmodule Gw.EC2 do
  @moduledoc """
  The EC2 Query API, with the instance role's credentials from IMDS. `call/3` takes a flat map of
  query parameters ("LaunchTemplateConfigs.1.Overrides.1.InstanceType" => ...) and returns the
  response XML as nested maps; lists of `<item>` become lists.
  """
  @version "2016-11-15"
  @imds "http://169.254.169.254"

  def call(region, action, params) do
    %{"AccessKeyId" => ak, "SecretAccessKey" => sk, "Token" => token} = creds()
    url = "https://ec2.#{region}.amazonaws.com/"
    body = URI.encode_query(Map.merge(params, %{"Action" => action, "Version" => @version}))
    headers = [
      {"content-type", "application/x-www-form-urlencoded; charset=utf-8"},
      {"host", "ec2.#{region}.amazonaws.com"},
      {"x-amz-security-token", token}
    ]
    signed = :aws_signature.sign_v4(ak, sk, region, "ec2", :calendar.universal_time(), "post", url, headers, body)

    case Finch.build(:post, url, signed, body) |> Finch.request(Gw.Finch, receive_timeout: 30_000) do
      {:ok, %{status: 200, body: xml}} -> {:ok, parse(xml)}
      {:ok, %{status: s, body: xml}} -> {:error, {s, error_code(xml)}}
      {:error, e} -> {:error, e}
    end
  end

  # Instance-role credentials, cached until 5 minutes before they expire.
  defp creds do
    now = System.system_time(:second)

    case :persistent_term.get({__MODULE__, :creds}, nil) do
      {exp, c} when exp - 300 > now -> c
      _ ->
        t = imds(:put, "/latest/api/token", [{"x-aws-ec2-metadata-token-ttl-seconds", "300"}])
        h = [{"x-aws-ec2-metadata-token", t}]
        role = imds(:get, "/latest/meta-data/iam/security-credentials/", h) |> String.trim()
        c = imds(:get, "/latest/meta-data/iam/security-credentials/" <> role, h) |> Jason.decode!()
        {:ok, exp, _} = DateTime.from_iso8601(c["Expiration"])
        :persistent_term.put({__MODULE__, :creds}, {DateTime.to_unix(exp), c})
        c
    end
  end

  defp imds(method, path, headers) do
    {:ok, %{status: 200, body: b}} = Finch.build(method, @imds <> path, headers) |> Finch.request(Gw.Finch, receive_timeout: 2_000)
    b
  end

  defp error_code(xml) do
    case Regex.run(~r{<Code>([^<]+)</Code>.*?<Message>([^<]*)</Message>}s, xml) do
      [_, code, msg] -> "#{code}: #{msg}"
      _ -> String.slice(xml, 0, 300)
    end
  end

  @doc false
  def parse(xml) do
    {doc, _} = xml |> :binary.bin_to_list() |> :xmerl_scan.string(quiet: true, space: :normalize)
    term(doc)
  end

  require Record
  Record.defrecordp(:el, :xmlElement, Record.extract(:xmlElement, from_lib: "xmerl/include/xmerl.hrl"))
  Record.defrecordp(:tx, :xmlText, Record.extract(:xmlText, from_lib: "xmerl/include/xmerl.hrl"))

  defp term(e) do
    kids = for k <- el(e, :content), Record.is_record(k, :xmlElement), do: k

    cond do
      kids == [] ->
        el(e, :content) |> Enum.filter(&Record.is_record(&1, :xmlText)) |> Enum.map_join(&to_string(tx(&1, :value))) |> String.trim()
      Enum.all?(kids, &(el(&1, :name) == :item)) ->
        Enum.map(kids, &term/1)
      true ->
        Map.new(kids, &{to_string(el(&1, :name)), term(&1)})
    end
  end
end
