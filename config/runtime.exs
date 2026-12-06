import Config

# The gateway's own settings, from the environment (systemd EnvironmentFile on the gw host).
{:ok, ip} = System.get_env("GW_IP", "0.0.0.0") |> String.to_charlist() |> :inet.parse_address()

config :gw,
  ip: ip,
  port: String.to_integer(System.get_env("GW_PORT", "8090")),
  models_file: System.get_env("GW_MODELS", "/etc/infer-gw/models.json"),
  keys_file: System.get_env("GW_KEYS", "/etc/infer-gw/keys.json"),
  aws: %{
    region: System.get_env("GW_REGION", "us-west-2"),
    launch_template: System.get_env("GW_LAUNCH_TEMPLATE", "infer-worker"),
    launch_template_version: System.get_env("GW_LAUNCH_TEMPLATE_VERSION", "$Default"),
    subnets: System.get_env("GW_SUBNETS", "") |> String.split(",", trim: true)
  }
