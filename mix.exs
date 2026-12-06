defmodule Gw.MixProject do
  use Mix.Project

  def project do
    [
      app: :gw,
      version: "0.1.0",
      elixir: "~> 1.20",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      releases: [gw: [include_executables_for: [:unix]]]
    ]
  end

  def application do
    [extra_applications: [:logger, :xmerl, :crypto, :inets], mod: {Gw.Application, []}]
  end

  defp deps do
    [
      {:bandit, "~> 1.6"},
      {:plug, "~> 1.16"},
      {:finch, "~> 0.19"},
      {:jason, "~> 1.4"},
      {:aws_signature, "~> 0.3"}
    ]
  end
end
