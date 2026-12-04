defmodule PulseStream.MixProject do
  use Mix.Project

  def project do
    [
      app: :pulse_stream,
      version: "0.1.0",
      elixir: "~> 1.17",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      aliases: aliases(),
      deps: deps(),
      releases: releases()
    ]
  end

  def application do
    [
      mod: {PulseStream.Application, []},
      extra_applications: [:logger, :runtime_tools, :crypto, :os_mon]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      {:phoenix, "~> 1.7.18"},
      {:phoenix_html, "~> 4.2"},
      {:phoenix_live_view, "~> 1.0.1"},
      {:bandit, "~> 1.6"},
      {:thousand_island, "~> 1.3"},
      {:websock_adapter, "~> 0.5"},
      {:broadway, "~> 1.1"},
      {:gen_stage, "~> 1.2"},
      {:libcluster, "~> 3.4"},
      {:rustler, "~> 0.36.1", runtime: false},
      {:req, "~> 0.5"},
      {:jason, "~> 1.4"},
      {:telemetry_metrics, "~> 1.0"},
      {:telemetry_poller, "~> 1.1"},
      {:floki, ">= 0.36.0", only: :test}
    ]
  end

  defp releases do
    [
      pulse_stream: [
        include_executables_for: [:unix],
        applications: [runtime_tools: :permanent]
      ]
    ]
  end

  defp aliases do
    [
      setup: ["deps.get", "assets.copy"],
      "assets.copy": [&copy_vendor_assets/1]
    ]
  end

  # Copies pre-built Phoenix & LiveView UMD/minified JS directly from Hex deps
  # into priv/static/assets so builds require zero Node/npm toolchain and work
  # identically on linux/arm64 and linux/amd64.
  defp copy_vendor_assets(_) do
    dest = Path.expand("priv/static/assets")
    File.mkdir_p!(dest)

    for {src, name} <- [
          {"deps/phoenix/priv/static/phoenix.min.js", "phoenix.min.js"},
          {"deps/phoenix_live_view/priv/static/phoenix_live_view.min.js",
           "phoenix_live_view.min.js"}
        ] do
      if File.exists?(src) do
        File.cp!(src, Path.join(dest, name))
      end
    end
  end
end
