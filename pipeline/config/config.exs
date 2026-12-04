import Config

config :pulse_stream,
  tcp_port: 9000,
  tcp_enabled: true,
  max_buffer_size: 10_000,
  broadway_processors: System.schedulers_online(),
  broadway_batchers: 2,
  broadway_batch_size: 200,
  broadway_batch_timeout: 2_000,
  zstd_level: 3,
  s3_enabled: false,
  s3_endpoint: "http://localhost:8333",
  s3_bucket: "pulse-stream-logs",
  s3_region: "us-east-1",
  s3_access_key: "pulsestream",
  s3_secret_key: "pulsestream123"

config :pulse_stream, PulseStreamWeb.Endpoint,
  url: [host: "localhost"],
  adapter: Bandit.PhoenixAdapter,
  render_errors: [
    formats: [json: PulseStreamWeb.ErrorJSON],
    layout: false
  ],
  pubsub_server: PulseStream.PubSub,
  live_view: [signing_salt: "PulseStreamLV8x9kQ2"]

config :phoenix, :json_library, Jason

config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id, :node]

config :libcluster, topologies: []

import_config "#{config_env()}.exs"
