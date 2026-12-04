import Config

config :pulse_stream,
  tcp_enabled: false,
  s3_enabled: false,
  max_buffer_size: 200,
  broadway_processors: 2,
  broadway_batchers: 1,
  broadway_batch_size: 20,
  broadway_batch_timeout: 150

config :pulse_stream, PulseStreamWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: 4002],
  secret_key_base:
    "test_only_secret_key_base_pulse_stream_0123456789abcdef0123456789abcdef012345678",
  server: false

config :logger, level: :warning
