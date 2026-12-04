import Config

config :pulse_stream, PulseStreamWeb.Endpoint,
  http: [ip: {0, 0, 0, 0}, port: 4000],
  check_origin: false,
  debug_errors: true,
  secret_key_base:
    "dev_only_secret_key_base_pulse_stream_0123456789abcdef0123456789abcdef0123456789",
  server: true
