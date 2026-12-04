import Config

config :pulse_stream, PulseStreamWeb.Endpoint,
  http: [ip: {0, 0, 0, 0}, port: 4000],
  check_origin: false,
  server: true

config :logger, level: :info
