defmodule PulseStreamWeb.Endpoint do
  use Phoenix.Endpoint, otp_app: :pulse_stream

  @session_options [
    store: :cookie,
    key: "_pulse_stream_key",
    signing_salt: "PsSess9k2mX",
    same_site: "Lax"
  ]

  socket "/live", Phoenix.LiveView.Socket,
    websocket: [connect_info: [session: @session_options]],
    longpoll: [connect_info: [session: @session_options]]

  plug Plug.Static,
    at: "/",
    from: :pulse_stream,
    gzip: false,
    only: ~w(assets favicon.ico robots.txt)

  plug Plug.RequestId

  # Handle raw WebSocket log ingestion before body parsing
  plug PulseStreamWeb.Plugs.WsIngestPlug

  plug Plug.Parsers,
    parsers: [:urlencoded, :multipart, :json],
    pass: ["text/plain", "application/x-ndjson", "*/*"],
    json_decoder: Phoenix.json_library()

  plug Plug.MethodOverride
  plug Plug.Head
  plug Plug.Session, @session_options
  plug PulseStreamWeb.Router
end
