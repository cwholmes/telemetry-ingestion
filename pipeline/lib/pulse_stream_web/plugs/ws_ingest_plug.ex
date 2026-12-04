defmodule PulseStreamWeb.Plugs.WsIngestPlug do
  @moduledoc """
  Intercepts `/ws/ingest` requests and upgrades them directly via `WebSockAdapter`
  on Bandit into high-concurrency `PulseStream.Ingestion.WsSocket` streams.
  """
  import Plug.Conn

  def init(opts), do: opts

  def call(%Plug.Conn{request_path: "/ws/ingest"} = conn, _opts) do
    conn
    |> WebSockAdapter.upgrade(PulseStream.Ingestion.WsSocket, [], timeout: 60_000)
    |> halt()
  end

  def call(conn, _opts), do: conn
end
