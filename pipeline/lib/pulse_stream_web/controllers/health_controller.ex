defmodule PulseStreamWeb.HealthController do
  use PulseStreamWeb, :controller

  alias PulseStream.Pipeline.Metrics

  def healthz(conn, _params) do
    json(conn, %{
      status: "ok",
      node: Atom.to_string(Node.self()),
      peers: Enum.map(Node.list(), &Atom.to_string/1)
    })
  end

  def readyz(conn, _params) do
    broadway_alive = Process.whereis(PulseStream.Pipeline.BroadwayPipeline) != nil
    buffer_alive = PulseStream.Ingestion.Buffer.alive?()

    if broadway_alive and buffer_alive do
      json(conn, %{status: "ready", node: Atom.to_string(Node.self())})
    else
      conn |> put_status(:service_unavailable) |> json(%{status: "not_ready"})
    end
  end

  def cluster_status(conn, _params) do
    snap = Metrics.cluster_snapshot()

    json(conn, %{
      self: snap.self,
      connected_peers: snap.connected_peers,
      node_count: length(snap.nodes),
      totals: snap.totals,
      nodes: snap.nodes,
      recent_chunks: Enum.take(Metrics.recent_chunks(), 10),
      recent_alerts: Enum.take(Metrics.recent_alerts(), 10)
    })
  end

  def prometheus_metrics(conn, _params) do
    m = Metrics.local_snapshot()

    body = """
    # HELP pulsestream_events_ingested_total Total log events accepted into ingestion buffer
    # TYPE pulsestream_events_ingested_total counter
    pulsestream_events_ingested_total #{m.ingested}
    # HELP pulsestream_events_parsed_total Total log events parsed and redacted by Rustler NIF
    # TYPE pulsestream_events_parsed_total counter
    pulsestream_events_parsed_total #{m.parsed}
    # HELP pulsestream_events_error_total Total error/fatal log events
    # TYPE pulsestream_events_error_total counter
    pulsestream_events_error_total #{m.errors}
    # HELP pulsestream_pii_redacted_total Total PII tokens scrubbed by Rustler NIF
    # TYPE pulsestream_pii_redacted_total counter
    pulsestream_pii_redacted_total #{m.pii_redacted}
    # HELP pulsestream_backpressure_events_total Backpressure high-watermark activations
    # TYPE pulsestream_backpressure_events_total counter
    pulsestream_backpressure_events_total #{m.backpressure_events}
    # HELP pulsestream_events_dropped_total Events dropped under saturation to prevent OOM
    # TYPE pulsestream_events_dropped_total counter
    pulsestream_events_dropped_total #{m.dropped}
    # HELP pulsestream_chunks_flushed_total Columnar Zstd chunks flushed to S3/SeaweedFS
    # TYPE pulsestream_chunks_flushed_total counter
    pulsestream_chunks_flushed_total #{m.chunks_flushed}
    # HELP pulsestream_compression_ratio Ratio of raw columnar bytes to Zstd compressed bytes
    # TYPE pulsestream_compression_ratio gauge
    pulsestream_compression_ratio #{m.compression_ratio}
    # HELP pulsestream_buffer_depth Current number of events queued in GenStage buffer
    # TYPE pulsestream_buffer_depth gauge
    pulsestream_buffer_depth #{m.buffer_depth}
    # HELP pulsestream_active_tcp_streams Active ThousandIsland TCP ingestion connections
    # TYPE pulsestream_active_tcp_streams gauge
    pulsestream_active_tcp_streams #{m.active_tcp}
    # HELP pulsestream_active_ws_streams Active Bandit WebSocket ingestion connections
    # TYPE pulsestream_active_ws_streams gauge
    pulsestream_active_ws_streams #{m.active_ws}
    # HELP pulsestream_cluster_peers Connected BEAM cluster peer nodes
    # TYPE pulsestream_cluster_peers gauge
    pulsestream_cluster_peers #{length(Node.list())}
    """

    conn
    |> put_resp_content_type("text/plain; version=0.0.4; charset=utf-8")
    |> send_resp(200, body)
  end
end
