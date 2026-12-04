defmodule PulseStream.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    topologies = Application.get_env(:libcluster, :topologies, [])
    tcp_enabled = Application.get_env(:pulse_stream, :tcp_enabled, true)
    tcp_port = Application.get_env(:pulse_stream, :tcp_port, 9000)

    children =
      [
        # Distributed PubSub across all clustered BEAM nodes
        {Phoenix.PubSub, name: PulseStream.PubSub},
        # libcluster automatic node discovery (Kubernetes.DNS in K8s)
        {Cluster.Supervisor, [topologies, [name: PulseStream.ClusterSupervisor]]},
        # Lock-free :counters & ETS telemetry store
        PulseStream.Pipeline.Metrics,
        # Real-time sliding-window anomaly detector
        PulseStream.Pipeline.AnomalyDetector,
        # S3 / SeaweedFS columnar chunk uploader
        PulseStream.Pipeline.StorageSink,
        # Cross-node BEAM cluster health & metrics aggregator
        PulseStream.Cluster.ClusterMonitor,
        # Demand-driven Broadway pipeline (starts bounded GenStage Buffer producer)
        PulseStream.Pipeline.BroadwayPipeline
      ] ++
        if tcp_enabled do
          [
            # High-concurrency ThousandIsland TCP log stream server
            {ThousandIsland,
             port: tcp_port,
             handler_module: PulseStream.Ingestion.TcpHandler,
             num_acceptors: 32,
             num_connections: 16_384}
          ]
        else
          []
        end ++
        [
          # Phoenix + Bandit HTTP / WebSocket (/ws/ingest) / LiveView Endpoint
          PulseStreamWeb.Endpoint
        ]

    opts = [strategy: :one_for_one, name: PulseStream.Supervisor]
    Supervisor.start_link(children, opts)
  end

  @impl true
  def config_change(changed, _new, removed) do
    PulseStreamWeb.Endpoint.config_change(changed, removed)
    :ok
  end
end
