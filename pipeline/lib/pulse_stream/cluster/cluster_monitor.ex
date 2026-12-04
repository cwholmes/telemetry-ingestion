defmodule PulseStream.Cluster.ClusterMonitor do
  @moduledoc """
  Tracks BEAM cluster topology via `:net_kernel.monitor_nodes/1` and broadcasts
  per-node telemetry snapshots across all connected nodes via distributed
  `Phoenix.PubSub` (`:pg`).
  """
  use GenServer
  require Logger

  alias PulseStream.Pipeline.Metrics

  @broadcast_interval_ms 1_500

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    :net_kernel.monitor_nodes(true)
    Phoenix.PubSub.subscribe(PulseStream.PubSub, "metrics:nodes")
    Phoenix.PubSub.subscribe(PulseStream.PubSub, "alerts:anomalies")
    Phoenix.PubSub.subscribe(PulseStream.PubSub, "storage:chunks")
    schedule_broadcast()
    {:ok, %{self_node: Atom.to_string(Node.self())}}
  end

  @impl true
  def handle_info({:nodeup, node}, state) do
    Logger.info("[ClusterMonitor] Connected to peer node #{node} (peers: #{inspect(Node.list())})")
    broadcast_local_metrics()
    {:noreply, state}
  end

  def handle_info({:nodedown, node}, state) do
    Logger.warning(
      "[ClusterMonitor] Lost connection to peer node #{node} (peers: #{inspect(Node.list())})"
    )

    {:noreply, state}
  end

  def handle_info(:broadcast, state) do
    broadcast_local_metrics()
    schedule_broadcast()
    {:noreply, state}
  end

  def handle_info({:node_metrics, node_name, stats}, state) do
    Metrics.update_remote_node(node_name, stats)
    {:noreply, state}
  end

  def handle_info({:anomaly_alert, alert}, %{self_node: self_node} = state) do
    if alert.node != self_node do
      Metrics.record_alert(alert)
    end

    {:noreply, state}
  end

  def handle_info({:chunk_flushed, chunk}, %{self_node: self_node} = state) do
    if chunk.node != self_node do
      Metrics.record_chunk_catalog(chunk)
    end

    {:noreply, state}
  end

  defp broadcast_local_metrics do
    snap = Metrics.local_snapshot()

    Phoenix.PubSub.broadcast(
      PulseStream.PubSub,
      "metrics:nodes",
      {:node_metrics, snap.node, snap}
    )
  end

  defp schedule_broadcast, do: Process.send_after(self(), :broadcast, @broadcast_interval_ms)
end
