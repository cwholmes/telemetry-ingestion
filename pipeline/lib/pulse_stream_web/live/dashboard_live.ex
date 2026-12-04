defmodule PulseStreamWeb.DashboardLive do
  @moduledoc """
  Real-time Phoenix LiveView observability dashboard.

  Subscribes to cluster-wide `Phoenix.PubSub` topics (`logs:stream`, `alerts:anomalies`,
  `storage:chunks`) so logs ingested on ANY node in the `libcluster` Erlang cluster
  appear live in connected browsers with sub-second latency.
  """
  use PulseStreamWeb, :live_view

  alias PulseStream.Ingestion.Buffer
  alias PulseStream.Pipeline.Metrics

  @max_tail_rows 100
  @metrics_refresh_ms 1_000

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      Phoenix.PubSub.subscribe(PulseStream.PubSub, "logs:stream")
      Phoenix.PubSub.subscribe(PulseStream.PubSub, "alerts:anomalies")
      Phoenix.PubSub.subscribe(PulseStream.PubSub, "storage:chunks")
      Process.send_after(self(), :refresh_metrics, @metrics_refresh_ms)
    end

    cluster = Metrics.cluster_snapshot()

    socket =
      socket
      |> assign(:cluster, cluster)
      |> assign(:logs, Metrics.recent_logs() |> Enum.take(@max_tail_rows))
      |> assign(:alerts, Metrics.recent_alerts() |> Enum.take(8))
      |> assign(:chunks, Metrics.recent_chunks() |> Enum.take(12))
      |> assign(:level_filter, "all")
      |> assign(:search_query, "")
      |> assign(:pii_only, false)
      |> assign(:paused, false)
      |> assign(:selected_tab, "tail")

    {:ok, socket}
  end

  @impl true
  def handle_info(:refresh_metrics, socket) do
    Process.send_after(self(), :refresh_metrics, @metrics_refresh_ms)
    {:noreply, assign(socket, :cluster, Metrics.cluster_snapshot())}
  end

  def handle_info({:log_event, event}, %{assigns: %{paused: true}} = socket) do
    _ = event
    {:noreply, socket}
  end

  def handle_info({:log_event, event}, socket) do
    logs = [event | socket.assigns.logs] |> Enum.take(@max_tail_rows)
    {:noreply, assign(socket, :logs, logs)}
  end

  def handle_info({:anomaly_alert, alert}, socket) do
    alerts = [alert | socket.assigns.alerts] |> Enum.take(8)
    {:noreply, assign(socket, :alerts, alerts)}
  end

  def handle_info({:chunk_flushed, chunk}, socket) do
    chunks = [chunk | socket.assigns.chunks] |> Enum.take(12)
    {:noreply, assign(socket, :chunks, chunks)}
  end

  @impl true
  def handle_event("filter_level", %{"level" => level}, socket) do
    {:noreply, assign(socket, :level_filter, level)}
  end

  def handle_event("search", %{"q" => q}, socket) do
    {:noreply, assign(socket, :search_query, q)}
  end

  def handle_event("toggle_pii_only", _params, socket) do
    {:noreply, assign(socket, :pii_only, !socket.assigns.pii_only)}
  end

  def handle_event("toggle_pause", _params, socket) do
    {:noreply, assign(socket, :paused, !socket.assigns.paused)}
  end

  def handle_event("clear_tail", _params, socket) do
    {:noreply, assign(socket, :logs, [])}
  end

  def handle_event("switch_tab", %{"tab" => tab}, socket) do
    {:noreply, assign(socket, :selected_tab, tab)}
  end

  def handle_event("inject_pii_sample", _params, socket) do
    sample =
      Jason.encode!(%{
        timestamp: DateTime.utc_now() |> DateTime.to_iso8601(),
        level: "WARN",
        service: "dashboard-test",
        host: socket.assigns.cluster.self,
        latency_ms: 42,
        status: 200,
        message:
          "Synthetic PII test: email=ops.admin@pulsestream.io ssn=123-45-6789 card=4532-0151-1283-0366 auth=Bearer eyJhbGciOiJIUzI1NiJ9.eyJ1c2VyIjoiZGVtbyJ9.signature12345"
      })

    Buffer.enqueue_batch([{:ui_test, sample}])
    {:noreply, socket}
  end

  def handle_event("inject_error_burst", _params, socket) do
    burst =
      for i <- 1..25 do
        line =
          Jason.encode!(%{
            timestamp: DateTime.utc_now() |> DateTime.to_iso8601(),
            level: "ERROR",
            service: "checkout-api",
            host: socket.assigns.cluster.self,
            latency_ms: 650 + rem(i * 37, 450),
            status: 503,
            trace_id: "tr-burst-#{i}",
            message: "Upstream payment gateway timeout retry=#{i} circuit=OPEN"
          })

        {:ui_test, line}
      end

    Buffer.enqueue_batch(burst)
    {:noreply, socket}
  end

  defp filtered_logs(logs, level_filter, query, pii_only) do
    q = String.downcase(String.trim(query))

    Enum.filter(logs, fn ev ->
      level_ok = level_filter == "all" or ev.level == level_filter
      pii_ok = !pii_only or ev.pii_redacted_count > 0

      query_ok =
        q == "" or
          String.contains?(String.downcase(ev.message), q) or
          String.contains?(String.downcase(ev.service), q) or
          String.contains?(String.downcase(ev.host), q) or
          String.contains?(String.downcase(ev.ingested_by), q)

      level_ok and pii_ok and query_ok
    end)
  end

  defp format_bytes(bytes) when bytes >= 1_048_576,
    do: "#{Float.round(bytes / 1_048_576, 2)} MB"

  defp format_bytes(bytes) when bytes >= 1_024,
    do: "#{Float.round(bytes / 1_024, 1)} KB"

  defp format_bytes(bytes), do: "#{bytes} B"

  defp short_node(node_str) do
    case String.split(node_str, "@") do
      [name, host] -> "#{name}@#{host}"
      _ -> node_str
    end
  end

  @impl true
  def render(assigns) do
    assigns =
      assign(
        assigns,
        :visible_logs,
        filtered_logs(
          assigns.logs,
          assigns.level_filter,
          assigns.search_query,
          assigns.pii_only
        )
      )

    ~H"""
    <div class="ps-container">
      <header class="ps-header">
        <div class="ps-brand">
          <div class="ps-logo-dot"></div>
          <div>
            <h1>PulseStream</h1>
            <p class="ps-subtitle">
              Distributed Log &amp; Telemetry Pipeline · Elixir/OTP + Rustler DirtyCpu NIFs
            </p>
          </div>
        </div>

        <div class="ps-header-actions">
          <button class="ps-btn ps-btn-outline" phx-click="inject_pii_sample">
            Test PII Redaction
          </button>
          <button class="ps-btn ps-btn-danger" phx-click="inject_error_burst">
            Trigger Anomaly Burst
          </button>
        </div>
      </header>

      <!-- Cluster Topology Bar -->
      <section class="ps-cluster-bar">
        <div class="ps-cluster-title">
          <span class="ps-badge ps-badge-live">BEAM CLUSTER</span>
          <span>
            <%= length(@cluster.nodes) %> Active Node(s) · Connected via <code>libcluster</code>
            (Serving UI from <code><%= short_node(@cluster.self) %></code>)
          </span>
        </div>
        <div class="ps-node-pills">
          <%= for n <- @cluster.nodes do %>
            <div class={"ps-node-pill #{if n.node == @cluster.self, do: "is-self"}"}>
              <span class="ps-dot-green"></span>
              <strong><%= short_node(n.node) %></strong>
              <span class="ps-muted">
                <%= n.eps %> ev/s · buf <%= n.buffer_depth %>/<%= n.max_buffer_size %> ·
                <%= n.memory_mb %>MB · <%= n.schedulers_online %>S/<%= n.dirty_cpu_schedulers %>D
              </span>
            </div>
          <% end %>
        </div>
      </section>

      <!-- KPI Grid -->
      <section class="ps-kpi-grid">
        <div class="ps-kpi-card">
          <span class="ps-kpi-label">Cluster Throughput</span>
          <strong class="ps-kpi-value ps-accent-cyan"><%= @cluster.totals.eps %> /s</strong>
          <span class="ps-kpi-sub">Total parsed: <%= @cluster.totals.parsed %></span>
        </div>

        <div class="ps-kpi-card">
          <span class="ps-kpi-label">Active Streams</span>
          <strong class="ps-kpi-value">
            <%= @cluster.totals.active_tcp + @cluster.totals.active_ws %>
          </strong>
          <span class="ps-kpi-sub">
            TCP: <%= @cluster.totals.active_tcp %> · WS: <%= @cluster.totals.active_ws %>
          </span>
        </div>

        <div class="ps-kpi-card">
          <span class="ps-kpi-label">PII Tokens Scrubbed</span>
          <strong class="ps-kpi-value ps-accent-purple"><%= @cluster.totals.pii_redacted %></strong>
          <span class="ps-kpi-sub">Zero-alloc Rustler NIF</span>
        </div>

        <div class="ps-kpi-card">
          <span class="ps-kpi-label">Columnar Zstd Ratio</span>
          <strong class="ps-kpi-value ps-accent-green">
            <%= @cluster.totals.compression_ratio %>x
          </strong>
          <span class="ps-kpi-sub">
            <%= @cluster.totals.chunks_flushed %> chunks ·
            <%= format_bytes(@cluster.totals.compressed_bytes) %> stored
          </span>
        </div>

        <div class="ps-kpi-card">
          <span class="ps-kpi-label">Error Volume</span>
          <strong class="ps-kpi-value ps-accent-red"><%= @cluster.totals.errors %></strong>
          <span class="ps-kpi-sub">Live anomaly alerts: <%= length(@alerts) %></span>
        </div>

        <div class="ps-kpi-card">
          <span class="ps-kpi-label">GenStage Backpressure</span>
          <strong class="ps-kpi-value ps-accent-amber">
            <%= @cluster.totals.buffer_depth %> queued
          </strong>
          <span class="ps-kpi-sub">
            Throttles: <%= @cluster.totals.backpressure_events %> · Shed: <%= @cluster.totals.dropped %>
          </span>
        </div>
      </section>

      <!-- Live Anomaly Alerts -->
      <%= if @alerts != [] do %>
        <section class="ps-alerts-box">
          <div class="ps-section-head">
            <h2>Active Anomaly Alerts (Cluster-Wide PubSub)</h2>
          </div>
          <div class="ps-alerts-list">
            <%= for alert <- Enum.take(@alerts, 4) do %>
              <div class={"ps-alert-item ps-alert-#{alert.severity}"}>
                <div class="ps-alert-head">
                  <span class="ps-alert-badge"><%= String.upcase(alert.severity) %></span>
                  <strong><%= alert.title %></strong>
                  <span class="ps-muted"><%= alert.timestamp %> · <%= alert.node %></span>
                </div>
                <p><%= alert.details %></p>
              </div>
            <% end %>
          </div>
        </section>
      <% end %>

      <!-- Tab Bar -->
      <div class="ps-tabs">
        <button
          class={"ps-tab #{if @selected_tab == "tail", do: "active"}"}
          phx-click="switch_tab"
          phx-value-tab="tail"
        >
          Live Log Tail (<%= length(@visible_logs) %>)
        </button>
        <button
          class={"ps-tab #{if @selected_tab == "chunks", do: "active"}"}
          phx-click="switch_tab"
          phx-value-tab="chunks"
        >
          Columnar S3/SeaweedFS Chunks (<%= length(@chunks) %>)
        </button>
      </div>

      <!-- Live Tail View -->
      <%= if @selected_tab == "tail" do %>
        <section class="ps-panel">
          <div class="ps-toolbar">
            <div class="ps-level-filters">
              <%= for lvl <- ["all", "info", "warn", "error", "fatal", "debug"] do %>
                <button
                  class={"ps-pill-btn #{if @level_filter == lvl, do: "active"} lvl-#{lvl}"}
                  phx-click="filter_level"
                  phx-value-level={lvl}
                >
                  <%= String.upcase(lvl) %>
                </button>
              <% end %>
            </div>

            <form phx-change="search" class="ps-search-form" onsubmit="return false;">
              <input
                type="text"
                name="q"
                value={@search_query}
                placeholder="Filter by service, message, host, node..."
                phx-debounce="150"
              />
            </form>

            <div class="ps-toolbar-right">
              <button
                class={"ps-pill-btn #{if @pii_only, do: "active"}"}
                phx-click="toggle_pii_only"
              >
                PII Redacted Only
              </button>
              <button
                class={"ps-pill-btn #{if @paused, do: "active"}"}
                phx-click="toggle_pause"
              >
                <%= if @paused, do: "Resume Tail", else: "Pause Tail" %>
              </button>
              <button class="ps-pill-btn" phx-click="clear_tail">Clear</button>
            </div>
          </div>

          <div class="ps-log-table-wrap">
            <table class="ps-log-table">
              <thead>
                <tr>
                  <th>Time</th>
                  <th>Level</th>
                  <th>Service</th>
                  <th>Proto / Format</th>
                  <th>Latency</th>
                  <th>Node</th>
                  <th>Message (PII Scrubbed)</th>
                </tr>
              </thead>
              <tbody>
                <%= if @visible_logs == [] do %>
                  <tr>
                    <td colspan="7" class="ps-empty">
                      Waiting for incoming log streams on TCP :9000, WS /ws/ingest, or HTTP /api/v1/ingest...
                    </td>
                  </tr>
                <% else %>
                  <%= for ev <- @visible_logs do %>
                    <tr class={"ps-log-row lvl-row-#{ev.level}"}>
                      <td class="ps-mono ps-nowrap"><%= String.slice(ev.timestamp, 11, 12) %></td>
                      <td>
                        <span class={"ps-lvl-tag lvl-tag-#{ev.level}"}>
                          <%= String.upcase(ev.level) %>
                        </span>
                      </td>
                      <td class="ps-mono ps-nowrap"><%= ev.service %></td>
                      <td class="ps-mono ps-muted ps-nowrap">
                        <%= ev.transport %>/<%= ev.format %>
                      </td>
                      <td class="ps-mono ps-nowrap">
                        <%= if ev.latency_ms, do: "#{ev.latency_ms}ms", else: "—" %>
                      </td>
                      <td class="ps-mono ps-muted ps-nowrap">
                        <%= ev.ingested_by |> String.split("@") |> List.last() %>
                      </td>
                      <td class="ps-mono ps-msg-cell">
                        <%= if ev.pii_redacted_count > 0 do %>
                          <span class="ps-pii-badge">
                            PII SCRUBBED (<%= Enum.join(ev.pii_types, ",") %>)
                          </span>
                        <% end %>
                        <%= ev.message %>
                      </td>
                    </tr>
                  <% end %>
                <% end %>
              </tbody>
            </table>
          </div>
        </section>
      <% else %>
        <!-- Columnar Zstd S3 Chunks View -->
        <section class="ps-panel">
          <div class="ps-log-table-wrap">
            <table class="ps-log-table">
              <thead>
                <tr>
                  <th>Flushed At</th>
                  <th>Node</th>
                  <th>Rows</th>
                  <th>Raw Columnar</th>
                  <th>Zstd Size</th>
                  <th>Ratio</th>
                  <th>Index Terms</th>
                  <th>Object Storage Key</th>
                </tr>
              </thead>
              <tbody>
                <%= if @chunks == [] do %>
                  <tr>
                    <td colspan="8" class="ps-empty">
                      No columnar chunks flushed yet. Broadway flushes every batch size or timeout interval.
                    </td>
                  </tr>
                <% else %>
                  <%= for c <- @chunks do %>
                    <tr>
                      <td class="ps-mono ps-nowrap"><%= String.slice(c.flushed_at, 11, 8) %></td>
                      <td class="ps-mono ps-nowrap"><%= c.node %></td>
                      <td class="ps-mono"><%= c.row_count %></td>
                      <td class="ps-mono"><%= format_bytes(c.raw_bytes) %></td>
                      <td class="ps-mono ps-accent-green"><%= format_bytes(c.compressed_bytes) %></td>
                      <td class="ps-mono"><strong><%= c.compression_ratio %>x</strong></td>
                      <td class="ps-mono"><%= c.index_terms %></td>
                      <td class="ps-mono ps-muted"><%= c.location %></td>
                    </tr>
                  <% end %>
                <% end %>
              </tbody>
            </table>
          </div>
        </section>
      <% end %>
    </div>
    """
  end
end
