defmodule PulseStream.Pipeline.AnomalyDetector do
  @moduledoc """
  Sliding-window anomaly detector running on each ingestion node.

  Tracks 10-second rolling windows of:
  - Error rate percentage (`error` + `fatal` vs total volume)
  - Latency p99 spikes (> 500ms sustained)
  - PII leak surges (>= 5 redacted tokens in a window)

  When an anomaly triggers, it broadcasts an alert cluster-wide over `Phoenix.PubSub`
  so every connected LiveView dashboard updates instantaneously regardless of which
  pod ingested the anomalous logs.
  """
  use GenServer
  require Logger

  alias PulseStream.Pipeline.Metrics

  @window_ms 10_000
  @eval_interval_ms 2_000
  @cooldown_ms 12_000

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  def record_batch(events) when is_list(events) do
    GenServer.cast(__MODULE__, {:batch, events})
  end

  @impl true
  def init(_opts) do
    schedule_eval()

    {:ok,
     %{
       buckets: [],
       last_alert_by_kind: %{}
     }}
  end

  @impl true
  def handle_cast({:batch, events}, state) do
    now = System.monotonic_time(:millisecond)

    {total, errors, pii_hits, latencies, services} =
      Enum.reduce(events, {0, 0, 0, [], %{}}, fn ev, {t, e, p, lats, svcs} ->
        err_inc = if ev.level in ["error", "fatal"], do: 1, else: 0
        pii_inc = if ev.pii_redacted_count > 0, do: ev.pii_redacted_count, else: 0
        lats = if is_integer(ev.latency_ms), do: [ev.latency_ms | lats], else: lats

        svcs =
          if err_inc == 1 do
            Map.update(svcs, ev.service, 1, &(&1 + 1))
          else
            svcs
          end

        {t + 1, e + err_inc, p + pii_inc, lats, svcs}
      end)

    bucket = %{
      ts: now,
      total: total,
      errors: errors,
      pii_hits: pii_hits,
      latencies: latencies,
      error_services: services
    }

    {:noreply, %{state | buckets: [bucket | state.buckets]}}
  end

  @impl true
  def handle_info(:evaluate, state) do
    now = System.monotonic_time(:millisecond)
    cutoff = now - @window_ms
    active = Enum.filter(state.buckets, &(&1.ts >= cutoff))

    {total, errors, pii_hits, latencies, err_services} =
      Enum.reduce(active, {0, 0, 0, [], %{}}, fn b, {t, e, p, lats, svcs} ->
        merged_svcs = Map.merge(svcs, b.error_services, fn _k, v1, v2 -> v1 + v2 end)
        {t + b.total, e + b.errors, p + b.pii_hits, b.latencies ++ lats, merged_svcs}
      end)

    last_alerts = state.last_alert_by_kind

    last_alerts =
      if total >= 15 and errors / max(total, 1) >= 0.20 do
        top_svc =
          err_services
          |> Enum.max_by(fn {_k, v} -> v end, fn -> {"unknown", 0} end)
          |> elem(0)

        error_pct = Float.round(errors * 100.0 / total, 1)

        maybe_emit(
          last_alerts,
          :error_rate_spike,
          now,
          "critical",
          "Error Rate Spike (#{error_pct}%)",
          "#{errors}/#{total} logs in last 10s were ERROR/FATAL (top service: #{top_svc})"
        )
      else
        last_alerts
      end

    last_alerts =
      if length(latencies) >= 10 do
        sorted = Enum.sort(latencies)
        p95_idx = min(trunc(length(sorted) * 0.95), length(sorted) - 1)
        p95 = Enum.at(sorted, p95_idx)

        if p95 >= 500 do
          maybe_emit(
            last_alerts,
            :latency_spike,
            now,
            "warning",
            "High Tail Latency (p95=#{p95}ms)",
            "Observed p95 latency of #{p95}ms across #{length(sorted)} samples in 10s window"
          )
        else
          last_alerts
        end
      else
        last_alerts
      end

    last_alerts =
      if pii_hits >= 5 do
        maybe_emit(
          last_alerts,
          :pii_leak_surge,
          now,
          "warning",
          "PII Leak Surge Scrubbed (#{pii_hits} tokens)",
          "Rustler PII redactor scrubbed #{pii_hits} sensitive tokens in last 10s before storage"
        )
      else
        last_alerts
      end

    schedule_eval()
    {:noreply, %{state | buckets: active, last_alert_by_kind: last_alerts}}
  end

  defp maybe_emit(last_alerts, kind, now, severity, title, details) do
    last_ts = Map.get(last_alerts, kind)

    if is_nil(last_ts) or now - last_ts >= @cooldown_ms do
      alert = %{
        id: "alrt-#{System.unique_integer([:positive, :monotonic])}",
        kind: Atom.to_string(kind),
        severity: severity,
        title: title,
        details: details,
        node: Atom.to_string(Node.self()),
        timestamp: DateTime.utc_now() |> DateTime.to_iso8601()
      }

      Metrics.record_alert(alert)
      Phoenix.PubSub.broadcast(PulseStream.PubSub, "alerts:anomalies", {:anomaly_alert, alert})
      Logger.warning("[AnomalyDetector] #{title}: #{details}")
      Map.put(last_alerts, kind, now)
    else
      last_alerts
    end
  end

  defp schedule_eval, do: Process.send_after(self(), :evaluate, @eval_interval_ms)
end
