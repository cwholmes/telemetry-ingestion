defmodule PulseStream.Pipeline.Metrics do
  @moduledoc """
  Lock-free per-node telemetry using Erlang `:counters` + ETS ring buffers for
  recent events, chunks, alerts, and cluster-wide node snapshots.

  Using `:counters` with `write_concurrency` allows thousands of concurrent
  ThousandIsland/Bandit socket processes and Broadway workers to increment counters
  with virtually zero lock contention.
  """
  use GenServer

  @counters_key {__MODULE__, :counters}
  @table_state :pulse_stream_state
  @table_nodes :pulse_stream_nodes
  @table_chunks :pulse_stream_chunks

  # Counter slot indices (1-based for :counters)
  @slot_ingested 1
  @slot_parsed 2
  @slot_errors 3
  @slot_pii_redacted 4
  @slot_backpressure_events 5
  @slot_dropped 6
  @slot_chunks_flushed 7
  @slot_raw_bytes 8
  @slot_compressed_bytes 9
  @slot_active_tcp 10
  @slot_active_ws 11
  @slot_buffer_depth 12
  @slot_count 12

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    ref = :counters.new(@slot_count, [:write_concurrency])
    :persistent_term.put(@counters_key, ref)

    :ets.new(@table_state, [:named_table, :public, :set, read_concurrency: true])
    :ets.new(@table_nodes, [:named_table, :public, :set, read_concurrency: true])
    :ets.new(@table_chunks, [:named_table, :public, :ordered_set, read_concurrency: true])

    :ets.insert(@table_state, {:recent_logs, []})
    :ets.insert(@table_state, {:recent_alerts, []})
    :ets.insert(@table_state, {:prev_ingested, 0})
    :ets.insert(@table_state, {:eps, 0})

    schedule_tick()
    {:ok, %{prev_ingested: 0, prev_ts: System.monotonic_time(:millisecond)}}
  end

  # --- Lock-free fast-path increments ---

  def inc_ingested(n \\ 1), do: add(@slot_ingested, n)
  def inc_parsed(n \\ 1), do: add(@slot_parsed, n)
  def inc_errors(n \\ 1), do: add(@slot_errors, n)
  def inc_pii_redacted(n \\ 1), do: add(@slot_pii_redacted, n)
  def inc_backpressure(n \\ 1), do: add(@slot_backpressure_events, n)
  def inc_dropped(n \\ 1), do: add(@slot_dropped, n)

  def record_chunk(chunk_meta) do
    add(@slot_chunks_flushed, 1)
    add(@slot_raw_bytes, chunk_meta.raw_bytes)
    add(@slot_compressed_bytes, chunk_meta.compressed_bytes)

    record_chunk_catalog(chunk_meta)
  end

  def record_chunk_catalog(chunk_meta) do
    key = {-System.system_time(:millisecond), System.unique_integer([:monotonic])}
    :ets.insert(@table_chunks, {key, chunk_meta})
    trim_chunks(40)
  end

  def inc_tcp_conn, do: add(@slot_active_tcp, 1)
  def dec_tcp_conn, do: sub(@slot_active_tcp, 1)
  def inc_ws_conn, do: add(@slot_active_ws, 1)
  def dec_ws_conn, do: sub(@slot_active_ws, 1)

  def set_buffer_depth(depth) do
    case :persistent_term.get(@counters_key, nil) do
      nil -> :ok
      ref -> :counters.put(ref, @slot_buffer_depth, max(depth, 0))
    end
  end

  def record_recent_log(event) do
    GenServer.cast(__MODULE__, {:recent_log, event})
  end

  def record_alert(alert) do
    GenServer.cast(__MODULE__, {:recent_alert, alert})
  end

  def update_remote_node(node_name, stats) do
    :ets.insert(@table_nodes, {node_name, Map.put(stats, :updated_at, System.system_time(:second))})
  end

  def local_snapshot do
    ref = :persistent_term.get(@counters_key)
    raw_bytes = :counters.get(ref, @slot_raw_bytes)
    compressed_bytes = :counters.get(ref, @slot_compressed_bytes)

    compression_ratio =
      if compressed_bytes > 0 do
        Float.round(raw_bytes / compressed_bytes, 2)
      else
        0.0
      end

    eps =
      case :ets.lookup(@table_state, :eps) do
        [{:eps, v}] -> v
        _ -> 0
      end

    %{
      node: Atom.to_string(Node.self()),
      ingested: :counters.get(ref, @slot_ingested),
      parsed: :counters.get(ref, @slot_parsed),
      errors: :counters.get(ref, @slot_errors),
      pii_redacted: :counters.get(ref, @slot_pii_redacted),
      backpressure_events: :counters.get(ref, @slot_backpressure_events),
      dropped: :counters.get(ref, @slot_dropped),
      chunks_flushed: :counters.get(ref, @slot_chunks_flushed),
      raw_bytes: raw_bytes,
      compressed_bytes: compressed_bytes,
      compression_ratio: compression_ratio,
      active_tcp: max(:counters.get(ref, @slot_active_tcp), 0),
      active_ws: max(:counters.get(ref, @slot_active_ws), 0),
      buffer_depth: max(:counters.get(ref, @slot_buffer_depth), 0),
      max_buffer_size: Application.get_env(:pulse_stream, :max_buffer_size, 10_000),
      eps: eps,
      memory_mb: Float.round(:erlang.memory(:total) / 1_048_576, 1),
      processes: :erlang.system_info(:process_count),
      schedulers_online: System.schedulers_online(),
      dirty_cpu_schedulers: :erlang.system_info(:dirty_cpu_schedulers_online)
    }
  end

  def cluster_snapshot do
    local = local_snapshot()
    now = System.system_time(:second)
    :ets.insert(@table_nodes, {local.node, Map.put(local, :updated_at, now)})

    active_nodes =
      :ets.tab2list(@table_nodes)
      |> Enum.filter(fn {_name, stats} -> now - Map.get(stats, :updated_at, 0) <= 15 end)
      |> Enum.map(fn {_name, stats} -> stats end)
      |> Enum.sort_by(& &1.node)

    totals =
      Enum.reduce(
        active_nodes,
        %{
          ingested: 0,
          parsed: 0,
          errors: 0,
          pii_redacted: 0,
          backpressure_events: 0,
          dropped: 0,
          chunks_flushed: 0,
          raw_bytes: 0,
          compressed_bytes: 0,
          active_tcp: 0,
          active_ws: 0,
          buffer_depth: 0,
          eps: 0
        },
        fn n, acc ->
          %{
            ingested: acc.ingested + n.ingested,
            parsed: acc.parsed + n.parsed,
            errors: acc.errors + n.errors,
            pii_redacted: acc.pii_redacted + n.pii_redacted,
            backpressure_events: acc.backpressure_events + n.backpressure_events,
            dropped: acc.dropped + n.dropped,
            chunks_flushed: acc.chunks_flushed + n.chunks_flushed,
            raw_bytes: acc.raw_bytes + n.raw_bytes,
            compressed_bytes: acc.compressed_bytes + n.compressed_bytes,
            active_tcp: acc.active_tcp + n.active_tcp,
            active_ws: acc.active_ws + n.active_ws,
            buffer_depth: acc.buffer_depth + n.buffer_depth,
            eps: acc.eps + n.eps
          }
        end
      )

    ratio =
      if totals.compressed_bytes > 0 do
        Float.round(totals.raw_bytes / totals.compressed_bytes, 2)
      else
        0.0
      end

    %{
      self: local.node,
      connected_peers: Enum.map(Node.list(), &Atom.to_string/1),
      nodes: active_nodes,
      totals: Map.put(totals, :compression_ratio, ratio)
    }
  end

  def recent_logs do
    case :ets.lookup(@table_state, :recent_logs) do
      [{:recent_logs, list}] -> list
      _ -> []
    end
  end

  def recent_alerts do
    case :ets.lookup(@table_state, :recent_alerts) do
      [{:recent_alerts, list}] -> list
      _ -> []
    end
  end

  def recent_chunks do
    :ets.tab2list(@table_chunks)
    |> Enum.map(fn {_k, v} -> v end)
    |> Enum.take(25)
  end

  @impl true
  def handle_cast({:recent_log, event}, state) do
    updated = [event | recent_logs()] |> Enum.take(120)
    :ets.insert(@table_state, {:recent_logs, updated})
    {:noreply, state}
  end

  def handle_cast({:recent_alert, alert}, state) do
    updated = [alert | recent_alerts()] |> Enum.take(20)
    :ets.insert(@table_state, {:recent_alerts, updated})
    {:noreply, state}
  end

  @impl true
  def handle_info(:tick, state) do
    now = System.monotonic_time(:millisecond)
    ref = :persistent_term.get(@counters_key)
    current = :counters.get(ref, @slot_ingested)
    elapsed_ms = max(now - state.prev_ts, 1)
    eps = round((current - state.prev_ingested) * 1000 / elapsed_ms)

    :ets.insert(@table_state, {:eps, max(eps, 0)})

    schedule_tick()
    {:noreply, %{state | prev_ingested: current, prev_ts: now}}
  end

  defp schedule_tick, do: Process.send_after(self(), :tick, 1_000)

  defp add(slot, n) do
    case :persistent_term.get(@counters_key, nil) do
      nil -> :ok
      ref -> :counters.add(ref, slot, n)
    end
  end

  defp sub(slot, n) do
    case :persistent_term.get(@counters_key, nil) do
      nil -> :ok
      ref -> :counters.sub(ref, slot, n)
    end
  end

  defp trim_chunks(max_entries) do
    if :ets.info(@table_chunks, :size) > max_entries do
      case :ets.last(@table_chunks) do
        :"$end_of_table" -> :ok
        key -> :ets.delete(@table_chunks, key)
      end
    end
  end
end
