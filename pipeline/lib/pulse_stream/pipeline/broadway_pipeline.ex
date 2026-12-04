defmodule PulseStream.Pipeline.BroadwayPipeline do
  @moduledoc """
  Demand-driven `Broadway` ingestion, enrichment, live-streaming, and columnar
  archival pipeline.

  ## Pipeline Stages
  1. **Producer (`PulseStream.Ingestion.Buffer`)**: Bounded GenStage producer pulling
     raw `{transport, line}` tuples strictly on downstream demand.
  2. **Processors (`handle_message/3`)**: Concurrently invoke Rustler's `DirtyCpu`
     NIF (`PulseStream.Native.parse_and_redact_line/1`) to perform zero-copy `nom`
     parsing and zero-allocation-when-clean PII redaction without stalling normal
     BEAM schedulers. Broadcasts enriched, sanitized events immediately over
     distributed `Phoenix.PubSub` for real-time LiveView tailing and feeds the
     sliding-window `AnomalyDetector`.
  3. **Batchers (`handle_batch/4`)**: Collect up to `broadway_batch_size` events
     (or `broadway_batch_timeout` ms), offload columnar encoding + inverted token
     indexing + Zstd compression to Rustler (`compress_columnar_batch/2` on
     `DirtyCpu`), and flush `.pscl.zst` chunks to S3/SeaweedFS via `StorageSink`.
  """
  use Broadway

  alias Broadway.Message
  alias PulseStream.Native
  alias PulseStream.Pipeline.{AnomalyDetector, Metrics, StorageSink}

  def start_link(opts \\ []) do
    processors =
      Keyword.get(
        opts,
        :processors,
        Application.get_env(:pulse_stream, :broadway_processors, System.schedulers_online())
      )

    batchers =
      Keyword.get(
        opts,
        :batchers,
        Application.get_env(:pulse_stream, :broadway_batchers, 2)
      )

    batch_size =
      Keyword.get(
        opts,
        :batch_size,
        Application.get_env(:pulse_stream, :broadway_batch_size, 200)
      )

    batch_timeout =
      Keyword.get(
        opts,
        :batch_timeout,
        Application.get_env(:pulse_stream, :broadway_batch_timeout, 2_000)
      )

    buffer_opts = Keyword.get(opts, :buffer_opts, [])
    name = Keyword.get(opts, :name, __MODULE__)

    Broadway.start_link(__MODULE__,
      name: name,
      producer: [
        module: {PulseStream.Ingestion.Buffer, buffer_opts},
        concurrency: 1
      ],
      processors: [
        default: [
          concurrency: max(processors, 1),
          min_demand: 5,
          max_demand: 50
        ]
      ],
      batchers: [
        storage: [
          concurrency: max(batchers, 1),
          batch_size: batch_size,
          batch_timeout: batch_timeout
        ]
      ]
    )
  end

  @impl true
  def handle_message(_processor, %Message{data: {transport, raw_line}} = message, _context) do
    parsed = Native.parse_and_redact_line(raw_line)
    now_ms = System.system_time(:millisecond)

    event = %{
      id: "ev-#{System.unique_integer([:positive, :monotonic])}",
      timestamp_ms: now_ms,
      timestamp: parsed.timestamp || DateTime.utc_now() |> DateTime.to_iso8601(),
      transport: Atom.to_string(transport),
      format: parsed.format,
      level: parsed.level,
      service: parsed.service,
      host: parsed.host,
      message: parsed.message,
      latency_ms: parsed.latency_ms,
      status_code: parsed.status_code,
      trace_id: parsed.trace_id,
      pii_mask: parsed.pii_mask,
      pii_types: parsed.pii_types,
      pii_redacted_count: parsed.pii_redacted_count,
      fields: parsed.fields,
      ingested_by: Atom.to_string(Node.self())
    }

    Metrics.inc_parsed(1)
    if event.level in ["error", "fatal"], do: Metrics.inc_errors(1)
    if event.pii_redacted_count > 0, do: Metrics.inc_pii_redacted(event.pii_redacted_count)

    Metrics.record_recent_log(event)
    Phoenix.PubSub.broadcast(PulseStream.PubSub, "logs:stream", {:log_event, event})

    message
    |> Message.put_data(event)
    |> Message.put_batcher(:storage)
  end

  @impl true
  def handle_batch(:storage, messages, _batch_info, _context) do
    events = Enum.map(messages, & &1.data)

    # Feed real-time sliding-window anomaly detector
    AnomalyDetector.record_batch(events)

    # Offload columnar serialization + inverted index + Zstd compression to Rust DirtyCpu NIF
    columnar_input =
      Enum.map(events, fn ev ->
        %{
          timestamp_ms: ev.timestamp_ms,
          level: ev.level,
          service: ev.service,
          host: ev.host,
          latency_ms: ev.latency_ms || 0,
          status_code: ev.status_code || 0,
          pii_mask: ev.pii_mask,
          message: ev.message
        }
      end)

    zstd_level = Application.get_env(:pulse_stream, :zstd_level, 3)
    compressed = Native.compress_columnar_batch(columnar_input, zstd_level)
    StorageSink.flush_chunk(compressed)

    messages
  end
end
