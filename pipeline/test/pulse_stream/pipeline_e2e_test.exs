defmodule PulseStream.PipelineE2ETest do
  use ExUnit.Case, async: false

  alias PulseStream.Ingestion.Buffer

  test "end-to-end Broadway pipeline parses, redacts PII, streams PubSub, and flushes Zstd chunk" do
    Phoenix.PubSub.subscribe(PulseStream.PubSub, "logs:stream")
    Phoenix.PubSub.subscribe(PulseStream.PubSub, "storage:chunks")

    line =
      ~s({"level":"ERROR","service":"billing","host":"e2e-host","latency_ms":610,"status":502,"message":"Charge failed for bob@example.com"})

    assert :ok = Buffer.enqueue_batch([{:tcp, line}])

    assert_receive {:log_event, ev}, 2_000
    assert ev.service == "billing"
    assert ev.level == "error"
    assert ev.pii_redacted_count == 1
    assert String.contains?(ev.message, "[REDACTED:EMAIL]")
    refute String.contains?(ev.message, "bob@example.com")

    # Wait for Broadway batcher timeout (150ms in test.exs) to flush columnar Zstd chunk
    assert_receive {:chunk_flushed, chunk_meta}, 2_000
    assert chunk_meta.row_count >= 1
    assert chunk_meta.compressed_bytes > 0
  end
end
