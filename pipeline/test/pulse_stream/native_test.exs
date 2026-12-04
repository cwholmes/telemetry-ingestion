defmodule PulseStream.NativeTest do
  use ExUnit.Case, async: true

  alias PulseStream.Native

  test "parses JSON, Logfmt, Quarkus, and Syslog formats on DirtyCpu scheduler" do
    lines = [
      ~s({"timestamp":"2026-12-04T08:15:23Z","level":"ERROR","service":"orders","host":"pod-1","message":"db timeout","latency_ms":510,"status":503}),
      ~s(ts=2026-12-04T08:15:24Z level=warn service=payments host=pod-2 latency_ms=220 status=429 msg="throttled"),
      "2026-12-04 08:15:25,112 INFO [com.pulsestream.sample.OrderResource] (executor-thread-2) Order created latency_ms=19 status=201",
      "<131>1 2026-12-04T08:15:26Z edge-1 gateway 401 ID9 - Connection reset latency_ms=340 status=502"
    ]

    results = Native.parse_and_redact_batch(lines)
    assert length(results) == 4

    [json_ev, logfmt_ev, quarkus_ev, syslog_ev] = results
    assert json_ev.format == "json"
    assert json_ev.level == "error"
    assert json_ev.latency_ms == 510

    assert logfmt_ev.format == "logfmt"
    assert logfmt_ev.level == "warn"
    assert logfmt_ev.service == "payments"

    assert quarkus_ev.format == "quarkus"
    assert quarkus_ev.service == "OrderResource"
    assert quarkus_ev.status_code == 201

    assert syslog_ev.format == "syslog_5424"
    assert syslog_ev.level == "error"
    assert syslog_ev.service == "gateway"
  end

  test "scrubs emails, SSNs, credit cards, Bearer JWTs, and API keys" do
    line =
      ~s({"level":"WARN","service":"auth","message":"user=jane.doe@acme.io ssn=123-45-6789 card=4532-0151-1283-0366 auth=Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiI0MiJ9.sig999999 key=sk_live_AbCdEfGhIjKlMnOpQr"})

    ev = Native.parse_and_redact_line(line)

    assert ev.pii_redacted_count == 5
    refute String.contains?(ev.message, "jane.doe@acme.io")
    refute String.contains?(ev.message, "123-45-6789")
    refute String.contains?(ev.message, "4532-0151-1283-0366")
    assert String.contains?(ev.message, "[REDACTED:EMAIL]")
    assert String.contains?(ev.message, "[REDACTED:SSN]")
    assert String.contains?(ev.message, "[REDACTED:CC]")
    assert String.contains?(ev.message, "Bearer [REDACTED:TOKEN]")
    assert String.contains?(ev.message, "[REDACTED:API_KEY]")
  end

  test "compresses columnar batch with Zstd and validates PSCL header" do
    now_ms = System.system_time(:millisecond)

    records =
      for i <- 1..150 do
        %{
          timestamp_ms: now_ms + i * 10,
          level: if(rem(i, 15) == 0, do: "error", else: "info"),
          service: "order-service",
          host: "sample-pod-1",
          latency_ms: 20 + rem(i, 100),
          status_code: if(rem(i, 15) == 0, do: 500, else: 200),
          pii_mask: 0,
          message: "Order ORD-#{i} processed cleanly latency_ms=#{20 + rem(i, 100)}"
        }
      end

    chunk = Native.compress_columnar_batch(records, 3)

    assert chunk.row_count == 150
    assert chunk.compression_ratio > 3.0
    assert chunk.index_terms > 5
    assert is_binary(chunk.payload)

    {rows, min_ts, max_ts} = Native.inspect_chunk_header(chunk.payload)
    assert rows == 150
    assert min_ts == now_ms + 10
    assert max_ts == now_ms + 1500
  end
end
