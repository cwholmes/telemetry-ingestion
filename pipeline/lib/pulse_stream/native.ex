defmodule PulseStream.Native do
  @moduledoc """
  Rustler NIF interface to the `pulse_native` Rust compute & storage engine.

  ## BEAM Scheduler Safety
  Every NIF in this module is annotated with `#[rustler::nif(schedule = "DirtyCpu")]`:

  - Normal BEAM schedulers rely on cooperative reduction counting (~1ms time slices).
    Executing heavy regex scanning or Zstd compression on a normal scheduler blocks
    preemption, causing socket latency spikes and Erlang distribution `net_ticktime`
    failures across cluster nodes.
  - Scheduling batch parsing, PII redaction, and columnar Zstd compression on BEAM's
    **Dirty CPU** scheduler pool isolates compute-bound native work from the soft
    real-time control plane while still achieving zero-copy binary transfer via
    Rustler `OwnedBinary`.
  """

  use Rustler,
    otp_app: :pulse_stream,
    crate: "pulse_native"

  @doc """
  Parses and redacts PII across a batch of raw log lines on a Dirty CPU scheduler.
  """
  @spec parse_and_redact_batch([String.t()]) :: [map()]
  def parse_and_redact_batch(_lines), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Parses and redacts PII for a single raw log line on a Dirty CPU scheduler.
  """
  @spec parse_and_redact_line(String.t()) :: map()
  def parse_and_redact_line(_line), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Encodes a batch of parsed events into a columnar binary block (`PSCL` v1) with
  dictionary encoding, delta-encoded timestamps, and an inverted token index,
  then compresses with Zstd on a Dirty CPU scheduler.
  """
  @spec compress_columnar_batch([map()], integer()) :: map()
  def compress_columnar_batch(_records, _zstd_level), do: :erlang.nif_error(:nif_not_loaded)

  @doc """
  Inspects a compressed `PSCL` Zstd chunk header, returning `{row_count, min_ts, max_ts}`.
  """
  @spec inspect_chunk_header(binary()) :: {non_neg_integer(), integer(), integer()}
  def inspect_chunk_header(_payload), do: :erlang.nif_error(:nif_not_loaded)
end
