defmodule PulseStream do
  @moduledoc """
  PulseStream is a distributed log and telemetry ingestion pipeline combining:
  - Elixir / OTP (Bandit, ThousandIsland, GenStage, Broadway, libcluster, Phoenix LiveView)
  - Rust NIFs via Rustler on Dirty CPU schedulers (zero-copy `nom` parsing, zero-allocation
    when-clean PII redaction, and columnar Zstd compression with inverted indexing).
  """
end
