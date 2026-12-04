defmodule PulseStream.Ingestion.TcpHandler do
  @moduledoc """
  High-concurrency `ThousandIsland.Handler` accepting newline-delimited log streams
  over raw TCP (JSON, Syslog, Logfmt, Quarkus, or unstructured lines).

  When the bounded GenStage ingestion buffer signals backpressure (`{:backpressure, ratio}`
  or `{:overloaded, _}`), this handler briefly yields before returning to ThousandIsland's
  socket receive loop — naturally filling the OS TCP receive window and applying
  end-to-end TCP backpressure to aggressive upstream log emitters.
  """
  use ThousandIsland.Handler

  alias PulseStream.Ingestion.Buffer
  alias PulseStream.Pipeline.Metrics

  @max_line_buffer_bytes 512 * 1024

  @impl ThousandIsland.Handler
  def handle_connection(_socket, _state) do
    Metrics.inc_tcp_conn()
    {:continue, %{partial: ""}}
  end

  @impl ThousandIsland.Handler
  def handle_data(data, _socket, %{partial: partial} = state) do
    combined = partial <> data

    # Guard against malicious clients sending unbounded data without newlines
    combined =
      if byte_size(combined) > @max_line_buffer_bytes do
        binary_part(combined, byte_size(combined) - @max_line_buffer_bytes, @max_line_buffer_bytes)
      else
        combined
      end

    parts = String.split(combined, "\n")
    {complete_lines, [trailing]} = Enum.split(parts, -1)

    non_empty =
      complete_lines
      |> Enum.map(&String.trim_trailing(&1, "\r"))
      |> Enum.reject(&(&1 == ""))
      |> Enum.map(&{:tcp, &1})

    if non_empty != [] do
      case Buffer.enqueue_batch(non_empty) do
        :ok ->
          :ok

        {:backpressure, fill_ratio} ->
          # Adaptive TCP flow-control yield proportional to buffer saturation
          Process.sleep(round(fill_ratio * 25))

        {:overloaded, _dropped} ->
          Process.sleep(40)
      end
    end

    {:continue, %{state | partial: trailing}}
  end

  @impl ThousandIsland.Handler
  def handle_close(_socket, _state) do
    Metrics.dec_tcp_conn()
    :ok
  end

  @impl ThousandIsland.Handler
  def handle_shutdown(_socket, _state) do
    Metrics.dec_tcp_conn()
    :ok
  end

  @impl ThousandIsland.Handler
  def handle_error(_reason, _socket, _state) do
    Metrics.dec_tcp_conn()
    :ok
  end
end
