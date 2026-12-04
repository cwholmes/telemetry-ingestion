defmodule PulseStream.Ingestion.WsSocket do
  @moduledoc """
  `WebSock` handler running on Bandit (`WebSockAdapter`) for high-concurrency
  WebSocket log & telemetry ingestion at `/ws/ingest`.

  Supports single-line or newline-delimited multi-line text frames and sends
  lightweight JSON backpressure notices when the bounded GenStage buffer enters
  its high-watermark zone.
  """
  @behaviour WebSock

  alias PulseStream.Ingestion.Buffer
  alias PulseStream.Pipeline.Metrics

  @impl true
  def init(_opts) do
    Metrics.inc_ws_conn()
    {:ok, %{frames: 0}}
  end

  @impl true
  def handle_in({payload, [opcode: :text]}, state) do
    lines =
      payload
      |> String.split("\n", trim: true)
      |> Enum.map(&String.trim_trailing(&1, "\r"))
      |> Enum.reject(&(&1 == ""))
      |> Enum.map(&{:websocket, &1})

    case lines do
      [] ->
        {:ok, state}

      batch ->
        case Buffer.enqueue_batch(batch) do
          :ok ->
            {:ok, %{state | frames: state.frames + 1}}

          {:backpressure, fill_ratio} ->
            Process.sleep(round(fill_ratio * 20))
            notice = Jason.encode!(%{status: "backpressure", fill_ratio: fill_ratio})
            {:push, {:text, notice}, %{state | frames: state.frames + 1}}

          {:overloaded, dropped} ->
            notice = Jason.encode!(%{status: "overloaded", dropped: dropped})
            {:push, {:text, notice}, %{state | frames: state.frames + 1}}
        end
    end
  end

  def handle_in({payload, [opcode: :binary]}, state) do
    handle_in({payload, [opcode: :text]}, state)
  end

  @impl true
  def handle_info(_msg, state), do: {:ok, state}

  @impl true
  def terminate(_reason, _state) do
    Metrics.dec_ws_conn()
    :ok
  end
end
