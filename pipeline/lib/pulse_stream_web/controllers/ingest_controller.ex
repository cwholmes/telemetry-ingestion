defmodule PulseStreamWeb.IngestController do
  use PulseStreamWeb, :controller

  alias PulseStream.Ingestion.Buffer

  @doc """
  Accepts either:
  - JSON `{"lines": ["...", "..."]}`
  - Raw NDJSON / newline-delimited `text/plain` body
  """
  def ingest(conn, %{"lines" => lines}) when is_list(lines) do
    enqueue_and_respond(conn, Enum.map(lines, &{:http, to_string(&1)}))
  end

  def ingest(conn, params) when map_size(params) > 0 do
    line = Jason.encode!(params)
    enqueue_and_respond(conn, [{:http, line}])
  end

  def ingest(conn, _params) do
    {:ok, body, conn} = Plug.Conn.read_body(conn, length: 2_000_000)

    items =
      body
      |> String.split("\n", trim: true)
      |> Enum.map(&String.trim_trailing(&1, "\r"))
      |> Enum.reject(&(&1 == ""))
      |> Enum.map(&{:http, &1})

    enqueue_and_respond(conn, items)
  end

  defp enqueue_and_respond(conn, []) do
    json(conn, %{accepted: 0, status: "empty"})
  end

  defp enqueue_and_respond(conn, items) do
    case Buffer.enqueue_batch(items) do
      :ok ->
        json(conn, %{accepted: length(items), status: "ok", node: Atom.to_string(Node.self())})

      {:backpressure, fill_ratio} ->
        conn
        |> put_status(202)
        |> json(%{
          accepted: length(items),
          status: "backpressure",
          fill_ratio: fill_ratio,
          node: Atom.to_string(Node.self())
        })

      {:overloaded, dropped} ->
        conn
        |> put_status(429)
        |> json(%{
          accepted: length(items) - dropped,
          dropped: dropped,
          status: "overloaded",
          node: Atom.to_string(Node.self())
        })
    end
  end
end
