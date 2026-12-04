defmodule PulseStream.Pipeline.StorageSink do
  @moduledoc """
  Flushes Rust-compressed columnar Zstd chunks (`.pscl.zst`) to S3 / SeaweedFS object
  storage using path-style AWS SigV4 PUT requests. Automatically ensures the target
  bucket exists on startup when S3 is enabled.
  """
  use GenServer
  require Logger

  alias PulseStream.Pipeline.{Metrics, S3Signer}

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    if s3_enabled?() do
      send(self(), :ensure_bucket)
    end

    {:ok, %{bucket_ready: false}}
  end

  @impl true
  def handle_info(:ensure_bucket, state) do
    case ensure_bucket() do
      :ok ->
        Logger.info("[StorageSink] Verified S3/SeaweedFS bucket #{s3_config().bucket}")
        {:noreply, %{state | bucket_ready: true}}

      {:error, reason} ->
        Logger.warning(
          "[StorageSink] S3/SeaweedFS bucket init pending (#{inspect(reason)}), retrying in 5s"
        )

        Process.send_after(self(), :ensure_bucket, 5_000)
        {:noreply, state}
    end
  end

  @doc """
  Uploads a compressed columnar chunk to S3/SeaweedFS (or records it locally if S3 is disabled),
  updates telemetry counters, and broadcasts chunk archival metadata across the cluster.
  """
  def flush_chunk(compressed_result) do
    now = DateTime.utc_now()
    date_prefix = Calendar.strftime(now, "%Y/%m/%d/%H")
    node_slug = Node.self() |> Atom.to_string() |> String.replace(~r/[^a-zA-Z0-9_-]/, "_")
    ts_ms = System.system_time(:millisecond)
    uniq = System.unique_integer([:positive])
    key = "chunks/#{date_prefix}/#{node_slug}-#{ts_ms}-#{uniq}.pscl.zst"

    storage_status =
      if s3_enabled?() do
        case put_object(key, compressed_result.payload) do
          :ok ->
            "s3://#{s3_config().bucket}/#{key}"

          {:error, reason} ->
            Logger.warning("[StorageSink] Failed S3 upload for #{key}: #{inspect(reason)}")
            "local-fallback (#{inspect(reason)})"
        end
      else
        "memory-only://#{key}"
      end

    chunk_meta = %{
      key: key,
      location: storage_status,
      node: Atom.to_string(Node.self()),
      row_count: compressed_result.row_count,
      raw_bytes: compressed_result.raw_bytes,
      compressed_bytes: compressed_result.compressed_bytes,
      compression_ratio: Float.round(compressed_result.compression_ratio, 2),
      index_terms: compressed_result.index_terms,
      flushed_at: DateTime.to_iso8601(now)
    }

    Metrics.record_chunk(chunk_meta)
    Phoenix.PubSub.broadcast(PulseStream.PubSub, "storage:chunks", {:chunk_flushed, chunk_meta})
    {:ok, chunk_meta}
  end

  defp ensure_bucket do
    cfg = s3_config()
    url = "#{String.trim_trailing(cfg.endpoint, "/")}/#{cfg.bucket}"
    headers = S3Signer.sign_headers(:put, url, "", cfg.access_key, cfg.secret_key, cfg.region)

    case Req.put(url, headers: headers, body: "", receive_timeout: 5_000, retry: false) do
      {:ok, %{status: status}} when status in [200, 204, 409] -> :ok
      {:ok, %{status: status, body: body}} -> {:error, {status, body}}
      {:error, err} -> {:error, err}
    end
  end

  defp put_object(key, payload) do
    cfg = s3_config()
    url = "#{String.trim_trailing(cfg.endpoint, "/")}/#{cfg.bucket}/#{key}"

    headers =
      S3Signer.sign_headers(
        :put,
        url,
        payload,
        cfg.access_key,
        cfg.secret_key,
        cfg.region,
        [{"content-type", "application/octet-stream"}]
      )

    case Req.put(url, headers: headers, body: payload, receive_timeout: 10_000, retry: false) do
      {:ok, %{status: status}} when status in [200, 201, 204] ->
        :ok

      {:ok, %{status: 404}} ->
        # Bucket may not exist yet if SeaweedFS just finished booting
        with :ok <- ensure_bucket(),
             {:ok, %{status: s}} when s in [200, 201, 204] <-
               Req.put(url, headers: headers, body: payload, receive_timeout: 10_000, retry: false) do
          :ok
        else
          other -> {:error, other}
        end

      {:ok, %{status: status, body: body}} ->
        {:error, {status, body}}

      {:error, err} ->
        {:error, err}
    end
  end

  defp s3_enabled?, do: Application.get_env(:pulse_stream, :s3_enabled, false)

  defp s3_config do
    %{
      endpoint: Application.get_env(:pulse_stream, :s3_endpoint, "http://seaweedfs:8333"),
      bucket: Application.get_env(:pulse_stream, :s3_bucket, "pulse-stream-logs"),
      region: Application.get_env(:pulse_stream, :s3_region, "us-east-1"),
      access_key: Application.get_env(:pulse_stream, :s3_access_key, "pulsestream"),
      secret_key: Application.get_env(:pulse_stream, :s3_secret_key, "pulsestream123")
    }
  end
end
