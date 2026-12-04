defmodule PulseStream.Pipeline.S3Signer do
  @moduledoc """
  Minimal, dependency-free AWS Signature Version 4 request signer for S3 / SeaweedFS
  using Erlang's built-in `:crypto` HMAC-SHA256 primitives.
  """

  def sign_headers(method, url, payload, access_key, secret_key, region, extra_headers \\ []) do
    uri = URI.parse(url)
    host = host_header(uri)
    path = uri.path || "/"
    query = uri.query || ""

    now = DateTime.utc_now()
    amz_date = Calendar.strftime(now, "%Y%m%dT%H%M%SZ")
    date_stamp = Calendar.strftime(now, "%Y%m%d")
    payload_hash = sha256_hex(payload)

    base_headers =
      [
        {"host", host},
        {"x-amz-content-sha256", payload_hash},
        {"x-amz-date", amz_date}
        | Enum.map(extra_headers, fn {k, v} -> {String.downcase(k), v} end)
      ]
      |> Enum.sort_by(fn {k, _} -> k end)

    canonical_headers =
      base_headers
      |> Enum.map_join("", fn {k, v} -> "#{k}:#{String.trim(v)}\n" end)

    signed_headers = Enum.map_join(base_headers, ";", fn {k, _} -> k end)

    canonical_request =
      Enum.join(
        [
          String.upcase(to_string(method)),
          path,
          query,
          canonical_headers,
          signed_headers,
          payload_hash
        ],
        "\n"
      )

    credential_scope = "#{date_stamp}/#{region}/s3/aws4_request"

    string_to_sign =
      Enum.join(
        [
          "AWS4-HMAC-SHA256",
          amz_date,
          credential_scope,
          sha256_hex(canonical_request)
        ],
        "\n"
      )

    signing_key =
      ("AWS4" <> secret_key)
      |> hmac_sha256(date_stamp)
      |> hmac_sha256(region)
      |> hmac_sha256("s3")
      |> hmac_sha256("aws4_request")

    signature = signing_key |> hmac_sha256(string_to_sign) |> Base.encode16(case: :lower)

    authorization =
      "AWS4-HMAC-SHA256 Credential=#{access_key}/#{credential_scope}, SignedHeaders=#{signed_headers}, Signature=#{signature}"

    [{"authorization", authorization} | base_headers]
  end

  defp host_header(%URI{host: host, port: nil}), do: host
  defp host_header(%URI{host: host, port: 80, scheme: "http"}), do: host
  defp host_header(%URI{host: host, port: 443, scheme: "https"}), do: host
  defp host_header(%URI{host: host, port: port}), do: "#{host}:#{port}"

  defp sha256_hex(data) do
    :crypto.hash(:sha256, data) |> Base.encode16(case: :lower)
  end

  defp hmac_sha256(key, data) do
    :crypto.mac(:hmac, :sha256, key, data)
  end
end
