import Config

if config_env() == :prod do
  http_port = String.to_integer(System.get_env("PORT", "4000"))
  tcp_port = String.to_integer(System.get_env("TCP_INGEST_PORT", "9000"))
  host = System.get_env("PHX_HOST", "localhost")

  secret_key_base =
    System.get_env("SECRET_KEY_BASE") ||
      "prod_fallback_secret_key_base_change_in_helm_values_0123456789abcdef0123456789"

  config :pulse_stream, PulseStreamWeb.Endpoint,
    url: [host: host, port: http_port],
    http: [
      ip: {0, 0, 0, 0},
      port: http_port,
      thousand_island_options: [
        num_acceptors: String.to_integer(System.get_env("HTTP_ACCEPTORS", "32")),
        num_connections: String.to_integer(System.get_env("HTTP_MAX_CONNECTIONS", "16384"))
      ]
    ],
    secret_key_base: secret_key_base,
    check_origin: false,
    server: true

  config :pulse_stream,
    tcp_port: tcp_port,
    tcp_enabled: System.get_env("TCP_INGEST_ENABLED", "true") == "true",
    max_buffer_size: String.to_integer(System.get_env("MAX_BUFFER_SIZE", "10000")),
    broadway_processors:
      String.to_integer(
        System.get_env("BROADWAY_PROCESSORS", Integer.to_string(System.schedulers_online()))
      ),
    broadway_batchers: String.to_integer(System.get_env("BROADWAY_BATCHERS", "2")),
    broadway_batch_size: String.to_integer(System.get_env("BROADWAY_BATCH_SIZE", "250")),
    broadway_batch_timeout: String.to_integer(System.get_env("BROADWAY_BATCH_TIMEOUT_MS", "3000")),
    zstd_level: String.to_integer(System.get_env("ZSTD_LEVEL", "3")),
    s3_enabled: System.get_env("S3_ENABLED", "true") == "true",
    s3_endpoint: System.get_env("S3_ENDPOINT", "http://seaweedfs:8333"),
    s3_bucket: System.get_env("S3_BUCKET", "pulse-stream-logs"),
    s3_region: System.get_env("S3_REGION", "us-east-1"),
    s3_access_key: System.get_env("S3_ACCESS_KEY", "pulsestream"),
    s3_secret_key: System.get_env("S3_SECRET_KEY", "pulsestream123")

  # libcluster Kubernetes DNS auto-clustering via Headless Service
  case System.get_env("CLUSTER_DNS_QUERY") do
    nil ->
      :ok

    "" ->
      :ok

    dns_query ->
      app_name = System.get_env("CLUSTER_APP_NAME", "pulse_stream")

      config :libcluster,
        topologies: [
          k8s_dns: [
            strategy: Cluster.Strategy.Kubernetes.DNS,
            config: [
              service: dns_query,
              application_name: app_name,
              polling_interval: 3_000
            ]
          ]
        ]
  end
end
