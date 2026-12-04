# PulseStream — Distributed Log & Telemetry Ingestion Pipeline

**PulseStream** is a self-hosted, Kubernetes-native alternative to Datadog/Vector built with an **Elixir/OTP control & distribution plane** and a **Rust compute & columnar storage engine (via Rustler NIFs)**, accompanied by a **Java Quarkus REST sample application** and a self-contained **Helm chart**.

---

## Architecture

```
                     ┌───────────────────────────────────────────┐
                     │     Java Quarkus Sample App (2 pods)      │
                     │  REST API + Scheduled Multi-Format Stream │
                     │  (JSON, Logfmt, Quarkus, Syslog + PII)    │
                     └──────────┬────────────────────┬───────────┘
                        TCP :9000              WS :4000/ws/ingest
                                │                    │
                                ▼                    ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                 PulseStream Elixir/OTP Cluster (3+ K8s pods)                 │
│                   Auto-clustered via libcluster (K8s DNS)                    │
│                                                                              │
│  ┌──────────────────────┐   ┌───────────────────────────┐                    │
│  │ ThousandIsland TCP   │   │ Bandit HTTP + WebSock     │                    │
│  │ (16k+ sockets/node)  │   │ (/ws/ingest, LiveView UI) │                    │
│  └──────────┬───────────┘   └─────────────┬─────────────┘                    │
│             └──────────────┬──────────────┘                                  │
│                            ▼                                                 │
│          ┌──────────────────────────────────────────┐                        │
│          │   PulseStream.Ingestion.Buffer           │  <-- Bounded GenStage  │
│          │   (Demand-driven, 75% backpressure,      │      OOM protection    │
│          │    TCP flow-control + safe load shedding)│                        │
│          └────────────────────┬─────────────────────┘                        │
│                               ▼                                              │
│          ┌──────────────────────────────────────────┐                        │
│          │   Broadway Pipeline                      │                        │
│          │   • Processors -> Rust NIF (DirtyCpu):   │                        │
│          │       zero-copy nom parse + Cow PII scrub│                        │
│          │   • Real-time PubSub + AnomalyDetector   │                        │
│          │   • Batchers -> Rust NIF (DirtyCpu):     │                        │
│          │       PSCL columnar + inverted index +   │                        │
│          │       Zstd compression (OwnedBinary)     │                        │
│          └──────────┬───────────────────────┬───────┘                        │
│                     │                       │                                │
│         Phoenix.PubSub (:pg)            AWS SigV4 PUT                        │
│                     ▼                       ▼                                │
│          ┌──────────────────┐     ┌──────────────────────┐                   │
│          │ Phoenix LiveView │     │ SeaweedFS S3 Bucket  │                   │
│          │ Real-Time UI     │     │ (.pscl.zst chunks)   │                   │
│          └──────────────────┘     └──────────────────────┘                   │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Engineering Highlights

### 1. Elixir Layer (Control Plane, Concurrency, Backpressure & Distribution)
- **High-Concurrency Ingestion**:
  - `ThousandIsland` (`PulseStream.Ingestion.TcpHandler`) accepts thousands of concurrent raw TCP newline-delimited streams on port `9000`.
  - `Bandit` + `WebSockAdapter` (`PulseStream.Ingestion.WsSocket`) accepts concurrent WebSocket log streams on `/ws/ingest` alongside HTTP bulk ingestion (`POST /api/v1/ingest`) and Phoenix LiveView.
- **Demand-Driven Backpressure (`GenStage` + `Broadway`)**:
  - `PulseStream.Ingestion.Buffer` is a strictly bounded `GenStage` producer.
  - When downstream sinks (e.g. SeaweedFS S3 or Zstd compression) slow down, Broadway pauses demand; at 75% queue fill, the buffer returns `{:backpressure, fill_ratio}` so TCP/WS handlers apply adaptive pacing (allowing OS TCP receive windows to apply natural flow control), and at 100% capacity excess frames are shed cleanly instead of OOM'ing the BEAM node.
- **Multi-Node Erlang Clustering & Distributed LiveView**:
  - `libcluster` with `Cluster.Strategy.Kubernetes.DNS` polls the headless Kubernetes Service (`pulse-stream-headless.<ns>.svc.cluster.local`) so pods form a full mesh automatically.
  - `Phoenix.PubSub` (`:pg`) distributes live log tails, cluster metrics, and sliding-window anomaly alerts across every pod in the cluster.

### 2. Rust Layer (`pipeline/native/pulse_native/`)
- **BEAM Dirty CPU Schedulers (`#[rustler::nif(schedule = "DirtyCpu")]`)**:
  - Normal BEAM schedulers depend on cooperative ~1ms reduction slices; executing heavy regex or Zstd work on normal schedulers starves socket I/O and cluster heartbeats (`net_ticktime`).
  - Offloading parsing, PII scrubbing, and Zstd compression to BEAM's **Dirty CPU** thread pool keeps the control plane soft real-time while passing compressed buffers back as zero-copy `OwnedBinary` refc binaries.
- **Zero-Copy Parsing & Zero-Allocation-When-Clean PII Redaction**:
  - `nom` combinators in `parser.rs` borrow `&str` slices directly from raw log lines for Syslog RFC5424/3164, Quarkus/Java logs, and Logfmt (plus structured JSON parsing).
  - `redactor.rs` uses fast-path byte guards + `Cow<'a, str>` to return `Cow::Borrowed` with zero heap allocation on clean lines, while scrubbing emails, SSNs, Luhn-validated credit cards, Bearer/JWT tokens, and cloud API keys.
- **Columnar Encoding, Inverted Indexing & Zstd Compression (`storage.rs`)**:
  - Encodes batches into `PSCL` v1 columnar layout (delta-encoded timestamps, dictionary-encoded services & hosts, packed severity/latency/status/PII columns, contiguous messages, plus a sorted inverted token index) compressed via Zstd (`zstd::bulk::compress`) before flushing `.pscl.zst` objects to SeaweedFS S3.

### 3. Java Quarkus Sample Application (`sample-app/`)
- Exposes a REST API (`/api/orders`, `/api/stats`, `/api/simulate/spike`, `/api/simulate/pii`, `/q/health`).
- Runs a background `@Scheduled` emitter continuously pushing JSON, Logfmt, Quarkus, and Syslog streams over persistent reconnecting **TCP** and **WebSocket** connections to PulseStream.

---

## Quickstart on Kubernetes (kind + Helm)

### Prerequisites
- Docker (e.g., Colima / Docker Desktop)
- `kubectl`, `helm`, and `kind` (or any Kubernetes cluster)

### One-Command Local Cluster Deployment
```bash
chmod +x scripts/kind-deploy.sh
./scripts/kind-deploy.sh
```
Or with Make:
```bash
make kind-deploy
```

### Explore the Running Stack
1. **Open the Phoenix LiveView Real-Time Dashboard:**
   ```bash
   kubectl -n pulse-stream port-forward svc/pulse-stream 4000:4000
   # Visit http://localhost:4000
   ```
2. **Verify Multi-Node Erlang Clustering (`libcluster`):**
   ```bash
   curl -s http://localhost:4000/api/v1/cluster | jq '{self, connected_peers, node_count, totals}'
   ```
3. **Trigger Anomaly Alerts & PII Redaction from the Quarkus Sample App:**
   ```bash
   kubectl -n pulse-stream port-forward svc/pulse-stream-sample-app 8080:8080
   curl -X POST "http://localhost:8080/api/simulate/spike?count=120&errorRate=0.5"
   curl -X POST "http://localhost:8080/api/simulate/pii?count=25"
   curl -X POST http://localhost:8080/api/orders \
     -H 'Content-Type: application/json' \
     -d '{"item":"edge-sensor","amount":249.00,"customerEmail":"ops@example.com"}'
   ```
4. **Browse Compressed Columnar Zstd Chunks in SeaweedFS Filer UI:**
   ```bash
   kubectl -n pulse-stream port-forward svc/pulse-stream-seaweedfs 8888:8888
   # Visit http://localhost:8888/buckets/pulse-stream-logs/chunks/
   ```

---

## Project Layout

```
├── pipeline/                  # Elixir/OTP + Phoenix LiveView + Rustler NIF
│   ├── native/pulse_native/   # Rust crate (nom parser, Cow PII redactor, PSCL columnar + Zstd)
│   ├── lib/pulse_stream/      # ThousandIsland TCP, WebSock WS, GenStage Buffer, Broadway, S3 Sink, AnomalyDetector
│   ├── lib/pulse_stream_web/  # Bandit Endpoint, LiveView Dashboard, Health/Prometheus/Ingest APIs
│   ├── test/                  # ExUnit + Rustler NIF + GenStage backpressure + LiveView tests
│   └── Dockerfile
├── sample-app/                # Java 21 Quarkus REST server & dual TCP/WS log emitter
│   ├── src/main/java/...
│   └── Dockerfile
├── helm/pulse-stream/         # Self-contained Helm chart (Pipeline cluster, Headless DNS, SeaweedFS S3, Quarkus app)
├── scripts/kind-deploy.sh     # End-to-end local kind build & Helm deployment script
└── Makefile
```
