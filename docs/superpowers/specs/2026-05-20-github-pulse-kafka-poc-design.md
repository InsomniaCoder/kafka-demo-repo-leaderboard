# GitHub Pulse — Kafka Learning POC: Design Spec

**Date:** 2026-05-20
**Status:** Approved

---

## 1. Goal

Build a real-time GitHub activity leaderboard called **GitHub Pulse** that uses Apache Kafka (local Docker + Amazon MSK-ready) as its event backbone. The primary goal is learning: every architectural decision, Kafka config value, and metric is documented so the project itself serves as a reference.

Two repo groups are tracked:
- **CNCF / Kubernetes** (`cnc`)
- **AI / LLM** (`ai`)

---

## 2. Architecture

```
GitHub Events API
       │
       ▼
  ┌─────────────┐
  │  Producer   │  cmd/producer  :2112/metrics
  └──────┬──────┘
         │  Topic: github.events  (3 partitions, keyed by group)
         │  Topic: github.events.dlq  (dead letter queue)
         ▼
  ┌─────────────┐
  │  Consumer   │  cmd/consumer  :2113/metrics
  └──────┬──────┘
         │
         ▼
  ┌─────────────┐
  │   SQLite    │  Raw event log (append-only)
  └──────┬──────┘
         │
         ▼
  ┌─────────────┐
  │    API      │  cmd/api  :8080  :2114/metrics
  └─────────────┘
         │
         ▼
  Browser (leaderboard HTML, 30s refresh)

  ┌───────────────────────────────────────┐
  │  Docker Compose                       │
  │  zookeeper, kafka                     │
  │  kafka-jmx-exporter  :5556/metrics    │
  │  prometheus  :9090                    │
  │  grafana  :3000                       │
  │  producer, consumer, api              │
  └───────────────────────────────────────┘
```

### Topic design

| Topic | Partitions | Replication | Purpose |
|---|---|---|---|
| `github.events` | 3 | 1 (local) / 3 (MSK) | Main event stream |
| `github.events.dlq` | 1 | 1 (local) / 3 (MSK) | Failed / unparseable events |

**Message key:** `cnc` or `ai` — ensures all events for the same group always land on the same partition. This guarantees ordering within a group and is a core Kafka concept to observe.

**Message value:** Raw GitHub event JSON as returned by the API, no transformation.

---

## 3. Repository List

### CNCF / Kubernetes (`cnc`)
```yaml
- kubernetes/kubernetes
- helm/helm
- prometheus/prometheus
- argoproj/argo-cd
- cilium/cilium
- istio/istio
- open-telemetry/opentelemetry-collector
```

### AI / LLM (`ai`)
```yaml
- ollama/ollama
- ggerganov/llama.cpp
- vllm-project/vllm
- langchain-ai/langchain
- huggingface/transformers
- microsoft/autogen
- run-llama/llama_index
```

These can be edited in `config.yaml` without changing code.

---

## 4. Components

### 4.1 Producer (`cmd/producer`)

Responsibilities:
- Poll `GET /repos/{owner}/{repo}/events` for every configured repo on a ticker (default 60s)
- Deduplicate before publishing: load last seen event ID per repo from `producer_state` table in SQLite, filter out already-seen events, publish only new ones, then persist the new `last_event_id` back
- Publish each event as a Kafka message: key = group, value = raw event JSON
- On publish failure: retry with exponential backoff (3 attempts), then route to DLQ
- Expose Prometheus metrics on `:2112/metrics`

**Why persist deduplication state in SQLite (not memory):** An in-memory map is lost on restart, causing the producer to re-publish all recently seen events on every restart. Kafka should only receive genuinely new events — it is an ordered log, not a deduplication system.

Key Prometheus metrics exposed:
- `github_pulse_producer_events_published_total` (counter, labels: repo, group)
- `github_pulse_producer_publish_errors_total` (counter, labels: repo)
- `github_pulse_producer_github_poll_duration_seconds` (histogram)
- `github_pulse_producer_dlq_events_total` (counter)

### 4.2 Consumer (`cmd/consumer`)

Responsibilities:
- Consume from `github.events` as consumer group `github-pulse`
- Deserialize JSON, write raw event row to SQLite
- Commit Kafka offset only after successful SQLite write (at-least-once delivery)
- Expose Prometheus metrics on `:2113/metrics`

SQLite schema:
```sql
-- Written by the consumer: append-only event log
CREATE TABLE events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    repo        TEXT NOT NULL,
    group_name  TEXT NOT NULL,
    event_type  TEXT NOT NULL,
    actor       TEXT,
    payload     TEXT,       -- raw JSON blob
    created_at  DATETIME NOT NULL,
    ingested_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- Written by the producer: one row per repo, updated after each poll cycle
-- Survives restarts so the producer never re-publishes already-seen events
CREATE TABLE producer_state (
    repo          TEXT PRIMARY KEY,
    last_event_id TEXT NOT NULL,
    updated_at    DATETIME DEFAULT CURRENT_TIMESTAMP
);
```

Key Prometheus metrics exposed:
- `github_pulse_consumer_events_processed_total` (counter, labels: repo, group, event_type)
- `github_pulse_consumer_processing_errors_total` (counter)
- `github_pulse_consumer_lag` (gauge, labels: partition) — **most important metric**
- `github_pulse_consumer_offset_commits_total` (counter)
- `github_pulse_consumer_rebalances_total` (counter)

### 4.3 API (`cmd/api`)

Responsibilities:
- Query SQLite at request time and return ranked leaderboard JSON
- Serve a minimal HTML leaderboard page with 30s meta-refresh
- Expose Prometheus metrics on `:2114/metrics`

Endpoints:
```
GET /leaderboard?group=cnc|ai|all&rank_by=stars|forks|prs|releases|comments|activity
GET /                          — HTML dashboard
GET /metrics                   — Prometheus metrics
```

`rank_by` values and their SQL meaning:
| Value | SQL aggregation |
|---|---|
| `stars` | COUNT where event_type = 'WatchEvent' |
| `forks` | COUNT where event_type = 'ForkEvent' |
| `prs` | COUNT where event_type = 'PullRequestEvent' |
| `releases` | COUNT where event_type = 'ReleaseEvent' |
| `comments` | COUNT where event_type = 'IssueCommentEvent' |
| `activity` | COUNT(*) — total event count |

---

## 5. Configuration (`config.yaml`)

Every Kafka setting is documented inline. The full annotated config:

```yaml
kafka:
  # Bootstrap servers — the initial broker(s) the client connects to.
  # For local Docker: localhost:9092
  # For MSK: your-cluster.kafka.region.amazonaws.com:9092 (plaintext)
  #          or port 9094 (TLS) / 9096 (SASL_SSL)
  brokers: "localhost:9092"

  # SASL authentication — required for MSK with IAM auth.
  # Set to true and provide credentials when connecting to MSK.
  sasl_enabled: false
  sasl_username: ""
  sasl_password: ""

  producer:
    # acks controls durability of writes.
    # "0" = fire and forget (fastest, can lose data)
    # "1" = leader acknowledges (default, good balance)
    # "all" = all in-sync replicas acknowledge (safest, slowest)
    # Use "all" in production on MSK.
    acks: "1"

    # How many times to retry a failed produce request before giving up.
    # Retries are spaced with retry.backoff.ms.
    retries: 3

    # Milliseconds to wait before retrying a failed request.
    retry_backoff_ms: 100

    # Maximum time (ms) to wait before sending a batch even if not full.
    # Higher = better throughput, higher latency. Lower = lower latency, smaller batches.
    linger_ms: 5

    # Maximum size of a batch of messages sent together (bytes).
    # Larger batches = better compression and throughput.
    batch_size: 16384

    # Enables message compression. Options: none, gzip, snappy, lz4, zstd.
    # snappy is a good default — fast with reasonable compression ratio.
    compression_type: "snappy"

  consumer:
    # Consumer group ID. All consumers sharing the same group ID
    # collaborate to consume a topic — each partition is assigned to
    # exactly one consumer in the group. This is Kafka's horizontal scaling model.
    group_id: "github-pulse"

    # What to do when a consumer joins a group and has no committed offset.
    # "earliest" = start from the beginning of the topic (replay all history)
    # "latest"   = start from now (skip historical messages)
    # Use "earliest" while learning so you can replay events.
    auto_offset_reset: "earliest"

    # Whether Kafka automatically commits offsets in the background.
    # Set to FALSE — we commit manually after a successful SQLite write.
    # This gives us at-least-once delivery: if the consumer crashes between
    # consuming and writing, the message will be reprocessed on restart.
    # If set to TRUE, you risk at-most-once: offset committed before write = data loss on crash.
    enable_auto_commit: false

    # How often (ms) the consumer sends a heartbeat to the broker
    # to signal it is alive. If no heartbeat arrives within session.timeout.ms,
    # the broker considers the consumer dead and triggers a rebalance.
    heartbeat_interval_ms: 3000

    # If the broker receives no heartbeat within this window, the consumer
    # is considered dead. Must be > heartbeat_interval_ms.
    session_timeout_ms: 30000

    # Maximum time between poll() calls before the consumer is considered stuck.
    # If your processing takes longer than this, increase it.
    # Too low = unnecessary rebalances. Too high = slow failure detection.
    max_poll_interval_ms: 300000

    # Maximum number of records returned in a single poll() call.
    # Lower = more frequent commits and lower memory use. Higher = better throughput.
    max_poll_records: 500

  topics:
    main: "github.events"
    dlq: "github.events.dlq"

    # Number of partitions for the main topic.
    # Partitions = unit of parallelism in Kafka.
    # 3 partitions means up to 3 consumers in a group can process in parallel.
    # You cannot reduce partitions after creation without recreating the topic.
    partitions: 3

    # How many broker replicas hold a copy of each partition.
    # 1 for local (only one broker). Use 3 for MSK (survives broker failure).
    replication_factor: 1

github:
  # Personal access token. Without it: 60 requests/hour (unauthenticated).
  # With it: 5000 requests/hour. Create at github.com/settings/tokens (no scopes needed for public repos).
  token: ""

  # How often (seconds) to poll the GitHub Events API per repo.
  # GitHub's Events API only retains ~300 events per repo, so polling too slowly
  # may cause you to miss events on very active repos.
  poll_interval_seconds: 60

  # Repo groups. Add or remove repos here freely.
  groups:
    cnc:
      - kubernetes/kubernetes
      - helm/helm
      - prometheus/prometheus
      - argoproj/argo-cd
      - cilium/cilium
      - istio/istio
      - open-telemetry/opentelemetry-collector
    ai:
      - ollama/ollama
      - ggerganov/llama.cpp
      - vllm-project/vllm
      - langchain-ai/langchain
      - huggingface/transformers
      - microsoft/autogen
      - run-llama/llama_index

api:
  port: 8080
  # How often the HTML dashboard auto-refreshes (seconds).
  refresh_interval_seconds: 30

monitoring:
  producer_metrics_port: 2112
  consumer_metrics_port: 2113
  api_metrics_port: 2114
```

---

## 6. Monitoring

### 6.1 What Gets Monitored and Why

#### Broker Health (via JMX Exporter → Prometheus)

| Metric | What it means | Healthy value |
|---|---|---|
| `kafka_server_ReplicaManager_UnderReplicatedPartitions` | Partitions where replica is behind leader — data at risk | 0 |
| `kafka_controller_KafkaController_ActiveControllerCount` | Exactly one broker must be the active controller | 1 |
| `kafka_server_ReplicaManager_OfflinePartitionsCount` | Partitions with no leader — reads/writes impossible | 0 |
| `kafka_server_BrokerTopicMetrics_BytesInPerSec` | Inbound throughput | Non-zero when producing |
| `kafka_server_BrokerTopicMetrics_BytesOutPerSec` | Outbound throughput | Non-zero when consuming |
| `kafka_server_KafkaRequestHandlerPool_RequestHandlerAvgIdlePercent` | Thread pool saturation | > 0.2 |

#### Producer Health (custom metrics in `cmd/producer`)

| Metric | What it means |
|---|---|
| `github_pulse_producer_events_published_total` | Total events successfully published |
| `github_pulse_producer_publish_errors_total` | Failed publishes — should stay 0 |
| `github_pulse_producer_github_poll_duration_seconds` | How long GitHub API calls take |
| `github_pulse_producer_dlq_events_total` | Events routed to DLQ — investigate if non-zero |

#### Consumer Health (custom metrics in `cmd/consumer`)

| Metric | What it means | Why it matters |
|---|---|---|
| `github_pulse_consumer_lag` | **The #1 Kafka consumer metric.** Difference between latest offset and last committed offset per partition. | A growing lag means the consumer is falling behind the producer. Could mean: processing too slow, consumer crashed, or rebalancing. |
| `github_pulse_consumer_events_processed_total` | Total events written to SQLite | Should grow in line with producer's published total |
| `github_pulse_consumer_processing_errors_total` | Failed SQLite writes | Should be 0 |
| `github_pulse_consumer_offset_commits_total` | Successful offset commits | Stalled = consumer is stuck |
| `github_pulse_consumer_rebalances_total` | Consumer group rebalances | Frequent rebalances indicate instability |

### 6.2 Grafana Dashboard Panels (pre-provisioned)

The Grafana dashboard (`grafana/dashboards/github-pulse.json`) will include:

1. **Broker overview** — UnderReplicatedPartitions, ActiveControllerCount, OfflinePartitions (traffic lights)
2. **Throughput** — BytesInPerSec + BytesOutPerSec over time
3. **Consumer lag per partition** — time-series, most important panel
4. **Producer publish rate vs error rate** — side by side
5. **GitHub API poll duration** — histogram
6. **Events processed per event type** — breakdown by WatchEvent, ForkEvent, PullRequestEvent, etc.
7. **DLQ depth** — should always be 0

### 6.3 Stack Ports

| Service | Port |
|---|---|
| Kafka broker | 9092 |
| JMX Exporter | 5556 |
| Prometheus | 9090 |
| Grafana | 3000 |
| Producer metrics | 2112 |
| Consumer metrics | 2113 |
| API + API metrics | 8080 / 2114 |

---

## 7. Project Structure

```
kafka/
├── cmd/
│   ├── producer/
│   │   └── main.go
│   ├── consumer/
│   │   └── main.go
│   └── api/
│       └── main.go
├── internal/
│   ├── config/         # config loading (yaml + env override)
│   ├── github/         # GitHub Events API client
│   ├── kafka/          # shared producer/consumer helpers
│   ├── store/          # SQLite read/write
│   └── metrics/        # shared Prometheus registry helpers
├── docker/
│   ├── jmx-exporter/
│   │   └── kafka-jmx.yaml   # JMX exporter config
│   └── grafana/
│       ├── provisioning/
│       └── dashboards/
│           └── github-pulse.json
├── config.yaml
├── docker-compose.yml
├── go.mod
└── docs/
    └── superpowers/
        └── specs/
            └── 2026-05-20-github-pulse-kafka-poc-design.md
```

---

## 8. Local Setup Flow

```bash
# 1. Start infrastructure
docker compose up -d zookeeper kafka prometheus grafana

# 2. Create topics (once)
docker compose exec kafka kafka-topics.sh \
  --create --topic github.events --partitions 3 --replication-factor 1 \
  --bootstrap-server localhost:9092

docker compose exec kafka kafka-topics.sh \
  --create --topic github.events.dlq --partitions 1 --replication-factor 1 \
  --bootstrap-server localhost:9092

# 3. Run services
go run ./cmd/producer
go run ./cmd/consumer
go run ./cmd/api

# 4. Open
# Leaderboard:  http://localhost:8080
# Grafana:      http://localhost:3000  (admin/admin)
# Prometheus:   http://localhost:9090
```

---

## 9. MSK Migration (when ready)

To point at Amazon MSK, change only `config.yaml`:
```yaml
kafka:
  brokers: "your-msk-bootstrap-servers:9092"
  sasl_enabled: true
  sasl_username: "..."
  sasl_password: "..."
```

No code changes required. On MSK, broker metrics come from CloudWatch instead of JMX exporter — a separate optional phase.

---

## 10. Key Kafka Concepts Demonstrated

| Concept | Where you'll see it |
|---|---|
| Partitioning by key | All `cnc` events always go to the same partition |
| Consumer groups | Restart consumer with different `group_id` — it starts from scratch |
| At-least-once delivery | Kill consumer mid-batch, restart — events reprocessed |
| Consumer lag | Stop consumer, let producer run — watch lag grow in Grafana |
| Rebalancing | Start a second consumer instance — watch partitions redistribute |
| Dead letter queue | Introduce a bad message — watch it route to DLQ |
| Offset reset | Change `auto_offset_reset` to `earliest` — replay all history |
