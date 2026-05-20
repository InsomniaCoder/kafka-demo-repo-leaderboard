# GitHub Pulse — Kafka Learning POC: Design Spec

**Date:** 2026-05-20
**Status:** Approved

---

## 1. Goal

Build a real-time GitHub activity leaderboard called **GitHub Pulse** that uses Amazon MSK (Managed Streaming for Apache Kafka) as its event backbone. The primary goal is learning: every architectural decision, Kafka config value, and metric is documented so the project itself serves as a reference.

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
         │  MSK Topic: github.events  (3 partitions, keyed by group)
         │  MSK Topic: github.events.dlq  (dead letter queue)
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
  │  Docker Compose (app services only)   │
  │  producer, consumer, api              │
  │  prometheus  :9090                    │
  │  grafana     :3000                    │
  └───────────────────────────────────────┘

  ┌───────────────────────────────────────┐
  │  Amazon MSK (external, managed)       │
  │  Broker metrics → CloudWatch          │
  │  Consumer lag  → CloudWatch           │
  └───────────────────────────────────────┘
```

### Topic Design

| Topic | Partitions | Replication | Purpose |
|---|---|---|---|
| `github.events` | 3 | 3 | Main event stream |
| `github.events.dlq` | 1 | 3 | Failed / unparseable events |

**Replication factor 3** — standard for MSK. Each partition has 3 copies spread across availability zones. The cluster can lose one broker and remain fully operational.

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

**Why persist deduplication state in SQLite (not memory):** An in-memory map is lost on restart, causing the producer to re-publish all recently seen events. Kafka should only receive genuinely new events — it is an ordered log, not a deduplication system.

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
  # Bootstrap servers — the initial broker addresses the client connects to
  # to discover the full cluster topology.
  # MSK provides this as a "Bootstrap servers" string in the cluster console.
  # Format: broker1:9092,broker2:9092,broker3:9092
  # Port 9092 = plaintext, 9094 = TLS, 9096 = SASL_SSL (IAM auth)
  brokers: "your-msk-bootstrap-servers:9092"

  # SASL authentication — required when MSK is configured with IAM auth (recommended).
  # Set sasl_enabled: true and provide credentials when using SASL_SSL.
  sasl_enabled: false
  sasl_username: ""
  sasl_password: ""

  producer:
    # acks controls how many broker acknowledgements are required before
    # a produce request is considered successful.
    #
    # "0" = fire and forget — producer does not wait for any ack.
    #       Fastest, but messages can be lost if the broker crashes before writing.
    #
    # "1" = leader ack — the partition leader writes the message and responds.
    #       Good balance for non-critical data. Risk: message lost if leader crashes
    #       before followers replicate.
    #
    # "all" (or "-1") = all in-sync replicas (ISR) must acknowledge.
    #       Safest — a message is not considered written until all ISR replicas
    #       have it. Survives broker failure. Slightly higher latency.
    #       Use "all" in production on MSK.
    acks: "all"

    # How many times to retry a failed produce request before giving up.
    # Retries happen automatically for transient errors (leader election, network blip).
    # Retries are spaced with retry_backoff_ms.
    retries: 3

    # Milliseconds to wait before retrying a failed request.
    retry_backoff_ms: 100

    # Maximum time (ms) to wait before sending a batch even if it is not full.
    # Higher = better throughput at the cost of slightly higher latency.
    # Lower = lower latency but smaller, less efficient batches.
    # 5ms is a good default for low-volume producers like this one.
    linger_ms: 5

    # Maximum size of a single batch of messages sent in one request (bytes).
    # Larger batches = better compression ratio and higher throughput.
    # If a single message exceeds this, it is sent immediately regardless.
    batch_size: 16384

    # Enables message compression on the producer side.
    # The broker stores compressed data; the consumer decompresses transparently.
    # Options: none, gzip, snappy, lz4, zstd
    # snappy: fast compression/decompression, moderate ratio — good default.
    # zstd: best compression ratio, slightly more CPU — good for high-volume topics.
    compression_type: "snappy"

  consumer:
    # Consumer group ID. All consumers sharing the same group ID collaborate
    # to consume a topic — each partition is assigned to exactly one consumer
    # in the group at a time. This is Kafka's horizontal scaling model.
    #
    # Experiment: run two instances of cmd/consumer with the same group_id.
    # You will see partitions redistribute (rebalance) automatically.
    # Each instance then owns a subset of the 3 partitions.
    group_id: "github-pulse"

    # What to do when a consumer joins a group and has no committed offset
    # (i.e., first time this group_id has ever consumed this topic, or the
    # offset was deleted due to retention expiry).
    #
    # "earliest" = start from the very first available message in the topic.
    #              Use this while learning — lets you replay the full event history.
    #
    # "latest"   = start from the latest offset (skip historical messages).
    #              Use in production when you only care about new events.
    auto_offset_reset: "earliest"

    # Whether Kafka automatically commits offsets in the background on a timer.
    #
    # Set to FALSE here — we commit manually after a successful SQLite write.
    # This gives us at-least-once delivery semantics:
    #   - If the consumer crashes after consuming but before writing to SQLite,
    #     the offset has not been committed, so the message will be reprocessed
    #     on restart. You may write the same event twice — handle with idempotency.
    #
    # If set to TRUE (auto commit):
    #   - Offsets are committed on a timer regardless of whether processing succeeded.
    #   - Risk: the offset is committed, process crashes before writing to SQLite
    #     → that message is lost forever (at-most-once delivery).
    #
    # Rule of thumb: always use manual commit + idempotent consumers in production.
    enable_auto_commit: false

    # How often (ms) the consumer sends a heartbeat to the broker coordinator
    # to signal it is still alive and part of the group.
    # Must be significantly less than session_timeout_ms.
    heartbeat_interval_ms: 3000

    # If the broker receives no heartbeat from a consumer within this window,
    # it considers that consumer dead and triggers a group rebalance to
    # redistribute its partitions to other consumers.
    # Must be > heartbeat_interval_ms. Typical range: 10s–45s.
    session_timeout_ms: 30000

    # Maximum time allowed between two consecutive poll() calls.
    # If your message processing takes longer than this (e.g., a slow SQLite write
    # or an external API call), the broker assumes the consumer is stuck and
    # triggers a rebalance even if heartbeats are still arriving.
    # Too low = unnecessary rebalances. Too high = slow detection of truly stuck consumers.
    max_poll_interval_ms: 300000

    # Maximum number of records returned in a single poll() call.
    # Lower = smaller memory footprint, more frequent offset commits.
    # Higher = better throughput on high-volume topics.
    max_poll_records: 500

  topics:
    main: "github.events"
    dlq: "github.events.dlq"

    # Number of partitions for the main topic.
    # Partitions are the unit of parallelism in Kafka:
    #   - A topic with 3 partitions can be consumed by up to 3 consumers in parallel.
    #   - Adding a 4th consumer would leave it idle (no partition to own).
    #   - You can increase partitions later, but you cannot decrease them without
    #     deleting and recreating the topic (which loses all data).
    # Rule of thumb: set partitions to the maximum number of consumers you expect.
    partitions: 3

    # How many broker replicas hold a copy of each partition.
    # With replication_factor: 3 on a 3-broker MSK cluster, each partition has
    # one leader (handles reads/writes) and two followers (replicate from leader).
    # The cluster can lose one broker entirely and remain fully operational.
    # Never set this lower than 3 in production on MSK.
    replication_factor: 3

github:
  # Personal access token. Without it: 60 requests/hour (unauthenticated).
  # With it: 5000 requests/hour. Create at github.com/settings/tokens
  # (no scopes needed — public repo access is unauthenticated by default).
  token: ""

  # How often (seconds) to poll the GitHub Events API per repo.
  # GitHub's Events API retains ~300 recent events per repo and sets a
  # X-Poll-Interval response header (usually 60s) as the minimum recommended
  # interval. Polling faster risks rate limiting.
  poll_interval_seconds: 60

  # Repo groups. Add or remove repos here freely — no code changes needed.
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

Metrics come from two sources:
- **Amazon MSK → CloudWatch** — broker-level health and throughput, managed by AWS
- **Our Go services → Prometheus** — application-level producer, consumer, and API metrics

Grafana connects to **both** as separate datasources: CloudWatch (for MSK) and Prometheus (for app services).

---

### 6.1 Amazon MSK CloudWatch Metrics

MSK organizes CloudWatch metrics into monitoring tiers. You enable the tier per cluster in the MSK console under **Monitoring**. Higher tiers cost more but give finer-grained data.

#### Tier 1: Default Monitoring (always on, no extra cost)

These are available immediately with no configuration.

| Metric name | Dimension | What it means | Healthy value |
|---|---|---|---|
| `ActiveControllerCount` | Cluster | Exactly one broker in the cluster acts as the controller at any time. The controller handles leader elections when brokers fail. If this is 0, no controller exists — the cluster cannot recover from failures. If > 1, there is a split-brain. | Must be exactly **1** |
| `UnderReplicatedPartitions` | Cluster | Number of partitions where one or more replicas are lagging behind the leader. This means not all replicas have the latest data. Causes: a broker is down, too slow, or network issues. If a leader fails while partitions are under-replicated, data can be lost. | **0** |
| `OfflinePartitionsCount` | Cluster | Number of partitions with no active leader. No reads or writes are possible for these partitions. Causes: all replicas for the partition are offline simultaneously. | **0** |
| `BytesInPerSec` | Broker | Bytes received by the broker from producers per second. Useful for understanding overall ingest rate. | Non-zero when producing |
| `BytesOutPerSec` | Broker | Bytes sent by the broker to consumers per second. | Non-zero when consuming |
| `MessagesInPerSec` | Broker | Number of messages received per second. Complements BytesInPerSec — a spike here with flat BytesInPerSec means smaller messages. | Non-zero when producing |
| `KafkaDataLogsDiskUsed` | Broker | Percentage of disk used for Kafka data logs. MSK does not auto-expand disk by default — if this hits 100%, the broker stops accepting writes. | Below **85%** |
| `CpuUser` | Broker | Percentage of CPU used by Kafka broker process. Sustained high values mean the broker is saturated. | Below **60%** |
| `CpuSystem` | Broker | Percentage of CPU used by the OS on the broker host. | Below **20%** |
| `MemoryUsed` | Broker | Bytes of memory used on the broker host. | Below **85%** of total |

#### Tier 2: Enhanced Broker-Level Monitoring (extra cost)

Enable under MSK console → Monitoring → **Enhanced broker-level monitoring**.

Adds per-topic breakdowns and thread pool metrics that are critical for diagnosing performance problems.

| Metric name | Dimension | What it means | Healthy value |
|---|---|---|---|
| `BytesInPerSec` | Broker + Topic | Same as default BytesInPerSec but broken down by topic. Lets you identify which topic is driving ingest. | — |
| `BytesOutPerSec` | Broker + Topic | Same as above, broken down by topic. | — |
| `MessagesInPerSec` | Broker + Topic | Message rate broken down by topic. | — |
| `RequestHandlerAvgIdlePercent` | Broker | Percentage of time the request handler thread pool is idle. This pool processes all client requests (produce, fetch, metadata). If idle % drops low, the broker is CPU-saturated and will start queuing requests, causing latency spikes. | Above **0.20 (20%)** |
| `NetworkProcessorAvgIdlePercent` | Broker | Percentage of time network processor threads are idle. These handle socket connections. Low value = too many concurrent connections or high request rate overwhelming the network layer. | Above **0.30 (30%)** |
| `ProduceTotalTimeMsMean` | Broker | Mean end-to-end time (ms) for a produce request from receipt to response. Includes queuing + write + replication time. | Track baseline, alert on spikes |
| `FetchConsumerTotalTimeMsMean` | Broker | Mean time (ms) for a consumer fetch request. | Track baseline, alert on spikes |

#### Tier 3: Enhanced Topic-Level Monitoring (extra cost)

Enable under MSK console → Monitoring → **Enhanced topic-level monitoring**.

Adds the same metrics as Tier 2 but with per-partition granularity. Useful when diagnosing hot partitions (one partition receiving disproportionately more data than others).

| Metric name | Dimension | What it means |
|---|---|---|
| `BytesInPerSec` | Broker + Topic + Partition | Identifies hot partitions — useful if you see high load but unclear which partition is the cause |
| `BytesOutPerSec` | Broker + Topic + Partition | Same, for consumer fetch |

---

### 6.2 Consumer Lag on MSK — Requires Manual Enablement

Consumer lag is **not available by default on MSK**. You must explicitly enable it:

> MSK Console → Your cluster → **Properties** → **Consumer group monitoring** → Enable

Once enabled, MSK exposes two CloudWatch metrics per consumer group per topic partition:

| Metric name | What it means | Healthy value |
|---|---|---|
| `OffsetLag` | **The #1 Kafka consumer metric.** The difference between the latest message offset in a partition and the last committed offset by the consumer group. Tells you how far behind the consumer is. A lag of 0 means the consumer is caught up. A continuously growing lag means the consumer is processing slower than the producer is publishing — investigate processing bottlenecks or scale out consumers. | **0 or near-zero**, never growing |
| `EstimatedTimeLag` | Same as OffsetLag but expressed as estimated time rather than message count. Useful when messages arrive at irregular intervals (as in this POC — bursts every 60s). | Corresponds to roughly one poll interval when caught up |

**Dimension keys for consumer lag metrics:**
- `ConsumerGroup` = `github-pulse`
- `Topic` = `github.events`
- `Partition` = `0`, `1`, `2`

**Why this matters for the POC:** Stop the consumer process, let the producer run for a few poll cycles, then restart the consumer. Watch `OffsetLag` grow in Grafana while the consumer is stopped, then drain back to 0 as it catches up. This is the clearest demonstration of Kafka's decoupled producer/consumer model.

---

### 6.3 Application Metrics (Prometheus — from our Go services)

These are custom metrics we define and expose. MSK has no visibility into these — they are client-side.

#### Producer (`cmd/producer` → `:2112/metrics`)

| Metric | Type | Labels | What it means |
|---|---|---|---|
| `github_pulse_producer_events_published_total` | Counter | repo, group | Total events successfully written to Kafka |
| `github_pulse_producer_publish_errors_total` | Counter | repo | Failed Kafka writes — should be 0; non-zero means check MSK connectivity or acks config |
| `github_pulse_producer_github_poll_duration_seconds` | Histogram | repo | How long each GitHub API call takes — spikes indicate GitHub rate limiting |
| `github_pulse_producer_dlq_events_total` | Counter | repo | Events routed to DLQ after 3 failed retries — investigate if non-zero |
| `github_pulse_producer_new_events_per_poll` | Histogram | repo, group | How many new events were found per poll cycle — gives a sense of repo activity |

#### Consumer (`cmd/consumer` → `:2113/metrics`)

| Metric | Type | Labels | What it means |
|---|---|---|---|
| `github_pulse_consumer_events_processed_total` | Counter | repo, group, event_type | Total events written to SQLite — should track producer's published total |
| `github_pulse_consumer_processing_errors_total` | Counter | — | SQLite write failures — should be 0 |
| `github_pulse_consumer_lag` | Gauge | partition | Consumer lag tracked client-side (complements MSK CloudWatch OffsetLag) |
| `github_pulse_consumer_offset_commits_total` | Counter | partition | Successful manual offset commits — stalled value means consumer is stuck |
| `github_pulse_consumer_rebalances_total` | Counter | — | Consumer group rebalances — frequent rebalances indicate instability |
| `github_pulse_consumer_batch_process_duration_seconds` | Histogram | — | Time to process a batch of messages — if this grows, SQLite is the bottleneck |

#### API (`cmd/api` → `:2114/metrics`)

| Metric | Type | Labels | What it means |
|---|---|---|---|
| `github_pulse_api_requests_total` | Counter | endpoint, status_code | Total HTTP requests — useful to see if the leaderboard is being served |
| `github_pulse_api_request_duration_seconds` | Histogram | endpoint | How long leaderboard queries take — if slow, SQLite query needs an index |
| `github_pulse_api_events_in_store_total` | Gauge | group | Total raw events in SQLite — grows over time as events are consumed |

---

### 6.4 Grafana Setup

Grafana connects to two datasources:

1. **Prometheus** (for app metrics) — `http://prometheus:9090`
2. **CloudWatch** (for MSK broker metrics) — requires AWS credentials configured via environment variables or IAM role

Pre-provisioned dashboard panels:

| Panel | Source | What to watch |
|---|---|---|
| Broker health traffic lights | CloudWatch | `ActiveControllerCount`, `UnderReplicatedPartitions`, `OfflinePartitionsCount` |
| Broker throughput | CloudWatch | `BytesInPerSec` + `BytesOutPerSec` over time |
| Broker disk & CPU | CloudWatch | `KafkaDataLogsDiskUsed`, `CpuUser` |
| **Consumer lag per partition** | CloudWatch | `OffsetLag` — most important panel |
| Producer publish rate | Prometheus | `github_pulse_producer_events_published_total` rate |
| Producer errors | Prometheus | `github_pulse_producer_publish_errors_total` |
| GitHub poll duration | Prometheus | `github_pulse_producer_github_poll_duration_seconds` |
| Events by type | Prometheus | `github_pulse_consumer_events_processed_total` by event_type |
| DLQ depth | Prometheus | `github_pulse_producer_dlq_events_total` |
| Consumer rebalances | Prometheus | `github_pulse_consumer_rebalances_total` |

---

### 6.5 Ports Summary

| Service | Port |
|---|---|
| API + leaderboard | 8080 |
| Producer metrics | 2112 |
| Consumer metrics | 2113 |
| API metrics | 2114 |
| Prometheus | 9090 |
| Grafana | 3000 |
| MSK broker | configured in config.yaml |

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
│   └── grafana/
│       ├── provisioning/
│       │   ├── datasources/
│       │   │   ├── prometheus.yaml
│       │   │   └── cloudwatch.yaml
│       │   └── dashboards/
│       │       └── dashboards.yaml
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

## 8. Setup Flow

```bash
# 1. Create MSK topics (run once via AWS CLI or MSK console)
aws kafka list-clusters  # get cluster ARN
aws kafka get-bootstrap-brokers --cluster-arn <arn>  # get bootstrap servers

# Create topics using a Kafka client pointed at MSK
kafka-topics.sh --create --topic github.events \
  --partitions 3 --replication-factor 3 \
  --bootstrap-server <msk-bootstrap-servers>

kafka-topics.sh --create --topic github.events.dlq \
  --partitions 1 --replication-factor 3 \
  --bootstrap-server <msk-bootstrap-servers>

# 2. Enable consumer lag monitoring on MSK
# MSK Console → Cluster → Properties → Consumer group monitoring → Enable

# 3. Configure
cp config.yaml config.local.yaml
# Edit config.local.yaml: set kafka.brokers to your MSK bootstrap servers
# Optionally set github.token for higher API rate limits

# 4. Start app services + observability stack
docker compose up -d

# 5. Run services
go run ./cmd/producer
go run ./cmd/consumer
go run ./cmd/api

# 6. Open
# Leaderboard:  http://localhost:8080
# Grafana:      http://localhost:3000  (admin/admin)
# Prometheus:   http://localhost:9090
```

---

## 9. Delivery Guarantees: At-Most-Once, At-Least-Once, and Exactly-Once

Kafka does not have a single "reliability mode" switch. Delivery guarantees emerge from a combination of producer configuration, consumer offset commit strategy, and how your application handles side effects. This section breaks down each guarantee, what can go wrong, and exactly which settings to change.

---

### The Three Guarantees

#### At-Most-Once (fire and forget)

**What it means:** A message is delivered zero or one time. It will never be processed twice, but it can be lost.

**When it happens:**
- Producer sends a message and does not wait for acknowledgement (`acks: "0"`)
- Consumer commits the offset **before** processing the message — if the process crashes after committing but before writing to SQLite, the message is gone

**Default in this POC?** No — we use `acks: "all"` and commit after write.

**Producer config for at-most-once:**
```yaml
producer:
  acks: "0"       # do not wait for any broker acknowledgement
  retries: 0      # do not retry on failure
```

**Consumer config for at-most-once:**
```go
// Commit offset immediately after receiving, before processing
msg := consumer.Poll(100)
consumer.CommitMessage(msg)   // committed
processAndWrite(msg)          // if this crashes, message is lost
```

**When to use:** Metrics, telemetry, or analytics where occasional loss is acceptable and throughput is the priority.

---

#### At-Least-Once (our current design)

**What it means:** A message is delivered one or more times. It will never be lost, but it may be processed more than once.

**When it happens:**
- Producer uses `acks: "all"` and retries on failure — if a retry succeeds after a transient error, the broker may have already written the first attempt, resulting in a duplicate message in the topic
- Consumer commits offset **after** processing — if the process crashes after writing to SQLite but before committing the offset, the message will be reprocessed on restart

**Default in this POC?** Yes — this is what we have. The `producer_state` table handles producer-side deduplication (so duplicates don't enter Kafka). The consumer side can produce duplicate SQLite rows on crash/restart.

**Producer config for at-least-once:**
```yaml
producer:
  acks: "all"
  retries: 3
  retry_backoff_ms: 100
```

**Consumer config for at-least-once:**
```go
// Process first, commit after — crash between these two = reprocessing
processAndWrite(msg)          // write to SQLite
consumer.CommitMessage(msg)   // commit only on success
```

**How to handle duplicates on the consumer side:** Make your consumer idempotent — processing the same message twice produces the same result as processing it once. In this POC, a `UNIQUE` constraint on `(repo, event_id)` in the events table with `INSERT OR IGNORE` would make the consumer idempotent.

**When to use:** Most production systems. Duplicates are handled by idempotent consumers. This is the Kafka community's recommended default.

---

#### Exactly-Once (EOS — Exactly-Once Semantics)

**What it means:** A message is delivered exactly one time. No loss, no duplicates.

**The hard truth:** True exactly-once is only possible end-to-end if both the producer and consumer participate in Kafka's transaction protocol. It cannot be achieved by configuring one side alone.

**How it works — two pieces:**

**1. Idempotent Producer**

Prevents the broker from writing duplicate messages even if the producer retries. Each producer is assigned a Producer ID (PID) and each message gets a sequence number. The broker deduplicates within a session.

```yaml
producer:
  acks: "all"
  retries: 2147483647       # effectively unlimited retries
  enable_idempotence: true  # enables PID + sequence number deduplication
  max_in_flight_requests_per_connection: 5  # must be ≤ 5 with idempotence
```

This alone gives you **exactly-once within a single producer session**. If the producer process restarts, it gets a new PID — duplicates can still appear across sessions.

**2. Transactional Producer + Consumer**

Wraps produce and consume-then-produce in an atomic transaction. Either the whole thing commits or none of it does. Required if your consumer reads from one topic and writes to another Kafka topic (read-process-write pattern).

```yaml
producer:
  enable_idempotence: true
  transactional_id: "github-pulse-producer-1"  # unique per producer instance
```

```go
producer.InitTransactions()
producer.BeginTransaction()
producer.Produce(msg)
producer.SendOffsetsToTransaction(offsets, consumerGroupMetadata)
producer.CommitTransaction()   // atomic: both the produce and the offset commit land together
```

**Important limitation:** Kafka transactions only guarantee atomicity **within Kafka** (produce + offset commit). They do not cover external side effects like writing to SQLite. If your consumer writes to an external database inside a Kafka transaction, the database write is not protected.

**For true end-to-end exactly-once with an external database**, you need:
- Idempotent producer (prevents broker-side duplicates)
- Consumer that writes to the database with a unique constraint or upsert (prevents application-side duplicates)
- Manual offset commit after the database write succeeds

This is exactly the architecture in this POC, minus the idempotent producer setting.

**When to use:** Financial systems, billing, inventory — anywhere where duplicate processing has a real business cost. Comes with ~5–10% throughput overhead.

---

### Summary Table

| Guarantee | Can lose messages? | Can duplicate? | Producer config | Consumer commit strategy |
|---|---|---|---|---|
| At-most-once | Yes | No | `acks: "0"`, `retries: 0` | Commit before processing |
| At-least-once | No | Yes | `acks: "all"`, `retries: 3` | Commit after processing |
| Exactly-once (broker) | No | No | `enable_idempotence: true` | Transactional offset commit |
| Exactly-once (end-to-end) | No | No | Idempotent producer + transactional | Idempotent consumer (upsert/unique constraint) |

**This POC uses at-least-once.** It is the right default for learning and for most production systems. Exactly-once is available when you need it but adds operational complexity.

---

### What Config to Change in This POC to Experiment

To observe at-most-once:
1. Set `acks: "0"` and `retries: 0` in `config.yaml`
2. Introduce artificial failures in the producer — watch events disappear with no error

To observe at-least-once duplicate behavior:
1. Keep current config
2. Kill the consumer process mid-batch (Ctrl+C during a poll cycle)
3. Restart — observe `events_processed_total` counting messages that were already in SQLite

To enable idempotent producer:
1. Add `enable_idempotence: true` to producer config
2. Set `retries: 2147483647` and `max_in_flight_requests_per_connection: 5`
3. Observe that even with artificial retry injection, no duplicate messages appear in Kafka

---

## 10. Key Kafka Concepts Demonstrated

| Concept | Where you will see it |
|---|---|
| Partitioning by key | All `cnc` events always go to the same partition — verify in Grafana BytesIn per partition |
| Consumer groups | Restart consumer with a different `group_id` — it starts from the beginning (`auto_offset_reset: earliest`) |
| At-least-once delivery | Kill consumer mid-batch, restart — same events reprocessed; `events_processed_total` counter increments again |
| Consumer lag | Stop the consumer, let producer run for a few cycles — watch `OffsetLag` grow in Grafana then drain on restart |
| Rebalancing | Start a second `cmd/consumer` instance — watch `consumer_rebalances_total` increment and partitions redistribute |
| Dead letter queue | Corrupt a message payload — watch `dlq_events_total` increment |
| Offset reset | Change `auto_offset_reset` to `earliest`, use a new `group_id` — replays the full topic history from the start |
| acks and durability | Change `acks` from `"all"` to `"1"` — observe the trade-off between latency and durability guarantees |
