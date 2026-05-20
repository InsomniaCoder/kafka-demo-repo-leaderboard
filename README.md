# GitHub Pulse — Kafka Learning POC

A hands-on Kafka learning project that runs **entirely locally**. It polls GitHub activity across 14 repos, streams events through a local Kafka broker, persists them to SQLite, and serves a live leaderboard — giving you a real end-to-end Kafka pipeline to observe and experiment with.

## What you'll learn

- **Publish/Subscribe mechanics** — producer writes to a topic, consumer reads from it independently
- **Consumer groups** — run two consumers and watch partitions redistribute (rebalancing)
- **At-least-once delivery** — offset committed after SQLite write; crash before commit = event reprocessed
- **Producer deduplication** — `producer_state` table prevents republishing events already in Kafka
- **Dead Letter Queue** — events that fail after 3 retries go to `github.events.dlq` instead of being lost
- **Consumer lag** — the #1 Kafka operational metric; visible in kafka-ui and Grafana

---

## Architecture

```
GitHub API
    │
    │  poll every 60s (14 repos)
    ▼
┌──────────┐   publish (key=cnc|ai)   ┌──────────────────────┐
│ Producer │ ────────────────────────▶│ Kafka (local Docker)  │
│          │                          │  github.events        │
│ SQLite   │ ◀── dedup check ──────── │  github.events.dlq    │
│ producer │   (last_event_id)        └──────────────────────┘
│ _state   │                                    │
└──────────┘                                    │ consume
                                                ▼
                                         ┌──────────┐
                                         │ Consumer │
                                         │          │
                                         │  SQLite  │
                                         │  events  │
                                         └──────────┘
                                                │
                                                │ query
                                                ▼
                                         ┌──────────┐
                                         │   API    │
                                         │          │
                                         │ :8081    │
                                         └──────────┘
```

**Message key** (`cnc` or `ai`) routes all events from the same group to the same Kafka partition — guaranteeing ordering within a group.

---

## Repo groups

### CNCF / Kubernetes (`cnc`)
- `kubernetes/kubernetes`
- `helm/helm`
- `prometheus/prometheus`
- `argoproj/argo-cd`
- `cilium/cilium`
- `istio/istio`
- `open-telemetry/opentelemetry-collector`

### AI / LLM (`ai`)
- `ollama/ollama`
- `ggerganov/llama.cpp`
- `vllm-project/vllm`
- `langchain-ai/langchain`
- `huggingface/transformers`
- `microsoft/autogen`
- `run-llama/llama_index`

---

## Project structure

```
.
├── cmd/
│   ├── producer/main.go      # polls GitHub, deduplicates, publishes to Kafka
│   ├── consumer/main.go      # reads from Kafka, writes to SQLite
│   └── api/main.go           # leaderboard HTTP API + HTML dashboard
│
├── internal/
│   ├── config/
│   │   └── config.go         # YAML config loader with env var expansion
│   ├── github/
│   │   └── client.go         # GitHub Events API client + new-event filtering
│   ├── kafkaclient/
│   │   ├── producer.go       # kafka.Writer (plaintext or SASL/SCRAM)
│   │   └── consumer.go       # kafka.Reader with manual offset commits
│   ├── metrics/
│   │   └── metrics.go        # 13 Prometheus metrics across producer/consumer/api
│   └── store/
│       ├── store.go          # SQLite open + schema migration
│       ├── events.go         # InsertEvent, QueryLeaderboard, CountEvents
│       └── producer_state.go # GetLastEventID / SetLastEventID per repo
│
├── docker/
│   ├── prometheus/
│   │   └── prometheus.yml    # scrapes :2112 (producer) :2113 (consumer) :2114 (api)
│   └── grafana/
│       ├── provisioning/     # auto-provisioned Prometheus datasource
│       └── dashboards/       # github-pulse.json — 10 pre-built panels
│
├── config.yaml               # all Kafka settings, annotated with explanations
├── docker-compose.yml        # kafka + kafka-ui + prometheus + grafana
└── go.mod
```

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Go 1.21+ | `go version` |
| Docker Desktop | `docker info` |
| GitHub personal access token | Settings → Developer settings → PAT (no scopes needed — without token: 60 req/hour, with token: 5000/hour) |

No AWS account, no VPN, no cloud setup needed.

---

## Setup

### 1. Export environment variables

```bash
export GITHUB_TOKEN="ghp_..."
```

That's it. Kafka runs locally — no broker credentials needed.

### 2. Build the Go binaries

```bash
go build -o bin/producer ./cmd/producer
go build -o bin/consumer ./cmd/consumer
go build -o bin/api      ./cmd/api
```

### 3. Start the Docker stack

```bash
docker compose up -d
```

Starts four containers:

| Container | Port | Purpose |
|---|---|---|
| kafka | 9092 | Kafka broker (KRaft mode, no Zookeeper) |
| kafka-ui | 8090 | Browse topics, messages, consumer group lag |
| prometheus | 9090 | Scrapes metrics from all three Go services |
| grafana | 3002 | Pre-built dashboard (login: `admin` / `admin`) |

Wait ~15 seconds for Kafka to become healthy before running the Go services:

```bash
docker compose ps  # kafka should show "healthy"
```

---

## Running

Open three terminal tabs, all with `GITHUB_TOKEN` exported.

**Terminal 1 — producer**
```bash
./bin/producer
```
Polls GitHub every 60 seconds, deduplicates against SQLite, and publishes new events to Kafka. Topics are auto-created on first publish.

**Terminal 2 — consumer**
```bash
./bin/consumer
```
Reads from `github.events`, writes each event to SQLite, commits the offset after each write (at-least-once).

**Terminal 3 — API**
```bash
./bin/api
```
Serves the leaderboard at `http://localhost:8081`.

**Optional — second consumer (to observe rebalancing)**
```bash
./bin/consumer
```
Open a fourth terminal and run a second consumer instance. kafka-ui → Consumer Groups → `github-pulse` shows both instances and how partitions are redistributed between them.

---

## Verifying everything works

### Leaderboard — `http://localhost:8081`

HTML dashboard with dropdowns for group (`all` / `cnc` / `ai`) and rank by (`stars` / `forks` / `prs` / `releases` / `comments` / `activity`).

JSON API:
```bash
curl "http://localhost:8081/leaderboard?group=all&rank_by=stars"
curl "http://localhost:8081/leaderboard?group=cnc&rank_by=forks"
curl "http://localhost:8081/leaderboard?group=ai&rank_by=prs"
```

### kafka-ui — `http://localhost:8090`

| What to check | Where |
|---|---|
| Topics exist | Topics → `github.events`, `github.events.dlq` |
| Messages flowing | Topics → `github.events` → Messages tab |
| Message key | Key column shows `cnc` or `ai` |
| Consumer lag | Consumer Groups → `github-pulse` → Lag column (should be 0 or near 0) |
| Rebalancing | Start a second consumer — watch partition assignment change live |

### Prometheus — `http://localhost:9090`

Check all three scrape targets are `UP`: Status → Targets.

Raw metrics endpoints:
```bash
curl http://localhost:2112/metrics | grep github_pulse  # producer
curl http://localhost:2113/metrics | grep github_pulse  # consumer
curl http://localhost:2114/metrics | grep github_pulse  # api
```

### Grafana — `http://localhost:3002`

Login: `admin` / `admin`. Open the **GitHub Pulse** dashboard.

| Panel | What it shows |
|---|---|
| Consumer Lag | Should be 0 when consumer keeps up |
| Events Published Rate | Rate > 0 after first poll cycle |
| Events Processed by Type | WatchEvent (stars), ForkEvent, PullRequestEvent, etc. |
| Producer Errors | Should be 0 on a healthy broker |
| DLQ Total | Events that failed after 3 retries |
| Events in Store | Total rows in SQLite |
| Offset Commits Rate | How fast the consumer is committing |
| GitHub Poll Duration p95 | GitHub API latency (typically 200–800ms) |
| API Request Duration p95 | Leaderboard endpoint latency |

---

## Port map

| Port | Service |
|---|---|
| 8081 | Leaderboard HTML + `/leaderboard` API |
| 8090 | kafka-ui |
| 9090 | Prometheus |
| 9092 | Kafka broker |
| 3002 | Grafana |
| 2112 | Producer `/metrics` |
| 2113 | Consumer `/metrics` |
| 2114 | API `/metrics` |

---

## Key metrics explained

### Producer
| Metric | What it means |
|---|---|
| `github_pulse_producer_events_published_total` | Events successfully sent to Kafka, by repo and group |
| `github_pulse_producer_publish_errors_total` | Failed Kafka writes |
| `github_pulse_producer_dlq_events_total` | Events routed to DLQ after exhausting retries |
| `github_pulse_producer_github_poll_duration_seconds` | Time to fetch events from GitHub API |
| `github_pulse_producer_new_events_per_poll` | New (deduplicated) events found each poll cycle |

### Consumer
| Metric | What it means |
|---|---|
| `github_pulse_consumer_events_processed_total` | Events written to SQLite, by repo/group/type |
| `github_pulse_consumer_processing_errors_total` | Failed SQLite writes |
| `github_pulse_consumer_lag` | Messages behind latest offset — the #1 Kafka health signal |
| `github_pulse_consumer_offset_commits_total` | Successful manual offset commits |
| `github_pulse_consumer_batch_process_duration_seconds` | Time to process a single message end-to-end |

### API
| Metric | What it means |
|---|---|
| `github_pulse_api_requests_total` | HTTP requests to /leaderboard by status code |
| `github_pulse_api_request_duration_seconds` | Request latency |
| `github_pulse_api_events_in_store_total` | Total events in SQLite by group |

---

## Delivery guarantees

This project uses **at-least-once delivery** (the Kafka default, and the right default for most use cases):

- The consumer commits the offset **after** writing to SQLite
- If the process crashes between write and commit, the event is reprocessed on restart → possible duplicate rows in SQLite
- The producer uses `acks: "all"` — a message is only considered sent once all in-sync replicas have acknowledged it

To experiment with other guarantees, see the comments in `config.yaml`.

---

## Stopping

```bash
# Ctrl+C in each terminal (producer, consumer, api)

# Stop Docker stack (keeps Kafka data)
docker compose down

# Stop and wipe all Kafka data (start completely fresh)
docker compose down -v
```

`github_pulse.db` (SQLite) persists on disk independently of Docker. To reset the Go-side state:
```bash
rm github_pulse.db
```
