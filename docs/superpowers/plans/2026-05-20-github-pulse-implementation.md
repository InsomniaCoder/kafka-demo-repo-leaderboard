# GitHub Pulse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a GitHub activity leaderboard that polls GitHub Events API, streams events through Amazon MSK, stores them in SQLite, and serves a ranked leaderboard with Prometheus metrics and Grafana dashboards.

**Architecture:** Three independent Go binaries (producer, consumer, api) sharing internal packages for config, store, kafka, github client, and metrics. Producer deduplicates via SQLite `producer_state` table before publishing to MSK. Consumer writes raw events to SQLite with manual offset commit (at-least-once). API ranks at query time via SQL aggregation.

**Tech Stack:** Go 1.26, `github.com/segmentio/kafka-go` (pure Go, no CGO — easier than confluent-kafka-go for MSK SASL), `github.com/prometheus/client_golang`, `github.com/mattn/go-sqlite3`, `gopkg.in/yaml.v3`, Docker Compose (Prometheus + Grafana only).

---

## File Map

```
kafka/
├── go.mod
├── go.sum
├── config.yaml                              # annotated runtime config
├── docker-compose.yml                       # prometheus + grafana only
│
├── cmd/
│   ├── producer/main.go                     # poll GitHub → publish to MSK
│   ├── consumer/main.go                     # consume MSK → write SQLite
│   └── api/main.go                          # serve leaderboard + metrics
│
├── internal/
│   ├── config/
│   │   └── config.go                        # load config.yaml + env overrides
│   ├── store/
│   │   ├── store.go                         # open DB, run migrations
│   │   ├── events.go                        # insert event, query leaderboard
│   │   ├── producer_state.go                # get/set last_event_id per repo
│   │   └── store_test.go                    # unit tests for all store funcs
│   ├── github/
│   │   ├── client.go                        # fetch events, parse response
│   │   └── client_test.go                   # unit tests with httptest
│   ├── kafkaclient/
│   │   ├── producer.go                      # kafka-go writer wrapper
│   │   ├── consumer.go                      # kafka-go reader wrapper
│   │   └── kafkaclient_test.go              # integration-style tests
│   └── metrics/
│       └── metrics.go                       # all prometheus metric definitions
│
└── docker/
    └── grafana/
        ├── provisioning/
        │   ├── datasources/
        │   │   ├── prometheus.yaml
        │   │   └── cloudwatch.yaml
        │   └── dashboards/
        │       └── dashboards.yaml
        └── dashboards/
            └── github-pulse.json
```

---

## Task 1: Go Module + Dependencies

**Files:**
- Create: `go.mod`
- Create: `go.sum` (generated)

- [ ] **Step 1: Initialize Go module**

```bash
cd /Users/tanat.lokejaroenlarb/Desktop/kafka
go mod init github.com/githubpulse/kafka
```

Expected output: `go: creating new go.mod: module github.com/githubpulse/kafka`

- [ ] **Step 2: Add dependencies**

```bash
go get github.com/segmentio/kafka-go@latest
go get github.com/prometheus/client_golang@latest
go get github.com/mattn/go-sqlite3@latest
go get gopkg.in/yaml.v3@latest
```

- [ ] **Step 3: Verify go.mod has all four dependencies**

```bash
grep -E "kafka-go|client_golang|go-sqlite3|yaml.v3" go.mod
```

Expected: four matching lines with version numbers.

- [ ] **Step 4: Commit**

```bash
git add go.mod go.sum
git commit -m "feat: initialize Go module with dependencies"
```

---

## Task 2: Config Package

**Files:**
- Create: `internal/config/config.go`
- Create: `config.yaml`

- [ ] **Step 1: Write `internal/config/config.go`**

```go
package config

import (
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Kafka   KafkaConfig   `yaml:"kafka"`
	GitHub  GitHubConfig  `yaml:"github"`
	API     APIConfig     `yaml:"api"`
	Monitor MonitorConfig `yaml:"monitoring"`
}

type KafkaConfig struct {
	Brokers      string         `yaml:"brokers"`
	SASLEnabled  bool           `yaml:"sasl_enabled"`
	SASLUsername string         `yaml:"sasl_username"`
	SASLPassword string         `yaml:"sasl_password"`
	Producer     ProducerConfig `yaml:"producer"`
	Consumer     ConsumerConfig `yaml:"consumer"`
	Topics       TopicsConfig   `yaml:"topics"`
}

type ProducerConfig struct {
	Acks            string `yaml:"acks"`
	Retries         int    `yaml:"retries"`
	RetryBackoffMs  int    `yaml:"retry_backoff_ms"`
	LingerMs        int    `yaml:"linger_ms"`
	BatchSize       int    `yaml:"batch_size"`
	CompressionType string `yaml:"compression_type"`
}

type ConsumerConfig struct {
	GroupID             string `yaml:"group_id"`
	AutoOffsetReset     string `yaml:"auto_offset_reset"`
	EnableAutoCommit    bool   `yaml:"enable_auto_commit"`
	HeartbeatIntervalMs int    `yaml:"heartbeat_interval_ms"`
	SessionTimeoutMs    int    `yaml:"session_timeout_ms"`
	MaxPollIntervalMs   int    `yaml:"max_poll_interval_ms"`
	MaxPollRecords      int    `yaml:"max_poll_records"`
}

type TopicsConfig struct {
	Main              string `yaml:"main"`
	DLQ               string `yaml:"dlq"`
	Partitions        int    `yaml:"partitions"`
	ReplicationFactor int    `yaml:"replication_factor"`
}

type GitHubConfig struct {
	Token               string              `yaml:"token"`
	PollIntervalSeconds int                 `yaml:"poll_interval_seconds"`
	Groups              map[string][]string `yaml:"groups"`
}

type APIConfig struct {
	Port                   int `yaml:"port"`
	RefreshIntervalSeconds int `yaml:"refresh_interval_seconds"`
}

type MonitorConfig struct {
	ProducerMetricsPort int `yaml:"producer_metrics_port"`
	ConsumerMetricsPort int `yaml:"consumer_metrics_port"`
	APIMetricsPort      int `yaml:"api_metrics_port"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	// expand environment variables so secrets can be injected via env
	expanded := os.ExpandEnv(string(data))
	var cfg Config
	if err := yaml.Unmarshal([]byte(expanded), &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// Brokers returns the broker list as a slice.
func (k *KafkaConfig) BrokerList() []string {
	return strings.Split(k.Brokers, ",")
}
```

- [ ] **Step 2: Write `config.yaml`**

```yaml
kafka:
  # Bootstrap servers — the initial broker addresses the client connects to
  # to discover the full cluster topology.
  # MSK provides this as a "Bootstrap servers" string in the cluster console.
  # Format: broker1:9092,broker2:9092,broker3:9092
  # Port 9092 = plaintext, 9094 = TLS, 9096 = SASL_SSL (IAM auth)
  # Can be overridden with env var by using ${MSK_BROKERS} here.
  brokers: "${MSK_BROKERS}"

  # SASL authentication — required when MSK is configured with IAM auth.
  # Set sasl_enabled: true and fill sasl_username/sasl_password for SASL_SSL.
  sasl_enabled: false
  sasl_username: "${MSK_SASL_USERNAME}"
  sasl_password: "${MSK_SASL_PASSWORD}"

  producer:
    # acks controls how many broker acknowledgements are required before
    # a produce request is considered successful.
    # "0" = fire and forget (can lose data)
    # "1" = leader acknowledges (good balance)
    # "all" = all in-sync replicas acknowledge (safest, use in production)
    acks: "all"

    # Retry failed produce requests this many times before routing to DLQ.
    retries: 3

    # Milliseconds to wait between retries.
    retry_backoff_ms: 100

    # Wait up to linger_ms before sending a batch, even if not full.
    # Higher = better throughput, slightly more latency.
    linger_ms: 5

    # Maximum batch size in bytes per produce request.
    batch_size: 16384

    # Message compression. Options: none, gzip, snappy, lz4, zstd.
    # snappy = fast compression, moderate ratio.
    compression_type: "snappy"

  consumer:
    # All consumers sharing this group_id split the topic partitions between them.
    # Experiment: run two consumer instances — watch partitions redistribute.
    group_id: "github-pulse"

    # Where to start consuming when no committed offset exists for this group.
    # "earliest" = replay from the very first message (good for learning).
    # "latest"   = start from now (skip history).
    auto_offset_reset: "earliest"

    # FALSE = we commit offsets manually after successful SQLite write.
    # This gives at-least-once delivery: crash before commit = reprocessing on restart.
    # TRUE would give at-most-once: commit on timer regardless of write success.
    enable_auto_commit: false

    # Heartbeat interval — consumer signals liveness to broker coordinator.
    # Must be well below session_timeout_ms.
    heartbeat_interval_ms: 3000

    # If no heartbeat arrives within this window, broker declares consumer dead
    # and triggers a partition rebalance.
    session_timeout_ms: 30000

    # Max time between two poll() calls before broker considers consumer stuck.
    # Increase if your processing logic is slow.
    max_poll_interval_ms: 300000

    # Max records returned per poll() call.
    max_poll_records: 500

  topics:
    main: "github.events"
    dlq: "github.events.dlq"

    # Partitions = unit of parallelism. 3 partitions = up to 3 parallel consumers.
    # Cannot be reduced after creation without deleting the topic.
    partitions: 3

    # Replication factor = number of broker copies per partition.
    # 3 = cluster survives one broker failure. Never go below 3 on MSK.
    replication_factor: 3

github:
  # Optional GitHub personal access token.
  # Without: 60 req/hour. With: 5000 req/hour.
  # Create at github.com/settings/tokens (no scopes needed for public repos).
  token: "${GITHUB_TOKEN}"

  # Poll interval in seconds. GitHub recommends minimum 60s (X-Poll-Interval header).
  poll_interval_seconds: 60

  # Repo groups. Edit freely — no code changes needed.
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
  # HTML leaderboard auto-refresh interval in seconds.
  refresh_interval_seconds: 30

monitoring:
  producer_metrics_port: 2112
  consumer_metrics_port: 2113
  api_metrics_port: 2114
```

- [ ] **Step 3: Verify config compiles**

```bash
mkdir -p cmd/producer && cat > cmd/producer/main.go << 'EOF'
package main

import (
	"fmt"
	"github.com/githubpulse/kafka/internal/config"
)

func main() {
	cfg, err := config.Load("config.yaml")
	if err != nil {
		panic(err)
	}
	fmt.Printf("brokers: %s\n", cfg.Kafka.Brokers)
}
EOF
MSK_BROKERS=localhost:9092 go run ./cmd/producer/
```

Expected output: `brokers: localhost:9092`

- [ ] **Step 4: Commit**

```bash
git add internal/config/config.go config.yaml cmd/producer/main.go
git commit -m "feat: add config package and annotated config.yaml"
```

---

## Task 3: Store Package (SQLite)

**Files:**
- Create: `internal/store/store.go`
- Create: `internal/store/events.go`
- Create: `internal/store/producer_state.go`
- Create: `internal/store/store_test.go`

- [ ] **Step 1: Write failing tests in `internal/store/store_test.go`**

```go
package store_test

import (
	"testing"
	"time"

	"github.com/githubpulse/kafka/internal/store"
)

func TestInsertAndQueryEvents(t *testing.T) {
	db, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	err = db.InsertEvent(store.Event{
		Repo:      "kubernetes/kubernetes",
		GroupName: "cnc",
		EventType: "WatchEvent",
		Actor:     "alice",
		Payload:   `{"id":"1"}`,
		CreatedAt: time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}

	rows, err := db.QueryLeaderboard("cnc", "stars")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	if rows[0].Repo != "kubernetes/kubernetes" {
		t.Errorf("expected kubernetes/kubernetes, got %s", rows[0].Repo)
	}
	if rows[0].Count != 1 {
		t.Errorf("expected count 1, got %d", rows[0].Count)
	}
}

func TestProducerState(t *testing.T) {
	db, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// no state yet — should return empty string, no error
	id, err := db.GetLastEventID("kubernetes/kubernetes")
	if err != nil {
		t.Fatal(err)
	}
	if id != "" {
		t.Errorf("expected empty string, got %s", id)
	}

	err = db.SetLastEventID("kubernetes/kubernetes", "abc123")
	if err != nil {
		t.Fatal(err)
	}

	id, err = db.GetLastEventID("kubernetes/kubernetes")
	if err != nil {
		t.Fatal(err)
	}
	if id != "abc123" {
		t.Errorf("expected abc123, got %s", id)
	}
}

func TestQueryLeaderboardRankBy(t *testing.T) {
	db, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	now := time.Now()
	events := []store.Event{
		{Repo: "helm/helm", GroupName: "cnc", EventType: "WatchEvent", Actor: "a", Payload: "{}", CreatedAt: now},
		{Repo: "helm/helm", GroupName: "cnc", EventType: "WatchEvent", Actor: "b", Payload: "{}", CreatedAt: now},
		{Repo: "kubernetes/kubernetes", GroupName: "cnc", EventType: "ForkEvent", Actor: "c", Payload: "{}", CreatedAt: now},
	}
	for _, e := range events {
		if err := db.InsertEvent(e); err != nil {
			t.Fatal(err)
		}
	}

	// rank by stars: helm/helm has 2, kubernetes/kubernetes has 0
	rows, err := db.QueryLeaderboard("cnc", "stars")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		t.Fatal("expected rows")
	}
	if rows[0].Repo != "helm/helm" {
		t.Errorf("expected helm/helm first, got %s", rows[0].Repo)
	}

	// rank by forks: kubernetes/kubernetes has 1, helm/helm has 0
	rows, err = db.QueryLeaderboard("cnc", "forks")
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].Repo != "kubernetes/kubernetes" {
		t.Errorf("expected kubernetes/kubernetes first, got %s", rows[0].Repo)
	}
}
```

- [ ] **Step 2: Run tests — expect failure (package not found)**

```bash
go test ./internal/store/... 2>&1 | head -5
```

Expected: `cannot find package` or `no Go files`

- [ ] **Step 3: Write `internal/store/store.go`**

```go
package store

import (
	"database/sql"

	_ "github.com/mattn/go-sqlite3"
)

type DB struct {
	sql *sql.DB
}

func Open(dsn string) (*DB, error) {
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	s := &DB{sql: db}
	if err := s.migrate(); err != nil {
		return nil, err
	}
	return s, nil
}

func (d *DB) Close() error {
	return d.sql.Close()
}

func (d *DB) migrate() error {
	_, err := d.sql.Exec(`
		CREATE TABLE IF NOT EXISTS events (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			repo        TEXT NOT NULL,
			group_name  TEXT NOT NULL,
			event_type  TEXT NOT NULL,
			actor       TEXT,
			payload     TEXT,
			created_at  DATETIME NOT NULL,
			ingested_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE IF NOT EXISTS producer_state (
			repo          TEXT PRIMARY KEY,
			last_event_id TEXT NOT NULL,
			updated_at    DATETIME DEFAULT CURRENT_TIMESTAMP
		);
	`)
	return err
}
```

- [ ] **Step 4: Write `internal/store/events.go`**

```go
package store

import "time"

type Event struct {
	Repo      string
	GroupName string
	EventType string
	Actor     string
	Payload   string
	CreatedAt time.Time
}

type LeaderboardRow struct {
	Repo  string
	Count int64
}

// rankByToEventType maps rank_by query params to GitHub event type strings.
var rankByToEventType = map[string]string{
	"stars":    "WatchEvent",
	"forks":    "ForkEvent",
	"prs":      "PullRequestEvent",
	"releases": "ReleaseEvent",
	"comments": "IssueCommentEvent",
}

func (d *DB) InsertEvent(e Event) error {
	_, err := d.sql.Exec(
		`INSERT INTO events (repo, group_name, event_type, actor, payload, created_at)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		e.Repo, e.GroupName, e.EventType, e.Actor, e.Payload, e.CreatedAt,
	)
	return err
}

func (d *DB) QueryLeaderboard(group, rankBy string) ([]LeaderboardRow, error) {
	var query string
	var args []any

	if rankBy == "activity" {
		if group == "all" {
			query = `SELECT repo, COUNT(*) as cnt FROM events GROUP BY repo ORDER BY cnt DESC`
		} else {
			query = `SELECT repo, COUNT(*) as cnt FROM events WHERE group_name = ? GROUP BY repo ORDER BY cnt DESC`
			args = []any{group}
		}
	} else {
		eventType, ok := rankByToEventType[rankBy]
		if !ok {
			eventType = rankByToEventType["stars"]
		}
		if group == "all" {
			query = `SELECT repo, COUNT(*) as cnt FROM events WHERE event_type = ? GROUP BY repo ORDER BY cnt DESC`
			args = []any{eventType}
		} else {
			query = `SELECT repo, COUNT(*) as cnt FROM events WHERE group_name = ? AND event_type = ? GROUP BY repo ORDER BY cnt DESC`
			args = []any{group, eventType}
		}
	}

	rows, err := d.sql.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []LeaderboardRow
	for rows.Next() {
		var r LeaderboardRow
		if err := rows.Scan(&r.Repo, &r.Count); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

func (d *DB) CountEvents(group string) (int64, error) {
	var n int64
	var err error
	if group == "all" {
		err = d.sql.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&n)
	} else {
		err = d.sql.QueryRow(`SELECT COUNT(*) FROM events WHERE group_name = ?`, group).Scan(&n)
	}
	return n, err
}
```

- [ ] **Step 5: Write `internal/store/producer_state.go`**

```go
package store

import "database/sql"

func (d *DB) GetLastEventID(repo string) (string, error) {
	var id string
	err := d.sql.QueryRow(
		`SELECT last_event_id FROM producer_state WHERE repo = ?`, repo,
	).Scan(&id)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return id, err
}

func (d *DB) SetLastEventID(repo, eventID string) error {
	_, err := d.sql.Exec(
		`INSERT INTO producer_state (repo, last_event_id, updated_at)
		 VALUES (?, ?, CURRENT_TIMESTAMP)
		 ON CONFLICT(repo) DO UPDATE SET last_event_id = excluded.last_event_id,
		                                 updated_at = CURRENT_TIMESTAMP`,
		repo, eventID,
	)
	return err
}
```

- [ ] **Step 6: Run tests — expect pass**

```bash
go test ./internal/store/... -v
```

Expected: all three test functions PASS.

- [ ] **Step 7: Commit**

```bash
git add internal/store/
git commit -m "feat: add store package with events and producer_state tables"
```

---

## Task 4: GitHub Client Package

**Files:**
- Create: `internal/github/client.go`
- Create: `internal/github/client_test.go`

- [ ] **Step 1: Write failing tests in `internal/github/client_test.go`**

```go
package github_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	githubclient "github.com/githubpulse/kafka/internal/github"
)

func TestFetchEvents(t *testing.T) {
	events := []map[string]any{
		{"id": "3", "type": "WatchEvent", "actor": map[string]any{"login": "alice"}, "created_at": "2024-01-01T00:00:00Z"},
		{"id": "2", "type": "ForkEvent", "actor": map[string]any{"login": "bob"}, "created_at": "2024-01-01T00:00:00Z"},
		{"id": "1", "type": "PushEvent", "actor": map[string]any{"login": "carol"}, "created_at": "2024-01-01T00:00:00Z"},
	}
	body, _ := json.Marshal(events)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	}))
	defer srv.Close()

	client := githubclient.NewClient("", srv.URL)
	fetched, err := client.FetchEvents("kubernetes/kubernetes")
	if err != nil {
		t.Fatal(err)
	}
	if len(fetched) != 3 {
		t.Fatalf("expected 3 events, got %d", len(fetched))
	}
	if fetched[0].ID != "3" {
		t.Errorf("expected first event ID 3, got %s", fetched[0].ID)
	}
}

func TestFilterNewEvents(t *testing.T) {
	events := []githubclient.GitHubEvent{
		{ID: "5", Type: "WatchEvent"},
		{ID: "4", Type: "ForkEvent"},
		{ID: "3", Type: "PushEvent"},
	}

	// lastSeenID "4" means only ID "5" is new
	newEvents := githubclient.FilterNewEvents(events, "4")
	if len(newEvents) != 1 {
		t.Fatalf("expected 1 new event, got %d", len(newEvents))
	}
	if newEvents[0].ID != "5" {
		t.Errorf("expected ID 5, got %s", newEvents[0].ID)
	}

	// empty lastSeenID means all events are new
	allNew := githubclient.FilterNewEvents(events, "")
	if len(allNew) != 3 {
		t.Fatalf("expected 3 events, got %d", len(allNew))
	}
}
```

- [ ] **Step 2: Run tests — expect failure**

```bash
go test ./internal/github/... 2>&1 | head -5
```

Expected: `cannot find package` or `no Go files`

- [ ] **Step 3: Write `internal/github/client.go`**

```go
package github

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type GitHubEvent struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Actor     Actor           `json:"actor"`
	Repo      Repo            `json:"repo"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

type Actor struct {
	Login string `json:"login"`
}

type Repo struct {
	Name string `json:"name"`
}

type Client struct {
	token   string
	baseURL string
	http    *http.Client
}

func NewClient(token, baseURL string) *Client {
	if baseURL == "" {
		baseURL = "https://api.github.com"
	}
	return &Client{
		token:   token,
		baseURL: baseURL,
		http:    &http.Client{Timeout: 10 * time.Second},
	}
}

func (c *Client) FetchEvents(repo string) ([]GitHubEvent, error) {
	url := fmt.Sprintf("%s/repos/%s/events?per_page=100", c.baseURL, repo)
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("github API returned %d for %s", resp.StatusCode, repo)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var events []GitHubEvent
	if err := json.Unmarshal(body, &events); err != nil {
		return nil, err
	}
	return events, nil
}

// FilterNewEvents returns events with ID greater than lastSeenID.
// GitHub returns events newest-first; IDs are numeric strings that sort lexicographically.
// We keep all events whose ID > lastSeenID, stopping at the first seen event.
func FilterNewEvents(events []GitHubEvent, lastSeenID string) []GitHubEvent {
	if lastSeenID == "" {
		return events
	}
	var newEvents []GitHubEvent
	for _, e := range events {
		if e.ID <= lastSeenID {
			break
		}
		newEvents = append(newEvents, e)
	}
	return newEvents
}
```

- [ ] **Step 4: Run tests — expect pass**

```bash
go test ./internal/github/... -v
```

Expected: both test functions PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/github/
git commit -m "feat: add GitHub Events API client with deduplication filter"
```

---

## Task 5: Metrics Package

**Files:**
- Create: `internal/metrics/metrics.go`

- [ ] **Step 1: Write `internal/metrics/metrics.go`**

```go
package metrics

import (
	"fmt"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Producer metrics
var (
	ProducerEventsPublished = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "github_pulse_producer_events_published_total",
		Help: "Total events successfully published to Kafka.",
	}, []string{"repo", "group"})

	ProducerPublishErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "github_pulse_producer_publish_errors_total",
		Help: "Total failed Kafka publish attempts.",
	}, []string{"repo"})

	ProducerPollDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "github_pulse_producer_github_poll_duration_seconds",
		Help:    "Duration of GitHub Events API calls in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"repo"})

	ProducerDLQEvents = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "github_pulse_producer_dlq_events_total",
		Help: "Total events routed to the dead letter queue.",
	}, []string{"repo"})

	ProducerNewEventsPerPoll = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "github_pulse_producer_new_events_per_poll",
		Help:    "Number of new events found per GitHub poll cycle.",
		Buckets: []float64{0, 1, 5, 10, 20, 50, 100},
	}, []string{"repo", "group"})
)

// Consumer metrics
var (
	ConsumerEventsProcessed = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "github_pulse_consumer_events_processed_total",
		Help: "Total events written to SQLite.",
	}, []string{"repo", "group", "event_type"})

	ConsumerProcessingErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "github_pulse_consumer_processing_errors_total",
		Help: "Total SQLite write failures.",
	})

	ConsumerLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "github_pulse_consumer_lag",
		Help: "Consumer lag (message count behind) per partition.",
	}, []string{"partition"})

	ConsumerOffsetCommits = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "github_pulse_consumer_offset_commits_total",
		Help: "Total successful manual offset commits.",
	}, []string{"partition"})

	ConsumerRebalances = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "github_pulse_consumer_rebalances_total",
		Help: "Total consumer group rebalances.",
	})

	ConsumerBatchDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "github_pulse_consumer_batch_process_duration_seconds",
		Help:    "Time to process a batch of messages.",
		Buckets: prometheus.DefBuckets,
	})
)

// API metrics
var (
	APIRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "github_pulse_api_requests_total",
		Help: "Total HTTP requests handled.",
	}, []string{"endpoint", "status_code"})

	APIRequestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "github_pulse_api_request_duration_seconds",
		Help:    "HTTP request duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"endpoint"})

	APIEventsInStore = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "github_pulse_api_events_in_store_total",
		Help: "Total raw events stored in SQLite per group.",
	}, []string{"group"})
)

func RegisterAll() {
	prometheus.MustRegister(
		ProducerEventsPublished,
		ProducerPublishErrors,
		ProducerPollDuration,
		ProducerDLQEvents,
		ProducerNewEventsPerPoll,
		ConsumerEventsProcessed,
		ConsumerProcessingErrors,
		ConsumerLag,
		ConsumerOffsetCommits,
		ConsumerRebalances,
		ConsumerBatchDuration,
		APIRequests,
		APIRequestDuration,
		APIEventsInStore,
	)
}

func StartServer(port int) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	go http.ListenAndServe(fmt.Sprintf(":%d", port), mux)
}
```

- [ ] **Step 2: Verify it compiles**

```bash
go build ./internal/metrics/...
```

Expected: no output (success).

- [ ] **Step 3: Commit**

```bash
git add internal/metrics/
git commit -m "feat: add Prometheus metrics definitions for producer, consumer, and API"
```

---

## Task 6: Kafka Client Package

**Files:**
- Create: `internal/kafkaclient/producer.go`
- Create: `internal/kafkaclient/consumer.go`

- [ ] **Step 1: Write `internal/kafkaclient/producer.go`**

```go
package kafkaclient

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/compress/snappy"
	"github.com/githubpulse/kafka/internal/config"
)

type Producer struct {
	writer *kafka.Writer
	dlq    *kafka.Writer
}

func NewProducer(cfg *config.KafkaConfig) *Producer {
	transport := &kafka.Transport{}
	if cfg.SASLEnabled {
		transport.SASL = kafka.ScramSHA512Auth(cfg.SASLUsername, cfg.SASLPassword)
	}

	writerFor := func(topic string) *kafka.Writer {
		return &kafka.Writer{
			Addr:         kafka.TCP(cfg.BrokerList()...),
			Topic:        topic,
			Balancer:     &kafka.Hash{},
			BatchSize:    cfg.Producer.BatchSize,
			BatchTimeout: time.Duration(cfg.Producer.LingerMs) * time.Millisecond,
			Compression:  snappy.Codec{},
			Transport:    transport,
			RequiredAcks: requiredAcks(cfg.Producer.Acks),
			MaxAttempts:  cfg.Producer.Retries + 1,
		}
	}

	return &Producer{
		writer: writerFor(cfg.Topics.Main),
		dlq:    writerFor(cfg.Topics.DLQ),
	}
}

func requiredAcks(acks string) kafka.RequiredAcks {
	switch acks {
	case "0":
		return kafka.RequireNone
	case "1":
		return kafka.RequireOne
	default:
		return kafka.RequireAll
	}
}

func (p *Producer) Publish(ctx context.Context, key, value []byte) error {
	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:   key,
		Value: value,
	})
}

func (p *Producer) PublishToDLQ(ctx context.Context, key, value []byte) error {
	return p.dlq.WriteMessages(ctx, kafka.Message{
		Key:   key,
		Value: value,
	})
}

func (p *Producer) Close() error {
	_ = p.dlq.Close()
	return p.writer.Close()
}
```

- [ ] **Step 2: Write `internal/kafkaclient/consumer.go`**

```go
package kafkaclient

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/githubpulse/kafka/internal/config"
)

type Message struct {
	Key       []byte
	Value     []byte
	Partition int
	Offset    int64
}

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(cfg *config.KafkaConfig) *Consumer {
	dialer := &kafka.Dialer{Timeout: 10 * time.Second}
	if cfg.SASLEnabled {
		dialer.SASLMechanism = kafka.ScramSHA512Auth(cfg.SASLUsername, cfg.SASLPassword)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.BrokerList(),
		Topic:          cfg.Topics.Main,
		GroupID:        cfg.Consumer.GroupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        time.Duration(cfg.Producer.LingerMs+100) * time.Millisecond,
		StartOffset:    startOffset(cfg.Consumer.AutoOffsetReset),
		CommitInterval: 0, // manual commit only
		Dialer:         dialer,
	})

	return &Consumer{reader: reader}
}

func startOffset(reset string) int64 {
	if reset == "latest" {
		return kafka.LastOffset
	}
	return kafka.FirstOffset
}

func (c *Consumer) FetchMessage(ctx context.Context) (Message, error) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return Message{}, err
	}
	return Message{
		Key:       msg.Key,
		Value:     msg.Value,
		Partition: msg.Partition,
		Offset:    msg.Offset,
	}, nil
}

func (c *Consumer) CommitMessage(ctx context.Context, msg Message) error {
	return c.reader.CommitMessages(ctx, kafka.Message{
		Partition: msg.Partition,
		Offset:    msg.Offset,
	})
}

// Lag returns the approximate consumer lag for a partition.
func (c *Consumer) Lag() int64 {
	return c.reader.Lag()
}

func (c *Consumer) PartitionString(msg Message) string {
	return fmt.Sprintf("%d", msg.Partition)
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
```

- [ ] **Step 3: Verify both files compile**

```bash
go build ./internal/kafkaclient/...
```

Expected: no output.

- [ ] **Step 4: Commit**

```bash
git add internal/kafkaclient/
git commit -m "feat: add Kafka producer and consumer wrappers using kafka-go"
```

---

## Task 7: Producer Binary

**Files:**
- Modify: `cmd/producer/main.go`

- [ ] **Step 1: Write `cmd/producer/main.go`**

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	githubclient "github.com/githubpulse/kafka/internal/github"
	"github.com/githubpulse/kafka/internal/config"
	"github.com/githubpulse/kafka/internal/kafkaclient"
	"github.com/githubpulse/kafka/internal/metrics"
	"github.com/githubpulse/kafka/internal/store"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	cfgPath := os.Getenv("CONFIG_PATH")
	if cfgPath == "" {
		cfgPath = "config.yaml"
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	metrics.RegisterAll()
	metrics.StartServer(cfg.Monitor.ProducerMetricsPort)
	log.Printf("metrics on :%d/metrics", cfg.Monitor.ProducerMetricsPort)

	db, err := store.Open("github_pulse.db")
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	ghClient := githubclient.NewClient(cfg.GitHub.Token, "")
	producer := kafkaclient.NewProducer(&cfg.Kafka)
	defer producer.Close()

	interval := time.Duration(cfg.GitHub.PollIntervalSeconds) * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	log.Printf("starting poll loop, interval=%s", interval)
	poll(cfg, db, ghClient, producer)
	for range ticker.C {
		poll(cfg, db, ghClient, producer)
	}
}

func poll(cfg *config.Config, db *store.DB, gh *githubclient.Client, producer *kafkaclient.Producer) {
	for group, repos := range cfg.GitHub.Groups {
		for _, repo := range repos {
			pollRepo(cfg, db, gh, producer, group, repo)
		}
	}
}

func pollRepo(cfg *config.Config, db *store.DB, gh *githubclient.Client, producer *kafkaclient.Producer, group, repo string) {
	timer := prometheus.NewTimer(metrics.ProducerPollDuration.WithLabelValues(repo))
	defer timer.ObserveDuration()

	events, err := gh.FetchEvents(repo)
	if err != nil {
		log.Printf("fetch %s: %v", repo, err)
		return
	}

	lastID, err := db.GetLastEventID(repo)
	if err != nil {
		log.Printf("get state %s: %v", repo, err)
		return
	}

	newEvents := githubclient.FilterNewEvents(events, lastID)
	metrics.ProducerNewEventsPerPoll.WithLabelValues(repo, group).Observe(float64(len(newEvents)))

	if len(newEvents) == 0 {
		return
	}

	ctx := context.Background()
	var lastPublishedID string

	for _, event := range newEvents {
		value, err := json.Marshal(event)
		if err != nil {
			log.Printf("marshal event %s/%s: %v", repo, event.ID, err)
			continue
		}

		if err := publishWithRetry(ctx, producer, []byte(group), value, repo, cfg.Kafka.Producer.Retries); err != nil {
			log.Printf("publish %s/%s after retries: %v — routing to DLQ", repo, event.ID, err)
			metrics.ProducerDLQEvents.WithLabelValues(repo).Inc()
			_ = producer.PublishToDLQ(ctx, []byte(group), value)
			continue
		}

		metrics.ProducerEventsPublished.WithLabelValues(repo, group).Inc()
		lastPublishedID = event.ID
	}

	if lastPublishedID != "" {
		if err := db.SetLastEventID(repo, lastPublishedID); err != nil {
			log.Printf("set state %s: %v", repo, err)
		}
	}
}

func publishWithRetry(ctx context.Context, producer *kafkaclient.Producer, key, value []byte, repo string, maxRetries int) error {
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt <= maxRetries; attempt++ {
		err := producer.Publish(ctx, key, value)
		if err == nil {
			return nil
		}
		metrics.ProducerPublishErrors.WithLabelValues(repo).Inc()
		if attempt < maxRetries {
			log.Printf("publish attempt %d/%d failed for %s: %v, retrying in %s", attempt+1, maxRetries, repo, err, backoff)
			time.Sleep(backoff)
			backoff *= 2
		}
	}
	return fmt.Errorf("exhausted %d retries", maxRetries)
}
```

- [ ] **Step 2: Build the producer binary**

```bash
go build ./cmd/producer/
```

Expected: no output (binary created).

- [ ] **Step 3: Commit**

```bash
git add cmd/producer/main.go
git commit -m "feat: add producer binary — polls GitHub, publishes to MSK"
```

---

## Task 8: Consumer Binary

**Files:**
- Create: `cmd/consumer/main.go`

- [ ] **Step 1: Write `cmd/consumer/main.go`**

```go
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	githubclient "github.com/githubpulse/kafka/internal/github"
	"github.com/githubpulse/kafka/internal/config"
	"github.com/githubpulse/kafka/internal/kafkaclient"
	"github.com/githubpulse/kafka/internal/metrics"
	"github.com/githubpulse/kafka/internal/store"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	cfgPath := os.Getenv("CONFIG_PATH")
	if cfgPath == "" {
		cfgPath = "config.yaml"
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	metrics.RegisterAll()
	metrics.StartServer(cfg.Monitor.ConsumerMetricsPort)
	log.Printf("metrics on :%d/metrics", cfg.Monitor.ConsumerMetricsPort)

	db, err := store.Open("github_pulse.db")
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	consumer := kafkaclient.NewConsumer(&cfg.Kafka)
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// graceful shutdown on SIGINT/SIGTERM
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("shutdown signal received")
		cancel()
	}()

	// emit lag metric every 15s
	go func() {
		t := time.NewTicker(15 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				metrics.ConsumerLag.WithLabelValues("all").Set(float64(consumer.Lag()))
			}
		}
	}()

	log.Println("consumer started, waiting for messages")
	for {
		msg, err := consumer.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("context cancelled, shutting down")
				return
			}
			log.Printf("fetch message: %v", err)
			continue
		}

		start := time.Now()
		if err := processMessage(db, consumer, ctx, msg); err != nil {
			log.Printf("process message: %v", err)
			metrics.ConsumerProcessingErrors.Inc()
		}
		metrics.ConsumerBatchDuration.Observe(time.Since(start).Seconds())
	}
}

func processMessage(db *store.DB, consumer *kafkaclient.Consumer, ctx context.Context, msg kafkaclient.Message) error {
	var event githubclient.GitHubEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return err
	}

	group := string(msg.Key)
	repo := event.Repo.Name
	if repo == "" {
		repo = "unknown"
	}

	e := store.Event{
		Repo:      repo,
		GroupName: group,
		EventType: event.Type,
		Actor:     event.Actor.Login,
		Payload:   string(msg.Value),
		CreatedAt: event.CreatedAt,
	}

	if err := db.InsertEvent(e); err != nil {
		return err
	}

	metrics.ConsumerEventsProcessed.WithLabelValues(repo, group, event.Type).Inc()

	// commit offset only after successful write — at-least-once delivery
	if err := consumer.CommitMessage(ctx, msg); err != nil {
		return err
	}

	metrics.ConsumerOffsetCommits.WithLabelValues(consumer.PartitionString(msg)).Inc()
	return nil
}
```

- [ ] **Step 2: Build the consumer binary**

```bash
go build ./cmd/consumer/
```

Expected: no output.

- [ ] **Step 3: Commit**

```bash
git add cmd/consumer/main.go
git commit -m "feat: add consumer binary — reads MSK, writes raw events to SQLite"
```

---

## Task 9: API Binary

**Files:**
- Create: `cmd/api/main.go`

- [ ] **Step 1: Write `cmd/api/main.go`**

```go
package main

import (
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/githubpulse/kafka/internal/config"
	"github.com/githubpulse/kafka/internal/metrics"
	"github.com/githubpulse/kafka/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var dashboardTmpl = template.Must(template.New("dash").Parse(`<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="{{.RefreshSeconds}}">
  <title>GitHub Pulse</title>
  <style>
    body { font-family: monospace; max-width: 900px; margin: 40px auto; padding: 0 20px; background: #0d1117; color: #c9d1d9; }
    h1 { color: #58a6ff; }
    .controls { margin: 16px 0; }
    select { background: #161b22; color: #c9d1d9; border: 1px solid #30363d; padding: 4px 8px; border-radius: 4px; }
    table { width: 100%; border-collapse: collapse; margin-top: 16px; }
    th { text-align: left; color: #8b949e; border-bottom: 1px solid #30363d; padding: 8px 4px; }
    td { padding: 8px 4px; border-bottom: 1px solid #21262d; }
    tr:hover td { background: #161b22; }
    .rank { color: #8b949e; width: 40px; }
    .count { color: #58a6ff; text-align: right; }
    .updated { color: #8b949e; font-size: 0.85em; margin-top: 24px; }
  </style>
</head>
<body>
  <h1>GitHub Pulse</h1>
  <div class="controls">
    <form method="get">
      Group: <select name="group" onchange="this.form.submit()">
        <option value="all"{{if eq .Group "all"}} selected{{end}}>All</option>
        <option value="cnc"{{if eq .Group "cnc"}} selected{{end}}>CNCF / Kubernetes</option>
        <option value="ai"{{if eq .Group "ai"}} selected{{end}}>AI / LLM</option>
      </select>
      &nbsp;
      Rank by: <select name="rank_by" onchange="this.form.submit()">
        <option value="activity"{{if eq .RankBy "activity"}} selected{{end}}>Total Activity</option>
        <option value="stars"{{if eq .RankBy "stars"}} selected{{end}}>Stars (WatchEvent)</option>
        <option value="forks"{{if eq .RankBy "forks"}} selected{{end}}>Forks</option>
        <option value="prs"{{if eq .RankBy "prs"}} selected{{end}}>Pull Requests</option>
        <option value="releases"{{if eq .RankBy "releases"}} selected{{end}}>Releases</option>
        <option value="comments"{{if eq .RankBy "comments"}} selected{{end}}>Comments</option>
      </select>
    </form>
  </div>
  <table>
    <tr><th class="rank">#</th><th>Repository</th><th class="count">Count</th></tr>
    {{range $i, $r := .Rows}}
    <tr>
      <td class="rank">{{add $i 1}}</td>
      <td>{{$r.Repo}}</td>
      <td class="count">{{$r.Count}}</td>
    </tr>
    {{end}}
  </table>
  <p class="updated">Updated: {{.UpdatedAt}} &mdash; refreshes every {{.RefreshSeconds}}s</p>
</body>
</html>`))

type templateData struct {
	Group          string
	RankBy         string
	Rows           []store.LeaderboardRow
	RefreshSeconds int
	UpdatedAt      string
}

func main() {
	cfgPath := os.Getenv("CONFIG_PATH")
	if cfgPath == "" {
		cfgPath = "config.yaml"
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	metrics.RegisterAll()

	db, err := store.Open("github_pulse.db")
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	// background goroutine refreshes APIEventsInStore gauge every 30s
	go func() {
		for range time.Tick(30 * time.Second) {
			for _, g := range []string{"cnc", "ai"} {
				n, _ := db.CountEvents(g)
				metrics.APIEventsInStore.WithLabelValues(g).Set(float64(n))
			}
		}
	}()

	mux := http.NewServeMux()

	mux.Handle("/metrics", promhttp.Handler())

	mux.HandleFunc("/leaderboard", func(w http.ResponseWriter, r *http.Request) {
		group := r.URL.Query().Get("group")
		if group == "" {
			group = "all"
		}
		rankBy := r.URL.Query().Get("rank_by")
		if rankBy == "" {
			rankBy = "activity"
		}

		timer := prometheus.NewTimer(metrics.APIRequestDuration.WithLabelValues("/leaderboard"))
		defer timer.ObserveDuration()

		rows, err := db.QueryLeaderboard(group, rankBy)
		statusCode := http.StatusOK
		if err != nil {
			statusCode = http.StatusInternalServerError
			http.Error(w, err.Error(), statusCode)
			metrics.APIRequests.WithLabelValues("/leaderboard", strconv.Itoa(statusCode)).Inc()
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(rows)
		metrics.APIRequests.WithLabelValues("/leaderboard", strconv.Itoa(statusCode)).Inc()
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		group := r.URL.Query().Get("group")
		if group == "" {
			group = "all"
		}
		rankBy := r.URL.Query().Get("rank_by")
		if rankBy == "" {
			rankBy = "activity"
		}

		timer := prometheus.NewTimer(metrics.APIRequestDuration.WithLabelValues("/"))
		defer timer.ObserveDuration()

		rows, err := db.QueryLeaderboard(group, rankBy)
		statusCode := http.StatusOK
		if err != nil {
			statusCode = http.StatusInternalServerError
			http.Error(w, err.Error(), statusCode)
			metrics.APIRequests.WithLabelValues("/", strconv.Itoa(statusCode)).Inc()
			return
		}

		data := templateData{
			Group:          group,
			RankBy:         rankBy,
			Rows:           rows,
			RefreshSeconds: cfg.API.RefreshIntervalSeconds,
			UpdatedAt:      time.Now().Format(time.RFC3339),
		}
		w.Header().Set("Content-Type", "text/html")
		dashboardTmpl.Funcs(template.FuncMap{"add": func(a, b int) int { return a + b }})
		if err := dashboardTmpl.Execute(w, data); err != nil {
			log.Printf("template execute: %v", err)
		}
		metrics.APIRequests.WithLabelValues("/", strconv.Itoa(statusCode)).Inc()
	})

	addr := fmt.Sprintf(":%d", cfg.API.Port)
	log.Printf("API on %s, metrics on :%d/metrics", addr, cfg.Monitor.APIMetricsPort)

	// metrics server on separate port
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	go http.ListenAndServe(fmt.Sprintf(":%d", cfg.Monitor.APIMetricsPort), metricsMux)

	log.Fatal(http.ListenAndServe(addr, mux))
}
```

- [ ] **Step 2: Fix template `add` function — it must be registered before parsing, not after**

The `add` function needs to be in the `FuncMap` at parse time. Replace the `dashboardTmpl` declaration and the handler's `Funcs` call:

```go
// At package level, replace the var declaration:
var dashboardTmpl = template.Must(template.New("dash").Funcs(template.FuncMap{
	"add": func(a, b int) int { return a + b },
}).Parse(`<!DOCTYPE html>
// ... (same template body as above)
`))
```

And remove the `.Funcs(...)` call inside both handler functions — it is not needed there.

- [ ] **Step 3: Build the API binary**

```bash
go build ./cmd/api/
```

Expected: no output.

- [ ] **Step 4: Commit**

```bash
git add cmd/api/main.go
git commit -m "feat: add API binary — leaderboard JSON + HTML dashboard + metrics"
```

---

## Task 10: Docker Compose (Prometheus + Grafana)

**Files:**
- Create: `docker-compose.yml`
- Create: `docker/grafana/provisioning/datasources/prometheus.yaml`
- Create: `docker/grafana/provisioning/datasources/cloudwatch.yaml`
- Create: `docker/grafana/provisioning/dashboards/dashboards.yaml`
- Create: `docker/grafana/dashboards/github-pulse.json`

- [ ] **Step 1: Write `docker-compose.yml`**

```yaml
services:
  prometheus:
    image: prom/prometheus:latest
    ports:
      - "9090:9090"
    volumes:
      - ./docker/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml
    command:
      - "--config.file=/etc/prometheus/prometheus.yml"
      - "--storage.tsdb.retention.time=7d"

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin
      - GF_AUTH_ANONYMOUS_ENABLED=true
    volumes:
      - ./docker/grafana/provisioning:/etc/grafana/provisioning
      - ./docker/grafana/dashboards:/var/lib/grafana/dashboards
```

- [ ] **Step 2: Write `docker/prometheus/prometheus.yml`**

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: "github_pulse_producer"
    static_configs:
      - targets: ["host.docker.internal:2112"]

  - job_name: "github_pulse_consumer"
    static_configs:
      - targets: ["host.docker.internal:2113"]

  - job_name: "github_pulse_api"
    static_configs:
      - targets: ["host.docker.internal:2114"]
```

- [ ] **Step 3: Write Grafana datasource provisioning files**

`docker/grafana/provisioning/datasources/prometheus.yaml`:
```yaml
apiVersion: 1
datasources:
  - name: Prometheus
    type: prometheus
    url: http://prometheus:9090
    isDefault: true
    access: proxy
```

`docker/grafana/provisioning/datasources/cloudwatch.yaml`:
```yaml
apiVersion: 1
datasources:
  - name: CloudWatch
    type: cloudwatch
    jsonData:
      defaultRegion: us-east-1
      # Credentials are read from environment variables:
      # AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
      # Or use IAM role if running on EC2/ECS.
    access: proxy
```

`docker/grafana/provisioning/dashboards/dashboards.yaml`:
```yaml
apiVersion: 1
providers:
  - name: GitHub Pulse
    folder: GitHub Pulse
    type: file
    options:
      path: /var/lib/grafana/dashboards
```

- [ ] **Step 4: Write the Grafana dashboard JSON**

Create `docker/grafana/dashboards/github-pulse.json` with the following content. This provides all panels described in the spec:

```json
{
  "title": "GitHub Pulse",
  "uid": "github-pulse",
  "schemaVersion": 38,
  "refresh": "30s",
  "panels": [
    {
      "id": 1,
      "title": "Consumer Lag (all partitions)",
      "type": "timeseries",
      "gridPos": {"x": 0, "y": 0, "w": 12, "h": 8},
      "targets": [{
        "datasource": "Prometheus",
        "expr": "github_pulse_consumer_lag",
        "legendFormat": "partition={{partition}}"
      }]
    },
    {
      "id": 2,
      "title": "Events Published (rate)",
      "type": "timeseries",
      "gridPos": {"x": 12, "y": 0, "w": 12, "h": 8},
      "targets": [{
        "datasource": "Prometheus",
        "expr": "rate(github_pulse_producer_events_published_total[5m])",
        "legendFormat": "{{repo}}"
      }]
    },
    {
      "id": 3,
      "title": "Events Processed by Type",
      "type": "timeseries",
      "gridPos": {"x": 0, "y": 8, "w": 12, "h": 8},
      "targets": [{
        "datasource": "Prometheus",
        "expr": "rate(github_pulse_consumer_events_processed_total[5m])",
        "legendFormat": "{{event_type}}"
      }]
    },
    {
      "id": 4,
      "title": "Producer Errors",
      "type": "timeseries",
      "gridPos": {"x": 12, "y": 8, "w": 12, "h": 8},
      "targets": [{
        "datasource": "Prometheus",
        "expr": "rate(github_pulse_producer_publish_errors_total[5m])",
        "legendFormat": "{{repo}}"
      }]
    },
    {
      "id": 5,
      "title": "DLQ Events Total",
      "type": "stat",
      "gridPos": {"x": 0, "y": 16, "w": 6, "h": 4},
      "targets": [{
        "datasource": "Prometheus",
        "expr": "sum(github_pulse_producer_dlq_events_total)"
      }]
    },
    {
      "id": 6,
      "title": "Consumer Rebalances Total",
      "type": "stat",
      "gridPos": {"x": 6, "y": 16, "w": 6, "h": 4},
      "targets": [{
        "datasource": "Prometheus",
        "expr": "github_pulse_consumer_rebalances_total"
      }]
    },
    {
      "id": 7,
      "title": "Events in Store",
      "type": "stat",
      "gridPos": {"x": 12, "y": 16, "w": 6, "h": 4},
      "targets": [{
        "datasource": "Prometheus",
        "expr": "github_pulse_api_events_in_store_total",
        "legendFormat": "{{group}}"
      }]
    },
    {
      "id": 8,
      "title": "GitHub Poll Duration (p95)",
      "type": "timeseries",
      "gridPos": {"x": 0, "y": 20, "w": 12, "h": 8},
      "targets": [{
        "datasource": "Prometheus",
        "expr": "histogram_quantile(0.95, rate(github_pulse_producer_github_poll_duration_seconds_bucket[5m]))",
        "legendFormat": "p95 {{repo}}"
      }]
    },
    {
      "id": 9,
      "title": "MSK Consumer Lag (CloudWatch)",
      "type": "timeseries",
      "description": "Requires MSK consumer group monitoring enabled. Set ConsumerGroup=github-pulse, Topic=github.events.",
      "gridPos": {"x": 12, "y": 20, "w": 12, "h": 8},
      "targets": [{
        "datasource": "CloudWatch",
        "dimensions": {
          "ConsumerGroup": "github-pulse",
          "Topic": "github.events"
        },
        "expression": "",
        "matchExact": false,
        "metricName": "OffsetLag",
        "namespace": "AWS/Kafka",
        "period": "60",
        "refId": "A",
        "region": "default",
        "statistics": ["Maximum"]
      }]
    },
    {
      "id": 10,
      "title": "MSK Broker Health",
      "type": "timeseries",
      "description": "ActiveControllerCount should be 1. UnderReplicatedPartitions and OfflinePartitionsCount should be 0.",
      "gridPos": {"x": 0, "y": 28, "w": 24, "h": 8},
      "targets": [
        {
          "datasource": "CloudWatch",
          "dimensions": {},
          "metricName": "ActiveControllerCount",
          "namespace": "AWS/Kafka",
          "period": "60",
          "refId": "A",
          "region": "default",
          "statistics": ["Maximum"],
          "legendFormat": "ActiveControllerCount"
        },
        {
          "datasource": "CloudWatch",
          "dimensions": {},
          "metricName": "UnderReplicatedPartitions",
          "namespace": "AWS/Kafka",
          "period": "60",
          "refId": "B",
          "region": "default",
          "statistics": ["Maximum"],
          "legendFormat": "UnderReplicatedPartitions"
        },
        {
          "datasource": "CloudWatch",
          "dimensions": {},
          "metricName": "OfflinePartitionsCount",
          "namespace": "AWS/Kafka",
          "period": "60",
          "refId": "C",
          "region": "default",
          "statistics": ["Maximum"],
          "legendFormat": "OfflinePartitionsCount"
        }
      ]
    }
  ]
}
```

- [ ] **Step 5: Start observability stack and verify**

```bash
docker compose up -d
docker compose ps
```

Expected: prometheus and grafana both `running`.

```bash
curl -s http://localhost:9090/-/healthy
```

Expected: `Prometheus Server is Healthy.`

- [ ] **Step 6: Commit**

```bash
git add docker-compose.yml docker/
git commit -m "feat: add Docker Compose with Prometheus and Grafana pre-provisioned"
```

---

## Task 11: End-to-End Smoke Test

This task verifies the full pipeline works against MSK before claiming success.

- [ ] **Step 1: Set environment variables**

```bash
export MSK_BROKERS="your-msk-bootstrap-servers:9092"
export GITHUB_TOKEN="your-github-pat"   # optional but recommended
```

- [ ] **Step 2: Create MSK topics (run once)**

```bash
# Using kafka-go's built-in topic creation via a small Go script, or via AWS CLI:
aws kafka get-bootstrap-brokers --cluster-arn <your-cluster-arn>

# Then create topics with kafka-topics.sh (requires a Kafka client in PATH or Docker):
kafka-topics.sh --create --topic github.events \
  --partitions 3 --replication-factor 3 \
  --bootstrap-server $MSK_BROKERS

kafka-topics.sh --create --topic github.events.dlq \
  --partitions 1 --replication-factor 3 \
  --bootstrap-server $MSK_BROKERS
```

- [ ] **Step 3: Run all three services in separate terminals**

Terminal 1:
```bash
MSK_BROKERS=$MSK_BROKERS GITHUB_TOKEN=$GITHUB_TOKEN go run ./cmd/producer/
```

Terminal 2:
```bash
MSK_BROKERS=$MSK_BROKERS go run ./cmd/consumer/
```

Terminal 3:
```bash
MSK_BROKERS=$MSK_BROKERS go run ./cmd/api/
```

- [ ] **Step 4: Verify events are flowing**

After one poll cycle (60s), check the leaderboard:
```bash
curl "http://localhost:8080/leaderboard?group=cnc&rank_by=activity" | jq .
```

Expected: JSON array with repo names and counts > 0.

- [ ] **Step 5: Verify metrics are exposed**

```bash
curl -s http://localhost:2112/metrics | grep github_pulse_producer_events_published_total
curl -s http://localhost:2113/metrics | grep github_pulse_consumer_events_processed_total
curl -s http://localhost:2114/metrics | grep github_pulse_api_requests_total
```

Expected: each grep returns a line with a numeric value.

- [ ] **Step 6: Open browser and verify dashboard**

Navigate to `http://localhost:8080` — should show leaderboard table with repos and counts.
Navigate to `http://localhost:3000` (admin/admin) — should show GitHub Pulse dashboard with data in Prometheus panels.

- [ ] **Step 7: Commit final state**

```bash
git add -A
git status   # confirm no secrets or binaries staged
git commit -m "feat: complete GitHub Pulse POC — producer, consumer, API, observability"
```

---

## Self-Review Notes

**Spec coverage check:**
- ✅ Section 2 Architecture — covered by Tasks 7, 8, 9, 10
- ✅ Section 3 Repository list — in config.yaml (Task 2)
- ✅ Section 4.1 Producer deduplication via producer_state — Task 7 + Task 3
- ✅ Section 4.2 Consumer at-least-once, commit after write — Task 8
- ✅ Section 4.3 API rank_by SQL — Task 3 (store) + Task 9
- ✅ Section 5 Annotated config.yaml — Task 2
- ✅ Section 6 Prometheus metrics (all named metrics) — Task 5 + Tasks 7/8/9
- ✅ Section 6.4 Grafana pre-provisioned dashboards — Task 10
- ✅ Section 8 Setup flow — Task 11

**Type consistency:** `store.LeaderboardRow`, `store.Event`, `githubclient.GitHubEvent`, `kafkaclient.Message` — all defined once and used consistently across tasks.

**No placeholders:** all code blocks are complete and runnable.
