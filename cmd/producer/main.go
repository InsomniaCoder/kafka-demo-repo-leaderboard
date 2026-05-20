package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/githubpulse/kafka/internal/config"
	githubclient "github.com/githubpulse/kafka/internal/github"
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
		log.Printf("poll %s: no new events", repo)
		return
	}

	log.Printf("poll %s: %d new events", repo, len(newEvents))

	ctx := context.Background()
	var lastPublishedID string

	for _, event := range newEvents {
		value, err := json.Marshal(event)
		if err != nil {
			log.Printf("marshal event %s/%s: %v", repo, event.ID, err)
			continue
		}

		if err := publishWithRetry(ctx, producer, []byte(group), value, repo, cfg.Kafka.Producer.Retries, cfg.Kafka.Producer.RetryBackoffMs); err != nil {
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
		log.Printf("published %s: last_id=%s", repo, lastPublishedID)
	}
}

func publishWithRetry(ctx context.Context, producer *kafkaclient.Producer, key, value []byte, repo string, maxRetries, backoffMs int) error {
	backoff := time.Duration(backoffMs) * time.Millisecond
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
