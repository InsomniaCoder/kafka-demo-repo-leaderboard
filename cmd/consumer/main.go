package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/githubpulse/kafka/internal/config"
	githubclient "github.com/githubpulse/kafka/internal/github"
	"github.com/githubpulse/kafka/internal/kafkaclient"
	"github.com/githubpulse/kafka/internal/metrics"
	"github.com/githubpulse/kafka/internal/store"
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

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("shutdown signal received")
		cancel()
	}()

	go func() {
		t := time.NewTicker(15 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				lag := consumer.Lag()
				metrics.ConsumerLag.WithLabelValues("all").Set(float64(lag))
				log.Printf("consumer lag=%d", lag)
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
		if err := processMessage(ctx, db, consumer, msg); err != nil {
			log.Printf("process message: %v", err)
			metrics.ConsumerProcessingErrors.Inc()
		}
		metrics.ConsumerBatchDuration.Observe(time.Since(start).Seconds())
	}
}

func processMessage(ctx context.Context, db *store.DB, consumer *kafkaclient.Consumer, msg kafkaclient.Message) error {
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
	log.Printf("consumed %s [%s] type=%s actor=%s partition=%s offset=%d",
		repo, group, event.Type, event.Actor.Login,
		consumer.PartitionString(msg), msg.Offset)
	return nil
}
