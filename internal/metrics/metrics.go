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
