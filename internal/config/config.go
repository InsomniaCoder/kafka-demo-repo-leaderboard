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

// BrokerList returns the broker list as a slice.
func (k *KafkaConfig) BrokerList() []string {
	return strings.Split(k.Brokers, ",")
}
