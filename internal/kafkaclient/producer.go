package kafkaclient

import (
	"context"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/scram"

	"github.com/githubpulse/kafka/internal/config"
)

// Producer wraps a kafka.Writer for the main topic and a second writer for the DLQ.
type Producer struct {
	writer *kafka.Writer
	dlq    *kafka.Writer
}

// NewProducer creates a Producer from the given KafkaConfig.
func NewProducer(cfg *config.KafkaConfig) *Producer {
	transport := buildTransport(cfg)

	return &Producer{
		writer: newWriter(cfg, cfg.Topics.Main, transport),
		dlq:    newWriter(cfg, cfg.Topics.DLQ, transport),
	}
}

func newWriter(cfg *config.KafkaConfig, topic string, transport *kafka.Transport) *kafka.Writer {
	var acks kafka.RequiredAcks
	switch cfg.Producer.Acks {
	case "0":
		acks = kafka.RequireNone
	case "1":
		acks = kafka.RequireOne
	default:
		acks = kafka.RequireAll
	}

	var compression kafka.Compression
	switch cfg.Producer.CompressionType {
	case "gzip":
		compression = kafka.Gzip
	case "lz4":
		compression = kafka.Lz4
	case "zstd":
		compression = kafka.Zstd
	case "none", "":
		compression = kafka.Compression(0)
	default:
		compression = kafka.Snappy
	}

	w := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.BrokerList()...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           acks,
		MaxAttempts:            cfg.Producer.Retries + 1,
		BatchTimeout:           time.Duration(cfg.Producer.LingerMs) * time.Millisecond,
		BatchSize:              cfg.Producer.BatchSize,
		Compression:            compression,
		AllowAutoTopicCreation: true,
	}

	if transport != nil {
		w.Transport = transport
	}

	return w
}

// buildTransport returns a *kafka.Transport for SASL/SCRAM when enabled, or nil for plaintext.
func buildTransport(cfg *config.KafkaConfig) *kafka.Transport {
	if !cfg.SASLEnabled {
		return nil
	}

	mechanism, err := scram.Mechanism(scram.SHA512, cfg.SASLUsername, cfg.SASLPassword)
	if err != nil {
		panic("kafkaclient: failed to create SCRAM mechanism: " + err.Error())
	}

	return &kafka.Transport{SASL: mechanism}
}

// Publish writes a single message to the main topic.
func (p *Producer) Publish(ctx context.Context, key, value []byte) error {
	return p.writer.WriteMessages(ctx, kafka.Message{Key: key, Value: value})
}

// PublishToDLQ writes a single message to the dead-letter queue topic.
func (p *Producer) PublishToDLQ(ctx context.Context, key, value []byte) error {
	return p.dlq.WriteMessages(ctx, kafka.Message{Key: key, Value: value})
}

// Close flushes and closes both writers.
func (p *Producer) Close() error {
	_ = p.dlq.Close()
	return p.writer.Close()
}
