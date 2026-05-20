package kafkaclient

import (
	"context"
	"fmt"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/scram"

	"github.com/githubpulse/kafka/internal/config"
)

// Message is a decoded Kafka message returned by the Consumer.
type Message struct {
	Key       []byte
	Value     []byte
	Topic     string
	Partition int
	Offset    int64
}

// Consumer wraps a kafka.Reader with manual-commit semantics.
type Consumer struct {
	reader *kafka.Reader
}

// NewConsumer creates a Consumer from the given KafkaConfig.
func NewConsumer(cfg *config.KafkaConfig) *Consumer {
	startOffset := kafka.LastOffset
	if cfg.Consumer.AutoOffsetReset == "earliest" {
		startOffset = kafka.FirstOffset
	}

	readerCfg := kafka.ReaderConfig{
		Brokers:           cfg.BrokerList(),
		Topic:             cfg.Topics.Main,
		GroupID:           cfg.Consumer.GroupID,
		MinBytes:          1,
		MaxBytes:          10e6,
		CommitInterval:    0, // manual commit only
		StartOffset:       startOffset,
		MaxWait:           500 * time.Millisecond,
		HeartbeatInterval: time.Duration(cfg.Consumer.HeartbeatIntervalMs) * time.Millisecond,
		SessionTimeout:    time.Duration(cfg.Consumer.SessionTimeoutMs) * time.Millisecond,
		// Note: max_poll_interval_ms and max_poll_records are not exposed by kafka-go's Reader.
	}

	if cfg.SASLEnabled {
		readerCfg.Dialer = buildDialer(cfg)
	}

	return &Consumer{reader: kafka.NewReader(readerCfg)}
}

func buildDialer(cfg *config.KafkaConfig) *kafka.Dialer {
	mechanism, err := scram.Mechanism(scram.SHA512, cfg.SASLUsername, cfg.SASLPassword)
	if err != nil {
		panic("kafkaclient: failed to create SCRAM mechanism: " + err.Error())
	}

	return &kafka.Dialer{
		Timeout:       10 * time.Second,
		SASLMechanism: mechanism,
	}
}

// FetchMessage retrieves the next message without committing the offset.
func (c *Consumer) FetchMessage(ctx context.Context) (Message, error) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return Message{}, err
	}
	return Message{
		Key:       msg.Key,
		Value:     msg.Value,
		Topic:     msg.Topic,
		Partition: msg.Partition,
		Offset:    msg.Offset,
	}, nil
}

// CommitMessage commits the offset for the supplied message.
func (c *Consumer) CommitMessage(ctx context.Context, msg Message) error {
	return c.reader.CommitMessages(ctx, kafka.Message{
		Topic:     msg.Topic,
		Partition: msg.Partition,
		Offset:    msg.Offset,
	})
}

// Lag returns the number of messages behind the latest offset.
func (c *Consumer) Lag() int64 { return c.reader.Lag() }

// PartitionString returns the partition number as a string (useful for metric labels).
func (c *Consumer) PartitionString(msg Message) string { return fmt.Sprintf("%d", msg.Partition) }

// Close closes the underlying reader.
func (c *Consumer) Close() error { return c.reader.Close() }
