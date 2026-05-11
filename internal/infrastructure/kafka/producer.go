package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"online-cinema/internal/domain"
	"online-cinema/internal/settings"
)

type Producer struct {
	writer *kafkago.Writer
	codec  *MovieEventCodec
	cfg    settings.KafkaConfig
	logger *slog.Logger
}

func NewProducer(cfg settings.KafkaConfig, codec *MovieEventCodec, logger *slog.Logger) *Producer {
	return &Producer{
		writer: &kafkago.Writer{
			Addr:                   kafkago.TCP(cfg.Brokers...),
			Topic:                  cfg.Topic,
			Balancer:               &kafkago.Hash{},
			RequiredAcks:           requiredAcks(cfg.RequiredAcks),
			Async:                  false,
			MaxAttempts:            cfg.MaxAttempts,
			WriteBackoffMin:        cfg.RetryMinDelay,
			WriteBackoffMax:        cfg.RetryMaxDelay,
			AllowAutoTopicCreation: false,
		},
		codec:  codec,
		cfg:    cfg,
		logger: logger,
	}
}

func (p *Producer) Publish(ctx context.Context, event domain.MovieEvent) error {
	payload, err := p.codec.Encode(event)
	if err != nil {
		return fmt.Errorf("encode avro movie event: %w", err)
	}

	key, err := partitionKey(event, p.cfg.PartitionKey)
	if err != nil {
		return err
	}

	msg := kafkago.Message{
		Key:   []byte(key),
		Value: payload,
		Time:  event.Timestamp.UTC(),
		Headers: []kafkago.Header{
			{Key: "schema-subject", Value: []byte("movie-events-value")},
		},
	}

	start := time.Now()
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("publish kafka movie event: %w", err)
	}

	p.logger.Info(
		"movie event published",
		"event_id", event.EventID,
		"event_type", event.EventType,
		"timestamp", event.Timestamp.Format(time.RFC3339Nano),
		"partition_key", p.cfg.PartitionKey,
		"duration", time.Since(start).String(),
	)
	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

func partitionKey(event domain.MovieEvent, keyName string) (string, error) {
	switch keyName {
	case "user_id":
		return event.UserID, nil
	case "movie_id":
		return event.MovieID, nil
	default:
		return "", fmt.Errorf("unsupported kafka partition key %q", keyName)
	}
}

func requiredAcks(value int) kafkago.RequiredAcks {
	switch value {
	case 0:
		return kafkago.RequireNone
	case 1:
		return kafkago.RequireOne
	default:
		return kafkago.RequireAll
	}
}
