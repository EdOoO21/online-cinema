package movie

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"online-cinema/internal/domain"
)

type Publisher interface {
	Publish(ctx context.Context, event domain.MovieEvent) error
	Close() error
}

type Service struct {
	publisher Publisher
	now       func() time.Time
	logger    *slog.Logger
}

func NewService(publisher Publisher, logger *slog.Logger) *Service {
	return &Service{
		publisher: publisher,
		now:       func() time.Time { return time.Now().UTC() },
		logger:    logger,
	}
}

func (s *Service) Submit(ctx context.Context, event domain.MovieEvent) (string, error) {
	if event.EventID == "" {
		event.EventID = uuid.NewString()
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = s.now()
	} else {
		event.Timestamp = event.Timestamp.UTC()
	}

	if err := event.Validate(); err != nil {
		return "", err
	}
	if err := s.publisher.Publish(ctx, event); err != nil {
		return "", err
	}

	s.logger.Info(
		"movie event accepted",
		"event_id", event.EventID,
		"event_type", event.EventType,
		"timestamp", event.Timestamp.Format(time.RFC3339Nano),
	)
	return event.EventID, nil
}

func (s *Service) Close() error {
	return s.publisher.Close()
}
