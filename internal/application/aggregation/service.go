package aggregation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"online-cinema/internal/domain"
	"online-cinema/internal/settings"
)

type AnalyticsStore interface {
	RefreshDailyAggregates(ctx context.Context, date time.Time) (int64, error)
	LoadMetricRecords(ctx context.Context, date time.Time) ([]domain.MetricRecord, error)
	Close() error
}

type MetricsStore interface {
	UpsertMetrics(ctx context.Context, records []domain.MetricRecord) error
	ListMetricsByDate(ctx context.Context, date time.Time) ([]domain.MetricRecord, error)
	Close()
}

type Exporter interface {
	ExportDaily(ctx context.Context, date time.Time) (string, error)
}

type Service struct {
	analytics AnalyticsStore
	metrics   MetricsStore
	exporter  Exporter
	cfg       settings.AggregationConfig
	logger    *slog.Logger
}

func NewService(
	analytics AnalyticsStore,
	metrics MetricsStore,
	exporter Exporter,
	cfg settings.AggregationConfig,
	logger *slog.Logger,
) *Service {
	return &Service{
		analytics: analytics,
		metrics:   metrics,
		exporter:  exporter,
		cfg:       cfg,
		logger:    logger,
	}
}

func (s *Service) Start(ctx context.Context) {
	go func() {
		if s.cfg.RunOnStart {
			s.runScheduledCycle(ctx)
		}

		ticker := time.NewTicker(s.cfg.Interval)
		defer ticker.Stop()

		s.logger.Info("aggregation scheduler started", "interval", s.cfg.Interval.String())
		for {
			select {
			case <-ctx.Done():
				s.logger.Info("aggregation scheduler stopped")
				return
			case <-ticker.C:
				s.runScheduledCycle(ctx)
			}
		}
	}()
}

func (s *Service) Recompute(ctx context.Context, date time.Time) (domain.AggregateStats, error) {
	date = normalizeDate(date)
	start := time.Now()
	s.logger.Info("aggregation cycle started", "date", date.Format(time.DateOnly))

	rawRecords, err := s.analytics.RefreshDailyAggregates(ctx, date)
	if err != nil {
		return domain.AggregateStats{}, fmt.Errorf("refresh clickhouse aggregates: %w", err)
	}

	records, err := s.analytics.LoadMetricRecords(ctx, date)
	if err != nil {
		return domain.AggregateStats{}, fmt.Errorf("load materialized metrics: %w", err)
	}

	if len(records) > 0 {
		if err := withRetry(ctx, s.cfg, func() error {
			return s.metrics.UpsertMetrics(ctx, records)
		}); err != nil {
			return domain.AggregateStats{}, fmt.Errorf("upsert postgres metrics: %w", err)
		}
	}

	stats := domain.AggregateStats{
		MetricDate:       date,
		RawRecords:       rawRecords,
		PostgresRecords:  len(records),
		ClickHouseTables: 3,
		Duration:         time.Since(start),
	}

	s.logger.Info(
		"aggregation cycle completed",
		"date", date.Format(time.DateOnly),
		"raw_records", stats.RawRecords,
		"postgres_records", stats.PostgresRecords,
		"duration", stats.Duration.String(),
	)

	return stats, nil
}

func (s *Service) Export(ctx context.Context, date time.Time) (string, error) {
	if s.exporter == nil {
		return "", errors.New("exporter is not configured")
	}
	return withRetryValue(ctx, s.cfg, func() (string, error) {
		return s.exporter.ExportDaily(ctx, normalizeDate(date))
	})
}

func (s *Service) Close() {
	if s.analytics != nil {
		_ = s.analytics.Close()
	}
	if s.metrics != nil {
		s.metrics.Close()
	}
}

func (s *Service) runScheduledCycle(ctx context.Context) {
	date := normalizeDate(time.Now().UTC().AddDate(0, 0, s.cfg.DateOffsetDays))
	stats, err := s.Recompute(ctx, date)
	if err != nil {
		s.logger.Error("scheduled aggregation failed", "date", date.Format(time.DateOnly), "error", err)
		return
	}
	if s.cfg.ExportEnabled && s.exporter != nil {
		object, err := s.Export(ctx, date)
		if err != nil {
			s.logger.Error("scheduled export failed", "date", date.Format(time.DateOnly), "error", err)
			return
		}
		s.logger.Info("scheduled export completed", "date", stats.MetricDate.Format(time.DateOnly), "object", object)
	}
}

func normalizeDate(date time.Time) time.Time {
	year, month, day := date.UTC().Date()
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}

func withRetry(ctx context.Context, cfg settings.AggregationConfig, fn func() error) error {
	_, err := withRetryValue(ctx, cfg, func() (struct{}, error) {
		return struct{}{}, fn()
	})
	return err
}

func withRetryValue[T any](ctx context.Context, cfg settings.AggregationConfig, fn func() (T, error)) (T, error) {
	var zero T
	attempts := cfg.RetryAttempts
	if attempts < 1 {
		attempts = 1
	}
	delay := cfg.RetryMinDelay
	if delay <= 0 {
		delay = 250 * time.Millisecond
	}

	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		value, err := fn()
		if err == nil {
			return value, nil
		}
		lastErr = err
		if attempt == attempts {
			break
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-time.After(delay):
		}
		delay *= 2
		if cfg.RetryMaxDelay > 0 && delay > cfg.RetryMaxDelay {
			delay = cfg.RetryMaxDelay
		}
	}
	return zero, lastErr
}
