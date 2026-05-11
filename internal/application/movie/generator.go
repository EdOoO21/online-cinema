package movie

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"time"

	"github.com/google/uuid"

	"online-cinema/internal/domain"
	"online-cinema/internal/settings"
)

type Generator struct {
	service *Service
	cfg     settings.GeneratorConfig
	logger  *slog.Logger
	rng     *rand.Rand
}

func NewGenerator(service *Service, cfg settings.GeneratorConfig, logger *slog.Logger) *Generator {
	return &Generator{
		service: service,
		cfg:     cfg,
		logger:  logger,
		rng:     rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (g *Generator) Start(ctx context.Context) {
	if !g.cfg.Enabled {
		return
	}

	go func() {
		ticker := time.NewTicker(g.cfg.Interval)
		defer ticker.Stop()

		g.logger.Info("synthetic movie event generator started", "interval", g.cfg.Interval.String())
		for {
			select {
			case <-ctx.Done():
				g.logger.Info("synthetic movie event generator stopped")
				return
			case <-ticker.C:
				g.emitScenario(ctx)
			}
		}
	}()
}

func (g *Generator) emitScenario(ctx context.Context) {
	userID := fmt.Sprintf("user-%03d", g.rng.Intn(max(g.cfg.Users, 1))+1)
	movieID := fmt.Sprintf("movie-%03d", g.rng.Intn(max(g.cfg.Movies, 1))+1)
	sessionID := uuid.NewString()
	device := randomDevice(g.rng)
	start := time.Now().UTC()
	duration := int32(300 + g.rng.Intn(6_000))

	sequence := []domain.MovieEvent{
		{
			UserID:          userID,
			MovieID:         movieID,
			EventType:       domain.EventViewStarted,
			Timestamp:       start,
			DeviceType:      device,
			SessionID:       sessionID,
			ProgressSeconds: domain.Int32Ptr(0),
		},
	}

	if g.rng.Float64() < 0.55 {
		pauseAt := int32(30 + g.rng.Intn(int(maxInt32(duration/2, 31))))
		sequence = append(sequence,
			domain.MovieEvent{
				UserID:          userID,
				MovieID:         movieID,
				EventType:       domain.EventViewPaused,
				Timestamp:       start.Add(time.Duration(pauseAt) * time.Second),
				DeviceType:      device,
				SessionID:       sessionID,
				ProgressSeconds: domain.Int32Ptr(pauseAt),
			},
			domain.MovieEvent{
				UserID:          userID,
				MovieID:         movieID,
				EventType:       domain.EventViewResumed,
				Timestamp:       start.Add(time.Duration(pauseAt+10+int32(g.rng.Intn(60))) * time.Second),
				DeviceType:      device,
				SessionID:       sessionID,
				ProgressSeconds: domain.Int32Ptr(pauseAt),
			},
		)
	}

	finished := g.rng.Float64() < 0.75
	if finished {
		sequence = append(sequence, domain.MovieEvent{
			UserID:          userID,
			MovieID:         movieID,
			EventType:       domain.EventViewFinished,
			Timestamp:       start.Add(time.Duration(duration) * time.Second),
			DeviceType:      device,
			SessionID:       sessionID,
			ProgressSeconds: domain.Int32Ptr(duration),
		})
	}

	if g.rng.Float64() < 0.25 {
		sequence = append(sequence, domain.MovieEvent{
			UserID:     userID,
			MovieID:    movieID,
			EventType:  domain.EventLiked,
			Timestamp:  start.Add(time.Duration(duration+int32(g.rng.Intn(90))) * time.Second),
			DeviceType: device,
			SessionID:  sessionID,
		})
	}

	if g.rng.Float64() < 0.20 {
		sequence = append(sequence, domain.MovieEvent{
			UserID:     userID,
			MovieID:    fmt.Sprintf("movie-%03d", g.rng.Intn(max(g.cfg.Movies, 1))+1),
			EventType:  domain.EventSearched,
			Timestamp:  start.Add(-time.Duration(1+g.rng.Intn(120)) * time.Second),
			DeviceType: device,
			SessionID:  sessionID,
		})
	}

	for _, event := range sequence {
		if err := ctx.Err(); err != nil {
			return
		}
		if _, err := g.service.Submit(ctx, event); err != nil {
			g.logger.Warn("synthetic movie event publication failed", "error", err)
		}
		if g.cfg.MaxSessionGap > 0 {
			sleep := time.Duration(g.rng.Int63n(int64(g.cfg.MaxSessionGap)))
			select {
			case <-ctx.Done():
				return
			case <-time.After(sleep):
			}
		}
	}
}

func randomDevice(rng *rand.Rand) domain.DeviceType {
	devices := []domain.DeviceType{
		domain.DeviceMobile,
		domain.DeviceDesktop,
		domain.DeviceTV,
		domain.DeviceTablet,
	}
	return devices[rng.Intn(len(devices))]
}

func maxInt32(a, b int32) int32 {
	if a > b {
		return a
	}
	return b
}
