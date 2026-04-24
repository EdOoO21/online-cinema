package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	appaggregation "online-cinema/internal/application/aggregation"
	appmovie "online-cinema/internal/application/movie"
	chrepo "online-cinema/internal/infrastructure/clickhouse"
	"online-cinema/internal/infrastructure/httpapi"
	kafkaproducer "online-cinema/internal/infrastructure/kafka"
	pgrepo "online-cinema/internal/infrastructure/postgres"
	"online-cinema/internal/infrastructure/s3"
	"online-cinema/internal/infrastructure/schema"
	"online-cinema/internal/settings"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		healthcheck()
		return
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := settings.Load()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch cfg.Mode {
	case "movie":
		err = runMovieService(ctx, cfg, logger)
	case "aggregation":
		err = runAggregationService(ctx, cfg, logger)
	default:
		err = fmt.Errorf("unknown APP_MODE %q", cfg.Mode)
	}
	if err != nil {
		logger.Error("service stopped with error", "error", err)
		os.Exit(1)
	}
}

func runMovieService(ctx context.Context, cfg settings.Config, logger *slog.Logger) error {
	schemaBytes, err := os.ReadFile(cfg.Schema.SchemaPath)
	if err != nil {
		return fmt.Errorf("read avro schema: %w", err)
	}

	registry := schema.NewRegistryClient(cfg.Schema.URL)
	registration, err := registerSchemaWithRetry(ctx, registry, cfg.Schema.Subject, string(schemaBytes), logger)
	if err != nil {
		return err
	}
	logger.Info(
		"avro schema registered",
		"subject", registration.Subject,
		"version", registration.Version,
		"schema_id", registration.ID,
	)

	codec := kafkaproducer.NewMovieEventCodec(registration.ID)
	producer := kafkaproducer.NewProducer(cfg.Kafka, codec, logger)
	service := appmovie.NewService(producer, logger)
	defer service.Close()

	generator := appmovie.NewGenerator(service, cfg.Generator, logger)
	generator.Start(ctx)

	mux := http.NewServeMux()
	httpapi.NewMovieHandler(service).Register(mux)
	return serve(ctx, cfg.HTTP.Address, mux, logger)
}

func runAggregationService(ctx context.Context, cfg settings.Config, logger *slog.Logger) error {
	analytics, err := chrepo.NewRepository(ctx, cfg.ClickHouse, logger)
	if err != nil {
		return fmt.Errorf("connect clickhouse: %w", err)
	}

	metrics, err := pgrepo.NewRepository(ctx, cfg.Postgres)
	if err != nil {
		_ = analytics.Close()
		return fmt.Errorf("connect postgres: %w", err)
	}

	var exporter appaggregation.Exporter
	if cfg.Aggregation.ExportEnabled {
		exporter, err = s3.NewExporter(cfg.ObjectStorage, metrics, logger)
		if err != nil {
			_ = analytics.Close()
			metrics.Close()
			return fmt.Errorf("create s3 exporter: %w", err)
		}
	}

	service := appaggregation.NewService(analytics, metrics, exporter, cfg.Aggregation, logger)
	defer service.Close()
	service.Start(ctx)

	mux := http.NewServeMux()
	httpapi.NewAggregationHandler(service).Register(mux)
	return serve(ctx, cfg.HTTP.Address, mux, logger)
}

func serve(ctx context.Context, address string, handler http.Handler, logger *slog.Logger) error {
	server := &http.Server{
		Addr:              address,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("http server started", "address", address)
		errCh <- server.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return err
		}
		err := <-errCh
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func registerSchemaWithRetry(
	ctx context.Context,
	registry *schema.RegistryClient,
	subject string,
	schemaBody string,
	logger *slog.Logger,
) (schema.Registration, error) {
	delay := 500 * time.Millisecond
	var lastErr error
	for attempt := 1; attempt <= 30; attempt++ {
		registration, err := registry.RegisterAvro(ctx, subject, schemaBody)
		if err == nil {
			return registration, nil
		}
		lastErr = err
		logger.Warn("schema registration failed, retrying", "attempt", attempt, "error", err)
		select {
		case <-ctx.Done():
			return schema.Registration{}, ctx.Err()
		case <-time.After(delay):
		}
		delay *= 2
		if delay > 5*time.Second {
			delay = 5 * time.Second
		}
	}
	return schema.Registration{}, fmt.Errorf("register schema after retries: %w", lastErr)
}

func healthcheck() {
	url := "http://localhost:8080/healthz"
	if len(os.Args) > 2 {
		url = os.Args[2]
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		os.Exit(1)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		os.Exit(1)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		os.Exit(1)
	}
}
