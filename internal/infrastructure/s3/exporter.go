package s3

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"online-cinema/internal/domain"
	"online-cinema/internal/settings"
)

type MetricsReader interface {
	ListMetricsByDate(ctx context.Context, date time.Time) ([]domain.MetricRecord, error)
}

type Exporter struct {
	client  *minio.Client
	metrics MetricsReader
	cfg     settings.ObjectStorageConfig
	logger  *slog.Logger
}

func NewExporter(cfg settings.ObjectStorageConfig, metrics MetricsReader, logger *slog.Logger) (*Exporter, error) {
	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
	})
	if err != nil {
		return nil, err
	}

	return &Exporter{
		client:  client,
		metrics: metrics,
		cfg:     cfg,
		logger:  logger,
	}, nil
}

func (e *Exporter) ExportDaily(ctx context.Context, date time.Time) (string, error) {
	if err := e.ensureBucket(ctx); err != nil {
		return "", err
	}

	records, err := e.metrics.ListMetricsByDate(ctx, date)
	if err != nil {
		return "", fmt.Errorf("read metrics for export: %w", err)
	}

	objectName := fmt.Sprintf("daily/%s/aggregates.json", date.UTC().Format(time.DateOnly))
	payload := map[string]any{
		"date":        date.UTC().Format(time.DateOnly),
		"exported_at": time.Now().UTC(),
		"metrics":     records,
	}
	body, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return "", err
	}

	_, err = e.client.PutObject(
		ctx,
		e.cfg.Bucket,
		objectName,
		bytes.NewReader(body),
		int64(len(body)),
		minio.PutObjectOptions{ContentType: "application/json"},
	)
	if err != nil {
		return "", fmt.Errorf("put object %s: %w", objectName, err)
	}

	e.logger.Info("daily aggregates exported", "bucket", e.cfg.Bucket, "object", objectName, "records", len(records))
	return fmt.Sprintf("s3://%s/%s", e.cfg.Bucket, objectName), nil
}

func (e *Exporter) ensureBucket(ctx context.Context) error {
	exists, err := e.client.BucketExists(ctx, e.cfg.Bucket)
	if err != nil {
		return fmt.Errorf("check bucket %s: %w", e.cfg.Bucket, err)
	}
	if exists {
		return nil
	}
	if err := e.client.MakeBucket(ctx, e.cfg.Bucket, minio.MakeBucketOptions{}); err != nil {
		return fmt.Errorf("create bucket %s: %w", e.cfg.Bucket, err)
	}
	return nil
}
