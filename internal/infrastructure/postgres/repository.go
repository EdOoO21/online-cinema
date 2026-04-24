package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"online-cinema/internal/domain"
	"online-cinema/internal/settings"
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(ctx context.Context, cfg settings.PostgresConfig) (*Repository, error) {
	pool, err := pgxpool.New(ctx, cfg.DSN)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Repository{pool: pool}, nil
}

func (r *Repository) UpsertMetrics(ctx context.Context, records []domain.MetricRecord) error {
	if len(records) == 0 {
		return nil
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	const query = `
INSERT INTO analytics_metrics (
    metric_date,
    metric_name,
    dimension_key,
    dimensions,
    value,
    computed_at
) VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (metric_date, metric_name, dimension_key)
DO UPDATE SET
    dimensions = EXCLUDED.dimensions,
    value = EXCLUDED.value,
    computed_at = EXCLUDED.computed_at`

	for _, record := range records {
		dimensions := record.Dimensions
		if dimensions == nil {
			dimensions = map[string]any{}
		}
		payload, err := json.Marshal(dimensions)
		if err != nil {
			return fmt.Errorf("marshal metric dimensions: %w", err)
		}
		_, err = tx.Exec(
			ctx,
			query,
			record.MetricDate.UTC(),
			record.MetricName,
			record.DimensionKey,
			string(payload),
			record.Value,
			record.ComputedAt.UTC(),
		)
		if err != nil {
			return fmt.Errorf("upsert metric %s/%s: %w", record.MetricName, record.DimensionKey, err)
		}
	}

	return tx.Commit(ctx)
}

func (r *Repository) ListMetricsByDate(ctx context.Context, date time.Time) ([]domain.MetricRecord, error) {
	const query = `
SELECT metric_date, metric_name, dimension_key, dimensions, value, computed_at
FROM analytics_metrics
WHERE metric_date = $1
ORDER BY metric_name, dimension_key`

	rows, err := r.pool.Query(ctx, query, date.UTC())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var records []domain.MetricRecord
	for rows.Next() {
		var (
			record     domain.MetricRecord
			dimensions []byte
		)
		if err := rows.Scan(
			&record.MetricDate,
			&record.MetricName,
			&record.DimensionKey,
			&dimensions,
			&record.Value,
			&record.ComputedAt,
		); err != nil {
			return nil, err
		}
		if len(dimensions) == 0 {
			record.Dimensions = map[string]any{}
		} else if err := json.Unmarshal(dimensions, &record.Dimensions); err != nil {
			return nil, fmt.Errorf("unmarshal metric dimensions: %w", err)
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

func (r *Repository) Close() {
	r.pool.Close()
}
