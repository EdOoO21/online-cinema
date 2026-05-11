package clickhouse

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	chdriver "github.com/ClickHouse/clickhouse-go/v2"

	"online-cinema/internal/domain"
	"online-cinema/internal/settings"
)

type Repository struct {
	db       *sql.DB
	database string
	logger   *slog.Logger
}

func NewRepository(ctx context.Context, cfg settings.ClickHouseConfig, logger *slog.Logger) (*Repository, error) {
	db := chdriver.OpenDB(&chdriver.Options{
		Addr: []string{cfg.Address},
		Auth: chdriver.Auth{
			Database: cfg.Database,
			Username: cfg.Username,
			Password: cfg.Password,
		},
		DialTimeout: 10 * time.Second,
	})
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(time.Hour)

	pingCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, err
	}

	return &Repository{db: db, database: cfg.Database, logger: logger}, nil
}

func (r *Repository) RefreshDailyAggregates(ctx context.Context, date time.Time) (int64, error) {
	dateSQL := date.UTC().Format(time.DateOnly)
	rawCount, err := r.rawCount(ctx, dateSQL)
	if err != nil {
		return 0, err
	}

	statements := []struct {
		name string
		sql  string
	}{
		{name: "daily_metrics_base", sql: r.dailyMetricsBaseSQL(dateSQL)},
		{name: "daily_metrics_retention", sql: r.dailyMetricsRetentionSQL(dateSQL)},
		{name: "daily_top_movies", sql: r.dailyTopMoviesSQL(dateSQL)},
		{name: "retention_cohorts", sql: r.retentionCohortsSQL(dateSQL)},
	}

	for _, statement := range statements {
		start := time.Now()
		if _, err := r.db.ExecContext(ctx, statement.sql); err != nil {
			return rawCount, fmt.Errorf("execute %s: %w", statement.name, err)
		}
		r.logger.Info("clickhouse aggregate refreshed", "table", statement.name, "date", dateSQL, "duration", time.Since(start).String())
	}

	return rawCount, nil
}

func (r *Repository) LoadMetricRecords(ctx context.Context, date time.Time) ([]domain.MetricRecord, error) {
	dateSQL := date.UTC().Format(time.DateOnly)
	records := make([]domain.MetricRecord, 0, 32)

	daily, err := r.loadDailyMetrics(ctx, dateSQL)
	if err != nil {
		return nil, err
	}
	records = append(records, daily...)

	top, err := r.loadTopMovies(ctx, dateSQL)
	if err != nil {
		return nil, err
	}
	records = append(records, top...)

	retention, err := r.loadRetention(ctx, dateSQL)
	if err != nil {
		return nil, err
	}
	records = append(records, retention...)

	return records, nil
}

func (r *Repository) Close() error {
	return r.db.Close()
}

func (r *Repository) rawCount(ctx context.Context, dateSQL string) (int64, error) {
	query := fmt.Sprintf(`
SELECT count()
FROM %s.movie_events_raw
WHERE toDate(timestamp) = toDate('%s')`, r.database, dateSQL)

	var count int64
	if err := r.db.QueryRowContext(ctx, query).Scan(&count); err != nil {
		return 0, fmt.Errorf("count raw events: %w", err)
	}
	return count, nil
}

func (r *Repository) loadDailyMetrics(ctx context.Context, dateSQL string) ([]domain.MetricRecord, error) {
	query := fmt.Sprintf(`
SELECT metric_date, metric_name, value, computed_at
FROM %s.daily_metrics FINAL
WHERE metric_date = toDate('%s')
ORDER BY metric_name`, r.database, dateSQL)

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query daily metrics: %w", err)
	}
	defer rows.Close()

	var records []domain.MetricRecord
	for rows.Next() {
		var record domain.MetricRecord
		if err := rows.Scan(&record.MetricDate, &record.MetricName, &record.Value, &record.ComputedAt); err != nil {
			return nil, err
		}
		record.DimensionKey = ""
		record.Dimensions = map[string]any{}
		records = append(records, record)
	}
	return records, rows.Err()
}

func (r *Repository) loadTopMovies(ctx context.Context, dateSQL string) ([]domain.MetricRecord, error) {
	query := fmt.Sprintf(`
SELECT metric_date, movie_id, views, rank, computed_at
FROM %s.daily_top_movies FINAL
WHERE metric_date = toDate('%s')
ORDER BY rank ASC
LIMIT 10`, r.database, dateSQL)

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query top movies: %w", err)
	}
	defer rows.Close()

	var records []domain.MetricRecord
	for rows.Next() {
		var (
			metricDate time.Time
			movieID    string
			views      uint64
			rank       uint32
			computedAt time.Time
		)
		if err := rows.Scan(&metricDate, &movieID, &views, &rank, &computedAt); err != nil {
			return nil, err
		}
		records = append(records, domain.MetricRecord{
			MetricDate:   metricDate,
			MetricName:   "top_movie_views",
			DimensionKey: movieID,
			Dimensions: map[string]any{
				"movie_id": movieID,
				"rank":     rank,
			},
			Value:      float64(views),
			ComputedAt: computedAt,
		})
	}
	return records, rows.Err()
}

func (r *Repository) loadRetention(ctx context.Context, dateSQL string) ([]domain.MetricRecord, error) {
	query := fmt.Sprintf(`
SELECT cohort_date, life_day, users, cohort_users, retention, computed_at
FROM %s.retention_cohorts FINAL
WHERE cohort_date = toDate('%s')
ORDER BY life_day ASC`, r.database, dateSQL)

	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query retention cohorts: %w", err)
	}
	defer rows.Close()

	var records []domain.MetricRecord
	for rows.Next() {
		var (
			cohortDate  time.Time
			lifeDay     uint8
			users       uint64
			cohortUsers uint64
			retention   float64
			computedAt  time.Time
		)
		if err := rows.Scan(&cohortDate, &lifeDay, &users, &cohortUsers, &retention, &computedAt); err != nil {
			return nil, err
		}
		records = append(records, domain.MetricRecord{
			MetricDate:   cohortDate,
			MetricName:   fmt.Sprintf("retention_day_%d", lifeDay),
			DimensionKey: fmt.Sprintf("day=%d", lifeDay),
			Dimensions: map[string]any{
				"life_day":     lifeDay,
				"users":        users,
				"cohort_users": cohortUsers,
			},
			Value:      retention,
			ComputedAt: computedAt,
		})
	}
	return records, rows.Err()
}

func (r *Repository) dailyMetricsBaseSQL(dateSQL string) string {
	return fmt.Sprintf(`
INSERT INTO %s.daily_metrics
WITH toDate('%s') AS target_date
SELECT target_date, 'dau', toFloat64(uniqExact(user_id)), now64(3)
FROM %s.movie_events_raw
WHERE toDate(timestamp) = target_date
UNION ALL
SELECT target_date, 'avg_watch_seconds',
       if(countIf(event_type = 'VIEW_FINISHED') = 0, 0.0, avgIf(toFloat64(ifNull(progress_seconds, 0)), event_type = 'VIEW_FINISHED')),
       now64(3)
FROM %s.movie_events_raw
WHERE toDate(timestamp) = target_date
UNION ALL
SELECT target_date, 'view_conversion',
       if(countIf(event_type = 'VIEW_STARTED') = 0, 0.0, toFloat64(countIf(event_type = 'VIEW_FINISHED')) / countIf(event_type = 'VIEW_STARTED')),
       now64(3)
FROM %s.movie_events_raw
WHERE toDate(timestamp) = target_date`, r.database, dateSQL, r.database, r.database, r.database)
}

func (r *Repository) dailyMetricsRetentionSQL(dateSQL string) string {
	return fmt.Sprintf(`
INSERT INTO %s.daily_metrics
WITH
    toDate('%s') AS target_date,
    first_activity AS (
        SELECT user_id, min(toDate(timestamp)) AS cohort_date
        FROM %s.movie_events_raw
        WHERE event_type IN ('VIEW_STARTED', 'VIEW_FINISHED')
        GROUP BY user_id
    ),
    returned AS (
        SELECT
            dateDiff('day', f.cohort_date, toDate(e.timestamp)) AS life_day,
            uniqExact(e.user_id) AS returned_users
        FROM %s.movie_events_raw AS e
        INNER JOIN first_activity AS f USING (user_id)
        WHERE f.cohort_date = target_date
          AND dateDiff('day', f.cohort_date, toDate(e.timestamp)) IN (1, 7)
        GROUP BY life_day
    )
SELECT
    target_date,
    concat('retention_d', toString(days.life_day)),
    if(cohort.cohort_users = 0, 0.0, toFloat64(ifNull(returned.returned_users, 0)) / cohort.cohort_users),
    now64(3)
FROM (SELECT arrayJoin([1, 7]) AS life_day) AS days
CROSS JOIN (
    SELECT count() AS cohort_users
    FROM first_activity
    WHERE cohort_date = target_date
) AS cohort
LEFT JOIN returned ON returned.life_day = days.life_day`, r.database, dateSQL, r.database, r.database)
}

func (r *Repository) dailyTopMoviesSQL(dateSQL string) string {
	return fmt.Sprintf(`
INSERT INTO %s.daily_top_movies
WITH toDate('%s') AS target_date
SELECT
    target_date,
    movie_id,
    views,
    toUInt32(row_number() OVER (ORDER BY views DESC, movie_id ASC)) AS rank,
    now64(3)
FROM (
    SELECT movie_id, countIf(event_type = 'VIEW_STARTED') AS views
    FROM %s.movie_events_raw
    WHERE toDate(timestamp) = target_date
    GROUP BY movie_id
    HAVING views > 0
)`, r.database, dateSQL, r.database)
}

func (r *Repository) retentionCohortsSQL(dateSQL string) string {
	return fmt.Sprintf(`
INSERT INTO %s.retention_cohorts
WITH
    toDate('%s') AS target_date,
    first_activity AS (
        SELECT user_id, min(toDate(timestamp)) AS cohort_date
        FROM %s.movie_events_raw
        WHERE event_type IN ('VIEW_STARTED', 'VIEW_FINISHED')
        GROUP BY user_id
    ),
    activity AS (
        SELECT
            dateDiff('day', f.cohort_date, toDate(e.timestamp)) AS life_day,
            uniqExact(e.user_id) AS active_users
        FROM %s.movie_events_raw AS e
        INNER JOIN first_activity AS f USING (user_id)
        WHERE f.cohort_date = target_date
          AND dateDiff('day', f.cohort_date, toDate(e.timestamp)) BETWEEN 0 AND 7
        GROUP BY life_day
    )
SELECT
    target_date,
    toUInt8(days.life_day),
    toUInt64(ifNull(activity.active_users, 0)),
    toUInt64(cohort.cohort_users),
    if(cohort.cohort_users = 0, 0.0, toFloat64(ifNull(activity.active_users, 0)) / cohort.cohort_users),
    now64(3)
FROM (SELECT toInt64(number) AS life_day FROM numbers(8)) AS days
CROSS JOIN (
    SELECT count() AS cohort_users
    FROM first_activity
    WHERE cohort_date = target_date
) AS cohort
LEFT JOIN activity ON activity.life_day = days.life_day`, r.database, dateSQL, r.database, r.database)
}
