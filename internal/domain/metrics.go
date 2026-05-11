package domain

import "time"

type MetricRecord struct {
	MetricDate   time.Time      `json:"metric_date"`
	MetricName   string         `json:"metric_name"`
	DimensionKey string         `json:"dimension_key"`
	Dimensions   map[string]any `json:"dimensions"`
	Value        float64        `json:"value"`
	ComputedAt   time.Time      `json:"computed_at"`
}

type AggregateStats struct {
	MetricDate       time.Time
	RawRecords       int64
	PostgresRecords  int
	ClickHouseTables int
	Duration         time.Duration
}
