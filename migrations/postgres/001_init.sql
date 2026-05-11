CREATE TABLE IF NOT EXISTS analytics_metrics (
    metric_date date NOT NULL,
    metric_name text NOT NULL,
    dimension_key text NOT NULL DEFAULT '',
    dimensions jsonb NOT NULL DEFAULT '{}'::jsonb,
    value double precision NOT NULL,
    computed_at timestamptz NOT NULL,
    PRIMARY KEY (metric_date, metric_name, dimension_key)
);

CREATE INDEX IF NOT EXISTS analytics_metrics_name_date_idx
    ON analytics_metrics (metric_name, metric_date);
