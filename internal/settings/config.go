package settings

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Mode          string
	HTTP          HTTPConfig
	Kafka         KafkaConfig
	Schema        SchemaRegistryConfig
	Generator     GeneratorConfig
	ClickHouse    ClickHouseConfig
	Postgres      PostgresConfig
	Aggregation   AggregationConfig
	ObjectStorage ObjectStorageConfig
}

type HTTPConfig struct {
	Address string
}

type KafkaConfig struct {
	Brokers       []string
	Topic         string
	PartitionKey  string
	RequiredAcks  int
	MaxAttempts   int
	RetryMinDelay time.Duration
	RetryMaxDelay time.Duration
}

type SchemaRegistryConfig struct {
	URL        string
	Subject    string
	SchemaPath string
}

type GeneratorConfig struct {
	Enabled       bool
	Interval      time.Duration
	Users         int
	Movies        int
	MaxSessionGap time.Duration
}

type ClickHouseConfig struct {
	Address  string
	Database string
	Username string
	Password string
}

type PostgresConfig struct {
	DSN string
}

type AggregationConfig struct {
	Interval       time.Duration
	DateOffsetDays int
	RunOnStart     bool
	RetryAttempts  int
	RetryMinDelay  time.Duration
	RetryMaxDelay  time.Duration
	ExportEnabled  bool
}

type ObjectStorageConfig struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Bucket    string
	UseSSL    bool
}

func Load() Config {
	return Config{
		Mode: getEnv("APP_MODE", "movie"),
		HTTP: HTTPConfig{
			Address: getEnv("HTTP_ADDRESS", ":8080"),
		},
		Kafka: KafkaConfig{
			Brokers:       splitCSV(getEnv("KAFKA_BROKERS", "localhost:19092,localhost:19093")),
			Topic:         getEnv("KAFKA_TOPIC", "movie-events"),
			PartitionKey:  getEnv("KAFKA_PARTITION_KEY", "user_id"),
			RequiredAcks:  getInt("KAFKA_REQUIRED_ACKS", -1),
			MaxAttempts:   getInt("KAFKA_MAX_ATTEMPTS", 5),
			RetryMinDelay: getDuration("KAFKA_RETRY_MIN_DELAY", 200*time.Millisecond),
			RetryMaxDelay: getDuration("KAFKA_RETRY_MAX_DELAY", 3*time.Second),
		},
		Schema: SchemaRegistryConfig{
			URL:        getEnv("SCHEMA_REGISTRY_URL", "http://localhost:8081"),
			Subject:    getEnv("SCHEMA_SUBJECT", "movie-events-value"),
			SchemaPath: getEnv("SCHEMA_PATH", "schemas/movie_event.avsc"),
		},
		Generator: GeneratorConfig{
			Enabled:       getBool("GENERATOR_ENABLED", false),
			Interval:      getDuration("GENERATOR_INTERVAL", time.Second),
			Users:         getInt("GENERATOR_USERS", 40),
			Movies:        getInt("GENERATOR_MOVIES", 20),
			MaxSessionGap: getDuration("GENERATOR_MAX_SESSION_GAP", 4*time.Second),
		},
		ClickHouse: ClickHouseConfig{
			Address:  getEnv("CLICKHOUSE_ADDRESS", "localhost:9000"),
			Database: getEnv("CLICKHOUSE_DATABASE", "analytics"),
			Username: getEnv("CLICKHOUSE_USER", "default"),
			Password: getEnv("CLICKHOUSE_PASSWORD", ""),
		},
		Postgres: PostgresConfig{
			DSN: getEnv("POSTGRES_DSN", "postgres://cinema:cinema@localhost:5432/cinema_analytics?sslmode=disable"),
		},
		Aggregation: AggregationConfig{
			Interval:       getDuration("AGGREGATION_INTERVAL", 60*time.Second),
			DateOffsetDays: getInt("AGGREGATION_DATE_OFFSET_DAYS", 0),
			RunOnStart:     getBool("AGGREGATION_RUN_ON_START", true),
			RetryAttempts:  getInt("AGGREGATION_RETRY_ATTEMPTS", 4),
			RetryMinDelay:  getDuration("AGGREGATION_RETRY_MIN_DELAY", 250*time.Millisecond),
			RetryMaxDelay:  getDuration("AGGREGATION_RETRY_MAX_DELAY", 5*time.Second),
			ExportEnabled:  getBool("EXPORT_ENABLED", true),
		},
		ObjectStorage: ObjectStorageConfig{
			Endpoint:  getEnv("S3_ENDPOINT", "localhost:9000"),
			AccessKey: getEnv("S3_ACCESS_KEY", "minioadmin"),
			SecretKey: getEnv("S3_SECRET_KEY", "minioadmin"),
			Bucket:    getEnv("S3_BUCKET", "movie-analytics"),
			UseSSL:    getBool("S3_USE_SSL", false),
		},
	}
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	return fallback
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

func getBool(key string, fallback bool) bool {
	value, ok := os.LookupEnv(key)
	if !ok || value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func getInt(key string, fallback int) int {
	value, ok := os.LookupEnv(key)
	if !ok || value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func getDuration(key string, fallback time.Duration) time.Duration {
	value, ok := os.LookupEnv(key)
	if !ok || value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err == nil {
		return parsed
	}
	seconds, err := strconv.Atoi(value)
	if err == nil {
		return time.Duration(seconds) * time.Second
	}
	return fallback
}
