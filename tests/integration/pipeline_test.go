package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	chdriver "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
)

func TestMovieEventPipeline(t *testing.T) {
	producerURL := os.Getenv("PRODUCER_URL")
	if producerURL == "" {
		t.Skip("PRODUCER_URL is not set; run with docker compose --profile test up --build --abort-on-container-exit --exit-code-from integration-test integration-test")
	}

	eventID := uuid.NewString()
	timestamp := time.Now().UTC().Truncate(time.Microsecond)
	payload := map[string]any{
		"event_id":         eventID,
		"user_id":          "integration-user-" + eventID[:8],
		"movie_id":         "integration-movie",
		"event_type":       "VIEW_STARTED",
		"timestamp":        timestamp.Format(time.RFC3339Nano),
		"device_type":      "DESKTOP",
		"session_id":       "integration-session-" + eventID[:8],
		"progress_seconds": 0,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, producerURL+"/events", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post event: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected HTTP 202, got %s", resp.Status)
	}

	db := openClickHouse(t)
	defer db.Close()

	var row pipelineRow
	assertEventually(ctx, t, func() (bool, error) {
		found, err := fetchEvent(ctx, db, eventID, &row)
		if err != nil {
			return false, err
		}
		return found, nil
	})

	if row.EventID != eventID {
		t.Fatalf("event_id mismatch: got %s want %s", row.EventID, eventID)
	}
	if row.UserID != payload["user_id"] {
		t.Fatalf("user_id mismatch: got %s want %s", row.UserID, payload["user_id"])
	}
	if row.MovieID != payload["movie_id"] {
		t.Fatalf("movie_id mismatch: got %s want %s", row.MovieID, payload["movie_id"])
	}
	if row.EventType != payload["event_type"] {
		t.Fatalf("event_type mismatch: got %s want %s", row.EventType, payload["event_type"])
	}
	if row.DeviceType != payload["device_type"] {
		t.Fatalf("device_type mismatch: got %s want %s", row.DeviceType, payload["device_type"])
	}
	if row.SessionID != payload["session_id"] {
		t.Fatalf("session_id mismatch: got %s want %s", row.SessionID, payload["session_id"])
	}
	if !row.ProgressSeconds.Valid || row.ProgressSeconds.Int32 != 0 {
		t.Fatalf("progress_seconds mismatch: got %+v want 0", row.ProgressSeconds)
	}
	if row.Timestamp.Sub(timestamp) > time.Second || timestamp.Sub(row.Timestamp) > time.Second {
		t.Fatalf("timestamp mismatch: got %s want near %s", row.Timestamp, timestamp)
	}
}

type pipelineRow struct {
	EventID         string
	UserID          string
	MovieID         string
	EventType       string
	Timestamp       time.Time
	DeviceType      string
	SessionID       string
	ProgressSeconds sql.NullInt32
}

func openClickHouse(t *testing.T) *sql.DB {
	t.Helper()

	address := getenv("CLICKHOUSE_ADDRESS", "localhost:9002")
	database := getenv("CLICKHOUSE_DATABASE", "analytics")
	username := getenv("CLICKHOUSE_USER", "default")
	password := getenv("CLICKHOUSE_PASSWORD", "")

	db := chdriver.OpenDB(&chdriver.Options{
		Addr: []string{address},
		Auth: chdriver.Auth{
			Database: database,
			Username: username,
			Password: password,
		},
		DialTimeout: 10 * time.Second,
	})
	if err := db.Ping(); err != nil {
		db.Close()
		t.Fatalf("ping clickhouse: %v", err)
	}
	return db
}

func fetchEvent(ctx context.Context, db *sql.DB, eventID string, row *pipelineRow) (bool, error) {
	query := fmt.Sprintf(`
SELECT
    toString(event_id),
    user_id,
    movie_id,
    toString(event_type),
    timestamp,
    toString(device_type),
    session_id,
    progress_seconds
FROM analytics.movie_events_raw
WHERE event_id = toUUID('%s')
LIMIT 1`, eventID)

	err := db.QueryRowContext(ctx, query).Scan(
		&row.EventID,
		&row.UserID,
		&row.MovieID,
		&row.EventType,
		&row.Timestamp,
		&row.DeviceType,
		&row.SessionID,
		&row.ProgressSeconds,
	)
	if err == nil {
		return true, nil
	}
	if err == sql.ErrNoRows {
		return false, nil
	}
	return false, err
}

func assertEventually(ctx context.Context, t *testing.T, fn func() (bool, error)) {
	t.Helper()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var lastErr error
	for {
		ok, err := fn()
		if ok {
			return
		}
		if err != nil {
			lastErr = err
		}

		select {
		case <-ctx.Done():
			if lastErr != nil {
				t.Fatalf("condition was not met before timeout: %v", lastErr)
			}
			t.Fatal("condition was not met before timeout")
		case <-ticker.C:
		}
	}
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
