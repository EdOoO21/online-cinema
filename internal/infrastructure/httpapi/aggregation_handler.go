package httpapi

import (
	"context"
	"net/http"
	"time"

	"online-cinema/internal/domain"
)

type AggregationService interface {
	Recompute(ctx context.Context, date time.Time) (domain.AggregateStats, error)
	Export(ctx context.Context, date time.Time) (string, error)
}

type AggregationHandler struct {
	service AggregationService
}

func NewAggregationHandler(service AggregationService) *AggregationHandler {
	return &AggregationHandler{service: service}
}

func (h *AggregationHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", h.health)
	mux.HandleFunc("POST /aggregate", h.aggregate)
	mux.HandleFunc("POST /export", h.export)
}

func (h *AggregationHandler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *AggregationHandler) aggregate(w http.ResponseWriter, r *http.Request) {
	date, err := parseDateParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid date", err)
		return
	}

	stats, err := h.service.Recompute(r.Context(), date)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "aggregation failed", err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"date":             stats.MetricDate.Format(time.DateOnly),
		"raw_records":      stats.RawRecords,
		"postgres_records": stats.PostgresRecords,
		"duration":         stats.Duration.String(),
	})
}

func (h *AggregationHandler) export(w http.ResponseWriter, r *http.Request) {
	date, err := parseDateParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid date", err)
		return
	}

	object, err := h.service.Export(r.Context(), date)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "export failed", err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"date":   date.Format(time.DateOnly),
		"object": object,
	})
}

func parseDateParam(r *http.Request) (time.Time, error) {
	value := r.URL.Query().Get("date")
	if value == "" {
		return time.Time{}, errMissingDate
	}
	date, err := time.Parse(time.DateOnly, value)
	if err != nil {
		return time.Time{}, err
	}
	return date, nil
}
