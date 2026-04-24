package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"online-cinema/internal/domain"
)

type MovieService interface {
	Submit(ctx context.Context, event domain.MovieEvent) (string, error)
}

type MovieHandler struct {
	service MovieService
}

func NewMovieHandler(service MovieService) *MovieHandler {
	return &MovieHandler{service: service}
}

func (h *MovieHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", h.health)
	mux.HandleFunc("POST /events", h.submitEvent)
}

func (h *MovieHandler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *MovieHandler) submitEvent(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var event domain.MovieEvent
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&event); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON payload", err)
		return
	}

	eventID, err := h.service.Submit(r.Context(), event)
	if err != nil {
		writeError(w, http.StatusBadRequest, "event validation or publication failed", err)
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{"event_id": eventID})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string, err error) {
	type response struct {
		Error   string `json:"error"`
		Details string `json:"details,omitempty"`
	}
	details := ""
	if err != nil {
		details = err.Error()
	}
	writeJSON(w, status, response{Error: message, Details: details})
}

var errMissingDate = errors.New("date query parameter is required in YYYY-MM-DD format")
