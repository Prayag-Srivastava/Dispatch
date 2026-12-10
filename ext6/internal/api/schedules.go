package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// CreateSchedule handles POST /schedules (Extension 3).
//
//	{"name":"daily-report","cron":"0 9 * * *","timezone":"Asia/Kolkata",
//	 "type":"webhook","payload":{...}}
//
//	201 created (the response shows next_run_at)
//	400 malformed JSON
//	409 this API key already has a schedule with that name
//	413 body over 1 MB
//	422 missing fields, bad cron expression or unknown time zone
func (h *Handler) CreateSchedule(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "cannot read body")
		return
	}
	var req struct {
		Name     string          `json:"name"`
		Cron     string          `json:"cron"`
		Timezone string          `json:"timezone"`
		Type     string          `json:"type"`
		Payload  json.RawMessage `json:"payload"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid JSON: unexpected data after the object")
		return
	}
	if req.Name == "" || len(req.Name) > 100 || req.Type == "" || req.Cron == "" ||
		len(req.Payload) == 0 || req.Payload[0] != '{' {
		writeError(w, http.StatusUnprocessableEntity, "name (1-100 chars), cron, type and object payload required")
		return
	}
	if req.Timezone == "" {
		req.Timezone = "UTC"
	}
	// Validate here, so the client learns exactly what's wrong (422), and a
	// bad schedule never reaches the table where every scheduler would trip
	// over it.
	if _, err := store.NextRun(req.Cron, req.Timezone, time.Now()); err != nil {
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}

	sc, err := h.store.CreateSchedule(r.Context(), store.NewSchedule{
		APIKeyID: apiKeyFrom(r.Context()),
		Name:     req.Name,
		CronExpr: req.Cron,
		Timezone: req.Timezone,
		JobType:  req.Type,
		Payload:  req.Payload,
	})
	switch {
	case errors.Is(err, store.ErrScheduleExists):
		writeError(w, http.StatusConflict, "a schedule with this name already exists")
	case err != nil:
		slog.ErrorContext(r.Context(), "create schedule", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
	default:
		writeJSON(w, http.StatusCreated, sc)
	}
}

// ListSchedules handles GET /schedules: this API key's schedules.
func (h *Handler) ListSchedules(w http.ResponseWriter, r *http.Request) {
	list, err := h.store.ListSchedules(r.Context(), apiKeyFrom(r.Context()))
	if err != nil {
		slog.ErrorContext(r.Context(), "list schedules", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	if list == nil {
		list = []store.Schedule{} // "[]", not "null", for an empty list
	}
	writeJSON(w, http.StatusOK, list)
}

// DeleteSchedule handles DELETE /schedules/{id}: 204, or 404 if it doesn't
// exist for this key. Jobs it already created are not touched.
func (h *Handler) DeleteSchedule(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusNotFound, "schedule not found")
		return
	}
	err := h.store.DeleteSchedule(r.Context(), apiKeyFrom(r.Context()), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "schedule not found")
	case err != nil:
		slog.ErrorContext(r.Context(), "delete schedule", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}
