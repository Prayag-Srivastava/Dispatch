package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/Prayag-Srivastava/dispatch/internal/config"
	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// maxBodyBytes caps a request body: a 2 GB request must not exhaust memory.
const maxBodyBytes = 1 << 20 // 1 MB

// CreateJob handles POST /jobs.
//
//	201 new job created
//	200 same Idempotency-Key and same body as before: the original job
//	400 missing Idempotency-Key, or malformed JSON
//	413 body over 1 MB
//	422 valid JSON that breaks a rule (no type, payload not an object,
//	    or the Idempotency-Key was already used with a different body)
func (h *Handler) CreateJob(w http.ResponseWriter, r *http.Request) {
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" || len(idemKey) > 255 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header required")
		return
	}

	// MaxBytesReader makes reads fail once more than 1 MB has been read, so
	// we never buffer a huge body. io.ReadAll keeps the RAW bytes: we hash
	// exactly what the client sent, so a retry of the same request matches.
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
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"` // kept as raw JSON: we don't care what's inside
		RunAt   *time.Time      `json:"run_at"`  // optional; nil means "now"

		// Extension 1, both optional.
		Priority *int   `json:"priority"` // higher runs first; default 0
		Queue    string `json:"queue"`    // default "default"
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields() // reject typos like "tpye" instead of silently ignoring them
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	// Decode reads ONE JSON value. `{"type":"echo",...} junk` would otherwise
	// be accepted, so make sure nothing but whitespace follows it.
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid JSON: unexpected data after the object")
		return
	}
	// RawMessage holds the value's bytes without surrounding whitespace, so
	// checking the first byte tells us it's an object (not null, [], "x", 5).
	if req.Type == "" || len(req.Payload) == 0 || req.Payload[0] != '{' {
		writeError(w, http.StatusUnprocessableEntity, "type and object payload required")
		return
	}

	// priority is a smallint column: anything outside its range would be a
	// database error (500) instead of the client's mistake (422).
	priority := 0
	if req.Priority != nil {
		priority = *req.Priority
		if priority < -32768 || priority > 32767 {
			writeError(w, http.StatusUnprocessableEntity, "priority must be between -32768 and 32767")
			return
		}
	}
	if req.Queue != "" && !config.ValidQueueName(req.Queue) {
		writeError(w, http.StatusUnprocessableEntity, "queue must be 1-64 characters of a-z, 0-9, _ or -")
		return
	}

	// SHA-256 of the raw body: 32 bytes, cheap to compare, and it lets us
	// detect a client reusing an Idempotency-Key for a DIFFERENT job.
	sum := sha256.Sum256(body)
	job, created, err := h.store.CreateJob(r.Context(), store.NewJob{
		APIKeyID:    apiKeyFrom(r.Context()), // set by the auth middleware
		IdemKey:     idemKey,
		PayloadHash: sum[:],
		Type:        req.Type,
		Payload:     req.Payload,
		RunAt:       req.RunAt,
		Priority:    priority,
		Queue:       req.Queue,
	})
	switch {
	case errors.Is(err, store.ErrIdempotencyMismatch):
		writeError(w, http.StatusUnprocessableEntity, "idempotency key reused with different payload")
	case err != nil:
		slog.ErrorContext(r.Context(), "create job", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
	case created:
		writeJSON(w, http.StatusCreated, job)
	default:
		writeJSON(w, http.StatusOK, job)
	}
}

// GetJob handles GET /jobs/{id}: 200 with the job, or 404 if it doesn't
// exist, belongs to another API key, or the ID isn't a UUID at all.
func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	// Postgres would reject a non-UUID with an error (which we'd turn into a
	// 500). It can't possibly name a job, so it's simply "not found".
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	job, err := h.store.GetJob(r.Context(), apiKeyFrom(r.Context()), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "job not found")
	case err != nil:
		slog.ErrorContext(r.Context(), "get job", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
	default:
		writeJSON(w, http.StatusOK, job)
	}
}

// Replay handles POST /jobs/{id}/replay: move a dead job back to the queue.
//
//	200 with the job (now queued, attempts 0)
//	404 the job doesn't exist, belongs to another key, or the ID isn't a UUID
//	409 the job isn't dead (you can't replay a running or succeeded job)
func (h *Handler) Replay(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	job, err := h.store.Replay(r.Context(), apiKeyFrom(r.Context()), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "job not found")
	case errors.Is(err, store.ErrNotDead):
		writeError(w, http.StatusConflict, "only dead jobs can be replayed")
	case err != nil:
		slog.ErrorContext(r.Context(), "replay job", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
	default:
		writeJSON(w, http.StatusOK, job)
	}
}
