package api

import (
	"log/slog"
	"net/http"
	"slices"
	"strconv"

	"github.com/go-chi/chi/v5/middleware"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

const (
	defaultListLimit = 50
	maxListLimit     = 200
)

// jobPage is the GET /jobs response. next_cursor is absent on the last page.
type jobPage struct {
	Jobs       []*store.Job `json:"jobs"`
	NextCursor string       `json:"next_cursor,omitempty"`
}

// ListJobs handles GET /jobs?status=dead&limit=50&cursor=... (Extension 8):
// this key's jobs, newest first. Pass next_cursor back as cursor to get the
// next page.
//
//	200 {"jobs": [...], "next_cursor": "..."}
//	422 unknown status, or limit not 1-200
//	400 a cursor we didn't produce
func (h *Handler) ListJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	status := q.Get("status")
	if status != "" && !slices.Contains(store.JobStatuses, status) {
		writeError(w, http.StatusUnprocessableEntity, "status must be one of queued, running, succeeded, failed, dead")
		return
	}
	limit := defaultListLimit
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxListLimit {
			writeError(w, http.StatusUnprocessableEntity, "limit must be 1-200")
			return
		}
		limit = n
	}
	var after *store.Cursor
	if s := q.Get("cursor"); s != "" {
		c, err := store.DecodeCursor(s)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid cursor")
			return
		}
		after = &c
	}

	jobs, next, err := h.store.ListJobs(r.Context(), apiKeyFrom(r.Context()), status, limit, after)
	if err != nil {
		slog.ErrorContext(r.Context(), "list jobs", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	page := jobPage{Jobs: jobs}
	if page.Jobs == nil {
		page.Jobs = []*store.Job{} // JSON [] rather than null
	}
	if next != nil {
		page.NextCursor = next.Encode()
	}
	writeJSON(w, http.StatusOK, page)
}

// Stats handles GET /stats (Extension 8): this key's job counts per status
// and per-queue backlog (ready jobs and the oldest one's wait).
func (h *Handler) Stats(w http.ResponseWriter, r *http.Request) {
	st, err := h.store.JobStats(r.Context(), apiKeyFrom(r.Context()))
	if err != nil {
		slog.ErrorContext(r.Context(), "stats", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, st)
}
