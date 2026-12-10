// Package api is the HTTP layer: routing, auth, decoding requests and
// choosing status codes. It holds no SQL; it calls the store.
package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// Handler holds what the HTTP handlers need.
type Handler struct {
	store  *store.Store
	limits Limits
}

// Limits configures the per-key rate limiter (Extension 7): a token bucket
// of Capacity tokens refilled at PerSecond tokens per second. The zero
// value (PerSecond 0) turns rate limiting off.
type Limits struct {
	Capacity  float64
	PerSecond float64
}

// NewRouter builds the whole HTTP API.
func NewRouter(s *store.Store, limits Limits) http.Handler {
	h := &Handler{store: s, limits: limits}
	r := chi.NewRouter()
	r.Use(middleware.RequestID) // gives every request an ID (reuses the client's X-Request-Id if sent)
	r.Use(middleware.Recoverer) // a panic becomes a 500, not a crashed server
	r.Use(logRequests)

	// Health checks: outside the auth group, because load balancers and
	// orchestrators call them without an API key.
	r.Get("/healthz", h.Healthz)
	r.Get("/readyz", h.Readyz)

	r.Group(func(r chi.Router) { // everything in here needs an API key
		r.Use(h.Auth)
		r.Use(h.RateLimit) // after Auth: it limits per API key (Extension 7)
		r.Post("/jobs", h.CreateJob)
		r.Get("/jobs", h.ListJobs) // Extension 8
		r.Get("/stats", h.Stats)   // Extension 8
		r.Get("/jobs/{id}", h.GetJob)
		r.Post("/jobs/{id}/replay", h.Replay)

		r.Post("/schedules", h.CreateSchedule) // Extension 3
		r.Get("/schedules", h.ListSchedules)
		r.Delete("/schedules/{id}", h.DeleteSchedule)

		r.Post("/workflows", h.CreateWorkflow) // Extension 6
		r.Get("/workflows/{id}", h.GetWorkflow)
	})
	return r
}

// Healthz is the LIVENESS check: "is this process alive and not stuck?"
// It deliberately does NOT touch the database. If Postgres is down for a
// minute, a failing liveness check would make the orchestrator restart every
// API server in a loop, which fixes nothing.
func (h *Handler) Healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Readyz is the READINESS check: "can this process serve traffic right
// now?" It pings the database with a short timeout. On failure the load
// balancer stops sending requests here until it passes again, but the
// process isn't restarted.
func (h *Handler) Readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.store.Ping(ctx); err != nil {
		slog.WarnContext(ctx, "readiness check failed", "err", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "database unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}
