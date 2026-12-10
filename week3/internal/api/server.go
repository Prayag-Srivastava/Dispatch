// Package api is the HTTP layer: routing, auth, decoding requests and
// choosing status codes. It holds no SQL; it calls the store.
package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// Handler holds what the HTTP handlers need.
type Handler struct {
	store *store.Store
}

// NewRouter builds the whole HTTP API.
func NewRouter(s *store.Store) http.Handler {
	h := &Handler{store: s}
	r := chi.NewRouter()
	r.Use(middleware.RequestID) // gives every request an ID (reuses the client's X-Request-Id if sent)
	r.Use(middleware.Recoverer) // a panic becomes a 500, not a crashed server
	r.Use(logRequests)

	r.Group(func(r chi.Router) { // everything in here needs an API key
		r.Use(h.Auth)
		r.Post("/jobs", h.CreateJob)
		r.Get("/jobs/{id}", h.GetJob)
		r.Post("/jobs/{id}/replay", h.Replay)
	})
	return r
}
