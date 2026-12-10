package api

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5/middleware"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

type apiKeyCtxKey struct{} // private type: no other package can collide with it

// apiKeyFrom returns the API key ID that Auth stored in the context.
func apiKeyFrom(ctx context.Context) string {
	id, _ := ctx.Value(apiKeyCtxKey{}).(string)
	return id
}

// Auth checks "Authorization: Bearer <key>" on every request.
//
// We never store keys, only their SHA-256 hashes. So we hash what the client
// sent and look the hash up. If the database leaks, the attacker gets hashes
// they can't turn back into working keys.
func (h *Handler) Auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || key == "" {
			writeError(w, http.StatusUnauthorized, "missing API key")
			return
		}
		sum := sha256.Sum256([]byte(key))
		id, err := h.store.APIKeyIDByHash(r.Context(), sum[:])
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusUnauthorized, "invalid API key")
			return
		}
		if err != nil {
			// The database is down or slow: that's our fault (500), not a bad
			// key (401). Never log the key itself.
			slog.ErrorContext(r.Context(), "auth lookup", "err", err,
				"request_id", middleware.GetReqID(r.Context()))
			writeError(w, http.StatusInternalServerError, "internal error")
			return
		}
		// Pass the key ID down to the handlers through the request context.
		ctx := context.WithValue(r.Context(), apiKeyCtxKey{}, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// logRequests writes one structured log line per request, with its request ID.
// It also returns the ID to the client in X-Request-ID, so a user reporting a
// problem can give you the ID and you can find every log line for it.
func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := middleware.GetReqID(r.Context()) // set by middleware.RequestID
		w.Header().Set(middleware.RequestIDHeader, reqID)

		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor) // captures the status code
		next.ServeHTTP(ww, r)
		slog.Info("request",
			"request_id", reqID,
			"method", r.Method, "path", r.URL.Path,
			"status", ww.Status(), "duration_ms", time.Since(start).Milliseconds())
	})
}
