// Command receiver is a test webhook endpoint: it verifies Dispatch's
// signature and answers 200 (valid) or 401 (rejected).
//
//	WEBHOOK_SECRET=dev-secret go run ./cmd/receiver   # listens on :9000, POST /hook
package main

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/webhook"
)

func main() {
	secret := []byte(os.Getenv("WEBHOOK_SECRET"))
	if len(secret) == 0 {
		slog.Warn("WEBHOOK_SECRET is empty: only requests signed with an empty secret will verify")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /hook", func(w http.ResponseWriter, r *http.Request) {
		// Read the RAW body: the signature covers these exact bytes.
		// Re-encoding the JSON first would break verification.
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			http.Error(w, "cannot read body", http.StatusBadRequest)
			return
		}
		eventID := r.Header.Get("X-Dispatch-Event-Id")
		if !webhook.Verify(secret, r.Header.Get("X-Dispatch-Timestamp"), r.Header.Get("X-Dispatch-Signature"), body) {
			slog.Warn("rejected", "event_id", eventID)
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}
		// A real receiver would now use eventID to ignore duplicates, e.g.
		// INSERT INTO processed_events (id) ... ON CONFLICT DO NOTHING.
		slog.Info("valid", "event_id", eventID, "body", string(body))
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{
		Addr:              ":9000",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	slog.Info("receiver listening", "addr", srv.Addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
}
