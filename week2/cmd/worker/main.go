// Command worker claims jobs from Postgres and runs them.
// Run several copies: Postgres row locks make them share the work safely.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Prayag-Srivastava/dispatch/internal/config"
	"github.com/Prayag-Srivastava/dispatch/internal/db"
	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/worker"
)

func main() {
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Each claim loop holds a connection only DURING a query, so a few more
	// connections than loops is plenty (the extra ones serve occasional overlap).
	pool, err := db.Connect(ctx, cfg.DatabaseURL, int32(cfg.Concurrency+5))
	if err != nil {
		slog.Error("database", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	w := worker.New(worker.Config{
		ID:           workerID(),
		Concurrency:  cfg.Concurrency,
		LeaseSeconds: cfg.LeaseSeconds,
		JobTimeout:   cfg.JobTimeout,
	}, store.New(pool), worker.DemoHandlers())

	_ = w.Run(ctx) // returns after Ctrl+C / SIGTERM, once running jobs finish
}

// workerID is the hostname plus a short random suffix. The suffix matters:
// two worker processes on the same machine (or a restarted container with the
// same hostname) must never share an ID, because the ID marks job ownership.
func workerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "worker"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return host + "-" + hex.EncodeToString(b)
}
