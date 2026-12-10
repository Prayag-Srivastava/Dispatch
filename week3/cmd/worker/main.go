// Command worker claims jobs from Postgres and runs them.
// Run several copies: Postgres row locks make them share the work safely.
//
// Shutdown (SIGTERM from Docker/Kubernetes, or Ctrl+C):
//  1. stop claiming new jobs;
//  2. let in-flight jobs finish, for up to drainTimeout;
//  3. cancel whatever is still running; those jobs are Released (requeued);
//  4. close the pool and exit 0.
//
// SIGKILL (kill -9) runs none of this. That's what leases and the reaper are
// for: graceful shutdown is an optimization, the lease is the safety net.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/config"
	"github.com/Prayag-Srivastava/dispatch/internal/db"
	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/worker"
)

// drainTimeout must be shorter than the platform's grace period (Docker
// compose here uses stop_grace_period: 30s; Kubernetes defaults to 30s), so
// we have time to release jobs before SIGKILL arrives.
const drainTimeout = 20 * time.Second

func main() {
	cfg := config.Load()

	// Cancelled on SIGTERM / Ctrl+C: stops CLAIMING.
	stopCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	// Separate context for RUNNING jobs: cancelled only after the drain timeout.
	jobsCtx, cancelJobs := context.WithCancel(context.Background())
	defer cancelJobs()

	// Connect with a plain timeout, not stopCtx: we want to start even if a
	// signal races with startup, and fail clearly if the DB is unreachable.
	connectCtx, cancelConnect := context.WithTimeout(context.Background(), 10*time.Second)
	pool, err := db.Connect(connectCtx, cfg.DatabaseURL, int32(cfg.Concurrency+5))
	cancelConnect()
	if err != nil {
		slog.Error("database", "err", err)
		os.Exit(1)
	}

	w := worker.New(worker.Config{
		ID:           workerID(),
		Concurrency:  cfg.Concurrency,
		LeaseSeconds: cfg.LeaseSeconds,
		JobTimeout:   cfg.JobTimeout,
	}, store.New(pool), worker.DemoHandlers())

	done := make(chan struct{})
	go func() {
		_ = w.Run(stopCtx, jobsCtx) // loops stop claiming when stopCtx ends
		close(done)
	}()

	select {
	case <-done: // Run ended by itself (doesn't happen in normal operation)
	case <-stopCtx.Done():
		slog.Info("shutdown: draining in-flight jobs", "timeout", drainTimeout)
		timer := time.NewTimer(drainTimeout)
		select {
		case <-done: // all jobs finished in time
			timer.Stop()
		case <-timer.C:
			slog.Warn("shutdown: drain timeout, cancelling running jobs")
			cancelJobs() // force handlers to stop; execute releases their jobs
			<-done
		}
	}
	pool.Close()
	slog.Info("shutdown complete")
}

// workerID is the hostname plus a short random suffix. The suffix matters:
// two worker processes on the same machine (or a restarted container with the
// same hostname) must never share an ID, because the ID marks job ownership
// and is half of the fencing token.
func workerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "worker"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return host + "-" + hex.EncodeToString(b)
}
