package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// failRetryDelay is how long a failed job waits before its next attempt.
// Week 2 uses a fixed delay; Week 3 replaces it with exponential backoff
// with full jitter (retryDelay).
const failRetryDelay = 2 * time.Second

// Config is what a Worker needs to know.
type Config struct {
	ID           string // unique per process, e.g. hostname-<random>
	Concurrency  int    // how many jobs this process runs at once
	LeaseSeconds int    // how long each claimed job is leased
	JobTimeout   time.Duration
}

// Worker claims and runs jobs. Several Worker processes (or instances in a
// test) can share one database: Postgres row locks keep them from taking the
// same job.
type Worker struct {
	id          string
	store       *store.Store
	handlers    map[string]HandlerFunc // written at startup, read-only after: safe
	concurrency int
	lease       int // seconds
	jobTimeout  time.Duration
}

// New builds a Worker. Zero or negative settings get safe defaults.
func New(cfg Config, s *store.Store, handlers map[string]HandlerFunc) *Worker {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.LeaseSeconds <= 0 {
		cfg.LeaseSeconds = 30
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = time.Minute
	}
	return &Worker{
		id:          cfg.ID,
		store:       s,
		handlers:    handlers,
		concurrency: cfg.Concurrency,
		lease:       cfg.LeaseSeconds,
		jobTimeout:  cfg.JobTimeout,
	}
}

// Run starts `concurrency` claim loops and blocks until ctx is cancelled and
// every loop has finished its current job.
//
// Why a FIXED number of goroutines instead of one per job? Goroutines are
// cheap, but the work isn't: each job may hold a DB connection, an HTTP
// connection and memory. With 10 loops, at most 10 jobs run at once; extra
// jobs wait safely in Postgres. That's backpressure.
func (w *Worker) Run(ctx context.Context) error {
	slog.Info("worker started", "worker_id", w.id, "concurrency", w.concurrency)
	var wg sync.WaitGroup
	for i := 0; i < w.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx)
		}()
	}
	wg.Wait() // returns once every loop has seen ctx cancelled and finished its job
	slog.Info("worker stopped", "worker_id", w.id)
	return nil
}

// loop claims one job at a time until ctx is cancelled.
func (w *Worker) loop(ctx context.Context) {
	idle := 0
	for ctx.Err() == nil {
		job, err := w.store.ClaimJob(ctx, w.id, w.lease)
		if err != nil {
			// A real error (not just "queue empty") is logged, unless it is
			// only the shutdown cancelling the query.
			if !errors.Is(err, store.ErrNoJob) && ctx.Err() == nil {
				slog.Error("claim failed", "worker_id", w.id, "err", err)
			}
			idle++
			sleep(ctx, pollBackoff(idle)) // wait longer each empty poll
			continue
		}
		idle = 0
		w.execute(ctx, job)
	}
}

// execute runs one job's handler and records the result.
//
// IMPORTANT: no database connection or transaction is held while the handler
// runs. ClaimJob's statement has already committed and returned its
// connection to the pool. If we kept a transaction open during a slow job,
// 10 slow jobs would hold all 10 connections and everything would stall.
func (w *Worker) execute(ctx context.Context, job *store.Job) {
	log := slog.With("worker_id", w.id, "job_id", job.ID, "type", job.Type, "attempt", job.Attempts)

	h, ok := w.handlers[job.Type]
	if !ok {
		// Week 3 sends this straight to 'dead' as a permanent error; for now
		// it is retried until max_attempts and then becomes dead.
		if err := w.store.Fail(ctx, job, w.id, fmt.Errorf("unknown job type %q", job.Type), failRetryDelay); err != nil {
			log.Error("record failure", "err", err)
		}
		return
	}

	// Per-job deadline: a handler that hangs can't block this loop forever.
	jctx, cancel := context.WithTimeout(ctx, w.jobTimeout)
	defer cancel()

	if err := h(jctx, job.Payload); err != nil {
		log.Warn("job failed", "err", err)
		if err := w.store.Fail(ctx, job, w.id, err, failRetryDelay); err != nil {
			log.Error("record failure", "err", err)
		}
		return
	}
	if err := w.store.Complete(ctx, job, w.id); err != nil {
		log.Error("record success", "err", err)
	}
}
