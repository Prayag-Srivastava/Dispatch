package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/metrics"
	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// finalWriteTimeout bounds the last database write for a job (Complete,
// Fail, Kill, Release). It uses a FRESH context: during shutdown the job's
// context is already cancelled, and a cancelled context would cancel the
// very UPDATE that records the result.
const finalWriteTimeout = 5 * time.Second

// Config is what a Worker needs to know.
type Config struct {
	ID           string // unique per process, e.g. hostname-<random>
	Concurrency  int    // used only when Pools is empty: one "default" pool of this size
	LeaseSeconds int    // how long each claimed job is leased
	JobTimeout   time.Duration

	// Pools (Extension 1): one group of claim loops per entry. Each loop
	// claims only from its pool's queues, highest priority first.
	Pools []Pool

	// ListenDSN (Extension 2): if set, a dedicated connection to this
	// database LISTENs for new jobs and wakes idle loops at once; idle loops
	// then poll only every fallbackPoll. Empty = plain polling (Weeks 2-4).
	ListenDSN string

	// ScheduleInterval (Extension 3): how often this process fires due cron
	// schedules. 0 = defaultScheduleInterval (5 s).
	ScheduleInterval time.Duration

	// StatsInterval (Extension 5): how often queue depth/lag gauges are
	// refreshed from SQL. 0 = defaultStatsInterval (10 s).
	StatsInterval time.Duration
}

// Pool is a group of claim loops that serve the same queues.
//
// WHY SEPARATE POOLS (the starvation trap): with ONE pool serving every
// queue and strict priority, a steady flood of high-priority jobs means the
// low-priority ones are never the "best" job, so they never run. Giving each
// queue its own goroutines (WORKER_QUEUES=critical:5,default:3,low:1)
// guarantees every queue some capacity, however busy the others are. That's
// what Sidekiq does. TestSharedPool_StarvesLow shows the trap happening.
type Pool struct {
	Queues      []string
	Concurrency int
}

// Worker claims and runs jobs. Several Worker processes (or instances in a
// test) can share one database: Postgres row locks keep them from taking the
// same job, and fencing keeps a worker that lost a job from overwriting it.
type Worker struct {
	id         string
	store      *store.Store
	handlers   map[string]HandlerFunc // written at startup, read-only after: safe
	pools      []Pool
	lease      int // seconds
	jobTimeout time.Duration

	// Extension 2. wake maps a queue name to its pool's wake-up channel
	// (nil map when not listening). Built in New, read-only after: safe.
	listenDSN        string
	scheduleInterval time.Duration
	statsInterval    time.Duration
	wake             map[string]chan struct{}
	poolWake         []chan struct{} // poolWake[i] belongs to pools[i]
}

// New builds a Worker. Zero or negative settings get safe defaults.
func New(cfg Config, s *store.Store, handlers map[string]HandlerFunc) *Worker {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.StatsInterval <= 0 {
		cfg.StatsInterval = defaultStatsInterval
	}
	if cfg.ScheduleInterval <= 0 {
		cfg.ScheduleInterval = defaultScheduleInterval
	}
	if len(cfg.Pools) == 0 {
		cfg.Pools = []Pool{{Queues: []string{store.DefaultQueue}, Concurrency: cfg.Concurrency}}
	}
	for i := range cfg.Pools {
		if cfg.Pools[i].Concurrency <= 0 {
			cfg.Pools[i].Concurrency = 1
		}
	}
	if cfg.LeaseSeconds <= 0 {
		cfg.LeaseSeconds = 30
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = time.Minute
	}
	w := &Worker{
		id:               cfg.ID,
		store:            s,
		handlers:         handlers,
		pools:            cfg.Pools,
		lease:            cfg.LeaseSeconds,
		jobTimeout:       cfg.JobTimeout,
		listenDSN:        cfg.ListenDSN,
		scheduleInterval: cfg.ScheduleInterval,
		statsInterval:    cfg.StatsInterval,
		poolWake:         make([]chan struct{}, len(cfg.Pools)),
	}
	if cfg.ListenDSN != "" {
		w.wake = map[string]chan struct{}{}
		for i, p := range cfg.Pools {
			// Buffer of 1: a wake-up that arrives in the instant between a
			// loop's empty claim and its wait isn't lost (it waits in the
			// buffer); an unbuffered send would be dropped and the job would
			// wait for the 5 s fallback poll.
			ch := make(chan struct{}, 1)
			w.poolWake[i] = ch
			for _, q := range p.Queues {
				w.wake[q] = ch
			}
		}
	}
	return w
}

// Run starts every pool's claim loops plus the reaper, and blocks until all
// of them have finished.
//
// TWO CONTEXTS, because stopping has two separate steps:
//
//   - stopCtx ends when we should stop CLAIMING (SIGTERM). The claim loops
//     and the reaper watch it.
//   - jobsCtx ends when RUNNING jobs must stop (the drain timeout passed).
//     Handlers run under it.
//
// If jobs used stopCtx, SIGTERM would cancel every running job instantly
// instead of letting them finish. In tests, passing the same context twice
// means "stop everything at once".
//
// Why a FIXED number of loops? Goroutines are cheap, but the work isn't:
// each job may hold a DB connection, an HTTP connection and memory. With 10
// loops, at most 10 jobs run at once; extra jobs wait safely in Postgres.
// That's backpressure.
func (w *Worker) Run(stopCtx, jobsCtx context.Context) error {
	for _, p := range w.pools {
		slog.Info("worker pool started", "worker_id", w.id, "queues", p.Queues,
			"concurrency", p.Concurrency, "lease_seconds", w.lease)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.reaper(stopCtx)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.scheduler(stopCtx)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.sampleQueues(stopCtx)
	}()
	if w.listenDSN != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.listen(stopCtx)
		}()
	}
	for pi, p := range w.pools {
		for i := 0; i < p.Concurrency; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w.loop(stopCtx, jobsCtx, p.Queues, w.poolWake[pi])
			}()
		}
	}
	wg.Wait() // every loop has stopped claiming and finished (or released) its job
	slog.Info("worker stopped", "worker_id", w.id)
	return nil
}

// loop claims one job at a time from its queues until stopCtx is cancelled.
// The job it is running when that happens still finishes (under jobsCtx).
//
// wake is the pool's wake-up channel, or nil when not listening.
func (w *Worker) loop(stopCtx, jobsCtx context.Context, queues []string, wake chan struct{}) {
	idle := 0
	for stopCtx.Err() == nil {
		job, err := w.store.ClaimJob(stopCtx, w.id, w.lease, queues...)
		if err != nil {
			// A real error (not just "queue empty") is logged, unless it is
			// only the shutdown cancelling the query.
			if !errors.Is(err, store.ErrNoJob) && stopCtx.Err() == nil {
				slog.Error("claim failed", "worker_id", w.id, "err", err)
			}
			idle++
			w.waitIdle(stopCtx, wake, idle) // NOTIFY wake-up, or a poll timer
			continue
		}
		idle = 0
		if wake != nil {
			// Extension 2: we found work, so there may be more. Pass the
			// wake-up on to a sibling loop (never blocks). One coalesced
			// NOTIFY for a burst of jobs wakes one loop; each loop that finds
			// a job wakes the next, so the whole pool is busy within a few
			// claims. When a claim finds nothing, the chain stops.
			select {
			case wake <- struct{}{}:
			default:
			}
		}
		w.execute(jobsCtx, job)
	}
}

// execute runs one job's handler and records the result.
//
// No database connection or transaction is held while the handler runs:
// ClaimJob's statement has already committed. If we kept a transaction open
// during a slow job, a few slow jobs would hold every pooled connection and
// everything would stall.
func (w *Worker) execute(jobsCtx context.Context, job *store.Job) {
	log := slog.With("worker_id", w.id, "job_id", job.ID, "type", job.Type, "attempt", job.Attempts)

	// Per-job deadline: a handler that hangs can't block this loop forever.
	jctx, cancel := context.WithTimeout(jobsCtx, w.jobTimeout)
	defer cancel()

	// Give the handler its job ID and an empty result it may fill in
	// (webhook reports HTTP status and latency). Saved on the attempt row.
	res := &store.AttemptResult{}
	jctx = withJobID(withResult(jctx, res), job.ID)

	// The heartbeat gets its own child context so we can stop it the moment
	// the handler returns (otherwise it would leak, extending a finished
	// job's lease). It can call cancel to abort the handler if we lose the job.
	hbCtx, stopHB := context.WithCancel(jctx)
	go w.heartbeat(hbCtx, job, cancel)
	started := time.Now()
	err := w.runHandler(jctx, job)
	ran := time.Since(started)
	stopHB()

	// Fresh context for the final write (see finalWriteTimeout).
	dbCtx, dbCancel := context.WithTimeout(context.Background(), finalWriteTimeout)
	defer dbCancel()
	var outcome string // for the metrics (Extension 5)
	switch {
	case err == nil:
		outcome = metrics.OutcomeSucceeded
		err = w.store.Complete(dbCtx, job, w.id, res)
	case jobsCtx.Err() != nil:
		// We're shutting down and the drain timeout passed: hand the job back
		// so another worker starts it now, not after the lease expires.
		log.Info("shutdown: releasing unfinished job")
		outcome = metrics.OutcomeReleased
		err = w.store.Release(dbCtx, job, w.id)
	case isPermanent(err):
		log.Warn("job failed permanently", "err", err)
		outcome = metrics.OutcomeDead
		err = w.store.Kill(dbCtx, job, w.id, err, res)
	default:
		log.Warn("job failed, will retry", "err", err)
		outcome = metrics.OutcomeFailed
		err = w.store.Fail(dbCtx, job, w.id, err, retryDelay(job.Attempts), res)
	}
	if errors.Is(err, store.ErrLostOwnership) {
		outcome = metrics.OutcomeLost
	}
	// Recorded once the result is known. A failed DB write (below) is still
	// counted with the handler's outcome: the handler did run.
	metrics.JobFinished(job.Type, outcome, ran)
	if errors.Is(err, store.ErrLostOwnership) {
		// Our lease expired and the job was requeued (maybe it is running
		// elsewhere now). Fencing rejected our write; that's correct.
		log.Warn("lost ownership; result discarded")
	} else if err != nil {
		// e.g. the database is down. The lease will expire and the reaper
		// will requeue the job, so it isn't lost.
		log.Error("record job result", "err", err)
	}
}

// runHandler finds and calls the job's handler. An unknown type is a
// permanent error (no retry can fix it), and a panicking handler becomes an
// ordinary error instead of crashing the whole worker process.
func (w *Worker) runHandler(ctx context.Context, job *store.Job) (err error) {
	h, ok := w.handlers[job.Type]
	if !ok {
		return Permanent(fmt.Errorf("unknown job type %q", job.Type))
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	return h(ctx, job.Payload)
}
