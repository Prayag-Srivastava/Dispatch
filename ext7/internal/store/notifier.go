package store

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// NotifyChannel is the Postgres LISTEN/NOTIFY channel workers listen on.
const NotifyChannel = "dispatch_jobs"

// notifier sends "a job is ready in queue X" notifications (Extension 2),
// AFTER the job's insert has committed, coalescing bursts.
//
// WHY NOT NOTIFY INSIDE THE INSERT (what the first version did): at COMMIT,
// Postgres takes one database-wide lock for every transaction that sent a
// NOTIFY, to append to its notification queue in commit order. So inserts
// that notify can only commit ONE AT A TIME. Measured with the load test
// (50 clients): 339 inserts/s with a NOTIFY in each insert, 2,703/s without.
//
// So instead:
//   - CreateJob/Replay commit their own statement as before, then call
//     notifyQueue, which only records the queue name in memory (no I/O).
//   - One goroutine sends the pending queue names in ONE statement
//     (SELECT pg_notify(...) FROM unnest(...)). While that's in flight, new
//     names pile up and go out together in the next one, so a burst of 1,000
//     inserts costs a handful of NOTIFY transactions, not 1,000.
//
// Still true: a worker is never woken for a job that was rolled back (we
// notify only after a successful commit). New: if the API crashes between
// the commit and the NOTIFY, that wake-up is lost; the workers' 5 s
// fallback poll finds the job. That poll exists for lost notifications
// anyway.
type notifier struct {
	s       *Store
	mu      sync.Mutex
	pending map[string]struct{} // queues with new ready jobs, not yet notified
	signal  chan struct{}       // buffer 1: "there is something pending"
}

// StartNotifier makes this Store send NOTIFYs for new ready jobs until ctx
// ends. Call it once, before the Store is used (the API and worker do it at
// startup). Without it the Store sends no notifications and workers fall
// back to polling.
func (s *Store) StartNotifier(ctx context.Context) {
	n := &notifier{s: s, pending: map[string]struct{}{}, signal: make(chan struct{}, 1)}
	s.notifier = n
	go n.run(ctx)
}

// notifyQueue records that queue has a ready job. It never blocks or does I/O.
func (s *Store) notifyQueue(queue string) {
	n := s.notifier
	if n == nil {
		return // notifications not enabled (e.g. in most tests)
	}
	n.mu.Lock()
	n.pending[queue] = struct{}{}
	n.mu.Unlock()
	select {
	case n.signal <- struct{}{}:
	default: // already signalled; the sender will pick this queue up too
	}
}

// notifyReady notifies for job if it can run now (a future run_at can't).
func (s *Store) notifyReady(job *Job) {
	if !job.RunAt.After(time.Now()) {
		s.notifyQueue(job.Queue)
	}
}

func (n *notifier) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.signal:
		}
		n.mu.Lock()
		queues := make([]string, 0, len(n.pending))
		for q := range n.pending {
			queues = append(queues, q)
		}
		clear(n.pending)
		n.mu.Unlock()

		sendCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := n.s.pool.Exec(sendCtx,
			`SELECT pg_notify($1, q) FROM unnest($2::text[]) AS q`, NotifyChannel, queues)
		cancel()
		if err != nil && ctx.Err() == nil {
			// Not fatal: workers will find the jobs with their fallback poll.
			slog.Warn("notify failed; workers will poll", "queues", queues, "err", err)
		}
	}
}
