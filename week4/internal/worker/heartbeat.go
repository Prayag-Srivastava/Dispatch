package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// heartbeat runs alongside the handler and keeps the job's lease alive.
//
// LEASES: a worker doesn't lock a job forever; it leases it until
// lease_expires_at. A dead process can't say "I died", so instead a living
// one keeps saying "I'm alive": every lease/3 it pushes the expiry forward.
// If the worker dies, the heartbeats stop, the lease runs out, and the reaper
// requeues the job. Beating every THIRD of the lease means two beats in a row
// can fail (a database hiccup) before the lease is actually lost.
//
// It stops when ctx is cancelled (the handler finished). If it discovers the
// job is no longer ours (the fenced UPDATE matched 0 rows), it cancels the
// job's context so the handler stops wasting work on a job someone else owns.
func (w *Worker) heartbeat(ctx context.Context, job *store.Job, cancelJob context.CancelFunc) {
	t := time.NewTicker(time.Duration(w.lease) * time.Second / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			ok, err := w.store.ExtendLease(ctx, job.ID, w.id, job.Attempts, w.lease)
			if err != nil {
				if ctx.Err() != nil {
					return // the job finished while we were extending: not an error
				}
				slog.Warn("heartbeat failed", "worker_id", w.id, "job_id", job.ID, "err", err)
				continue // a transient DB error: try again next tick
			}
			if !ok { // 0 rows updated: someone else owns this job now
				slog.Warn("lease lost, abandoning job", "worker_id", w.id, "job_id", job.ID)
				cancelJob()
				return
			}
		}
	}
}
