package worker

import (
	"context"
	"log/slog"
	"time"
)

// defaultScheduleInterval is how often each worker process checks for due
// schedules (Extension 3). A schedule fires at most this late.
const defaultScheduleInterval = 5 * time.Second

// scheduler fires due cron schedules until ctx (stopCtx) ends.
//
// EVERY worker process runs one. That's on purpose: no leader election, no
// single point of failure. If one worker dies the others keep firing, and
// FireDueSchedules' SKIP LOCKED + per-slot idempotency key mean 3 (or 30)
// schedulers still create exactly one job per slot.
func (w *Worker) scheduler(ctx context.Context) {
	t := time.NewTicker(w.scheduleInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n, err := w.store.FireDueSchedules(ctx)
			if err != nil && ctx.Err() == nil {
				slog.Error("scheduler", "worker_id", w.id, "err", err)
			} else if n > 0 {
				slog.Info("scheduler fired schedules", "worker_id", w.id, "count", n)
			}
		}
	}
}
