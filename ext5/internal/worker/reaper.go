package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/metrics"
)

// reaperInterval is how often each worker process looks for expired leases.
const reaperInterval = 5 * time.Second

// reaper rescues jobs whose worker died, every reaperInterval, until ctx ends.
//
// It runs in EVERY worker process. That's deliberate: there is no special
// "leader" that could itself die. Running it in many places at once is safe
// because ReapExpired is a single UPDATE: Postgres row locks make sure each
// expired job is rescued by exactly one of them.
func (w *Worker) reaper(ctx context.Context) {
	t := time.NewTicker(reaperInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n, err := w.store.ReapExpired(ctx)
			if err != nil {
				if ctx.Err() == nil {
					slog.Error("reaper failed", "worker_id", w.id, "err", err)
				}
				continue
			}
			metrics.JobsReaped.Add(float64(n)) // Extension 5
			if n > 0 {
				slog.Info("reaper rescued jobs with expired leases", "worker_id", w.id, "count", n)
			}
		}
	}
}
