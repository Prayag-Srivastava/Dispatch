package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/metrics"
)

// defaultStatsInterval is how often each worker samples queue depth and
// lag from SQL for the metrics (Extension 5).
const defaultStatsInterval = 10 * time.Second

// sampleQueues updates the queue depth/lag gauges until ctx ends. Every
// worker process does it (one cheap query on the partial index every 10 s);
// Grafana takes the max across workers.
func (w *Worker) sampleQueues(ctx context.Context) {
	var known []string
	for _, p := range w.pools {
		known = append(known, p.Queues...)
	}
	sample := func() {
		stats, err := w.store.QueueStats(ctx)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("queue stats", "worker_id", w.id, "err", err)
			}
			return
		}
		metrics.SetQueueStats(stats, known)
	}
	sample() // don't wait 10 s for the first value
	t := time.NewTicker(w.statsInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sample()
		}
	}
}
