package worker

import (
	"context"
	"math/rand/v2"
	"time"
)

// pollBackoff says how long to wait after `idle` empty polls in a row.
//
// When the queue is empty, workers must not hammer Postgres with claim
// queries in a tight loop (thousands of useless queries per second). So each
// empty poll waits longer, up to a cap. Jitter (randomness) spreads out
// workers that started together, so 30 of them don't all poll at the same
// instant. As soon as a job is found, idle resets to 0 and the queue is
// drained at full speed.
func pollBackoff(idle int) time.Duration {
	base := 50 * time.Millisecond
	d := base << min(idle, 5) // 100ms, 200ms, ... up to 1.6s
	d = min(d, 2*time.Second)
	return d/2 + rand.N(d/2) // jitter: a random point in [d/2, d)
}

// sleep waits for d, but wakes up early if ctx is cancelled, so shutdown is
// instant even when the worker is idle. (time.Sleep can't be interrupted.)
func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
