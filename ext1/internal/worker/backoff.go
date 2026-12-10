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

// retryDelay is how long a failed job waits before its next attempt:
// exponential backoff with "full jitter", a random wait between 0 and a cap
// that doubles each attempt (2s, 4s, 8s, ... max 10 min).
//
// Why exponential? If the webhook target is overloaded, hitting it again at
// once makes things worse; waiting longer each time gives it room to recover.
//
// Why jitter? The thundering herd: a service goes down and 10,000 jobs fail
// at the same moment. Without jitter they would all retry at exactly +2s,
// then all at +4s, hammering it in synchronized waves. With full jitter the
// retries spread evenly over time.
func retryDelay(attempt int) time.Duration {
	// min(attempt, 10) first: time.Second<<40 would overflow and go negative.
	capD := min(time.Second<<min(attempt, 10), 10*time.Minute) // 2s, 4s, 8s ... max 10 min
	return rand.N(capD)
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
