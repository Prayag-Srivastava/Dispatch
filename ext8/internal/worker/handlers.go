// Package worker claims jobs from Postgres and runs them on a bounded pool
// of goroutines.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"time"
)

// HandlerFunc runs one job. It must respect ctx (stop when it's cancelled):
// the worker uses ctx to enforce the job timeout and to shut down.
type HandlerFunc func(ctx context.Context, payload json.RawMessage) error

// DemoHandlers are used for testing and the load test.
//
// The map is built once at startup and only read afterwards, so many
// goroutines can read it at the same time safely (only concurrent WRITES to
// a map are a data race).
func DemoHandlers() map[string]HandlerFunc {
	return map[string]HandlerFunc{
		// echo does nothing and succeeds: measures the queue's own overhead.
		"echo": func(ctx context.Context, p json.RawMessage) error { return nil },

		// sleep waits payload.ms milliseconds, but stops early if ctx ends
		// (timeout or shutdown). A plain time.Sleep couldn't be interrupted.
		"sleep": func(ctx context.Context, p json.RawMessage) error {
			var in struct {
				Ms int `json:"ms"`
			}
			_ = json.Unmarshal(p, &in) // bad payload = sleep 0
			t := time.NewTimer(time.Duration(in.Ms) * time.Millisecond)
			defer t.Stop()
			select {
			case <-t.C:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},

		// fail_sometimes fails half the time: exercises retries.
		"fail_sometimes": func(ctx context.Context, p json.RawMessage) error {
			if rand.IntN(2) == 0 {
				return errors.New("random failure")
			}
			return nil
		},
	}
}
