package worker

import (
	"context"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// Context helpers let handlers report details and read the job ID WITHOUT
// changing HandlerFunc's signature (func(ctx, payload) error). execute puts
// the values into the job's context; a handler that cares reads them.
//
// The key types are private empty structs: no other package can create the
// same key, so nobody can collide with (or overwrite) these values.

type resultKey struct{}

// withResult is used by execute: it puts an empty result in ctx; a handler may fill it in.
func withResult(ctx context.Context, r *store.AttemptResult) context.Context {
	return context.WithValue(ctx, resultKey{}, r)
}

// ResultFrom is called by handlers (e.g. webhook) to report details such as
// the HTTP status and latency. It returns nil outside a worker (e.g. in a
// unit test that calls the handler directly), so callers must check for nil.
func ResultFrom(ctx context.Context) *store.AttemptResult {
	r, _ := ctx.Value(resultKey{}).(*store.AttemptResult)
	return r
}

type jobIDKey struct{}

// withJobID is used by execute to give handlers the job's ID.
func withJobID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, jobIDKey{}, id)
}

// JobIDFrom returns the ID of the job being run ("" outside a worker).
// The webhook handler sends it as X-Dispatch-Event-Id so receivers can drop
// duplicate deliveries (at-least-once means duplicates can happen).
func JobIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(jobIDKey{}).(string)
	return id
}

// NewTestContext returns a context set up the way execute sets it up (job ID
// plus an empty result) and the result itself. It is for tests of handlers
// that live in other packages, such as webhook.
func NewTestContext(ctx context.Context, jobID string) (*store.AttemptResult, context.Context) {
	res := &store.AttemptResult{}
	return res, withJobID(withResult(ctx, res), jobID)
}
