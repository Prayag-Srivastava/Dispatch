package main

import (
	"context"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// TestRunPool_AllJobsAccounted is the Prelude "Done when" check: every one of
// the 100 jobs ends up as either ok or failed, and no goroutine is left behind.
func TestRunPool_AllJobsAccounted(t *testing.T) {
	// goleak.VerifyNone runs at the END of the test (it's deferred) and fails
	// the test if any goroutine other than the test's own is still running.
	// If runPool forgot to close the channel, or forgot wg.Wait(), this fails.
	defer goleak.VerifyNone(t)

	ok, failed := runPool(context.Background(), 5, 100)
	if ok+failed != 100 {
		t.Fatalf("ok+failed = %d+%d = %d, want 100", ok, failed, ok+failed)
	}
	t.Logf("ok=%d failed=%d", ok, failed)
}

// TestRunPool_CancelStopsCleanly simulates Ctrl+C: we cancel the context
// shortly after starting. runPool must return quickly, must not have counted
// more than 100 jobs, and must not leak any goroutine.
func TestRunPool_CancelStopsCleanly(t *testing.T) {
	defer goleak.VerifyNone(t)

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel) // "press Ctrl+C" after 200ms
	defer cancel()

	start := time.Now()
	ok, failed := runPool(ctx, 5, 100)
	elapsed := time.Since(start)

	if ok+failed > 100 {
		t.Fatalf("ok+failed = %d, want <= 100", ok+failed)
	}
	// Without cancellation 100 jobs take ~13s. After cancel, at most the jobs
	// already in the channel buffer are drained, and each fails immediately.
	if elapsed > 3*time.Second {
		t.Fatalf("runPool took %s after cancel, want it to stop quickly", elapsed)
	}
	t.Logf("after cancel: ok=%d failed=%d in %s", ok, failed, elapsed)
}
