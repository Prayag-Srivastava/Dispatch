package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Prayag-Srivastava/dispatch/internal/metrics"
)

// TestMetrics_RecordsOutcomesAndDuration: each finished attempt increments
// dispatch_jobs_processed_total with the right outcome label and adds an
// observation to the duration histogram. (Metrics are process-global, so
// the test compares before/after values.)
func TestMetrics_RecordsOutcomesAndDuration(t *testing.T) {
	s, pool := setupDB(t)
	count := func(typ, outcome string) float64 {
		return testutil.ToFloat64(metrics.JobsProcessed.WithLabelValues(typ, outcome))
	}
	before := map[string]float64{
		"ok":    count("m_ok", metrics.OutcomeSucceeded),
		"retry": count("m_retry", metrics.OutcomeFailed),
		"perm":  count("m_perm", metrics.OutcomeDead),
	}
	handlers := map[string]HandlerFunc{
		"m_ok":    func(context.Context, json.RawMessage) error { return nil },
		"m_retry": func(context.Context, json.RawMessage) error { return errors.New("try again") },
		"m_perm":  func(context.Context, json.RawMessage) error { return Permanent(errors.New("never")) },
	}
	idOK := enqueue(t, pool, "a", "m_ok", `{}`)
	idRetry := enqueue(t, pool, "b", "m_retry", `{}`)
	idPerm := enqueue(t, pool, "c", "m_perm", `{}`)

	ctx, cancel := context.WithCancel(context.Background())
	wait := startWorker(New(Config{ID: "w1", Concurrency: 2}, s, handlers), ctx, ctx)
	waitForStatus(t, pool, idOK, "succeeded", 10*time.Second)
	waitForStatus(t, pool, idPerm, "dead", 10*time.Second)
	deadline := time.Now().Add(10 * time.Second)
	for count("m_retry", metrics.OutcomeFailed) == before["retry"] && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	wait()
	_ = idRetry

	if d := count("m_ok", metrics.OutcomeSucceeded) - before["ok"]; d != 1 {
		t.Errorf("succeeded +%v, want +1", d)
	}
	if d := count("m_retry", metrics.OutcomeFailed) - before["retry"]; d < 1 {
		t.Errorf("failed +%v, want at least +1", d)
	}
	if d := count("m_perm", metrics.OutcomeDead) - before["perm"]; d != 1 {
		t.Errorf("dead +%v, want +1", d)
	}
	if n := testutil.CollectAndCount(metrics.JobDuration, "dispatch_job_duration_seconds"); n == 0 {
		t.Error("no duration histogram series recorded")
	}
}

// TestSampler_QueueDepthAndLag: the worker's sampler turns SQL into gauges:
// depth = ready jobs, lag = age of the oldest ready one. Future jobs don't
// count. The worker here serves only "low", so the "default" jobs stay put.
func TestSampler_QueueDepthAndLag(t *testing.T) {
	s, pool := setupDB(t)
	_, err := pool.Exec(context.Background(), `
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, run_at)
		SELECT k.id, 'old' || g, '\x00', 'echo', '{}', now() - interval '30 seconds'
		FROM api_keys k, generate_series(1, 4) g;
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, run_at)
		SELECT id, 'future', '\x00', 'echo', '{}', now() + interval '1 hour' FROM api_keys`)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := New(Config{ID: "w1", Pools: []Pool{{Queues: []string{"low"}, Concurrency: 1}},
		StatsInterval: 100 * time.Millisecond}, s, DemoHandlers())
	wait := startWorker(w, ctx, ctx)
	time.Sleep(500 * time.Millisecond)
	depth := testutil.ToFloat64(metrics.QueueDepth.WithLabelValues("default"))
	lag := testutil.ToFloat64(metrics.QueueLag.WithLabelValues("default"))
	lowDepth := testutil.ToFloat64(metrics.QueueDepth.WithLabelValues("low"))
	cancel()
	wait()

	if depth != 4 {
		t.Errorf("default depth %v, want 4 (the future job isn't ready)", depth)
	}
	if lag < 30 || lag > 40 {
		t.Errorf("default lag %.1fs, want about 30s", lag)
	}
	if lowDepth != 0 {
		t.Errorf("low depth %v, want 0 (served, empty)", lowDepth)
	}
}

// TestMetrics_ReaperCountsRescues: a job left "running" with an expired
// lease (its worker was kill -9'd) is rescued by the reaper, and
// dispatch_jobs_reaped_total goes up: that's how crashes show on the
// dashboard, since the dead worker itself records nothing.
func TestMetrics_ReaperCountsRescues(t *testing.T) {
	s, pool := setupDB(t)
	before := testutil.ToFloat64(metrics.JobsReaped)
	id := enqueue(t, pool, "orphan", "echo", `{}`)
	// (Two Execs: with parameters, pgx sends one statement per call.)
	if _, err := pool.Exec(context.Background(), `
		UPDATE jobs SET status = 'running', attempts = 1, locked_by = 'dead-worker',
		       lease_expires_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO job_attempts (job_id, attempt, worker_id) VALUES ($1, 1, 'dead-worker')`, id); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	wait := startWorker(New(Config{ID: "w1", Concurrency: 1}, s, DemoHandlers()), ctx, ctx)
	waitForStatus(t, pool, id, "succeeded", reaperInterval+10*time.Second)
	cancel()
	wait()
	if d := testutil.ToFloat64(metrics.JobsReaped) - before; d != 1 {
		t.Fatalf("reaped +%v, want +1", d)
	}
}
