package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/testutil"
)

// These tests run Workers in-process (no subprocesses), so they work on any
// OS. crash_test.go has the subprocess tests with real signals.

func setupDB(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	pool := testutil.StartPostgres(t)
	s := store.New(pool)
	if _, err := s.CreateAPIKey(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	return s, pool
}

// enqueue inserts one due job of the given type and payload.
func enqueue(t *testing.T, pool *pgxpool.Pool, idemKey, typ, payload string) string {
	t.Helper()
	var id string
	err := pool.QueryRow(context.Background(), `
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload)
		SELECT id, $1, '\x00'::bytea, $2, $3::jsonb FROM api_keys LIMIT 1
		RETURNING id::text`, idemKey, typ, payload).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// waitForStatus polls until the job has the wanted status.
func waitForStatus(t *testing.T, pool *pgxpool.Pool, id, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var status string
	for time.Now().Before(deadline) {
		_ = pool.QueryRow(context.Background(), `SELECT status FROM jobs WHERE id = $1`, id).Scan(&status)
		if status == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("job %s: status %q after %s, want %q", id, status, timeout, want)
}

func outcomes(t *testing.T, pool *pgxpool.Pool, id string) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT coalesce(outcome, '') FROM job_attempts WHERE job_id = $1 ORDER BY id`, id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var o string
		_ = rows.Scan(&o)
		out = append(out, o)
	}
	return out
}

// startWorker runs w.Run in a goroutine and returns a function that waits
// for it to return.
func startWorker(w *Worker, stopCtx, jobsCtx context.Context) (wait func()) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = w.Run(stopCtx, jobsCtx)
	}()
	return wg.Wait
}

// TestShutdown_ReleasesUnfinishedJob: after SIGTERM (stopCtx) and then the
// drain timeout (jobsCtx), a job that is still running is handed back to the
// queue at once, not left to wait for its lease to expire.
func TestShutdown_ReleasesUnfinishedJob(t *testing.T) {
	s, pool := setupDB(t)
	id := enqueue(t, pool, "long", "sleep", `{"ms": 60000}`)

	stopCtx, stop := context.WithCancel(context.Background())
	jobsCtx, cancelJobs := context.WithCancel(context.Background())
	defer stop()
	defer cancelJobs()
	w := New(Config{ID: "w1", Concurrency: 2, LeaseSeconds: 30, JobTimeout: time.Minute}, s, DemoHandlers())
	wait := startWorker(w, stopCtx, jobsCtx)

	waitForStatus(t, pool, id, "running", 10*time.Second)
	stop()       // "SIGTERM": stop claiming
	cancelJobs() // "drain timeout passed": cancel running jobs
	wait()

	var status string
	var lockedBy *string
	_ = pool.QueryRow(context.Background(), `SELECT status, locked_by FROM jobs WHERE id = $1`, id).Scan(&status, &lockedBy)
	if status != "queued" || lockedBy != nil {
		t.Fatalf("after shutdown: status=%s locked_by=%v, want queued and unlocked", status, lockedBy)
	}
	if got := outcomes(t, pool, id); len(got) != 1 || got[0] != "lost" {
		t.Fatalf("attempt outcomes = %v, want [lost]", got)
	}
}

// TestShutdown_DrainFinishesInFlightJob: SIGTERM alone (stopCtx) lets the
// running job finish and stops claiming new ones.
func TestShutdown_DrainFinishesInFlightJob(t *testing.T) {
	s, pool := setupDB(t)
	id := enqueue(t, pool, "short", "sleep", `{"ms": 1500}`)

	stopCtx, stop := context.WithCancel(context.Background())
	w := New(Config{ID: "w1", Concurrency: 2, LeaseSeconds: 30, JobTimeout: time.Minute}, s, DemoHandlers())
	wait := startWorker(w, stopCtx, context.Background())

	waitForStatus(t, pool, id, "running", 10*time.Second)
	stop()
	later := enqueue(t, pool, "after-signal", "echo", `{}`) // enqueued after "SIGTERM"
	wait()

	waitForStatus(t, pool, id, "succeeded", time.Second)
	waitForStatus(t, pool, later, "queued", time.Second) // never claimed
}

// TestExecute_PermanentErrorKills: a Permanent error, or an unknown job type,
// sends the job straight to dead on the first attempt. A normal error is
// retried with a backoff delay instead.
func TestExecute_PermanentErrorKills(t *testing.T) {
	s, pool := setupDB(t)
	perm := enqueue(t, pool, "perm", "bad", `{}`)
	unknown := enqueue(t, pool, "unknown", "no_such_type", `{}`)
	retry := enqueue(t, pool, "retry", "flaky", `{}`)
	panics := enqueue(t, pool, "panic", "panics", `{}`)

	handlers := map[string]HandlerFunc{
		"bad":    func(context.Context, json.RawMessage) error { return Permanent(errors.New("invalid payload")) },
		"flaky":  func(context.Context, json.RawMessage) error { return errors.New("temporary outage") },
		"panics": func(context.Context, json.RawMessage) error { panic("handler bug") },
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := New(Config{ID: "w1", Concurrency: 2, LeaseSeconds: 30, JobTimeout: time.Minute}, s, handlers)
	wait := startWorker(w, ctx, ctx)

	waitForStatus(t, pool, perm, "dead", 10*time.Second)
	waitForStatus(t, pool, unknown, "dead", 10*time.Second)
	// The flaky and panicking jobs must have had at least one failed attempt.
	// (The panic must not have crashed the worker: it kept processing.)
	deadline := time.Now().Add(10 * time.Second)
	for {
		r, p := outcomes(t, pool, retry), outcomes(t, pool, panics)
		if len(r) > 0 && r[0] == "failed" && len(p) > 0 && p[0] == "failed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("retry outcomes %v, panic outcomes %v: want a failed first attempt", r, p)
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	wait()

	for _, id := range []string{perm, unknown} {
		if got := outcomes(t, pool, id); len(got) != 1 || got[0] != "failed" {
			t.Fatalf("permanent job %s: outcomes %v, want exactly one failed attempt", id, got)
		}
	}
	// Normal errors (and panics) are retried, never killed on the first try:
	// with 5 attempts and growing backoff they can't be dead yet.
	for _, id := range []string{retry, panics} {
		var status, lastErr string
		_ = pool.QueryRow(context.Background(), `SELECT status, coalesce(last_error, '') FROM jobs WHERE id = $1`, id).Scan(&status, &lastErr)
		if status == "dead" {
			t.Fatalf("job %s is dead after a retryable error (last_error %q)", id, lastErr)
		}
	}
}

// TestHeartbeat_KeepsLongJobAlive: a job that runs longer than its lease
// still runs only once, because the heartbeat keeps renewing the lease.
// A second worker's reaper is running the whole time and would steal the
// job if the lease ever expired.
func TestHeartbeat_KeepsLongJobAlive(t *testing.T) {
	s, pool := setupDB(t)
	id := enqueue(t, pool, "long", "sleep", `{"ms": 7000}`) // > 2s lease, > reaper interval

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := Config{Concurrency: 1, LeaseSeconds: 2, JobTimeout: time.Minute}
	cfg.ID = "w1"
	wait1 := startWorker(New(cfg, s, DemoHandlers()), ctx, ctx)
	waitForStatus(t, pool, id, "running", 10*time.Second)
	cfg.ID = "w2"
	wait2 := startWorker(New(cfg, s, DemoHandlers()), ctx, ctx)

	waitForStatus(t, pool, id, "succeeded", 20*time.Second)
	cancel()
	wait1()
	wait2()

	if got := outcomes(t, pool, id); len(got) != 1 || got[0] != "succeeded" {
		t.Fatalf("attempt outcomes = %v, want exactly [succeeded] (one run)", got)
	}
}
