package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/testutil"
)

// insertJob adds a queued job directly with SQL; runAtOffset moves run_at
// into the past (negative) or future (positive).
func insertJob(t *testing.T, pool *pgxpool.Pool, idemKey string, runAtOffset time.Duration) string {
	t.Helper()
	var id string
	err := pool.QueryRow(context.Background(), `
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, run_at)
		SELECT id, $1, '\x00'::bytea, 'echo', '{}', now() + make_interval(secs => $2)
		FROM api_keys LIMIT 1
		RETURNING id::text`, idemKey, runAtOffset.Seconds()).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func newStore(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	pool := testutil.StartPostgres(t)
	s := store.New(pool)
	if _, err := s.CreateAPIKey(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	return s, pool
}

// TestClaimJob covers the claim query's rules: empty queue -> ErrNoJob,
// oldest ready job first, future run_at is invisible, and a claimed job is
// running with attempts+1, locked_by and a lease in the future.
func TestClaimJob(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()

	if _, err := s.ClaimJob(ctx, "w1", 30); !errors.Is(err, store.ErrNoJob) {
		t.Fatalf("empty queue: err = %v, want ErrNoJob", err)
	}

	newer := insertJob(t, pool, "newer", -1*time.Second)
	older := insertJob(t, pool, "older", -10*time.Second)
	insertJob(t, pool, "future", time.Hour) // not due yet

	j, err := s.ClaimJob(ctx, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if j.ID != older {
		t.Fatalf("claimed %s, want the oldest job %s", j.ID, older)
	}
	if j.Status != "running" || j.Attempts != 1 || j.LockedBy != "w1" {
		t.Fatalf("claimed job = status %s attempts %d locked_by %q, want running 1 w1", j.Status, j.Attempts, j.LockedBy)
	}
	if until := time.Until(j.LeaseExpiresAt); until < 20*time.Second || until > 40*time.Second {
		t.Fatalf("lease expires in %s, want about 30s", until)
	}

	j2, err := s.ClaimJob(ctx, "w2", 30)
	if err != nil || j2.ID != newer {
		t.Fatalf("second claim = %v, %v; want job %s", j2, err, newer)
	}
	// Only the future job is left, and it isn't due.
	if _, err := s.ClaimJob(ctx, "w3", 30); !errors.Is(err, store.ErrNoJob) {
		t.Fatalf("future job: err = %v, want ErrNoJob", err)
	}
}

// TestFail_RetryThenDead: Fail requeues with a future run_at while attempts
// remain, and sets dead on the last attempt.
func TestFail_RetryThenDead(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)
	if _, err := pool.Exec(ctx, `UPDATE jobs SET max_attempts = 2 WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}

	j, err := s.ClaimJob(ctx, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Fail(ctx, j, "w1", errors.New("boom"), time.Minute); err != nil {
		t.Fatal(err)
	}
	var status, lastErr string
	var future bool
	_ = pool.QueryRow(ctx, `SELECT status, last_error, run_at > now() + interval '50 seconds' FROM jobs WHERE id = $1`, id).
		Scan(&status, &lastErr, &future)
	if status != "queued" || lastErr != "boom" || !future {
		t.Fatalf("after first failure: status=%s last_error=%s future_run_at=%v", status, lastErr, future)
	}

	// Make it due again and use the last attempt.
	_, _ = pool.Exec(ctx, `UPDATE jobs SET run_at = now() WHERE id = $1`, id)
	j, err = s.ClaimJob(ctx, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Fail(ctx, j, "w1", errors.New("boom again"), time.Minute); err != nil {
		t.Fatal(err)
	}
	_ = pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, id).Scan(&status)
	if status != "dead" {
		t.Fatalf("after last attempt: status=%s, want dead", status)
	}
}
