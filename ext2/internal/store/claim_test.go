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

// newStore starts Postgres and creates one API key (jobs need an owner).
// It returns the store, the pool and the key's ID.
func newStore(t *testing.T) (*store.Store, *pgxpool.Pool, string) {
	t.Helper()
	pool := testutil.StartPostgres(t)
	s := store.New(pool)
	if _, err := s.CreateAPIKey(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	var keyID string
	if err := pool.QueryRow(context.Background(), `SELECT id::text FROM api_keys LIMIT 1`).Scan(&keyID); err != nil {
		t.Fatal(err)
	}
	return s, pool, keyID
}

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

// TestClaimJob covers the claim query's rules: empty queue -> ErrNoJob,
// oldest ready job first, future run_at is invisible, a claimed job is
// running with attempts+1, locked_by and a lease in the future, and the
// claim wrote an open job_attempts row in the same statement.
func TestClaimJob(t *testing.T) {
	s, pool, _ := newStore(t)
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

	var attempt int
	var worker string
	var open bool
	err = pool.QueryRow(ctx, `SELECT attempt, worker_id, finished_at IS NULL FROM job_attempts WHERE job_id = $1`, older).
		Scan(&attempt, &worker, &open)
	if err != nil || attempt != 1 || worker != "w1" || !open {
		t.Fatalf("attempt row = (%d, %s, open=%v, err=%v), want (1, w1, open)", attempt, worker, open, err)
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
