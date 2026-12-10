package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// attemptOutcomes returns the outcome of each job_attempts row of a job, in
// attempt order ("" for a row that is still open).
func attemptOutcomes(t *testing.T, pool *pgxpool.Pool, jobID string) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT coalesce(outcome, '') FROM job_attempts WHERE job_id = $1 ORDER BY id`, jobID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var o string
		if err := rows.Scan(&o); err != nil {
			t.Fatal(err)
		}
		out = append(out, o)
	}
	return out
}

func jobRow(t *testing.T, pool *pgxpool.Pool, id string) (status string, lockedBy *string, attempts int) {
	t.Helper()
	err := pool.QueryRow(context.Background(),
		`SELECT status, locked_by, attempts FROM jobs WHERE id = $1`, id).Scan(&status, &lockedBy, &attempts)
	if err != nil {
		t.Fatal(err)
	}
	return status, lockedBy, attempts
}

// TestZombieCannotComplete is the Week 3 zombie test (no processes needed).
//
// Worker A claims a job, "freezes" past its lease, the reaper requeues it,
// worker B claims it. When A wakes up and calls Complete with its old token
// (A, attempts 1), fencing must reject it and leave B's run untouched.
func TestZombieCannotComplete(t *testing.T) {
	s, pool, _ := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)

	jobA, err := s.ClaimJob(ctx, "A", 30)
	if err != nil || jobA.Attempts != 1 {
		t.Fatalf("A claim: %v attempts=%v", err, jobA)
	}

	// Force A's lease to expire, as if A froze for longer than the lease.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	n, err := s.ReapExpired(ctx)
	if err != nil || n != 1 {
		t.Fatalf("ReapExpired = %d, %v; want 1, nil", n, err)
	}

	jobB, err := s.ClaimJob(ctx, "B", 30)
	if err != nil || jobB.ID != id || jobB.Attempts != 2 {
		t.Fatalf("B claim = %+v, %v; want job %s with attempts 2", jobB, err, id)
	}

	// A wakes up. Every kind of write it might try must be fenced out.
	if err := s.Complete(ctx, jobA, "A", nil); !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("zombie Complete: err = %v, want ErrLostOwnership", err)
	}
	if err := s.Fail(ctx, jobA, "A", errors.New("late failure"), time.Second, nil); !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("zombie Fail: err = %v, want ErrLostOwnership", err)
	}
	if ok, err := s.ExtendLease(ctx, jobA.ID, "A", jobA.Attempts, 30); ok || err != nil {
		t.Fatalf("zombie ExtendLease = %v, %v; want false, nil", ok, err)
	}

	status, lockedBy, attempts := jobRow(t, pool, id)
	if status != "running" || lockedBy == nil || *lockedBy != "B" || attempts != 2 {
		t.Fatalf("after zombie writes: status=%s locked_by=%v attempts=%d, want running B 2", status, lockedBy, attempts)
	}
	// History: attempt 1 lost (reaped), attempt 2 still open (B is running it).
	if got := attemptOutcomes(t, pool, id); len(got) != 2 || got[0] != "lost" || got[1] != "" {
		t.Fatalf("attempt outcomes = %v, want [lost, (open)]", got)
	}

	// B, the real owner, can still finish normally.
	if err := s.Complete(ctx, jobB, "B", nil); err != nil {
		t.Fatalf("B Complete: %v", err)
	}
	if got := attemptOutcomes(t, pool, id); got[1] != "succeeded" {
		t.Fatalf("attempt outcomes = %v, want [lost, succeeded]", got)
	}
}

// TestFail_SetsFutureRunAt: a failure with attempts left requeues the job
// with run_at = now() + delay and records the error.
func TestFail_SetsFutureRunAt(t *testing.T) {
	s, pool, _ := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)

	j, err := s.ClaimJob(ctx, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Fail(ctx, j, "w1", errors.New("boom"), time.Minute, nil); err != nil {
		t.Fatal(err)
	}
	var status, lastErr string
	var future, unlocked bool
	err = pool.QueryRow(ctx, `
		SELECT status, last_error, run_at > now() + interval '50 seconds', locked_by IS NULL
		FROM jobs WHERE id = $1`, id).Scan(&status, &lastErr, &future, &unlocked)
	if err != nil {
		t.Fatal(err)
	}
	if status != "queued" || lastErr != "boom" || !future || !unlocked {
		t.Fatalf("after Fail: status=%s last_error=%s future_run_at=%v unlocked=%v", status, lastErr, future, unlocked)
	}
	// A future run_at hides it from the claim query.
	if _, err := s.ClaimJob(ctx, "w2", 30); !errors.Is(err, store.ErrNoJob) {
		t.Fatalf("claim during backoff: err = %v, want ErrNoJob", err)
	}
	if got := attemptOutcomes(t, pool, id); len(got) != 1 || got[0] != "failed" {
		t.Fatalf("attempt outcomes = %v, want [failed]", got)
	}
}

// TestFail_LastAttemptIsDead: failing the final allowed attempt sets dead.
func TestFail_LastAttemptIsDead(t *testing.T) {
	s, pool, _ := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)
	if _, err := pool.Exec(ctx, `UPDATE jobs SET max_attempts = 2 WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}

	for attempt := 1; attempt <= 2; attempt++ {
		j, err := s.ClaimJob(ctx, "w1", 30)
		if err != nil {
			t.Fatalf("claim %d: %v", attempt, err)
		}
		if err := s.Fail(ctx, j, "w1", errors.New("boom"), 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	if status, _, _ := jobRow(t, pool, id); status != "dead" {
		t.Fatalf("after last attempt: status=%s, want dead", status)
	}
}

// TestKill_IsDeadImmediately: a permanent failure skips the remaining attempts.
func TestKill_IsDeadImmediately(t *testing.T) {
	s, pool, _ := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)

	j, err := s.ClaimJob(ctx, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Kill(ctx, j, "w1", errors.New("bad payload"), nil); err != nil {
		t.Fatal(err)
	}
	status, _, attempts := jobRow(t, pool, id)
	if status != "dead" || attempts != 1 {
		t.Fatalf("after Kill: status=%s attempts=%d, want dead 1 (of 5 allowed)", status, attempts)
	}
	if err := s.Kill(ctx, j, "w1", errors.New("again"), nil); !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("second Kill: err = %v, want ErrLostOwnership", err)
	}
}

// TestRelease_RequeuesNow: shutdown hands the job back, runnable at once.
func TestRelease_RequeuesNow(t *testing.T) {
	s, pool, _ := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)

	j, err := s.ClaimJob(ctx, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Release(ctx, j, "w1"); err != nil {
		t.Fatal(err)
	}
	again, err := s.ClaimJob(ctx, "w2", 30) // immediately claimable
	if err != nil || again.ID != id || again.Attempts != 2 {
		t.Fatalf("claim after Release = %+v, %v; want job %s attempts 2", again, err, id)
	}
	if got := attemptOutcomes(t, pool, id); len(got) != 2 || got[0] != "lost" {
		t.Fatalf("attempt outcomes = %v, want [lost, (open)]", got)
	}
}

// TestExtendLease pushes the lease forward for the owner only.
func TestExtendLease(t *testing.T) {
	s, pool, _ := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)

	j, err := s.ClaimJob(ctx, "w1", 2)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := s.ExtendLease(ctx, id, "w1", j.Attempts, 60)
	if err != nil || !ok {
		t.Fatalf("owner ExtendLease = %v, %v; want true", ok, err)
	}
	var far bool
	_ = pool.QueryRow(ctx, `SELECT lease_expires_at > now() + interval '50 seconds' FROM jobs WHERE id = $1`, id).Scan(&far)
	if !far {
		t.Fatal("lease was not extended to ~60s")
	}
	if ok, _ := s.ExtendLease(ctx, id, "someone-else", j.Attempts, 60); ok {
		t.Fatal("ExtendLease by a non-owner returned true")
	}
}

// TestReapExpired_DeadAtMaxAttempts: a job that keeps killing its worker
// (a poison message) is not retried forever.
func TestReapExpired_DeadAtMaxAttempts(t *testing.T) {
	s, pool, _ := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)
	_, _ = pool.Exec(ctx, `UPDATE jobs SET max_attempts = 1 WHERE id = $1`, id)

	if _, err := s.ClaimJob(ctx, "w1", 30); err != nil {
		t.Fatal(err)
	}
	// Not expired yet: the reaper must leave a healthy job alone.
	if n, _ := s.ReapExpired(ctx); n != 0 {
		t.Fatalf("reaped %d healthy jobs, want 0", n)
	}
	_, _ = pool.Exec(ctx, `UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id)
	if n, err := s.ReapExpired(ctx); n != 1 || err != nil {
		t.Fatalf("ReapExpired = %d, %v; want 1", n, err)
	}
	if status, _, _ := jobRow(t, pool, id); status != "dead" {
		t.Fatalf("status = %s, want dead (used its only attempt)", status)
	}
	if got := attemptOutcomes(t, pool, id); len(got) != 1 || got[0] != "lost" {
		t.Fatalf("attempt outcomes = %v, want [lost]", got)
	}
}

// TestReplay_NonDeadIsErrNotDead, plus the dead and not-found cases.
func TestReplay_NonDeadIsErrNotDead(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	id := insertJob(t, pool, "k", -time.Second)

	// queued, not dead -> ErrNotDead
	if _, err := s.Replay(ctx, keyID, id); !errors.Is(err, store.ErrNotDead) {
		t.Fatalf("replay queued job: err = %v, want ErrNotDead", err)
	}
	// unknown job, or another key's job -> ErrNotFound
	if _, err := s.Replay(ctx, keyID, "6f1c9a52-0000-4000-8000-000000000000"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("replay unknown job: err = %v, want ErrNotFound", err)
	}
	if _, err := s.Replay(ctx, "6f1c9a52-0000-4000-8000-000000000000", id); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("replay with another key: err = %v, want ErrNotFound", err)
	}

	// dead -> queued, attempts 0, claimable now
	_, _ = pool.Exec(ctx, `UPDATE jobs SET status = 'dead', attempts = 5, run_at = now() + interval '1 hour' WHERE id = $1`, id)
	j, err := s.Replay(ctx, keyID, id)
	if err != nil || j.Status != "queued" || j.Attempts != 0 {
		t.Fatalf("replay dead job = %+v, %v; want queued with attempts 0", j, err)
	}
	if c, err := s.ClaimJob(ctx, "w1", 30); err != nil || c.ID != id {
		t.Fatalf("claim after replay = %v, %v", c, err)
	}
}
