package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// insertQueued adds a ready job to a queue with a priority. ageSeconds
// pushes run_at into the past, so "older" can be controlled exactly.
func insertQueued(t *testing.T, pool *pgxpool.Pool, key, queue string, priority, ageSeconds int) string {
	t.Helper()
	var id string
	err := pool.QueryRow(context.Background(), `
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, run_at, queue, priority)
		SELECT id, $1, '\x00'::bytea, 'echo', '{}', now() - make_interval(secs => $4), $2, $3
		FROM api_keys LIMIT 1
		RETURNING id::text`, key, queue, priority, ageSeconds).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// TestClaimJob_PriorityAndQueues: within the claimed queues the highest
// priority goes first, ties go to the oldest; queues not asked for are
// invisible; no queues means "default".
func TestClaimJob_PriorityAndQueues(t *testing.T) {
	s, pool, _ := newStore(t)
	ctx := context.Background()

	lowOld := insertQueued(t, pool, "low-old", "emails", 0, 100) // oldest, but low priority
	highNew := insertQueued(t, pool, "high-new", "emails", 5, 1)
	highOld := insertQueued(t, pool, "high-old", "emails", 5, 10)
	other := insertQueued(t, pool, "other", "reports", 9, 50) // best overall, wrong queue

	for i, want := range []string{highOld, highNew, lowOld} {
		j, err := s.ClaimJob(ctx, "w1", 30, "emails")
		if err != nil {
			t.Fatalf("claim %d: %v", i, err)
		}
		if j.ID != want {
			t.Fatalf("claim %d got %s, want %s (order: priority DESC, then oldest)", i, j.ID, want)
		}
	}
	if _, err := s.ClaimJob(ctx, "w1", 30, "emails"); !errors.Is(err, store.ErrNoJob) {
		t.Fatalf("emails drained: err = %v, want ErrNoJob (the reports job must be invisible)", err)
	}
	if _, err := s.ClaimJob(ctx, "w1", 30); !errors.Is(err, store.ErrNoJob) {
		t.Fatalf("no queues = default queue, which is empty: err = %v, want ErrNoJob", err)
	}
	j, err := s.ClaimJob(ctx, "w1", 30, "emails", "reports")
	if err != nil || j.ID != other || j.Queue != "reports" || j.Priority != 9 {
		t.Fatalf("several queues: got %+v, %v; want the reports job", j, err)
	}
}
