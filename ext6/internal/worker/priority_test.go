package worker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// flood inserts n ready jobs of one type into a queue, in one statement.
func flood(t *testing.T, pool *pgxpool.Pool, prefix, typ, queue string, priority, n int) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, queue, priority)
		SELECT k.id, $1 || g, '\x00'::bytea, $2, '{}', $3, $4
		FROM api_keys k, generate_series(1, $5) g`, prefix, typ, queue, priority, n)
	if err != nil {
		t.Fatal(err)
	}
}

func countStatus(t *testing.T, pool *pgxpool.Pool, queue, status string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM jobs WHERE queue = $1 AND status = $2`, queue, status).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// slowHandlers: every job takes 20 ms, so 300 critical jobs keep the
// critical pool busy for a couple of seconds.
func slowHandlers() map[string]HandlerFunc {
	return map[string]HandlerFunc{
		"slow": func(ctx context.Context, _ json.RawMessage) error {
			select {
			case <-time.After(20 * time.Millisecond):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
}

// TestPerQueuePools_LowNotStarved is the Extension 1 "Done when" check:
// `low` keeps progressing while `critical` is flooded. All 5 low jobs must
// finish while critical STILL has queued jobs left.
func TestPerQueuePools_LowNotStarved(t *testing.T) {
	s, pool := setupDB(t)
	flood(t, pool, "crit-", "slow", "critical", 10, 300)
	flood(t, pool, "low-", "slow", "low", 0, 5)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := New(Config{ID: "w1", Pools: []Pool{
		{Queues: []string{"critical"}, Concurrency: 3},
		{Queues: []string{"low"}, Concurrency: 1},
	}}, s, slowHandlers())
	wait := startWorker(w, ctx, ctx)
	defer wait()
	defer cancel()

	deadline := time.Now().Add(10 * time.Second)
	for countStatus(t, pool, "low", "succeeded") < 5 {
		if time.Now().After(deadline) {
			t.Fatal("low jobs did not finish: starved")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if left := countStatus(t, pool, "critical", "queued"); left == 0 {
		t.Fatal("critical was already drained, so this proves nothing; flood it with more jobs")
	} else {
		t.Logf("all 5 low jobs done while %d critical jobs were still queued", left)
	}
}

// TestSharedPool_StarvesLow shows the trap that per-queue pools avoid: ONE
// pool serving both queues with strict priority runs no low job at all while
// higher-priority critical jobs keep waiting.
func TestSharedPool_StarvesLow(t *testing.T) {
	s, pool := setupDB(t)
	flood(t, pool, "crit-", "slow", "critical", 10, 300)
	flood(t, pool, "low-", "slow", "low", 0, 5)

	ctx, cancel := context.WithCancel(context.Background())
	w := New(Config{ID: "w1", Pools: []Pool{
		{Queues: []string{"critical", "low"}, Concurrency: 4},
	}}, s, slowHandlers())
	wait := startWorker(w, ctx, ctx)
	time.Sleep(700 * time.Millisecond)
	lowDone := countStatus(t, pool, "low", "succeeded")
	critLeft := countStatus(t, pool, "critical", "queued")
	cancel()
	wait()

	if critLeft == 0 {
		t.Fatal("critical drained too early for this check; flood more")
	}
	if lowDone != 0 {
		t.Fatalf("%d low jobs ran while critical jobs were waiting; strict priority should starve them", lowDone)
	}
}
