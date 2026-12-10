package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/testutil"
)

// TestExactlyOnce_1000Jobs_3Workers is the Week 2 "Done when" test.
//
// 1,000 jobs, 3 Worker instances sharing one database. The handler writes
// its job ID into an executions table, so afterwards the table is a record
// of every run. If two workers ever claimed the same job, its ID would appear
// twice. Run under -race, this also checks the worker code for data races.
func TestExactlyOnce_1000Jobs_3Workers(t *testing.T) {
	pool := testutil.StartPostgres(t)
	ctx := context.Background()
	s := store.New(pool)

	if _, err := pool.Exec(ctx, `CREATE TABLE executions (job_id uuid NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateAPIKey(ctx, "test"); err != nil {
		t.Fatal(err)
	}

	// Insert 1,000 jobs in one statement. Each job's payload carries its own
	// ID ({"job_id": "..."}) so the handler knows which job it is running.
	_, err := pool.Exec(ctx, `
		INSERT INTO jobs (id, api_key_id, idempotency_key, payload_hash, type, payload)
		SELECT g.id, k.id, 'job-' || g.i, '\x00'::bytea, 'record', jsonb_build_object('job_id', g.id)
		FROM (SELECT gen_random_uuid() AS id, i FROM generate_series(1, 1000) AS i) g,
		     (SELECT id FROM api_keys LIMIT 1) k`)
	if err != nil {
		t.Fatal(err)
	}

	handlers := map[string]HandlerFunc{
		"record": func(ctx context.Context, p json.RawMessage) error {
			var in struct {
				JobID string `json:"job_id"`
			}
			if err := json.Unmarshal(p, &in); err != nil {
				return err
			}
			_, err := pool.Exec(ctx, `INSERT INTO executions (job_id) VALUES ($1)`, in.JobID)
			return err
		},
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	for i := 1; i <= 3; i++ {
		w := New(Config{
			ID:           fmt.Sprintf("test-worker-%d", i), // different IDs, like 3 processes
			Concurrency:  4,
			LeaseSeconds: 30,
			JobTimeout:   10 * time.Second,
		}, s, handlers)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = w.Run(runCtx, runCtx) // same context twice: stop claiming and running together
		}()
	}

	// Poll until no job is queued or running (or give up after 2 minutes).
	waitUntilDrained(t, pool, 2*time.Minute)
	cancel()
	wg.Wait() // all 3 workers have stopped: no goroutine is still writing

	var total, dupes, succeeded int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM executions`).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM (SELECT job_id FROM executions GROUP BY job_id HAVING count(*) > 1) d`).Scan(&dupes); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status = 'succeeded'`).Scan(&succeeded); err != nil {
		t.Fatal(err)
	}
	if total != 1000 {
		t.Errorf("executions = %d, want exactly 1000", total)
	}
	if dupes != 0 {
		t.Errorf("%d jobs ran more than once, want 0", dupes)
	}
	if succeeded != 1000 {
		t.Errorf("succeeded jobs = %d, want 1000", succeeded)
	}
}

func waitUntilDrained(t *testing.T, pool *pgxpool.Pool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var pending int
		err := pool.QueryRow(context.Background(),
			`SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')`).Scan(&pending)
		if err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("still %d jobs queued or running after %s", pending, timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
