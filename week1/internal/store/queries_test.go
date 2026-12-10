package store_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/testutil"
)

// TestFailureRateQuery runs queries/failure_rate.sql against a real database:
// one job type with 2 failed and 2 succeeded attempts must give 50.0%.
func TestFailureRateQuery(t *testing.T) {
	pool := testutil.StartPostgres(t)
	ctx := context.Background()

	if _, err := store.New(pool).CreateAPIKey(ctx, "test"); err != nil {
		t.Fatal(err)
	}
	var jobID string
	err := pool.QueryRow(ctx, `
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload)
		SELECT id, 'k1', '\x00'::bytea, 'webhook', '{}' FROM api_keys LIMIT 1
		RETURNING id::text`).Scan(&jobID)
	if err != nil {
		t.Fatal(err)
	}
	// 2 failed + 2 succeeded finished attempts, plus one still running
	// (outcome NULL), which the query must ignore.
	_, err = pool.Exec(ctx, `
		INSERT INTO job_attempts (job_id, attempt, worker_id, finished_at, outcome) VALUES
		($1, 1, 'w1', now(), 'failed'),
		($1, 2, 'w1', now(), 'failed'),
		($1, 3, 'w1', now(), 'succeeded'),
		($1, 4, 'w1', now(), 'succeeded'),
		($1, 5, 'w1', NULL,  NULL)`, jobID)
	if err != nil {
		t.Fatal(err)
	}

	_, here, _, _ := runtime.Caller(0)
	sql, err := os.ReadFile(filepath.Join(filepath.Dir(here), "..", "..", "queries", "failure_rate.sql"))
	if err != nil {
		t.Fatal(err)
	}

	var (
		typ           string
		failed, total int64
		pct           float64
	)
	if err := pool.QueryRow(ctx, string(sql)).Scan(&typ, &failed, &total, &pct); err != nil {
		t.Fatal(err)
	}
	if typ != "webhook" || failed != 2 || total != 4 || pct != 50.0 {
		t.Fatalf("got type=%s failed=%d total=%d pct=%v, want webhook 2 4 50.0", typ, failed, total, pct)
	}
}
