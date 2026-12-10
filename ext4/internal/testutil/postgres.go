// Package testutil holds helpers shared by integration tests.
package testutil

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/Prayag-Srivastava/dispatch/internal/db"
)

// StartPostgres starts a throwaway Postgres in Docker, applies every
// migrations/*.up.sql file in order, and removes the container when the test ends.
//
// Why a real database instead of a mock? The bugs this project cares about
// (unique constraints, row locks, SKIP LOCKED) only exist in a real Postgres.
// A mock would happily "pass" code that creates duplicate jobs.
func StartPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	ctr, err := postgres.Run(ctx, "postgres:16",
		postgres.WithDatabase("dispatch"),
		postgres.WithUsername("dispatch"),
		postgres.WithPassword("dispatch"),
		postgres.BasicWaitStrategies(), // wait until Postgres really accepts connections
	)
	if err != nil {
		t.Fatalf("start postgres (is Docker running?): %v", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })

	url, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Connect(ctx, url, 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close) // cleanups run in reverse order: pool closes before the container stops

	// Find the migrations folder relative to THIS file, wherever the test runs from.
	_, here, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(here), "..", "..", "migrations")
	files, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no migrations found in %s (err=%v)", dir, err)
	}
	sort.Strings(files) // 001_, 002_, ... in order
	for _, f := range files {
		sql, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		// Exec with no arguments uses Postgres's simple protocol, which allows
		// several statements in one string (a whole migration file).
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("migration %s: %v", filepath.Base(f), err)
		}
	}
	return pool
}
