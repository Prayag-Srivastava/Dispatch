package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// insertJobs adds n jobs for the first API key with the given status, all
// with the SAME created_at when sameTime is set (the tie case).
func insertJobs(t *testing.T, pool *pgxpool.Pool, prefix, status string, n int, sameTime bool) {
	t.Helper()
	created := "now() - make_interval(secs => g)" // distinct times
	if sameTime {
		created = "'2026-01-01 00:00:00+00'::timestamptz"
	}
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, status, created_at)
		SELECT (SELECT id FROM api_keys ORDER BY created_at LIMIT 1), $1 || g, '\x00'::bytea, 'echo', '{}', $2, `+created+`
		FROM generate_series(1, $3) g`, prefix, status, n); err != nil {
		t.Fatal(err)
	}
}

// pageAll walks every page and returns the job IDs in order.
func pageAll(t *testing.T, s *store.Store, keyID, status string, limit int) (ids []string, pages int) {
	t.Helper()
	var after *store.Cursor
	for {
		jobs, next, err := s.ListJobs(context.Background(), keyID, status, limit, after)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, j := range jobs {
			ids = append(ids, j.ID)
		}
		if next == nil {
			return ids, pages
		}
		// Round-trip through the opaque string, as the API does.
		c, err := store.DecodeCursor(next.Encode())
		if err != nil {
			t.Fatal(err)
		}
		after = &c
		if pages > 100 {
			t.Fatal("pagination never ends")
		}
	}
}

// TestListJobs_CursorPagesNoGapsNoRepeats: 125 jobs, 60 of them with
// exactly the same created_at, paged 50 at a time: 3 pages (50, 50, 25),
// every job exactly once, newest first. A cursor on created_at alone would
// skip the rest of the tied jobs at a page boundary.
func TestListJobs_CursorPagesNoGapsNoRepeats(t *testing.T) {
	s, pool, keyID := newStore(t)
	insertJobs(t, pool, "distinct-", "succeeded", 65, false)
	insertJobs(t, pool, "tied-", "dead", 60, true)

	ids, pages := pageAll(t, s, keyID, "", 50)
	if pages != 3 || len(ids) != 125 {
		t.Fatalf("%d pages, %d jobs; want 3 and 125", pages, len(ids))
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			t.Fatalf("job %s on two pages", id)
		}
		seen[id] = true
	}

	// Order: created_at DESC, id DESC, across page boundaries.
	jobs, _, _ := s.ListJobs(context.Background(), keyID, "", 200, nil)
	for i := 1; i < len(jobs); i++ {
		a, b := jobs[i-1], jobs[i]
		if a.CreatedAt.Before(b.CreatedAt) || (a.CreatedAt.Equal(b.CreatedAt) && a.ID < b.ID) {
			t.Fatalf("out of order at %d", i)
		}
	}
	if !jobs[0].CreatedAt.After(jobs[124].CreatedAt) {
		t.Fatal("newest should come first")
	}

	// A status filter pages the same way; 60 dead jobs, all tied, by 7s.
	dead, pages := pageAll(t, s, keyID, "dead", 7)
	if len(dead) != 60 || pages != 9 {
		t.Fatalf("dead: %d jobs in %d pages, want 60 in 9", len(dead), pages)
	}
	// An exact multiple: 60 by 30 is 2 pages, not 2 + an empty one.
	if _, pages := pageAll(t, s, keyID, "dead", 30); pages != 2 {
		t.Fatalf("60 by 30: %d pages, want 2", pages)
	}
}

// TestListJobs_OnlyOwnJobs: another key sees none of these jobs.
func TestListJobs_OnlyOwnJobs(t *testing.T) {
	s, pool, keyID := newStore(t)
	insertJobs(t, pool, "mine-", "queued", 5, false)
	if _, err := s.CreateAPIKey(context.Background(), "other"); err != nil {
		t.Fatal(err)
	}
	var other string
	_ = pool.QueryRow(context.Background(), `SELECT id::text FROM api_keys WHERE id <> $1`, keyID).Scan(&other)
	jobs, next, err := s.ListJobs(context.Background(), other, "", 50, nil)
	if err != nil || len(jobs) != 0 || next != nil {
		t.Fatalf("other key: %d jobs, next %v, err %v", len(jobs), next, err)
	}
}

func TestDecodeCursor_RejectsGarbage(t *testing.T) {
	good := store.Cursor{CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 123456000, time.UTC), ID: "0b7e1a3c-4d5e-4f60-8a9b-0c1d2e3f4a5b"}
	c, err := store.DecodeCursor(good.Encode())
	if err != nil || !c.CreatedAt.Equal(good.CreatedAt) || c.ID != good.ID {
		t.Fatalf("round trip: %+v %v", c, err)
	}
	for _, bad := range []string{"", "!!!", "bm8tcGlwZQ", "MjAyNnxhYmM"} { // "no-pipe", "2026|abc"
		if _, err := store.DecodeCursor(bad); !errors.Is(err, store.ErrBadCursor) {
			t.Errorf("%q: err = %v, want ErrBadCursor", bad, err)
		}
	}
}

// TestJobStats: counts per status (zeros included) and per-queue backlog of
// ready jobs only (a job due in an hour isn't lag).
func TestJobStats(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	insertJobs(t, pool, "ok-", "succeeded", 4, false)
	insertJobs(t, pool, "dead-", "dead", 2, false)
	insertJob(t, pool, "ready-old", -30*time.Second)
	insertJob(t, pool, "ready-new", -1*time.Second)
	insertJob(t, pool, "future", time.Hour)
	if _, err := pool.Exec(ctx, `UPDATE jobs SET queue = 'critical' WHERE idempotency_key = 'ready-new'`); err != nil {
		t.Fatal(err)
	}

	st, err := s.JobStats(ctx, keyID)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"queued": 3, "running": 0, "succeeded": 4, "failed": 0, "dead": 2}
	for k, v := range want {
		if st.Counts[k] != v {
			t.Fatalf("counts %v, want %v", st.Counts, want)
		}
	}
	if len(st.Queues) != 2 || st.Queues[0].Queue != "critical" || st.Queues[1].Queue != "default" {
		t.Fatalf("queues %+v, want critical and default", st.Queues)
	}
	if d := st.Queues[1]; d.Depth != 1 || d.LagSeconds < 29 || d.LagSeconds > 60 {
		t.Fatalf("default: %+v, want depth 1 (future job excluded), lag ~30 s", d)
	}
}
