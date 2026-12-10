package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// listenConn opens a dedicated connection that LISTENs on the jobs channel.
func listenConn(t *testing.T, pool *pgxpool.Pool) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	if _, err := conn.Exec(context.Background(), "LISTEN "+store.NotifyChannel); err != nil {
		t.Fatal(err)
	}
	return conn
}

// nextNotification waits up to d; ok=false means none arrived.
func nextNotification(t *testing.T, conn *pgx.Conn, d time.Duration) (payload string, ok bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	n, err := conn.WaitForNotification(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		return "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	return n.Payload, true
}

// TestNotify_OnNewReadyJobsOnly: a new ready job sends one NOTIFY with its
// queue as payload; a duplicate (same idempotency key) and a future job send
// none; replaying a dead job sends one; a rolled-back NOTIFY is never seen.
func TestNotify_OnNewReadyJobsOnly(t *testing.T) {
	s, pool, keyID := newStore(t)
	conn := listenConn(t, pool)
	ctx := context.Background()
	newJob := func(idem, queue string, runAt *time.Time) store.NewJob {
		return store.NewJob{APIKeyID: keyID, IdemKey: idem, PayloadHash: []byte{1},
			Type: "echo", Payload: []byte(`{}`), Queue: queue, RunAt: runAt}
	}

	job, created, err := s.CreateJob(ctx, newJob("a", "critical", nil))
	if err != nil || !created {
		t.Fatalf("create: %v %v", created, err)
	}
	if p, ok := nextNotification(t, conn, 2*time.Second); !ok || p != "critical" {
		t.Fatalf("new job: notification %q %v, want \"critical\"", p, ok)
	}

	if _, created, err := s.CreateJob(ctx, newJob("a", "critical", nil)); err != nil || created {
		t.Fatalf("duplicate: created=%v err=%v", created, err)
	}
	future := time.Now().Add(time.Hour)
	if _, _, err := s.CreateJob(ctx, newJob("later", "default", &future)); err != nil {
		t.Fatal(err)
	}
	if p, ok := nextNotification(t, conn, 300*time.Millisecond); ok {
		t.Fatalf("duplicate / future job sent a notification %q; neither can be run now", p)
	}

	// Replay: make the job dead first, then replay it.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'dead' WHERE id = $1`, job.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Replay(ctx, keyID, job.ID); err != nil {
		t.Fatal(err)
	}
	if p, ok := nextNotification(t, conn, 2*time.Second); !ok || p != "critical" {
		t.Fatalf("replay: notification %q %v, want \"critical\"", p, ok)
	}

	// Postgres delivers NOTIFY only on COMMIT: this is why the insert and
	// its NOTIFY share one statement (one transaction).
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, 'rolled-back')`, store.NotifyChannel); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
	if p, ok := nextNotification(t, conn, 300*time.Millisecond); ok {
		t.Fatalf("got %q from a rolled-back transaction", p)
	}
}
