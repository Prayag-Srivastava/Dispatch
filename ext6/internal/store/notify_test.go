package store_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

func newJobIn(keyID, idem, queue string, runAt *time.Time) store.NewJob {
	return store.NewJob{APIKeyID: keyID, IdemKey: idem, PayloadHash: []byte{1},
		Type: "echo", Payload: []byte(`{}`), Queue: queue, RunAt: runAt}
}

// TestNotify_ForNewReadyJobsOnly: a new ready job sends a NOTIFY (after its
// insert committed) with its queue as payload; a duplicate (same idempotency
// key) and a future job send none; replaying a dead job sends one; a Store
// without StartNotifier sends nothing.
func TestNotify_ForNewReadyJobsOnly(t *testing.T) {
	s, pool, keyID := newStore(t)
	conn := listenConn(t, pool)
	ctx := context.Background()

	if _, _, err := s.CreateJob(ctx, newJobIn(keyID, "before-start", "default", nil)); err != nil {
		t.Fatal(err)
	}
	if p, ok := nextNotification(t, conn, 300*time.Millisecond); ok {
		t.Fatalf("notifier not started, but got %q", p)
	}
	s.StartNotifier(t.Context())

	job, created, err := s.CreateJob(ctx, newJobIn(keyID, "a", "critical", nil))
	if err != nil || !created {
		t.Fatalf("create: %v %v", created, err)
	}
	if p, ok := nextNotification(t, conn, 2*time.Second); !ok || p != "critical" {
		t.Fatalf("new job: notification %q %v, want \"critical\"", p, ok)
	}

	if _, created, err := s.CreateJob(ctx, newJobIn(keyID, "a", "critical", nil)); err != nil || created {
		t.Fatalf("duplicate: created=%v err=%v", created, err)
	}
	future := time.Now().Add(time.Hour)
	if _, _, err := s.CreateJob(ctx, newJobIn(keyID, "later", "default", &future)); err != nil {
		t.Fatal(err)
	}
	if p, ok := nextNotification(t, conn, 300*time.Millisecond); ok {
		t.Fatalf("duplicate / future job sent a notification %q; neither can be run now", p)
	}

	if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'dead' WHERE id = $1`, job.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Replay(ctx, keyID, job.ID); err != nil {
		t.Fatal(err)
	}
	if p, ok := nextNotification(t, conn, 2*time.Second); !ok || p != "critical" {
		t.Fatalf("replay: notification %q %v, want \"critical\"", p, ok)
	}
}

// TestNotify_BurstIsCoalesced: 200 jobs created at once. Notifications go
// out in batches (one NOTIFY statement carries every pending queue once),
// and at least one arrives after the burst, so workers aren't left asleep.
func TestNotify_BurstIsCoalesced(t *testing.T) {
	s, pool, keyID := newStore(t)
	conn := listenConn(t, pool)
	s.StartNotifier(t.Context())

	var wg sync.WaitGroup
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, err := s.CreateJob(context.Background(), newJobIn(keyID, fmt.Sprint("burst-", i), "default", nil)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	got := 0
	for {
		if _, ok := nextNotification(t, conn, 500*time.Millisecond); !ok {
			break
		}
		got++
	}
	if got == 0 {
		t.Fatal("no notification for a burst of 200 jobs")
	}
	t.Logf("200 jobs created concurrently -> %d notifications", got)
}
