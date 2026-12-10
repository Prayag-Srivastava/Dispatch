package worker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// createJob enqueues through store.CreateJob (the API's path), so the
// NOTIFY is sent exactly as in production.
func createJob(t *testing.T, s *store.Store, pool *pgxpool.Pool, idem string, runAt *time.Time) string {
	t.Helper()
	var keyID string
	if err := pool.QueryRow(context.Background(), `SELECT id::text FROM api_keys LIMIT 1`).Scan(&keyID); err != nil {
		t.Fatal(err)
	}
	job, _, err := s.CreateJob(context.Background(), store.NewJob{APIKeyID: keyID, IdemKey: idem,
		PayloadHash: []byte{1}, Type: "echo", Payload: []byte(`{}`), RunAt: runAt})
	if err != nil {
		t.Fatal(err)
	}
	return job.ID
}

// startDelay is first attempt started_at - created_at, from the DB clock.
func startDelay(t *testing.T, pool *pgxpool.Pool, id string) time.Duration {
	t.Helper()
	var ms float64
	err := pool.QueryRow(context.Background(), `
		SELECT extract(epoch FROM a.started_at - j.created_at) * 1000
		FROM jobs j JOIN job_attempts a ON a.job_id = j.id AND a.attempt = 1
		WHERE j.id = $1`, id).Scan(&ms)
	if err != nil {
		t.Fatal(err)
	}
	return time.Duration(ms * float64(time.Millisecond))
}

func listeningWorker(t *testing.T, s *store.Store, pool *pgxpool.Pool) (cancel func()) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	s.StartNotifier(ctx) // createJob uses s: it must send NOTIFYs, as the API does
	w := New(Config{ID: "w1", Concurrency: 2, ListenDSN: pool.Config().ConnString()}, s, DemoHandlers())
	wait := startWorker(w, ctx, ctx)
	return func() { stop(); wait() }
}

// TestListen_WakesIdleWorkerAtOnce: with LISTEN/NOTIFY, a job sent to an
// IDLE worker starts within milliseconds. Without it, the idle loop would
// sleep until its 5 s fallback poll, so each wait here would be seconds.
func TestListen_WakesIdleWorkerAtOnce(t *testing.T) {
	s, pool := setupDB(t)
	stop := listeningWorker(t, s, pool)
	defer stop()
	time.Sleep(time.Second) // let the listener connect and the loops go idle

	for i := range 5 {
		id := createJob(t, s, pool, fmt.Sprintf("j%d", i), nil)
		waitForStatus(t, pool, id, "succeeded", 10*time.Second)
		if d := startDelay(t, pool, id); d > time.Second {
			t.Fatalf("job %d waited %s before starting; NOTIFY should wake an idle loop at once", i, d)
		} else {
			t.Logf("job %d started %s after it was created", i, d)
		}
		time.Sleep(300 * time.Millisecond) // idle again before the next job
	}
}

// TestListen_FallbackPollFindsDelayedJob: a job with a future run_at sends no
// NOTIFY (nobody can run it yet). The fallback poll must still find it.
func TestListen_FallbackPollFindsDelayedJob(t *testing.T) {
	s, pool := setupDB(t)
	stop := listeningWorker(t, s, pool)
	defer stop()
	time.Sleep(500 * time.Millisecond)

	runAt := time.Now().Add(time.Second)
	id := createJob(t, s, pool, "delayed", &runAt)
	// due in 1 s; found by the next poll, at most fallbackPoll later
	waitForStatus(t, pool, id, "succeeded", time.Second+fallbackPoll+3*time.Second)
}

// TestListen_ReconnectsAfterConnectionKilled: kill the listener's database
// connection; it must reconnect, LISTEN again and keep waking loops.
func TestListen_ReconnectsAfterConnectionKilled(t *testing.T) {
	s, pool := setupDB(t)
	stop := listeningWorker(t, s, pool)
	defer stop()
	time.Sleep(time.Second)

	var killed int
	err := pool.QueryRow(context.Background(), `
		SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
		WHERE query ILIKE 'LISTEN%'`).Scan(&killed)
	if err != nil || killed != 1 {
		t.Fatalf("killed %d listener connections (err %v), want 1", killed, err)
	}
	// wait for the reconnect (listenReconnectDelay) plus some slack
	time.Sleep(listenReconnectDelay + 2*time.Second)

	var listening int
	_ = pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_stat_activity WHERE query ILIKE 'LISTEN%'`).Scan(&listening)
	if listening != 1 {
		t.Fatalf("%d listener connections after the kill, want 1 (reconnected)", listening)
	}
	time.Sleep(300 * time.Millisecond)
	id := createJob(t, s, pool, "after-reconnect", nil)
	waitForStatus(t, pool, id, "succeeded", 10*time.Second)
	if d := startDelay(t, pool, id); d > time.Second {
		t.Fatalf("after reconnect a job waited %s; the new LISTEN isn't waking loops", d)
	}
}
