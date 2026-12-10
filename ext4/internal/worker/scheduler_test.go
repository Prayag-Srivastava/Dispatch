package worker

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// TestScheduler_ThreeSchedulersOneJobPerSlot is the Extension 3 "Done when"
// check: 3 worker processes (3 schedulers checking every 100 ms) and an
// "@every 1s" schedule. Every slot must produce exactly one job, and no slot
// may be skipped while they all run.
func TestScheduler_ThreeSchedulersOneJobPerSlot(t *testing.T) {
	s, pool := setupDB(t)
	var keyID string
	if err := pool.QueryRow(context.Background(), `SELECT id::text FROM api_keys LIMIT 1`).Scan(&keyID); err != nil {
		t.Fatal(err)
	}
	sc, err := s.CreateSchedule(context.Background(), store.NewSchedule{APIKeyID: keyID, Name: "tick",
		CronExpr: "@every 1s", JobType: "echo", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var waits []func()
	for _, id := range []string{"w1", "w2", "w3"} {
		w := New(Config{ID: id, Concurrency: 1, ScheduleInterval: 100 * time.Millisecond}, s, DemoHandlers())
		waits = append(waits, startWorker(w, ctx, ctx))
	}
	time.Sleep(4500 * time.Millisecond)
	cancel()
	for _, wait := range waits {
		wait()
	}

	rows, err := pool.Query(context.Background(),
		`SELECT idempotency_key FROM jobs WHERE idempotency_key LIKE 'schedule:' || $1 || ':%'`, sc.ID)
	if err != nil {
		t.Fatal(err)
	}
	var slots []int64
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		unix, err := strconv.ParseInt(key[strings.LastIndex(key, ":")+1:], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		slots = append(slots, unix)
	}
	rows.Close()
	slices.Sort(slots)
	t.Logf("%d jobs for slots %v", len(slots), slots)

	if len(slots) < 3 || len(slots) > 5 {
		t.Fatalf("%d jobs in 4.5 s of an every-second schedule, want 3-5 (not 3 per slot)", len(slots))
	}
	for i := 1; i < len(slots); i++ {
		if d := slots[i] - slots[i-1]; d != 1 {
			t.Fatalf("slots %d and %d are %d s apart: want consecutive seconds, each exactly once", slots[i-1], slots[i], d)
		}
	}
}
