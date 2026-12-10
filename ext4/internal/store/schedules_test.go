package store_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// TestNextRun: cron expressions are evaluated in the schedule's time zone,
// including daylight-saving changes; bad input is an error.
func TestNextRun(t *testing.T) {
	utc := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	cases := []struct {
		expr, tz, after, want string
	}{
		{"0 9 * * *", "UTC", "2026-01-01T00:00:00Z", "2026-01-01T09:00:00Z"},
		{"0 9 * * *", "Asia/Kolkata", "2026-01-01T00:00:00Z", "2026-01-01T03:30:00Z"}, // UTC+5:30
		// New York switches to daylight time on 8 March 2026: 09:00 local is
		// 14:00 UTC the day before and 13:00 UTC on the day.
		{"0 9 * * *", "America/New_York", "2026-03-07T00:00:00Z", "2026-03-07T14:00:00Z"},
		{"0 9 * * *", "America/New_York", "2026-03-08T00:00:00Z", "2026-03-08T13:00:00Z"},
		{"*/15 * * * *", "UTC", "2026-01-01T10:07:00Z", "2026-01-01T10:15:00Z"},
		{"@every 30s", "UTC", "2026-01-01T10:00:00Z", "2026-01-01T10:00:30Z"},
	}
	for _, c := range cases {
		got, err := store.NextRun(c.expr, c.tz, utc(c.after))
		if err != nil || !got.Equal(utc(c.want)) {
			t.Errorf("NextRun(%q, %q, %s) = %s, %v; want %s", c.expr, c.tz, c.after, got, err, c.want)
		}
	}
	for _, bad := range [][2]string{{"61 * * * *", "UTC"}, {"every day", "UTC"}, {"0 9 * * *", "Mars/Olympus"}} {
		if _, err := store.NextRun(bad[0], bad[1], time.Now()); err == nil {
			t.Errorf("NextRun(%q, %q) = nil error, want an error", bad[0], bad[1])
		}
	}
}

// newDueSchedule creates a schedule (tests then move next_run_at with SQL).
func newDueSchedule(t *testing.T, s *store.Store, keyID, name, expr string) *store.Schedule {
	t.Helper()
	sc, err := s.CreateSchedule(context.Background(), store.NewSchedule{APIKeyID: keyID, Name: name,
		CronExpr: expr, JobType: "echo", Payload: []byte(`{"report":"daily"}`)})
	if err != nil {
		t.Fatal(err)
	}
	return sc
}

// TestFireDueSchedules_ConcurrentSchedulersOneJobPerSlot: 10 schedulers
// call FireDueSchedules at the same instant for one due slot. SKIP LOCKED
// means exactly ONE of them processes the schedule row (the others skip it,
// then see it's no longer due), so exactly one job exists and next_run_at
// moved forward.
func TestFireDueSchedules_ConcurrentSchedulersOneJobPerSlot(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	for round := range 5 { // repeat: races don't always show on the first try
		name := "report-" + string(rune('a'+round))
		sc := newDueSchedule(t, s, keyID, name, "@every 1h")
		if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = now() - interval '1 minute' WHERE id = $1`, sc.ID); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		var mu sync.Mutex
		total := 0
		start := make(chan struct{})
		for range 10 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				n, err := s.FireDueSchedules(ctx)
				if err != nil {
					t.Error(err)
				}
				mu.Lock()
				total += n
				mu.Unlock()
			}()
		}
		close(start)
		wg.Wait()

		var jobs int
		var stillDue bool
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE idempotency_key LIKE 'schedule:' || $1 || ':%'`, sc.ID).Scan(&jobs); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `SELECT next_run_at <= now() FROM schedules WHERE id = $1`, sc.ID).Scan(&stillDue); err != nil {
			t.Fatal(err)
		}
		if total != 1 || jobs != 1 || stillDue {
			t.Fatalf("round %d: schedule processed %d times, %d jobs, still due=%v; want 1, 1, false",
				round, total, jobs, stillDue)
		}
	}
}

// TestFireDueSchedules_SkipsMissedRuns: a schedule that was due an hour ago
// (every 5 minutes: 12 slots missed) fires ONCE and jumps to the next slot
// after now. The skip-missed-runs policy.
func TestFireDueSchedules_SkipsMissedRuns(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	sc := newDueSchedule(t, s, keyID, "every5", "*/5 * * * *")
	if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = now() - interval '1 hour' WHERE id = $1`, sc.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := s.FireDueSchedules(ctx); err != nil || n != 1 {
		t.Fatalf("fired %d, %v; want 1", n, err)
	}
	if n, err := s.FireDueSchedules(ctx); err != nil || n != 0 {
		t.Fatalf("second call fired %d, %v; want 0 (missed slots are skipped)", n, err)
	}
	var jobs int
	var nextOK bool
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE idempotency_key LIKE 'schedule:' || $1 || ':%'`, sc.ID).Scan(&jobs)
	_ = pool.QueryRow(ctx, `SELECT next_run_at > now() AND next_run_at <= now() + interval '5 minutes'
		FROM schedules WHERE id = $1`, sc.ID).Scan(&nextOK)
	if jobs != 1 || !nextOK {
		t.Fatalf("jobs = %d (want 1), next_run_at within the next 5 minutes = %v", jobs, nextOK)
	}
	// The job belongs to the schedule's owner and carries its payload.
	var owner, payload string
	_ = pool.QueryRow(ctx, `SELECT api_key_id::text, payload::text FROM jobs WHERE idempotency_key LIKE 'schedule:%'`).Scan(&owner, &payload)
	if owner != keyID || payload != `{"report": "daily"}` {
		t.Fatalf("job owner %s payload %s", owner, payload)
	}
}

// TestFireDueSchedules_DisabledNotFired: enabled = false means never fire.
func TestFireDueSchedules_DisabledNotFired(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	sc := newDueSchedule(t, s, keyID, "off", "@every 1m")
	if _, err := pool.Exec(ctx, `UPDATE schedules SET next_run_at = now() - interval '1 minute', enabled = false WHERE id = $1`, sc.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := s.FireDueSchedules(ctx); err != nil || n != 0 {
		t.Fatalf("fired %d, %v; want 0", n, err)
	}
}
