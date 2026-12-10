package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

func diamondSpec(ms int) []store.WorkflowStepSpec {
	p := func(step string) []byte { return []byte(fmt.Sprintf(`{"step":%q,"ms":%d}`, step, ms)) }
	return []store.WorkflowStepSpec{
		{Name: "create_user", Type: "step", Payload: p("create_user")},
		{Name: "send_email", Type: "step", Payload: p("send_email"), DependsOn: []string{"create_user"}},
		{Name: "provision_trial", Type: "step", Payload: p("provision_trial"), DependsOn: []string{"create_user"}},
		{Name: "notify_slack", Type: "step", Payload: p("notify_slack"), DependsOn: []string{"send_email", "provision_trial"}},
	}
}

// recorder is a "step" handler that remembers when each job ran.
type recorder struct {
	mu    sync.Mutex
	runs  map[string]int // job ID -> times executed
	spans map[string][2]time.Time
}

func newRecorder() *recorder {
	return &recorder{runs: map[string]int{}, spans: map[string][2]time.Time{}}
}

func (r *recorder) handler(ctx context.Context, payload json.RawMessage) error {
	var in struct {
		Step string `json:"step"`
		Ms   int    `json:"ms"`
	}
	_ = json.Unmarshal(payload, &in)
	start := time.Now()
	select {
	case <-time.After(time.Duration(in.Ms) * time.Millisecond):
	case <-ctx.Done():
		return ctx.Err()
	}
	r.mu.Lock()
	r.runs[JobIDFrom(ctx)]++
	r.spans[in.Step] = [2]time.Time{start, time.Now()} // last run per step name
	r.mu.Unlock()
	return nil
}

func waitRun(t *testing.T, s *store.Store, key, runID string, timeout time.Duration) *store.WorkflowRun {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		run, err := s.GetWorkflow(context.Background(), key, runID)
		if err != nil {
			t.Fatal(err)
		}
		if run.Status != "running" || time.Now().After(deadline) {
			return run
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestWorkflow_DiamondRunsInOrder is the Extension 6 "Done when" check: A,
// then B and C IN PARALLEL, then D exactly once.
func TestWorkflow_DiamondRunsInOrder(t *testing.T) {
	s, pool := setupDB(t)
	var key string
	_ = pool.QueryRow(context.Background(), `SELECT id::text FROM api_keys LIMIT 1`).Scan(&key)
	rec := newRecorder()

	ctx, cancel := context.WithCancel(context.Background())
	s.StartNotifier(ctx)
	w := New(Config{ID: "w1", Concurrency: 4, ListenDSN: pool.Config().ConnString()},
		s, map[string]HandlerFunc{"step": rec.handler})
	wait := startWorker(w, ctx, ctx)
	defer func() { cancel(); wait() }()
	time.Sleep(500 * time.Millisecond) // listener connected, loops idle

	run, err := s.CreateWorkflow(context.Background(), key, "onboarding", diamondSpec(500))
	if err != nil {
		t.Fatal(err)
	}
	if got := waitRun(t, s, key, run.ID, 20*time.Second); got.Status != "succeeded" {
		t.Fatalf("run status %s, steps %+v", got.Status, got.Steps)
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()
	a, b, c, d := rec.spans["create_user"], rec.spans["send_email"], rec.spans["provision_trial"], rec.spans["notify_slack"]
	if b[0].Before(a[1]) || c[0].Before(a[1]) {
		t.Fatal("B or C started before A finished")
	}
	if !(b[0].Before(c[1]) && c[0].Before(b[1])) {
		t.Fatalf("B (%s-%s) and C (%s-%s) did not run in parallel", b[0].Format("05.000"), b[1].Format("05.000"), c[0].Format("05.000"), c[1].Format("05.000"))
	}
	if d[0].Before(b[1]) || d[0].Before(c[1]) {
		t.Fatal("D started before both B and C finished")
	}
	if len(rec.runs) != 4 {
		t.Fatalf("%d distinct jobs ran, want 4", len(rec.runs))
	}
	for id, n := range rec.runs {
		if n != 1 {
			t.Fatalf("job %s ran %d times, want exactly once", id, n)
		}
	}
	t.Logf("A %s, B and C overlapped by %s, D %s after the later of B/C",
		a[1].Sub(a[0]).Round(time.Millisecond), minEnd(b, c).Sub(maxStart(b, c)).Round(time.Millisecond),
		d[0].Sub(maxEnd(b, c)).Round(time.Millisecond))
}

func minEnd(x, y [2]time.Time) time.Time {
	if x[1].Before(y[1]) {
		return x[1]
	}
	return y[1]
}
func maxEnd(x, y [2]time.Time) time.Time {
	if x[1].After(y[1]) {
		return x[1]
	}
	return y[1]
}
func maxStart(x, y [2]time.Time) time.Time {
	if x[0].After(y[0]) {
		return x[0]
	}
	return y[0]
}

// TestWorkflow_100ConcurrentDiamonds: 100 diamond workflows created at
// once, run by 3 workers. All must succeed, and every step's job (each D
// especially, the fan-in) must run exactly once.
func TestWorkflow_100ConcurrentDiamonds(t *testing.T) {
	s, pool := setupDB(t)
	var key string
	_ = pool.QueryRow(context.Background(), `SELECT id::text FROM api_keys LIMIT 1`).Scan(&key)
	rec := newRecorder()

	ctx, cancel := context.WithCancel(context.Background())
	s.StartNotifier(ctx)
	var waits []func()
	for _, id := range []string{"w1", "w2", "w3"} {
		w := New(Config{ID: id, Concurrency: 8, ListenDSN: pool.Config().ConnString()},
			s, map[string]HandlerFunc{"step": rec.handler})
		waits = append(waits, startWorker(w, ctx, ctx))
	}
	defer func() {
		cancel()
		for _, wait := range waits {
			wait()
		}
	}()

	ids := make([]string, 100)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run, err := s.CreateWorkflow(context.Background(), key, fmt.Sprint("wf-", i), diamondSpec(5))
			if err != nil {
				t.Error(err)
				return
			}
			ids[i] = run.ID
		}()
	}
	wg.Wait()

	start := time.Now()
	for _, id := range ids {
		if run := waitRun(t, s, key, id, 60*time.Second); run.Status != "succeeded" {
			t.Fatalf("run %s: %s, steps %+v", id, run.Status, run.Steps)
		}
	}
	t.Logf("100 workflows (400 jobs) finished %s after the last was created", time.Since(start).Round(time.Millisecond))

	var dIDs []string
	rows, err := pool.Query(context.Background(), `SELECT job_id::text FROM workflow_steps WHERE name = 'notify_slack'`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		dIDs = append(dIDs, id)
	}
	rows.Close()

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.runs) != 400 {
		t.Fatalf("%d distinct jobs ran, want 400", len(rec.runs))
	}
	for id, n := range rec.runs {
		if n != 1 {
			t.Fatalf("job %s ran %d times", id, n)
		}
	}
	if len(dIDs) != 100 {
		t.Fatalf("%d fan-in steps have a job, want 100", len(dIDs))
	}
	for _, id := range dIDs {
		if rec.runs[id] != 1 {
			t.Fatalf("fan-in job %s ran %d times, want 1", id, rec.runs[id])
		}
	}
}
