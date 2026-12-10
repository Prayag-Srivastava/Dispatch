package store_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// diamond: A, then B and C (fan-out), then D (fan-in).
func diamond() []store.WorkflowStepSpec {
	p := []byte(`{}`)
	return []store.WorkflowStepSpec{
		{Name: "a", Type: "echo", Payload: p},
		{Name: "b", Type: "echo", Payload: p, DependsOn: []string{"a"}},
		{Name: "c", Type: "echo", Payload: p, DependsOn: []string{"a"}},
		{Name: "d", Type: "echo", Payload: p, DependsOn: []string{"b", "c"}},
	}
}

// claimStep claims the queued job of one step of a run, by its step name.
// Other runs' jobs may be queued too, so it locks exactly that job first.
func claimStep(t *testing.T, s *store.Store, pool *pgxpool.Pool, runID, step, worker string) *store.Job {
	t.Helper()
	// Push every other queued job into the future so ClaimJob can only see ours.
	if _, err := pool.Exec(context.Background(), `
		UPDATE jobs SET run_at = CASE WHEN workflow_run_id = $1 AND workflow_step = $2
		                              THEN now() - interval '1 second' ELSE now() + interval '1 hour' END
		WHERE status = 'queued'`, runID, step); err != nil {
		t.Fatal(err)
	}
	j, err := s.ClaimJob(context.Background(), worker, 30)
	if err != nil {
		t.Fatalf("claim %s: %v", step, err)
	}
	if j.WorkflowRunID != runID || j.WorkflowStep != step {
		t.Fatalf("claimed %s/%s, want %s/%s", j.WorkflowRunID, j.WorkflowStep, runID, step)
	}
	return j
}

func stepStatuses(t *testing.T, s *store.Store, keyID, runID string) (string, map[string]string) {
	t.Helper()
	run, err := s.GetWorkflow(context.Background(), keyID, runID)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]string{}
	for _, st := range run.Steps {
		m[st.Name] = st.Status
	}
	return run.Status, m
}

// TestWorkflow_CreateEnqueuesRootsOnly: in one transaction, the run, all 4
// steps, and a job for the root only.
func TestWorkflow_CreateEnqueuesRootsOnly(t *testing.T) {
	s, pool, keyID := newStore(t)
	run, err := s.CreateWorkflow(context.Background(), keyID, "onboarding", diamond())
	if err != nil {
		t.Fatal(err)
	}
	status, steps := stepStatuses(t, s, keyID, run.ID)
	if status != "running" || steps["a"] != "queued" || steps["b"] != "pending" || steps["d"] != "pending" {
		t.Fatalf("run %s, steps %v", status, steps)
	}
	var jobs int
	_ = pool.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE workflow_run_id = $1`, run.ID).Scan(&jobs)
	if jobs != 1 {
		t.Fatalf("%d jobs, want 1 (only the root)", jobs)
	}
}

// TestWorkflow_FanInExactlyOnce: B and C, D's two parents, complete at the
// same instant on two workers. Exactly one of them must enqueue D. Repeated
// 20 times, because races don't show on every try.
func TestWorkflow_FanInExactlyOnce(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	for i := range 20 {
		run, err := s.CreateWorkflow(ctx, keyID, "diamond", diamond())
		if err != nil {
			t.Fatal(err)
		}
		a := claimStep(t, s, pool, run.ID, "a", "w1")
		if err := s.Complete(ctx, a, "w1", nil); err != nil {
			t.Fatal(err)
		}
		b := claimStep(t, s, pool, run.ID, "b", "w1")
		c := claimStep(t, s, pool, run.ID, "c", "w2")

		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, x := range []struct {
			j *store.Job
			w string
		}{{b, "w1"}, {c, "w2"}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if err := s.Complete(ctx, x.j, x.w, nil); err != nil {
					t.Error(err)
				}
			}()
		}
		close(start)
		wg.Wait()

		var dJobs, remaining int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE workflow_run_id = $1 AND workflow_step = 'd'`, run.ID).Scan(&dJobs)
		_ = pool.QueryRow(ctx, `SELECT remaining_deps FROM workflow_steps WHERE run_id = $1 AND name = 'd'`, run.ID).Scan(&remaining)
		if dJobs != 1 || remaining != 0 {
			t.Fatalf("round %d: %d D jobs, remaining_deps %d; want 1 and 0", i, dJobs, remaining)
		}
	}
}

// TestWorkflow_ZombieCannotAdvance: a worker that lost its job can't
// complete it, and so can't enqueue the dependents (the transaction rolls
// back as a whole).
func TestWorkflow_ZombieCannotAdvance(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	run, _ := s.CreateWorkflow(ctx, keyID, "diamond", diamond())
	a := claimStep(t, s, pool, run.ID, "a", "w1")
	if err := s.Complete(ctx, a, "someone-else", nil); !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("err = %v, want ErrLostOwnership", err)
	}
	_, steps := stepStatuses(t, s, keyID, run.ID)
	var jobs int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE workflow_run_id = $1`, run.ID).Scan(&jobs)
	if steps["a"] != "queued" || steps["b"] != "pending" || jobs != 1 {
		t.Fatalf("zombie advanced the workflow: steps %v, %d jobs", steps, jobs)
	}
}

// TestWorkflow_DeadStepFailsRun: whichever way a step's job dies (Kill,
// Fail on its last attempt, or the reaper on its last attempt), the run
// fails, that step is failed and waiting steps are cancelled. A sibling that
// finishes afterwards doesn't revive anything.
func TestWorkflow_DeadStepFailsRun(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	kill := func(j *store.Job) error { return s.Kill(ctx, j, "w2", errors.New("boom"), nil) }
	failLast := func(j *store.Job) error {
		if _, err := pool.Exec(ctx, `UPDATE jobs SET max_attempts = 1 WHERE id = $1`, j.ID); err != nil {
			return err
		}
		return s.Fail(ctx, j, "w2", errors.New("boom"), 0, nil)
	}
	reapLast := func(j *store.Job) error {
		if _, err := pool.Exec(ctx, `UPDATE jobs SET max_attempts = 1, lease_expires_at = now() - interval '1 second' WHERE id = $1`, j.ID); err != nil {
			return err
		}
		_, err := s.ReapExpired(ctx)
		return err
	}
	for name, die := range map[string]func(*store.Job) error{"kill": kill, "fail on last attempt": failLast, "reaper on last attempt": reapLast} {
		run, _ := s.CreateWorkflow(ctx, keyID, "diamond", diamond())
		a := claimStep(t, s, pool, run.ID, "a", "w1")
		if err := s.Complete(ctx, a, "w1", nil); err != nil {
			t.Fatal(err)
		}
		b := claimStep(t, s, pool, run.ID, "b", "w1")
		c := claimStep(t, s, pool, run.ID, "c", "w2")
		if err := die(c); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := s.Complete(ctx, b, "w1", nil); err != nil {
			t.Fatal(err)
		}
		status, steps := stepStatuses(t, s, keyID, run.ID)
		var dJobs int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE workflow_run_id = $1 AND workflow_step = 'd'`, run.ID).Scan(&dJobs)
		if status != "failed" || steps["c"] != "failed" || steps["d"] != "cancelled" || steps["b"] != "succeeded" || dJobs != 0 {
			t.Fatalf("%s: run %s, steps %v, %d D jobs; want failed, c failed, d cancelled, b succeeded, 0", name, status, steps, dJobs)
		}
	}
}

// TestWorkflow_LastStepSucceedsRun: completing all four steps in order
// marks the run succeeded.
func TestWorkflow_LastStepSucceedsRun(t *testing.T) {
	s, pool, keyID := newStore(t)
	ctx := context.Background()
	run, _ := s.CreateWorkflow(ctx, keyID, "diamond", diamond())
	for _, step := range []string{"a", "b", "c", "d"} {
		j := claimStep(t, s, pool, run.ID, step, "w1")
		if err := s.Complete(ctx, j, "w1", nil); err != nil {
			t.Fatal(err)
		}
		if status, _ := stepStatuses(t, s, keyID, run.ID); (status == "succeeded") != (step == "d") {
			t.Fatalf("after %s the run is %s", step, status)
		}
	}
}
