package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// WorkflowStepSpec is one step in a POST /workflows request (Extension 6).
type WorkflowStepSpec struct {
	Name      string
	Type      string
	Payload   json.RawMessage
	DependsOn []string
}

// WorkflowStep is one step's current state.
type WorkflowStep struct {
	Name          string   `json:"name"`
	Type          string   `json:"type"`
	DependsOn     []string `json:"depends_on"`
	RemainingDeps int      `json:"remaining_deps"`
	Status        string   `json:"status"`           // pending, queued, succeeded, failed, cancelled
	JobID         *string  `json:"job_id,omitempty"` // set once enqueued
}

// WorkflowRun is a workflow and all its steps.
type WorkflowRun struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Status    string         `json:"status"` // running, succeeded, failed
	CreatedAt time.Time      `json:"created_at"`
	Steps     []WorkflowStep `json:"steps"`
}

// insertStepJob enqueues the job for one workflow step and links it to the
// step. The idempotency key 'wf:<run>:<step>' means that even if this ran
// twice for the same step, there would still be exactly one job.
//
// It returns false if the job already existed (nothing new to run).
func insertStepJob(ctx context.Context, tx pgx.Tx, apiKeyID, runID, step, jobType string, payload []byte) (bool, error) {
	hash := sha256.Sum256(payload)
	var jobID string
	err := tx.QueryRow(ctx, `
		INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, workflow_run_id, workflow_step)
		VALUES ($1, 'wf:' || $2 || ':' || $3, $4, $5, $6, $2::uuid, $3)
		ON CONFLICT (api_key_id, idempotency_key) DO NOTHING
		RETURNING id::text`,
		apiKeyID, runID, step, hash[:], jobType, payload).Scan(&jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("enqueue step %q: %w", step, err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE workflow_steps SET job_id = $3, status = 'queued'
		WHERE run_id = $1 AND name = $2`, runID, step, jobID); err != nil {
		return false, fmt.Errorf("link step %q: %w", step, err)
	}
	return true, nil
}

// CreateWorkflow stores a workflow run and enqueues its first steps, in ONE
// transaction: the run, every step (remaining_deps = how many steps it
// depends on), and a job for every step with no dependencies. Either all of
// it exists or none of it does. The graph must already be validated
// (workflow.Validate).
func (s *Store) CreateWorkflow(ctx context.Context, apiKeyID, name string, steps []WorkflowStepSpec) (*WorkflowRun, error) {
	var runID string
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx,
			`INSERT INTO workflow_runs (api_key_id, name) VALUES ($1, $2) RETURNING id::text`,
			apiKeyID, name).Scan(&runID); err != nil {
			return fmt.Errorf("insert workflow run: %w", err)
		}
		for _, st := range steps {
			deps := st.DependsOn
			if deps == nil {
				deps = []string{} // text[] NOT NULL: send '{}', not NULL
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO workflow_steps (run_id, name, job_type, payload, depends_on, remaining_deps)
				VALUES ($1, $2, $3, $4, $5, $6)`,
				runID, st.Name, st.Type, st.Payload, deps, len(deps)); err != nil {
				return fmt.Errorf("insert step %q: %w", st.Name, err)
			}
		}
		for _, st := range steps {
			if len(st.DependsOn) == 0 { // a root: it can start right away
				if _, err := insertStepJob(ctx, tx, apiKeyID, runID, st.Name, st.Type, st.Payload); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.notifyQueue(DefaultQueue) // committed: wake a worker for the root steps
	return s.GetWorkflow(ctx, apiKeyID, runID)
}

// advanceWorkflow runs INSIDE Complete's transaction, after the step's job
// was marked succeeded. It returns how many new step jobs it enqueued.
//
//  1. Mark this step succeeded.
//  2. Decrement remaining_deps of every PENDING step that depends on it.
//  3. Enqueue every step that just reached 0.
//  4. If every step has succeeded, the run has succeeded.
//
// WHY FAN-IN IS SAFE: B and C (both parents of D) may finish at the same
// instant on two workers. Each runs the UPDATE in step 2. The first locks D's
// row; the second WAITS for that lock, then decrements the value the first
// one already decremented (Postgres re-reads the row: "remaining_deps - 1"
// is computed on the current row, not on a value read into Go earlier). So
// exactly one of them sees 0 and enqueues D. No lost update, no double D.
//
// "status = 'pending'" skips steps already cancelled because the run failed.
func advanceWorkflow(ctx context.Context, tx pgx.Tx, runID, step string) (int, error) {
	if _, err := tx.Exec(ctx,
		`UPDATE workflow_steps SET status = 'succeeded' WHERE run_id = $1 AND name = $2`,
		runID, step); err != nil {
		return 0, fmt.Errorf("mark step %q succeeded: %w", step, err)
	}
	rows, err := tx.Query(ctx, `
		UPDATE workflow_steps
		SET remaining_deps = remaining_deps - 1
		WHERE run_id = $1 AND $2 = ANY(depends_on) AND status = 'pending'
		RETURNING name, job_type, payload, remaining_deps`, runID, step)
	if err != nil {
		return 0, fmt.Errorf("decrement dependents of %q: %w", step, err)
	}
	type ready struct {
		Name, Type string
		Payload    []byte
		Remaining  int
	}
	dependents, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ready])
	if err != nil {
		return 0, fmt.Errorf("read dependents of %q: %w", step, err)
	}

	var apiKeyID string
	if err := tx.QueryRow(ctx, `SELECT api_key_id::text FROM workflow_runs WHERE id = $1`, runID).
		Scan(&apiKeyID); err != nil {
		return 0, fmt.Errorf("read workflow run %s: %w", runID, err)
	}
	enqueued := 0
	for _, d := range dependents {
		if d.Remaining != 0 {
			continue // still waiting for another parent
		}
		created, err := insertStepJob(ctx, tx, apiKeyID, runID, d.Name, d.Type, d.Payload)
		if err != nil {
			return 0, err
		}
		if created {
			enqueued++
		}
	}

	// The last step to succeed finishes the run. "status = 'running'" keeps
	// a failed run failed.
	if _, err := tx.Exec(ctx, `
		UPDATE workflow_runs SET status = 'succeeded'
		WHERE id = $1 AND status = 'running'
		  AND NOT EXISTS (SELECT 1 FROM workflow_steps WHERE run_id = $1 AND status <> 'succeeded')`,
		runID); err != nil {
		return 0, fmt.Errorf("finish workflow run %s: %w", runID, err)
	}
	return enqueued, nil
}

// GetWorkflow returns a run with every step's status, if it belongs to
// apiKeyID; ErrNotFound otherwise.
func (s *Store) GetWorkflow(ctx context.Context, apiKeyID, id string) (*WorkflowRun, error) {
	var run WorkflowRun
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, name, status, created_at FROM workflow_runs
		WHERE id = $1 AND api_key_id = $2`, id, apiKeyID).
		Scan(&run.ID, &run.Name, &run.Status, &run.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow %s: %w", id, err)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT name, job_type, depends_on, remaining_deps, status, job_id::text
		FROM workflow_steps WHERE run_id = $1 ORDER BY name`, id)
	if err != nil {
		return nil, fmt.Errorf("get workflow steps %s: %w", id, err)
	}
	run.Steps, err = pgx.CollectRows(rows, pgx.RowToStructByPos[WorkflowStep])
	if err != nil {
		return nil, fmt.Errorf("get workflow steps %s: %w", id, err)
	}
	return &run, nil
}
