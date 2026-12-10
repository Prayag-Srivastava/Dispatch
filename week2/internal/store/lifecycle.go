package store

import (
	"context"
	"fmt"
	"time"
)

// Week 2 versions: simple, NOT yet fenced. Week 3 adds the fencing
// condition (locked_by and attempts must still match) so a "zombie" worker
// that lost its lease can't overwrite a newer run. The names and arguments
// stay the same, so Week 3 only changes the SQL. workerID is unused here
// for exactly that reason.

// Complete marks a job as succeeded and releases ownership.
func (s *Store) Complete(ctx context.Context, job *Job, workerID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'succeeded', locked_by = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1`, job.ID)
	if err != nil {
		return fmt.Errorf("complete job %s: %w", job.ID, err)
	}
	return nil
}

// Fail records a failure. If the job has attempts left it goes back to
// 'queued' with run_at = now() + delay, so the claim query (run_at <= now())
// ignores it until then. If it has used all its attempts it becomes 'dead'.
//
// A retry is just a queued row with a future run_at: no timers in memory, so
// retries survive worker restarts.
func (s *Store) Fail(ctx context.Context, job *Job, workerID string, cause error, delay time.Duration) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
		    run_at = now() + make_interval(secs => $2),
		    last_error = $3,
		    locked_by = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1`,
		job.ID, delay.Seconds(), cause.Error())
	if err != nil {
		return fmt.Errorf("fail job %s: %w", job.ID, err)
	}
	return nil
}
