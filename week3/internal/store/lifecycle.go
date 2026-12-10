package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	// ErrLostOwnership means this worker no longer owns the job: its lease
	// expired, the reaper requeued it, and maybe another worker is running it
	// now. The caller must NOT retry the write; it just drops its result.
	ErrLostOwnership = errors.New("lost ownership of job")

	// ErrNotDead means Replay was called on a job that isn't dead.
	ErrNotDead = errors.New("job is not dead")
)

// FENCING
//
// Every write a worker makes about "its" job carries this condition:
//
//	WHERE id = $1 AND locked_by = $2 AND attempts = $3 AND status = 'running'
//
// attempts goes up by one on every claim, so (locked_by, attempts) names ONE
// specific run of the job. It is a fencing token. Picture the zombie case:
//
//  1. Worker A claims job 42 (attempts = 1), then freezes for 60 s
//     (GC pause, laptop asleep, network down).
//  2. Its lease expires; the reaper requeues the job.
//  3. Worker B claims it (attempts = 2, locked_by = B) and runs it.
//  4. A wakes up and tries to mark job 42 succeeded with (A, 1).
//
// The row now says (B, 2), so A's UPDATE matches 0 rows. We see
// RowsAffected() == 0 and return ErrLostOwnership; B's run is untouched.
//
// Fencing protects the DATABASE state. It can't undo side effects A already
// caused (an email A sent stays sent), which is why handlers must be
// idempotent too.

// fenced is the WHERE clause shared by every fenced write. $1 = job ID,
// $2 = worker ID, $3 = attempts (the fencing token).
const fenced = `WHERE id = $1 AND locked_by = $2 AND attempts = $3 AND status = 'running'`

// finishAttempt runs a fenced UPDATE on jobs and, IN THE SAME TRANSACTION,
// closes this run's job_attempts row with the given outcome. If the fenced
// UPDATE matches 0 rows, the transaction is rolled back (so the attempt row
// is untouched too) and ErrLostOwnership is returned.
func (s *Store) finishAttempt(ctx context.Context, job *Job, outcome string, errText *string,
	jobSQL string, args ...any) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, jobSQL, args...)
		if err != nil {
			return fmt.Errorf("update job %s: %w", job.ID, err)
		}
		if tag.RowsAffected() == 0 {
			return ErrLostOwnership // the zombie case: do NOT retry, just drop it
		}
		// "finished_at IS NULL" picks the open row for this attempt number.
		// (After a Replay, attempt numbers start again at 1, so older,
		// finished rows can share the number.)
		if _, err := tx.Exec(ctx, `
			UPDATE job_attempts
			SET finished_at = now(), outcome = $3, error = $4
			WHERE job_id = $1 AND attempt = $2 AND finished_at IS NULL`,
			job.ID, job.Attempts, outcome, errText); err != nil {
			return fmt.Errorf("update attempt for job %s: %w", job.ID, err)
		}
		return nil // BeginFunc commits when the function returns nil
	})
}

// Complete marks the job succeeded, only if this worker still owns this run.
func (s *Store) Complete(ctx context.Context, job *Job, workerID string) error {
	return s.finishAttempt(ctx, job, "succeeded", nil, `
		UPDATE jobs
		SET status = 'succeeded', locked_by = NULL, lease_expires_at = NULL, updated_at = now()
		`+fenced,
		job.ID, workerID, job.Attempts)
}

// Fail records a retryable failure. If the job has attempts left it goes back
// to 'queued' with run_at = now() + delay (the backoff), so the claim query's
// "run_at <= now()" hides it until then. If it has used all its attempts it
// becomes 'dead' (the dead-letter queue) for a human to inspect and replay.
//
// A retry is just a queued row with a future run_at: no timers in memory, so
// retries survive worker restarts.
func (s *Store) Fail(ctx context.Context, job *Job, workerID string, cause error, delay time.Duration) error {
	msg := cause.Error()
	return s.finishAttempt(ctx, job, "failed", &msg, `
		UPDATE jobs
		SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
		    run_at = now() + make_interval(secs => $4),   -- the backoff delay
		    last_error = $5,
		    locked_by = NULL, lease_expires_at = NULL, updated_at = now()
		`+fenced,
		job.ID, workerID, job.Attempts, delay.Seconds(), msg)
}

// Kill records a PERMANENT failure (bad payload, HTTP 400 from a webhook...):
// retrying can't fix it, so the job goes straight to 'dead' however many
// attempts it has left.
func (s *Store) Kill(ctx context.Context, job *Job, workerID string, cause error) error {
	msg := cause.Error()
	return s.finishAttempt(ctx, job, "failed", &msg, `
		UPDATE jobs
		SET status = 'dead',
		    last_error = $4,
		    locked_by = NULL, lease_expires_at = NULL, updated_at = now()
		`+fenced,
		job.ID, workerID, job.Attempts, msg)
}

// Release hands a job back during graceful shutdown: 'queued' again with
// run_at = now(), so another worker can start it immediately instead of
// waiting for the lease to expire. The attempt counts as 'lost' (it didn't
// finish), and attempts is NOT decremented: the fencing token must only ever
// go up, or an old token could become valid again.
func (s *Store) Release(ctx context.Context, job *Job, workerID string) error {
	msg := "released during worker shutdown"
	return s.finishAttempt(ctx, job, "lost", &msg, `
		UPDATE jobs
		SET status = 'queued', run_at = now(),
		    locked_by = NULL, lease_expires_at = NULL, updated_at = now()
		`+fenced,
		job.ID, workerID, job.Attempts)
}

// ExtendLease is the heartbeat: it pushes lease_expires_at forward, but only
// for a lease this worker still owns (fenced). It returns false when 0 rows
// matched, meaning someone else owns the job now and we should stop.
func (s *Store) ExtendLease(ctx context.Context, jobID, workerID string, attempts, leaseSeconds int) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET lease_expires_at = now() + make_interval(secs => $4), updated_at = now()
		`+fenced,
		jobID, workerID, attempts, leaseSeconds)
	if err != nil {
		return false, fmt.Errorf("extend lease of job %s: %w", jobID, err)
	}
	return tag.RowsAffected() == 1, nil
}

// ReapExpired rescues jobs whose worker died: every running job whose lease
// has expired goes back to 'queued' (or to 'dead' if it has used all its
// attempts, so a job that crashes its worker every time, a "poison
// message", can't loop forever). The open job_attempts row of each rescued
// job is marked 'lost'. It returns how many jobs it rescued.
//
// Safe to run in every worker process at once: the UPDATE locks the rows it
// changes; a second reaper waits, re-checks the WHERE (status is no longer
// 'running') and finds nothing to do.
//
// Only the database clock (now()) is used, never the worker's own clock.
func (s *Store) ReapExpired(ctx context.Context) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `
		WITH reaped AS (
		    UPDATE jobs
		    SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
		        locked_by = NULL,
		        lease_expires_at = NULL,
		        run_at = now(),
		        last_error = 'lease expired (worker presumed dead)',
		        updated_at = now()
		    WHERE status = 'running' AND lease_expires_at < now()
		    RETURNING id, attempts
		), lost AS (
		    UPDATE job_attempts a
		    SET finished_at = now(), outcome = 'lost', error = 'lease expired (worker presumed dead)'
		    FROM reaped r
		    WHERE a.job_id = r.id AND a.attempt = r.attempts AND a.finished_at IS NULL
		)
		SELECT count(*) FROM reaped`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("reap expired jobs: %w", err)
	}
	return n, nil
}

// Replay moves a dead job back to 'queued' with attempts = 0, for a human who
// has fixed the cause. It returns ErrNotFound if the job doesn't exist or
// belongs to another API key, and ErrNotDead if it isn't dead.
//
// "AND status = 'dead'" in the UPDATE itself (not a SELECT first) means two
// replays at the same instant can't both succeed: the second one's UPDATE
// re-checks the row after the first commits and finds it 'queued'.
func (s *Store) Replay(ctx context.Context, apiKeyID, jobID string) (*Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx, `
		UPDATE jobs
		SET status = 'queued', attempts = 0, run_at = now(),
		    locked_by = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND api_key_id = $2 AND status = 'dead'
		RETURNING `+jobColumns,
		jobID, apiKeyID))
	if err == nil {
		return job, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("replay job %s: %w", jobID, err)
	}
	// Nothing updated: tell "doesn't exist (for you)" apart from "not dead".
	if _, err := s.GetJob(ctx, apiKeyID, jobID); err != nil {
		return nil, err // ErrNotFound, or a real error
	}
	return nil, ErrNotDead
}
