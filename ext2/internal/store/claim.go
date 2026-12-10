package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrNoJob means the queue has nothing ready to run right now.
var ErrNoJob = errors.New("no job available")

// DefaultQueue is the queue a job goes to when the client names none.
const DefaultQueue = "default"

// ClaimJob takes the best ready job from one of the given queues, marks it as
// owned by workerID for leaseSeconds, and records the start of a new attempt
// in job_attempts. It returns ErrNoJob when nothing is ready.
//
// "Best" (Extension 1) = highest priority first, then oldest run_at. With no
// queues given it claims from "default" (that's what Weeks 2-4 did).
//
// Read the SQL inside-out:
//
//  1. The innermost SELECT finds the oldest queued job whose run_at has
//     passed and LOCKS that row. FOR UPDATE SKIP LOCKED means: if another
//     worker has already locked a row, pretend it isn't there and take the
//     next one. So 3 workers claiming at the same instant get 3 different
//     jobs, and nobody waits in line behind a lock.
//  2. The UPDATE (in the "claimed" CTE) marks the locked row as ours:
//     running, attempts + 1, locked_by, and a lease that ends at
//     now() + leaseSeconds.
//  3. The INSERT (in the "attempt" CTE) writes the job_attempts row for this
//     attempt, using the values the UPDATE just returned.
//
// It is ONE statement, so it is one transaction: there is no gap between
// "find", "take" and "record". A crash can't leave a claimed job without its
// attempt row, or the reverse.
//
// The new attempts value is the job's FENCING TOKEN for this run: every later
// write about this run (Complete, Fail, heartbeat...) must present it.
//
// now() is the DATABASE clock. Every lease decision uses that one clock, so
// workers with badly-set clocks can't disagree about when a lease ends.
func (s *Store) ClaimJob(ctx context.Context, workerID string, leaseSeconds int, queues ...string) (*Job, error) {
	if len(queues) == 0 {
		queues = []string{DefaultQueue}
	}
	// One queue (every pool built from WORKER_QUEUES): "queue = $3".
	// Several: "queue = ANY($3)", as the handbook writes it.
	//
	// WHY TWO FORMS (found with EXPLAIN ANALYZE on 100,000 rows, Postgres 16):
	// with "= ANY(array)" the planner can't walk jobs_queued_idx in
	// (priority DESC, run_at) order; it fetched all 1,667 queued rows of the
	// queue and sorted them (1.8 ms, growing with the backlog). With "=" it
	// reads the first index entry and stops (0.037 ms).
	var queueCond string
	var queueArg any
	if len(queues) == 1 {
		queueCond, queueArg = "queue = $3", queues[0]
	} else {
		queueCond, queueArg = "queue = ANY($3)", queues
	}
	job, err := scanJob(s.pool.QueryRow(ctx, `
		WITH claimed AS (
		    UPDATE jobs
		    SET status = 'running',
		        attempts = attempts + 1,
		        locked_by = $1,                                  -- this worker's ID
		        lease_expires_at = now() + make_interval(secs => $2),
		        updated_at = now()
		    WHERE id = (
		        SELECT id FROM jobs
		        WHERE status = 'queued' AND run_at <= now()
		          AND `+queueCond+`                              -- only my queues
		        ORDER BY priority DESC, run_at                   -- matches the index order
		        LIMIT 1
		        FOR UPDATE SKIP LOCKED                           -- the magic line
		    )
		    RETURNING *
		), attempt AS (
		    INSERT INTO job_attempts (job_id, attempt, worker_id)
		    SELECT id, attempts, locked_by FROM claimed
		)
		SELECT `+jobColumns+` FROM claimed`,
		workerID, leaseSeconds, queueArg,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoJob // nothing ready: queue empty, or nothing due yet
	}
	if err != nil {
		return nil, fmt.Errorf("claim job: %w", err)
	}
	return job, nil
}
