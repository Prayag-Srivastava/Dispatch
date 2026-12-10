package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrNoJob means the queue has nothing ready to run right now.
var ErrNoJob = errors.New("no job available")

// ClaimJob takes the oldest ready job and marks it as owned by workerID for
// leaseSeconds. It returns ErrNoJob when nothing is ready.
//
// Read the SQL inside-out:
//
//  1. The subquery finds the oldest queued job whose run_at has passed and
//     LOCKS that row. FOR UPDATE SKIP LOCKED means: if another worker has
//     already locked a row, pretend it isn't there and take the next one.
//     So 3 workers claiming at the same instant get 3 different jobs, and
//     nobody waits in line behind a lock.
//  2. The outer UPDATE marks the locked row as ours.
//
// Because it is ONE statement, it is one transaction: there is no gap
// between "find" and "take" in which another worker could grab the same job.
// (SELECT in one statement and UPDATE in another would run jobs twice.)
//
// now() is the DATABASE clock. Every lease decision uses that one clock, so
// workers with badly-set clocks can't disagree about when a lease ends.
func (s *Store) ClaimJob(ctx context.Context, workerID string, leaseSeconds int) (*Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx, `
		UPDATE jobs
		SET status = 'running',
		    attempts = attempts + 1,
		    locked_by = $1,                                  -- this worker's ID
		    lease_expires_at = now() + make_interval(secs => $2),
		    updated_at = now()
		WHERE id = (
		    SELECT id FROM jobs
		    WHERE status = 'queued' AND run_at <= now()
		    ORDER BY run_at
		    LIMIT 1
		    FOR UPDATE SKIP LOCKED                           -- the magic line
		)
		RETURNING `+jobColumns,
		workerID, leaseSeconds,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoJob // the subquery found nothing: queue is empty (or nothing is due yet)
	}
	if err != nil {
		return nil, fmt.Errorf("claim job: %w", err)
	}
	return job, nil
}
