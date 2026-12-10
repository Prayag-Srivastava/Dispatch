package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// jobColumns is selected by every job query, in this order, so one helper
// (scanJob) can turn any of them into a Job.
const jobColumns = `id::text, type, payload, status, run_at, attempts, max_attempts,
	last_error, created_at, payload_hash, locked_by, lease_expires_at, priority, queue`

// scanJob reads one row of jobColumns. It returns pgx.ErrNoRows unchanged so
// callers can decide what "no row" means for them.
func scanJob(row pgx.Row) (*Job, error) {
	var j Job
	var payload []byte          // jsonb arrives as raw JSON bytes
	var lockedBy *string        // NULL when no worker owns the job
	var leaseExpires *time.Time // NULL when no worker owns the job
	if err := row.Scan(&j.ID, &j.Type, &payload, &j.Status, &j.RunAt, &j.Attempts,
		&j.MaxAttempts, &j.LastError, &j.CreatedAt, &j.PayloadHash,
		&lockedBy, &leaseExpires, &j.Priority, &j.Queue); err != nil {
		return nil, err
	}
	j.Payload = payload
	if lockedBy != nil {
		j.LockedBy = *lockedBy
	}
	if leaseExpires != nil {
		j.LeaseExpiresAt = *leaseExpires
	}
	return &j, nil
}

// CreateJob inserts a job, or returns the existing one if this client already
// used this idempotency key. created is true only when a new row was made.
//
// Why not "SELECT, then INSERT if not found"? Two identical requests arriving
// at the same instant would both SELECT (nothing found), then both INSERT:
// two jobs. That's a check-then-act race. Instead we let the UNIQUE
// (api_key_id, idempotency_key) constraint decide: Postgres guarantees only
// one row with that key can exist, across all servers and connections.
func (s *Store) CreateJob(ctx context.Context, in NewJob) (job *Job, created bool, err error) {
	// 1. Try to insert. If the key already exists, DO NOTHING (no error, no row returned).
	//    If another request is inserting the same key right now and hasn't
	//    committed, Postgres makes this statement WAIT for it, then sees the
	//    conflict. So we never miss a row that is "about to exist".
	queue := in.Queue
	if queue == "" {
		queue = DefaultQueue
	}
	//
	//    Extension 2: the same statement also sends NOTIFY dispatch_jobs (with
	//    the queue name as payload) so an idle worker wakes up at once instead
	//    of at its next poll. See notifyNew for why it's done this way.
	job, err = scanJob(s.pool.QueryRow(ctx, `
		WITH inserted AS (
		    INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, run_at, priority, queue)
		    VALUES ($1, $2, $3, $4, $5, COALESCE($6, now()), $7, $8)
		    ON CONFLICT (api_key_id, idempotency_key) DO NOTHING
		    RETURNING *
		)
		SELECT `+jobColumns+` FROM inserted `+notifyNew("inserted"),
		in.APIKeyID, in.IdemKey, in.PayloadHash, in.Type, in.Payload, in.RunAt, in.Priority, queue,
	))
	if err == nil {
		return job, true, nil // we created it -> 201
	}
	// pgx.ErrNoRows here is EXPECTED: it means "the key already exists".
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, fmt.Errorf("insert job: %w", err)
	}

	// 2. The key exists (maybe inserted a microsecond ago by a parallel request).
	//    Read the existing row and compare payload hashes.
	existing, err := s.getByIdemKey(ctx, in.APIKeyID, in.IdemKey)
	if err != nil {
		return nil, false, err
	}
	if !bytes.Equal(existing.PayloadHash, in.PayloadHash) {
		return nil, false, ErrIdempotencyMismatch // same key, different job -> 422
	}
	return existing, false, nil // same request again -> 200, same job ID
}

// NotifyChannel is the Postgres LISTEN/NOTIFY channel workers listen on.
const NotifyChannel = "dispatch_jobs"

// notifyNew returns a LATERAL join that calls pg_notify once for every row of
// the CTE `cte` that is ready to run now (Extension 2). The payload is the
// job's queue, so a worker can wake the pool serving that queue.
//
// Why inside the same statement?
//   - A NOTIFY is delivered only when its transaction COMMITS. Sent from the
//     insert's own statement, a worker is never woken for a job that was
//     rolled back, and is always woken for one that committed.
//   - One round trip, not four (BEGIN, INSERT, NOTIFY, COMMIT): the Week 4
//     profiling lesson.
//
// No row (ON CONFLICT DO NOTHING hit, or Replay of a job that isn't dead) ->
// no notification. A future run_at -> no notification either: nobody can run
// it yet; the workers' fallback poll finds it once it is due.
//
// (A plain CTE "SELECT pg_notify(...)" would NOT work: Postgres skips a
// SELECT-only CTE the main query doesn't read. Joining it in forces it to run.)
func notifyNew(cte string) string {
	return `LEFT JOIN LATERAL (
		    SELECT pg_notify('` + NotifyChannel + `', ` + cte + `.queue)
		    WHERE ` + cte + `.run_at <= now()
		) AS woke ON true`
}

// getByIdemKey reads the job a client created with a given idempotency key.
func (s *Store) getByIdemKey(ctx context.Context, apiKeyID, idemKey string) (*Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE api_key_id = $1 AND idempotency_key = $2`,
		apiKeyID, idemKey))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get job by idempotency key: %w", err)
	}
	return job, nil
}

// GetJob returns one job, but only if it belongs to apiKeyID. Filtering by
// api_key_id stops clients reading each other's jobs; a job owned by someone
// else looks exactly like a job that doesn't exist (ErrNotFound -> 404), so
// we don't even reveal that it exists.
func (s *Store) GetJob(ctx context.Context, apiKeyID, id string) (*Job, error) {
	job, err := scanJob(s.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE id = $1 AND api_key_id = $2`, id, apiKeyID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get job %s: %w", id, err)
	}
	return job, nil
}
