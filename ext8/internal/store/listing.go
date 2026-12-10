package store

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// JobStatuses are every status a job can have (the CHECK constraint in
// 001_init). GET /jobs?status= accepts only these.
var JobStatuses = []string{"queued", "running", "succeeded", "failed", "dead"}

// ErrBadCursor means a pagination cursor wasn't one we produced.
var ErrBadCursor = errors.New("invalid cursor")

// Cursor marks where a page of jobs ended: the last job's created_at and ID.
// The next page continues strictly after it.
//
// Why both? Many jobs can share a created_at (one transaction, or the same
// microsecond). "WHERE created_at < $last" alone would SKIP the rest of
// the jobs with exactly that time. Comparing the pair (created_at, id) as a
// tuple gives every job a unique position, so pages never skip or repeat.
type Cursor struct {
	CreatedAt time.Time
	ID        string
}

// Encode turns the cursor into an opaque string for the client. Opaque on
// purpose: clients pass it back, they shouldn't build or parse it.
func (c Cursor) Encode() string {
	return base64.RawURLEncoding.EncodeToString(
		[]byte(c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID))
}

// DecodeCursor reverses Encode. Anything else is ErrBadCursor.
func DecodeCursor(s string) (Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return Cursor{}, ErrBadCursor
	}
	ts, id, ok := strings.Cut(string(raw), "|")
	if !ok {
		return Cursor{}, ErrBadCursor
	}
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil || len(id) != 36 {
		return Cursor{}, ErrBadCursor
	}
	return Cursor{CreatedAt: t, ID: id}, nil
}

// ListJobs returns up to limit of apiKeyID's jobs, newest first, optionally
// only those with status (""= all), starting after the cursor (nil = from
// the newest). next is the cursor for the following page, or nil when this
// was the last page.
//
// CURSOR, NOT OFFSET. "OFFSET 10000 LIMIT 50" makes Postgres read and throw
// away 10,000 rows first: page 200 is 200 times slower than page 1. With a
// cursor, every page starts with an index lookup at the right position
// (jobs_list_idx / jobs_list_status_idx), so all pages cost the same. And
// new jobs arriving while you page don't shift what's on the next page.
func (s *Store) ListJobs(ctx context.Context, apiKeyID, status string, limit int, after *Cursor) (jobs []*Job, next *Cursor, err error) {
	args := []any{apiKeyID, limit + 1} // one extra row tells us if there's a next page
	where := "api_key_id = $1"
	if status != "" {
		args = append(args, status)
		where += fmt.Sprintf(" AND status = $%d", len(args))
	}
	if after != nil {
		args = append(args, after.CreatedAt, after.ID)
		where += fmt.Sprintf(" AND (created_at, id) < ($%d, $%d::uuid)", len(args)-1, len(args))
	}
	rows, err := s.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs WHERE `+where+`
		ORDER BY created_at DESC, id DESC LIMIT $2`, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, nil, fmt.Errorf("list jobs: %w", err)
		}
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("list jobs: %w", err)
	}
	if len(jobs) > limit { // there is more: drop the extra row, point at the last kept one
		jobs = jobs[:limit]
		last := jobs[limit-1]
		next = &Cursor{CreatedAt: last.CreatedAt, ID: last.ID}
	}
	return jobs, next, nil
}

// QueueLag is one queue's backlog for GET /stats.
type QueueLag struct {
	Queue      string  `json:"queue"`
	Depth      int     `json:"depth"`       // jobs ready to run now
	LagSeconds float64 `json:"lag_seconds"` // how long the oldest of them has waited
}

// Stats is the dashboard summary for one API key.
type Stats struct {
	Counts map[string]int `json:"counts"` // every status, 0 included
	Queues []QueueLag     `json:"queues"` // only queues with ready jobs
}

// JobStats counts apiKeyID's jobs per status, and per queue how many of its
// jobs are ready and how long the oldest has waited (database clock).
//
// The counts scan all of the key's jobs (through jobs_list_status_idx), so
// they get slower as the table grows. Fine for a dashboard refreshed every
// few seconds; at scale you'd keep counters or use estimates.
func (s *Store) JobStats(ctx context.Context, apiKeyID string) (*Stats, error) {
	st := &Stats{Counts: map[string]int{}, Queues: []QueueLag{}}
	for _, status := range JobStatuses {
		st.Counts[status] = 0
	}
	rows, err := s.pool.Query(ctx,
		`SELECT status, count(*) FROM jobs WHERE api_key_id = $1 GROUP BY status`, apiKeyID)
	if err != nil {
		return nil, fmt.Errorf("job stats: %w", err)
	}
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			rows.Close()
			return nil, fmt.Errorf("job stats: %w", err)
		}
		st.Counts[status] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("job stats: %w", err)
	}

	rows, err = s.pool.Query(ctx, `
		SELECT queue, count(*), extract(epoch FROM now() - min(run_at))::float8
		FROM jobs
		WHERE api_key_id = $1 AND status = 'queued' AND run_at <= now()
		GROUP BY queue ORDER BY queue`, apiKeyID)
	if err != nil {
		return nil, fmt.Errorf("queue lag: %w", err)
	}
	st.Queues, err = pgx.CollectRows(rows, pgx.RowToStructByPos[QueueLag])
	if err != nil {
		return nil, fmt.Errorf("queue lag: %w", err)
	}
	if st.Queues == nil {
		st.Queues = []QueueLag{} // JSON [] rather than null
	}
	return st, nil
}
