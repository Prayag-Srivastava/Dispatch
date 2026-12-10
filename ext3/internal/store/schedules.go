package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/robfig/cron/v3"
)

// ErrScheduleExists means this API key already has a schedule with that name.
var ErrScheduleExists = errors.New("schedule name already used")

// Schedule is a recurring job (Extension 3).
type Schedule struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	CronExpr  string          `json:"cron"`
	Timezone  string          `json:"timezone"`
	JobType   string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	NextRunAt time.Time       `json:"next_run_at"`
	Enabled   bool            `json:"enabled"`
}

// NewSchedule is the input to CreateSchedule.
type NewSchedule struct {
	APIKeyID string
	Name     string
	CronExpr string
	Timezone string // "" = UTC
	JobType  string
	Payload  json.RawMessage
}

// NextRun returns the first time after `after` that the cron expression
// matches, evaluated in the named time zone (so "0 9 * * *" in
// "Asia/Kolkata" means 09:00 India time, i.e. 03:30 UTC, and daylight saving
// changes are handled by the tz database).
//
// It accepts standard 5-field cron ("*/15 * * * *") and descriptors such as
// "@daily", "@hourly" or "@every 30s".
func NextRun(expr, timezone string, after time.Time) (time.Time, error) {
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return time.Time{}, fmt.Errorf("unknown time zone %q", timezone)
	}
	sched, err := cron.ParseStandard(expr)
	if err != nil {
		return time.Time{}, fmt.Errorf("bad cron expression %q: %w", expr, err)
	}
	next := sched.Next(after.In(loc))
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("cron expression %q never fires", expr)
	}
	return next.UTC(), nil
}

const scheduleColumns = `id::text, name, cron_expr, timezone, job_type, payload, next_run_at, enabled`

func scanSchedule(row pgx.Row) (*Schedule, error) {
	var sc Schedule
	var payload []byte
	if err := row.Scan(&sc.ID, &sc.Name, &sc.CronExpr, &sc.Timezone, &sc.JobType,
		&payload, &sc.NextRunAt, &sc.Enabled); err != nil {
		return nil, err
	}
	sc.Payload = payload
	return &sc, nil
}

// CreateSchedule validates the expression and time zone, computes the first
// run, and stores the schedule. Callers should validate first with NextRun
// to tell the client what's wrong; an invalid one here is just an error.
func (s *Store) CreateSchedule(ctx context.Context, in NewSchedule) (*Schedule, error) {
	if in.Timezone == "" {
		in.Timezone = "UTC"
	}
	next, err := NextRun(in.CronExpr, in.Timezone, time.Now())
	if err != nil {
		return nil, err
	}
	sc, err := scanSchedule(s.pool.QueryRow(ctx, `
		INSERT INTO schedules (api_key_id, name, cron_expr, timezone, job_type, payload, next_run_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING `+scheduleColumns,
		in.APIKeyID, in.Name, in.CronExpr, in.Timezone, in.JobType, in.Payload, next))
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation on (api_key_id, name)
		return nil, ErrScheduleExists
	}
	if err != nil {
		return nil, fmt.Errorf("insert schedule: %w", err)
	}
	return sc, nil
}

// ListSchedules returns this API key's schedules, by name.
func (s *Store) ListSchedules(ctx context.Context, apiKeyID string) ([]Schedule, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+scheduleColumns+` FROM schedules WHERE api_key_id = $1 ORDER BY name`, apiKeyID)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Schedule, error) {
		sc, err := scanSchedule(r)
		if err != nil {
			return Schedule{}, err
		}
		return *sc, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	return list, nil
}

// DeleteSchedule removes one of this API key's schedules. Jobs it already
// created are kept. ErrNotFound if it doesn't exist (for this key).
func (s *Store) DeleteSchedule(ctx context.Context, apiKeyID, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM schedules WHERE id = $1 AND api_key_id = $2`, id, apiKeyID)
	if err != nil {
		return fmt.Errorf("delete schedule %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// dueSchedule is one row the scheduler locked.
type dueSchedule struct {
	ID, APIKeyID, CronExpr, Timezone, JobType string
	Payload                                   []byte
	NextRunAt, DBNow                          time.Time
}

// FireDueSchedules creates one job for every enabled schedule whose
// next_run_at has passed, and moves each schedule to its next slot. It
// returns how many schedule rows THIS call processed.
//
// It runs every few seconds in EVERY worker process, and that's safe:
//
//  1. FOR UPDATE SKIP LOCKED: a due row is locked by the first scheduler
//     that selects it; the others skip it. The lock lasts the whole
//     transaction.
//  2. The job's idempotency key is schedule ID + slot time. Even if two
//     schedulers somehow both fired the same slot, the UNIQUE constraint
//     (ON CONFLICT DO NOTHING) keeps exactly one job. Belt and braces.
//  3. The job insert and the next_run_at update COMMIT TOGETHER: a crash
//     can't create a job without moving the schedule forward (which would
//     fire the slot again, harmlessly, thanks to 2), or move it forward
//     without the job (a lost run).
//
// MISSED RUNS ARE SKIPPED: the next slot is computed from NOW, not from the
// slot that just fired. If everything was down from 09:00 to 11:30 for an
// hourly schedule, ONE job fires at 11:30 (for the 09:00 slot stored in
// next_run_at) and the schedule jumps to 12:00; 10:00 and 11:00 never run.
// That's a policy choice; some systems catch up instead (one job per missed
// slot), which can flood a system that just came back.
//
// "Now" is the DATABASE clock (selected in the same query), the one clock
// the rest of Dispatch uses.
func (s *Store) FireDueSchedules(ctx context.Context) (int, error) {
	fired := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		fired = 0 // BeginFunc doesn't retry, but keep the count honest
		rows, err := tx.Query(ctx, `
			SELECT id::text, api_key_id::text, cron_expr, timezone, job_type, payload, next_run_at, now()
			FROM schedules
			WHERE enabled AND next_run_at <= now()
			ORDER BY next_run_at
			LIMIT 100
			FOR UPDATE SKIP LOCKED`) // another scheduler skips these rows
		if err != nil {
			return fmt.Errorf("select due schedules: %w", err)
		}
		due, err := pgx.CollectRows(rows, pgx.RowToStructByPos[dueSchedule])
		if err != nil {
			return fmt.Errorf("read due schedules: %w", err)
		}
		for _, sc := range due {
			// Idempotency key = schedule + the exact slot time.
			key := fmt.Sprintf("schedule:%s:%d", sc.ID, sc.NextRunAt.Unix())
			hash := sha256.Sum256(sc.Payload)
			if _, err := tx.Exec(ctx, `
				INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (api_key_id, idempotency_key) DO NOTHING`,
				sc.APIKeyID, key, hash[:], sc.JobType, sc.Payload); err != nil {
				return fmt.Errorf("insert job for schedule %s: %w", sc.ID, err)
			}
			next, err := NextRun(sc.CronExpr, sc.Timezone, sc.DBNow)
			if err != nil {
				// The expression was valid when stored; if it no longer is
				// (e.g. the tz database changed), disable the schedule
				// rather than failing every scheduler forever.
				if _, err := tx.Exec(ctx, `UPDATE schedules SET enabled = false WHERE id = $1`, sc.ID); err != nil {
					return fmt.Errorf("disable schedule %s: %w", sc.ID, err)
				}
				fired++
				continue
			}
			if _, err := tx.Exec(ctx,
				`UPDATE schedules SET next_run_at = $2 WHERE id = $1`, sc.ID, next); err != nil {
				return fmt.Errorf("advance schedule %s: %w", sc.ID, err)
			}
			fired++
		}
		return nil // commit: the jobs and the new next_run_at land together
	})
	if err != nil {
		return 0, err
	}
	if fired > 0 {
		// Committed: wake a worker for the new jobs (Extension 2). Scheduled
		// jobs always go to the default queue.
		s.notifyQueue(DefaultQueue)
	}
	return fired, nil
}
