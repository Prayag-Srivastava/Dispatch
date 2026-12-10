// Package store is the only package that talks SQL. Everything else (the
// API, the worker) calls its methods, so all queries live in one place.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Sentinel errors: callers check them with errors.Is to pick an HTTP status.
var (
	ErrNotFound            = errors.New("not found")
	ErrIdempotencyMismatch = errors.New("idempotency key reused with a different payload")
)

// Store wraps the connection pool. It is safe for concurrent use: the pool
// hands each query its own connection.
type Store struct {
	pool *pgxpool.Pool

	// notifier (Extension 2) sends NOTIFYs for new ready jobs. nil = off.
	// Set once by StartNotifier before the Store is used; read-only after.
	notifier *notifier
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Job is what the API returns. Fields with json:"-" are internal only.
type Job struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"`
	RunAt       time.Time       `json:"run_at"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	Priority    int             `json:"priority"` // higher runs first (Extension 1)
	Queue       string          `json:"queue"`    // which worker pool serves it (Extension 1)

	// Set when the job is a workflow step (Extension 6); empty otherwise.
	WorkflowRunID string    `json:"workflow_run_id,omitempty"`
	WorkflowStep  string    `json:"workflow_step,omitempty"`
	LastError     *string   `json:"last_error,omitempty"` // pointer: can be NULL
	CreatedAt     time.Time `json:"created_at"`
	PayloadHash   []byte    `json:"-"`

	// Set while a worker owns the job (Week 2). Empty / zero when nobody does.
	LockedBy       string    `json:"-"`
	LeaseExpiresAt time.Time `json:"-"`
}

// AttemptResult holds extra details a handler can report for job_attempts.
// Pointers, because "not reported" must be saved as NULL, not 0.
type AttemptResult struct {
	HTTPStatus *int
	LatencyMs  *int
}

// Ping checks the database answers (used by /readyz).
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// NewJob is the input to CreateJob.
type NewJob struct {
	APIKeyID    string
	IdemKey     string
	PayloadHash []byte
	Type        string
	Payload     json.RawMessage
	RunAt       *time.Time // nil = now
	Priority    int        // 0 = normal
	Queue       string     // "" = "default"
}
