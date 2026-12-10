-- Extension 3: cron and recurring schedules.
-- One row per recurring job. Every worker process runs a scheduler that
-- fires due rows; SKIP LOCKED + an idempotency key per slot make sure each
-- slot creates exactly ONE job, however many schedulers are running.
CREATE TABLE schedules (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    api_key_id  uuid NOT NULL REFERENCES api_keys(id),
    name        text NOT NULL,
    cron_expr   text NOT NULL,          -- '0 9 * * *'
    timezone    text NOT NULL DEFAULT 'UTC',
    job_type    text NOT NULL,
    payload     jsonb NOT NULL,
    next_run_at timestamptz NOT NULL,
    enabled     boolean NOT NULL DEFAULT true,
    UNIQUE (api_key_id, name)
);
-- The scheduler asks "which enabled schedules are due?" every few seconds.
-- Partial index on enabled rows, sorted by next_run_at: the due ones are
-- at the front.
CREATE INDEX schedules_due_idx ON schedules (next_run_at) WHERE enabled;
