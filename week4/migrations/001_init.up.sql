-- migrations/001_init.up.sql
-- The three tables that hold everything: API keys, jobs, and the history of
-- every attempt to run a job.

CREATE TABLE api_keys (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name       text NOT NULL,
    key_hash   bytea NOT NULL UNIQUE,       -- SHA-256 of the key, never the key
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE jobs (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    api_key_id       uuid NOT NULL REFERENCES api_keys(id),
    idempotency_key  text NOT NULL,
    payload_hash     bytea NOT NULL,
    type             text NOT NULL,
    payload          jsonb NOT NULL,
    -- CHECK stops a typo like 'sucess' from ever being saved.
    status           text NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued','running','succeeded','failed','dead')),
    run_at           timestamptz NOT NULL DEFAULT now(),
    attempts         int NOT NULL DEFAULT 0,
    max_attempts     int NOT NULL DEFAULT 5,
    locked_by        text,
    lease_expires_at timestamptz,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    -- THE idempotency guarantee: one key per client, enforced by the database
    -- across every API server and connection. Go code can't race past it.
    UNIQUE (api_key_id, idempotency_key)
);

CREATE TABLE job_attempts (
    id          bigserial PRIMARY KEY,
    job_id      uuid NOT NULL REFERENCES jobs(id),
    attempt     int NOT NULL,
    worker_id   text NOT NULL,
    started_at  timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    outcome     text CHECK (outcome IN ('succeeded','failed','lost')),
    error       text,
    http_status int,                 -- for webhooks (Week 4)
    latency_ms  int
);
