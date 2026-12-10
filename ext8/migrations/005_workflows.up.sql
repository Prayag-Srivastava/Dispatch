-- Extension 6: workflow DAGs (fan-out, fan-in).
--
-- A workflow run is a set of steps with dependencies. Each step becomes an
-- ordinary job once all the steps it depends on have succeeded.
CREATE TABLE workflow_runs (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    api_key_id uuid NOT NULL REFERENCES api_keys(id),
    name       text NOT NULL,
    status     text NOT NULL DEFAULT 'running'
               CHECK (status IN ('running','succeeded','failed')),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workflow_steps (
    run_id         uuid NOT NULL REFERENCES workflow_runs(id),
    name           text NOT NULL,
    job_type       text NOT NULL,
    payload        jsonb NOT NULL,
    depends_on     text[] NOT NULL DEFAULT '{}',
    remaining_deps int NOT NULL,                 -- dependencies not yet succeeded
    job_id         uuid REFERENCES jobs(id),     -- set when enqueued
    -- pending: waiting for dependencies; queued: its job exists;
    -- succeeded / failed: its job finished; cancelled: the run failed first.
    status         text NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending','queued','succeeded','failed','cancelled')),
    PRIMARY KEY (run_id, name)
);

-- Which workflow step (if any) a job belongs to.
ALTER TABLE jobs ADD COLUMN workflow_run_id uuid, ADD COLUMN workflow_step text;

-- FAILURE PATH. A step's job can become 'dead' in three places: Kill
-- (permanent error), Fail on its last attempt, and the reaper on its last
-- attempt. Rather than repeat the same three statements in all of them,
-- this trigger reacts to the status change itself, in the SAME transaction
-- as the UPDATE that killed the job: the step is marked failed, every step
-- still waiting is cancelled, and the run is failed. Atomic, and impossible
-- to forget in a future code path.
CREATE FUNCTION fail_workflow_on_dead_job() RETURNS trigger AS $$
BEGIN
    UPDATE workflow_steps SET status = 'failed'
    WHERE run_id = NEW.workflow_run_id AND name = NEW.workflow_step;
    UPDATE workflow_steps SET status = 'cancelled'
    WHERE run_id = NEW.workflow_run_id AND status = 'pending';
    UPDATE workflow_runs SET status = 'failed'
    WHERE id = NEW.workflow_run_id AND status = 'running';
    RETURN NULL; -- AFTER trigger: the return value is ignored
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER jobs_dead_fails_workflow
    AFTER UPDATE OF status ON jobs
    FOR EACH ROW
    WHEN (NEW.status = 'dead' AND OLD.status <> 'dead' AND NEW.workflow_run_id IS NOT NULL)
    EXECUTE FUNCTION fail_workflow_on_dead_job();
