DROP TRIGGER IF EXISTS jobs_dead_fails_workflow ON jobs;
DROP FUNCTION IF EXISTS fail_workflow_on_dead_job();
ALTER TABLE jobs DROP COLUMN IF EXISTS workflow_step,
                 DROP COLUMN IF EXISTS workflow_run_id;
DROP TABLE IF EXISTS workflow_steps;
DROP TABLE IF EXISTS workflow_runs;
