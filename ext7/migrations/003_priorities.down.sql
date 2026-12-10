DROP INDEX IF EXISTS jobs_queued_idx;
CREATE INDEX jobs_queued_idx ON jobs (run_at) WHERE status = 'queued';
ALTER TABLE jobs DROP COLUMN IF EXISTS queue,
                 DROP COLUMN IF EXISTS priority;
