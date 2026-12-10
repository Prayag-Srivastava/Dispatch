-- The claim query asks for "the oldest ready queued job". This partial index
-- contains ONLY queued rows, sorted by run_at, so it stays tiny even when the
-- table holds millions of finished jobs, and ORDER BY run_at LIMIT 1 can read
-- its first entry instead of scanning the table.
CREATE INDEX jobs_queued_idx ON jobs (run_at) WHERE status = 'queued';
