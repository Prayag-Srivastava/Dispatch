-- Extension 1: priorities and named queues.
--
-- priority: higher runs first (a password reset beats a weekly report).
-- queue:    a name, so different worker pools can serve different queues.
ALTER TABLE jobs ADD COLUMN priority smallint NOT NULL DEFAULT 0,
                 ADD COLUMN queue text NOT NULL DEFAULT 'default';

-- The claim query now filters by queue and sorts by priority, then age:
--   WHERE status = 'queued' AND run_at <= now() AND queue = ANY($3)
--   ORDER BY priority DESC, run_at LIMIT 1
-- The index columns are in exactly that order (queue, priority DESC, run_at),
-- so Postgres can jump to one queue, walk its rows already sorted, and stop
-- at the first unlocked one. Still partial: only queued rows are indexed.
DROP INDEX jobs_queued_idx;
CREATE INDEX jobs_queued_idx ON jobs (queue, priority DESC, run_at)
    WHERE status = 'queued';
