-- scripts/explain.sql
-- Proves the claim query uses the partial index jobs_queued_idx.
-- Extension 1: the index is (queue, priority DESC, run_at); jobs are spread
-- over three queues and five priorities, and we claim from one queue.
--
-- Run (after `make migrate`):
--   docker compose exec -T postgres psql -U dispatch < scripts/explain.sql
--
-- Everything happens inside one transaction that is ROLLED BACK at the end,
-- so it leaves no rows behind and you can run it as often as you like.
-- (ANALYZE is allowed inside a transaction; VACUUM is not.)

BEGIN;

-- Jobs need an owner, so make a throwaway API key.
INSERT INTO api_keys (name, key_hash)
VALUES ('explain', sha256('explain-key'::bytea));

-- 100,000 finished jobs: the bulk of a real queue table over time.
-- They are NOT in the partial index, because it only holds status = 'queued'.
INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, status, run_at)
SELECT k.id, 'done-' || i, '\x00'::bytea, 'echo', '{}', 'succeeded',
       now() - make_interval(secs => i)
FROM generate_series(1, 100000) AS i,
     (SELECT id FROM api_keys WHERE name = 'explain') k;

-- 3,000 queued jobs, all due, spread over 3 queues and priorities 0-4.
INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, status, run_at, queue, priority)
SELECT k.id, 'queued-' || i, '\x00'::bytea, 'echo', '{}', 'queued',
       now() - make_interval(secs => i),
       (ARRAY['critical', 'default', 'low'])[1 + i % 3], i % 5
FROM generate_series(1, 3000) AS i,
     (SELECT id FROM api_keys WHERE name = 'explain') k;

-- Refresh the planner's statistics so it knows the table is big and that
-- very few rows are queued. Without this it may guess wrong.
ANALYZE jobs;

-- Look for "Index Scan using jobs_queued_idx" with NO "Sort" node: for one
-- queue the index already returns rows in (priority DESC, run_at) order.
EXPLAIN ANALYZE
SELECT id FROM jobs WHERE status = 'queued' AND run_at <= now() AND queue = 'low'
ORDER BY priority DESC, run_at LIMIT 1 FOR UPDATE SKIP LOCKED;

-- For comparison: "= ANY(array)" makes Postgres 16 fetch every queued row
-- of the queue and Sort them. That's why ClaimJob uses "=" for one queue.
EXPLAIN ANALYZE
SELECT id FROM jobs WHERE status = 'queued' AND run_at <= now() AND queue = ANY(ARRAY['low'])
ORDER BY priority DESC, run_at LIMIT 1 FOR UPDATE SKIP LOCKED;

ROLLBACK;
