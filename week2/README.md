# Week 2: Workers, concurrency and database locking

Several worker processes pull jobs from the same `jobs` table, and every job
runs **exactly once**, because a Postgres row lock (`FOR UPDATE SKIP LOCKED`),
not Go code, stops two workers from taking the same job.

Builds on `week1/` (everything there is unchanged unless listed below).

## What was added or changed

| Path | What |
| --- | --- |
| `migrations/002_queue_index.up.sql` / `.down.sql` | Partial index `jobs_queued_idx ON jobs (run_at) WHERE status = 'queued'` |
| `internal/store/store.go` | `Job` gains `LockedBy` and `LeaseExpiresAt` (both `json:"-"`) |
| `internal/store/jobs.go` | `jobColumns` / `scanJob` also read `locked_by`, `lease_expires_at` (NULL-safe) |
| `internal/store/claim.go` | `ErrNoJob`, `ClaimJob(ctx, workerID, leaseSeconds)`: one `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING ...` |
| `internal/store/lifecycle.go` | Simple, **unfenced** `Complete(ctx, job, workerID)` and `Fail(ctx, job, workerID, cause, delay)` (requeue with `run_at = now() + delay`, or `dead` at `max_attempts`) |
| `internal/worker/handlers.go` | `HandlerFunc`, `DemoHandlers()`: `echo`, `sleep`, `fail_sometimes` |
| `internal/worker/backoff.go` | `pollBackoff` (50 ms doubling to 1.6 s, jitter in [d/2, d)), ctx-aware `sleep` |
| `internal/worker/worker.go` | `Config`, `New`, `Run`, `loop`, `execute` (per-job `context.WithTimeout`) |
| `cmd/worker/main.go` | Pool of `Concurrency+5` connections, ID = hostname + random hex suffix, `signal.NotifyContext`, `Run` |
| `scripts/explain.sql` | Seeds 100k finished + 100 queued jobs, `ANALYZE`, `EXPLAIN ANALYZE` (all inside a rolled-back transaction) |
| `internal/store/claim_test.go` | Claim rules and `Fail` retry/dead |
| `internal/worker/worker_test.go` | `TestExactlyOnce_1000Jobs_3Workers` |

## How a worker runs

```
Run(ctx) ─┬─ loop ─► ClaimJob ─► execute ─► handler(jctx with timeout) ─► Complete / Fail
          ├─ loop ─► ...                     (no DB connection held while it runs)
          └─ ... Concurrency loops in total
empty queue ─► sleep(ctx, pollBackoff(idle))   idle resets to 0 when a job is found
```

## How to run it

```bash
make db-up && make migrate       # migrate also creates jobs_queued_idx
make keygen                      # save the key
make run-api                     # terminal 1
make run-worker                  # terminals 2, 3 and 4
KEY=dk_...
for i in $(seq 1 200); do
  curl -s -X POST localhost:8080/jobs -H "Authorization: Bearer $KEY" \
    -H "Idempotency-Key: load-$i" -d '{"type":"sleep","payload":{"ms":200}}' > /dev/null
done
docker compose exec postgres psql -U dispatch -c "SELECT status, count(*) FROM jobs GROUP BY status;"
```

(Week 1's note still applies: a native Windows Postgres on port 5432 hides the
Docker one.)

Checked by hand for this reference (API + 3 worker containers on the compose
network): 200 `sleep` jobs all ended `succeeded`. During a second batch of 150
one-second jobs, a sample of running jobs showed all three workers holding
jobs at once: `w1|3`, `w2|1`, `w3|4`.

## The query plan (`scripts/explain.sql`)

```bash
docker compose exec -T postgres psql -U dispatch < scripts/explain.sql
```

Real output from this machine (Postgres 16 in Docker):

```
 Limit  (cost=0.14..0.34 rows=1 width=30) (actual time=0.010..0.011 rows=1 loops=1)
   ->  LockRows  (cost=0.14..22.00 rows=110 width=30) (actual time=0.009..0.010 rows=1 loops=1)
         ->  Index Scan using jobs_queued_idx on jobs  (cost=0.14..20.90 rows=110 width=30) (actual time=0.006..0.006 rows=1 loops=1)
               Index Cond: (run_at <= now())
               Filter: (status = 'queued'::text)
 Planning Time: 0.221 ms
 Execution Time: 0.028 ms
```

With 100,100 rows in the table, the planner walks the tiny partial index (only
the 100 queued rows are in it) and stops at the first unlocked one. No
`Seq Scan on jobs`.

## How to test

```bash
go vet ./...
make test      # go test -race ./...  (Docker must be running)
```

Verified for this reference in `golang:1.26` on Linux (see `week1/README.md`
for the exact `docker run` line): all 7 tests pass under `-race`.

**Proof that the exactly-once test can fail:** with `FOR UPDATE SKIP LOCKED`
deleted from `ClaimJob`, the same test fails with
`executions = 1664, want exactly 1000` and `423 jobs ran more than once`.
Without the lock, two workers' subqueries pick the same row. The second
UPDATE waits for the first, then re-checks only `WHERE id = ...`, which still
matches, so it claims the job a second time.

## "Done when" checks

| Check | Test |
| --- | --- |
| 1,000 jobs, 3 workers, each job runs exactly once (1,000 executions, 0 duplicates, 1,000 succeeded), under `-race` | `TestExactlyOnce_1000Jobs_3Workers` |
| Empty queue → `ErrNoJob`; oldest ready job first; future `run_at` invisible; claim sets running, attempts+1, `locked_by`, lease ≈ now+30s | `TestClaimJob` |
| `Fail` requeues with a future `run_at` and saves `last_error`; last attempt → `dead` | `TestFail_RetryThenDead` |
| The partial index is used | `scripts/explain.sql` (plan above) |
| Workers share the load; no connection held during a handler | manual 3-worker run above; `execute` (claim has committed before the handler starts) |
| Week 1 checks still pass | the Week 1 tests, unchanged |

## Known limitations (fixed in Week 3, on purpose)

These are the gaps Week 3 exists to close. They are left in so you can see
the "before" state:

- **No fencing.** `Complete` / `Fail` update `WHERE id = $1` only. A worker that lost a job could overwrite someone else's result.
- **No heartbeat or reaper.** If a worker dies mid-job, the job stays `running` forever.
- **Ctrl+C can strand a job.** The handler and the final `Complete`/`Fail` use the same `ctx`. Cancelling it makes the final UPDATE fail with `context canceled`, which leaves the job `running`. Week 3 uses two contexts plus a fresh 5-second context for the final write.
- **Fixed 2 s retry delay** instead of exponential backoff with jitter.
- **Unknown job types are retried** until `dead` instead of going straight there as a permanent error.

## Differences from HANDBOOK.md

1. **Fixed retry delay (`failRetryDelay = 2s`).** The handbook's Week 2 `execute` calls `Fail(ctx, job, err)`, but its own Week 2 build steps give `Fail` a `delay` argument and `retryDelay` only arrives in Week 3. So this stage passes a constant.
2. **`execute` logs errors from `Complete`/`Fail`** instead of ignoring them, and builds the "unknown job type" error with `%q` so the type name is visible in `last_error`.
3. **`loop` doesn't log a claim error caused by shutdown** (`ctx.Err() != nil`), so Ctrl+C doesn't print a spurious "claim failed: context canceled".
4. **`New` applies defaults** (concurrency 1, lease 30 s, timeout 1 min) for zero values, so a forgotten setting can't create a worker with 0 loops.
5. **The `sleep` demo handler uses `time.NewTimer` + `Stop`** instead of `time.After` (same reason as in the prelude).
6. **`scripts/explain.sql` runs in a transaction that is rolled back**, so it leaves no data behind and can be rerun. It also creates its own API key.
7. **`Run` logs start and stop lines** with the worker ID.
8. **Extra store tests** (`TestClaimJob`, `TestFail_RetryThenDead`) beyond the handbook's single Week 2 test.
9. Everything listed under "Differences" in `week1/README.md` still applies.
