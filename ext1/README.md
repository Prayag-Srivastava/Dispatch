# Extension 1: Priorities and named queues

Builds on `week4/` (everything there still applies: see `week4/README.md`
for the architecture, setup, load/chaos tests and benchmarks).

Some jobs matter more than others. A password-reset email shouldn't wait
behind 10,000 weekly reports. Each job now has a **priority** (higher runs
first) and a **queue** name, and each worker process runs **one pool of
goroutines per queue**, so a flooded queue can't starve the others.

## What was added

| File | What |
| --- | --- |
| `migrations/003_priorities.up.sql` (+ down) | `priority smallint DEFAULT 0`, `queue text DEFAULT 'default'`; `jobs_queued_idx` rebuilt as `(queue, priority DESC, run_at) WHERE status = 'queued'` |
| `internal/store/claim.go` | `ClaimJob(ctx, workerID, lease, queues...)`: only those queues, `ORDER BY priority DESC, run_at`. No queues means `default` |
| `internal/store/jobs.go`, `store.go` | `Job.Priority` / `Job.Queue` (returned by the API); `NewJob.Priority` / `NewJob.Queue` |
| `internal/config/config.go` | `WORKER_QUEUES` (e.g. `critical:4,default:10,low:2`), `ParseQueues`, `ValidQueueName` |
| `internal/worker/worker.go` | `Config.Pools []Pool`: one group of claim loops per pool, each claiming only its queues |
| `cmd/worker/main.go` | Builds one pool per `WORKER_QUEUES` entry; refuses to start on a malformed value; pool size = total goroutines + 5 |
| `internal/api/jobs.go` | `POST /jobs` accepts optional `"priority"` (smallint range) and `"queue"` (`[a-z0-9_-]{1,64}`); 422 otherwise |
| `scripts/explain.sql` | Shows the index walk for one queue, and the extra Sort that `= ANY(array)` causes |
| `docker-compose.yml`, `.env.example` | `WORKER_QUEUES: "critical:4,default:10,low:2"` |

## How to run

```bash
docker compose up -d --build
curl -X POST localhost:8080/jobs -H "Authorization: Bearer $KEY" -H "Idempotency-Key: reset-1" \
  -d '{"type":"echo","payload":{"to":"a@b.c"},"queue":"critical","priority":10}'
docker compose logs worker | grep "pool started"     # queues=[critical] concurrency=4, queues=[default] concurrency=10, ...
```

A job sent to a queue that no worker serves stays `queued` until some worker
lists that queue. This is on purpose (it's how you add a new queue before
deploying its workers), but it means a typo in `"queue"` parks the job.
`GET /jobs/{id}` shows its queue.

## How the claim works now

```sql
SELECT id FROM jobs
WHERE status = 'queued' AND run_at <= now() AND queue = $3   -- one queue
ORDER BY priority DESC, run_at
LIMIT 1 FOR UPDATE SKIP LOCKED
```

The index's columns are in the same order as the query: equality on
`queue`, then the sort keys. So Postgres jumps to the queue and reads the
first index entry that isn't locked. `scripts/explain.sql` (100,000 finished
plus 3,000 queued jobs, run for this reference):

| Filter | Plan | Execution |
| --- | --- | --- |
| `queue = 'low'` | Index Scan using `jobs_queued_idx`, **no Sort** | 0.044 ms |
| `queue = ANY(ARRAY['low'])` | Index Scan reading all 1,000 queued `low` rows, then **Sort** | 0.522 ms |

With 1,667 queued rows in one queue the same comparison was 0.037 ms vs 1.8 ms,
and the gap grows with the backlog. That's why `ClaimJob` uses `=` when
given one queue (every pool from `WORKER_QUEUES`) and `= ANY` only for
several.

## Starvation, and why there's one pool per queue

With strict priority and **one** pool serving every queue, a steady flood of
high-priority jobs means low-priority jobs are never the "best" job, so they
never run. Two fixes:

- **Separate pools per queue** (built here, as Sidekiq does): `low:2` means 2 goroutines that only ever claim `low` jobs, so `low` always progresses.
- **Aging**: sort by `priority + seconds_waited / 60`. It can't use a plain index, so it isn't built here. Know it for interviews.

Both sides are tested: `TestPerQueuePools_LowNotStarved` (fixed) and
`TestSharedPool_StarvesLow` (the trap, reproduced on purpose).

## How to test

```bash
go vet ./...
make test        # go test -race ./...  (Docker must be running; see week1/README.md for Windows)
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (61
test and subtest results). The starvation test logged *"all 5 low jobs done
while 282 critical jobs were still queued"*.

## "Done when" checks

| Check | Proof |
| --- | --- |
| `low` keeps progressing while `critical` is flooded | `TestPerQueuePools_LowNotStarved`: 300 critical jobs at priority 10 (pool of 3), 5 low jobs (pool of 1); all 5 low jobs finish while critical still has queued jobs |
| The starvation trap is real (shared pool, strict priority) | `TestSharedPool_StarvesLow`: 0 low jobs run in 700 ms while critical jobs wait |
| Highest priority first, ties go to the oldest; other queues invisible; no queues = `default` | `TestClaimJob_PriorityAndQueues` |
| The claim walks the new index without sorting | `scripts/explain.sql` (table above) |
| `WORKER_QUEUES` parsing; malformed values rejected | `TestParseQueues` |
| API defaults (`0`, `"default"`), stores values, 422 on bad priority or queue | `TestCreateJob_PriorityAndQueue` |
| Every Week 1–4 check | their tests, unchanged |

## Differences from HANDBOOK.md

1. **One queue → `queue = $3`, several → `queue = ANY($3)`.** The handbook writes `ANY($3)` always. EXPLAIN ANALYZE on Postgres 16 showed `= ANY(array)` stops the planner from walking the index in order: it reads every queued row of the queue and sorts them (table above). Pools built from `WORKER_QUEUES` always have one queue, so they get the fast plan.
2. **`ClaimJob` takes `queues ...string`** (variadic), defaulting to `default`. Week 2–4 callers and tests compile unchanged.
3. **`worker.Pool{Queues []string, Concurrency}`** rather than one queue per pool, so the starvation trap (one pool, two queues) can be reproduced in a test. `WORKER_QUEUES` only ever builds single-queue pools.
4. **`ParseQueues` returns an error**, and the worker exits on a malformed `WORKER_QUEUES`. Silently skipping a typo'd queue would leave its jobs queued forever. `config.Load()` keeps its signature and stores the raw string.
5. **Queue names are validated** (`[a-z0-9_-]{1,64}`) in the API and in `WORKER_QUEUES`, and priority is checked against the `smallint` range, so bad input is a 422, not a database error (500).
6. **`docker-compose.yml` sets `WORKER_QUEUES: "critical:4,default:10,low:2"`**, and `.env.example` documents it. `default` keeps Week 4's 10 goroutines per worker, so the load test (which uses `default`) isn't slowed down. The first version used the handbook-style `critical:5,default:3,low:2`, which left only 9 loops in total for `default` and cut end-to-end throughput (found while measuring Extension 5). Unset still means one `default` pool of `WORKER_CONCURRENCY`.
7. **`scripts/explain.sql`** now spreads jobs over queues and priorities and shows both plans.
8. Everything in the Week 1–4 "Differences" lists still applies.
