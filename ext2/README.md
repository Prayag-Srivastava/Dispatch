# Extension 2: LISTEN/NOTIFY instead of polling

Builds on `ext1/` (and `week4/`: see `week4/README.md` for the architecture,
setup, load/chaos tests and benchmarks).

Before: an idle worker found new jobs by polling, with a backoff of up to
about 1.6 s, and idle workers kept querying the database. Now the API sends
a Postgres `NOTIFY dispatch_jobs` for every new ready job. Each worker
process holds one connection that `LISTEN`s and wakes an idle claim loop at
once. A slow 5 s fallback poll remains for the cases NOTIFY can't cover.

> **Read this first: the first version of this extension was 8x slower at
> enqueueing.** It sent the NOTIFY inside the insert statement, as the
> handbook suggests. At commit, Postgres takes one database-wide lock for
> every transaction that sent a NOTIFY, so those inserts commit one at a
> time. Measured with the load test (50 clients) while building Extension 5:
> **339 inserts/s with NOTIFY in the insert, 2,703/s without.** The latency
> tests passed, because they send one job at a time. The version here sends
> the NOTIFY *after* the commit, from one goroutine that coalesces bursts.
> That's the "Read this first" story for interviews: a correct-looking design
> that only a load test exposed.

## What was added

| File | What |
| --- | --- |
| `internal/store/notifier.go` (new) | `StartNotifier(ctx)`, `notifyQueue` / `notifyReady` (record a queue name, no I/O), and a goroutine that sends every pending queue in one `SELECT pg_notify(...) FROM unnest(...)`; `NotifyChannel` |
| `internal/store/jobs.go`, `lifecycle.go` | `CreateJob` (new, ready job) and `Replay` call `notifyReady` after their statement committed |
| `internal/worker/listener.go` (new) | `listen`: a dedicated `pgx.Conn`, `LISTEN`, `WaitForNotification`, reconnect loop, wake-all after every (re)connect; `waitIdle` (wake-up, 5 s fallback poll, or shutdown) |
| `internal/worker/worker.go` | `Config.ListenDSN`; one 1-slot wake channel per pool, found by queue name (the NOTIFY payload); a loop that claims a job passes the wake-up on to a sibling |
| `internal/config/config.go`, `cmd/worker/main.go` | `LISTEN_NOTIFY` (default on; `false` = poll only) |
| `cmd/api/main.go` | `st.StartNotifier(ctx)` |
| `cmd/loadtest/main.go` | `-interval` (trickle mode: one job at a time) and a **start latency** line: first attempt `started_at - created_at` |

## How it works

1. `CreateJob` inserts the job (one statement, so it has committed when it returns), then calls `notifyReady(job)`. That only adds the queue name to an in-memory set and signals the notifier goroutine. No I/O, never blocks.
2. The notifier goroutine sends **everything pending in one statement**. While it's in flight, new names pile up and go out together next time. A burst of 200 concurrent jobs produced **3** notifications in `TestNotify_BurstIsCoalesced`.
3. Each worker's listener gets the payload (the queue name) and does a non-blocking send on that pool's 1-slot wake channel.
4. **Wake-up chain:** a loop that claims a job sends one more wake-up to its pool before running it. One coalesced NOTIFY for 1,000 new jobs therefore wakes one loop, which wakes the next, until the whole pool is busy. The chain stops when a claim finds nothing.
5. **The fallback poll (5 s)** catches the rest: notifications lost while the listener was disconnected or the API crashed after commit, and jobs that become due later (delayed jobs, retries after backoff, jobs the reaper requeued or released at shutdown), which send no NOTIFY.

Still true: a worker is never woken for a rolled-back job, because the
NOTIFY is only sent after a successful commit. Nothing is sent for a
duplicate (`ON CONFLICT` returned no row) or a future `run_at`.

**Why a dedicated connection:** `LISTEN` belongs to a connection, and a
pooled connection is reused by others and can be closed by the pool at any
time. **PgBouncer in transaction-pooling mode doesn't support LISTEN**, so
set `LISTEN_NOTIFY=false` there.

## Measured, before and after

Same machine as `week4/README.md` (i5-13450HX, 16 threads, Docker Desktop on
WSL2). Full compose stack: 3 workers with
`WORKER_QUEUES=critical:4,default:10,low:2`, so 30 loops serve `default`,
the load test's queue. "Polling" is the same build with
`LISTEN_NOTIFY=false`, which behaves like Week 4. All numbers come from
`cmd/loadtest` (database timestamps), run in this order on one database:
notify runs first, then polling runs.

**Enqueue-to-start latency, trickle mode** (`-interval`: workers idle when each job arrives):

| Load | Polling p50 / p95 / p99 | LISTEN/NOTIFY p50 / p95 / p99 |
| --- | --- | --- |
| 100 jobs, one every 300 ms (run 1) | 28.7 / 89.8 / 152.5 ms | **7.7 / 11.5 / 13.0 ms** |
| 100 jobs, one every 300 ms (run 2) | 27.5 / 101.7 / 121.5 ms | **7.7 / 12.1 / 19.7 ms** |
| 30 jobs, one every 2 s | 30.1 / 165.7 / 231.2 ms | **7.5 / 11.0 / 13.4 ms** |

That's **about 4x lower p50 and 8–15x lower p95**. Polling's p50 is lower
than "up to 1.6 s" suggests, because 30 loops poll at independent, jittered
times and one of them usually comes round soon. The tail is where polling
hurts, and with fewer loops per queue it gets much worse (with 9 loops it
was 106 ms p50 / 388 ms p95).

**Flood** (10,000 jobs, 50 clients; end-to-end jobs/s, three runs in a row):

| Mode | Run 1 | Run 2 | Run 3 |
| --- | --- | --- | --- |
| LISTEN/NOTIFY, after-commit notifier (this version) | 2,361 | 2,105 | 1,788 |
| Polling | 1,661 | 1,497 | 1,382 |
| NOTIFY inside the insert (first version), API enqueue rate only | 339 | | |

Under a flood the workers never wait, so NOTIFY isn't what makes the first
row faster. The polling runs came after the notify runs on a table that
grew by 10,000 rows per run, and every run is slower than the one before
(the same effect `week4/README.md` shows). The fair conclusion: the fixed
version costs nothing under load, and the first version cost 8x.

**Idle database load** (all transactions committed per second over 10 s
with 3 idle workers, nothing enqueued): **56/s polling vs 21/s with
LISTEN/NOTIFY.** What's left is the 5 s fallback poll of 48 loops plus the
reapers.

To repeat:

```bash
LT="docker compose run --rm --entrypoint /app/loadtest api -api http://api:8080 -key $KEY \
    -db postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable"
$LT -n 100 -interval 300ms      # trickle: look at the "start:" line
$LT -n 10000 -c 50              # flood
# then add LISTEN_NOTIFY: "false" to the worker's environment, `docker compose up -d worker`, run again
```

## How to test

```bash
go vet ./...
make test        # go test -race ./...  (Docker must be running)
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (66
test and subtest results). `TestListen_WakesIdleWorkerAtOnce` logged start
delays of 3.3–10.7 ms.

**Mutation check:** without the `notifyReady` call in `CreateJob`,
`TestNotify_ForNewReadyJobsOnly` and `TestNotify_BurstIsCoalesced` fail (no
notification), and `TestListen_WakesIdleWorkerAtOnce` fails with *"job 0
waited 4.007s before starting"*, which is the fallback poll.

## "Done when" checks

| Check | Proof |
| --- | --- |
| Enqueue-to-start p50 before/after, in the README | tables above |
| A new ready job notifies with its queue; duplicates and future jobs don't; Replay does; no notifier, no NOTIFY | `TestNotify_ForNewReadyJobsOnly` |
| Bursts are coalesced, and the burst still produces a wake-up | `TestNotify_BurstIsCoalesced` (200 jobs → 3 notifications) |
| An idle worker starts a new job within milliseconds | `TestListen_WakesIdleWorkerAtOnce` (each start < 1 s; the fallback would be 5 s) |
| The fallback poll still finds jobs that send no NOTIFY | `TestListen_FallbackPollFindsDelayedJob` |
| The listener survives its connection being killed | `TestListen_ReconnectsAfterConnectionKilled` (`pg_terminate_backend`, then a job starts in < 1 s) |
| Enqueue throughput isn't hurt | flood table above |
| Every earlier check | their tests, unchanged (they run without a listener, i.e. polling) |

## Differences from HANDBOOK.md

1. **The NOTIFY is sent after the commit by a coalescing notifier goroutine, not inside the insert transaction.** A NOTIFY in a transaction makes its commit take a database-wide lock, which serialized all inserts: 339 vs 2,703 inserts/s, measured. We still never wake for a rolled-back job. A crash between commit and NOTIFY loses that wake-up, and the 5 s fallback poll (which exists for lost notifications anyway) covers it. The payload is the queue name, and nothing is sent for a future `run_at`.
2. **Replay notifies too**, because a replayed job is ready to run now.
3. **One 1-slot wake channel per pool, plus a wake-up chain**, instead of one unbuffered channel. An unbuffered non-blocking send is dropped if it arrives between a loop's empty claim and its `select`, and the job then waits for the fallback poll; the 1-slot buffer keeps it. The chain (a loop that finds work wakes a sibling) lets one coalesced NOTIFY start a whole pool. Per-pool channels mean a `critical` job wakes a `critical` loop.
4. **Wake every pool after each (re)connect**, to catch jobs whose notifications were sent while the listener was down.
5. **`LISTEN_NOTIFY=false`** turns the listener off (for PgBouncer in transaction mode, and to measure before/after). Without a listener (`ListenDSN` empty, as in older tests) loops keep the Week 2 poll backoff instead of a 5 s wait.
6. **The connection is closed with a fresh 1 s context**, and the reconnect waits 2 s. Connect failures are logged, not fatal: the worker keeps working by polling.
7. **`cmd/loadtest`** gains `-interval` and a `start:` latency line (rounded to 0.1 ms).
8. Everything in the Week 1–4 and Extension 1 "Differences" lists still applies.
