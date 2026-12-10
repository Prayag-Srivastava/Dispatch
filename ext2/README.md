# Extension 2: LISTEN/NOTIFY instead of polling

Builds on `ext1/` (and `week4/`: see `week4/README.md` for the architecture,
setup, load/chaos tests and benchmarks).

Before: an idle worker found new jobs by polling, with a backoff of up to
about 1.6 s, so a job sent to a quiet system could wait that long, and idle
workers kept querying the database. Now the insert sends a Postgres
`NOTIFY dispatch_jobs`. Each worker process holds one connection that
`LISTEN`s and wakes an idle claim loop at once. A slow 5 s fallback poll
remains for the cases NOTIFY can't cover.

## What was added

| File | What |
| --- | --- |
| `internal/store/jobs.go` | `CreateJob` sends `pg_notify('dispatch_jobs', queue)` **in the insert's own statement** (`notifyNew`); `NotifyChannel` constant |
| `internal/store/lifecycle.go` | `Replay` sends the same NOTIFY (a replayed job is ready now) |
| `internal/worker/listener.go` (new) | `listen`: a dedicated `pgx.Conn`, `LISTEN`, `WaitForNotification`, reconnect loop, wake-all after every (re)connect; `waitIdle` (wake-up, 5 s fallback poll, or shutdown) |
| `internal/worker/worker.go` | `Config.ListenDSN`; one buffered wake channel per pool, looked up by queue name (the NOTIFY payload); the listener runs alongside the reaper |
| `internal/config/config.go`, `cmd/worker/main.go` | `LISTEN_NOTIFY` (default on; `false` = poll only) |
| `cmd/loadtest/main.go` | `-interval` (trickle mode: one job at a time) and a **start latency** line: first attempt `started_at - created_at` |

## How it works

```sql
WITH inserted AS (INSERT INTO jobs ... ON CONFLICT DO NOTHING RETURNING *)
SELECT <job columns> FROM inserted
LEFT JOIN LATERAL (SELECT pg_notify('dispatch_jobs', inserted.queue)
                   WHERE inserted.run_at <= now()) AS woke ON true
```

- **Delivered only on COMMIT.** The NOTIFY is part of the insert's statement, so a worker is never woken for a rolled-back job and is always woken for a committed one. It also costs no extra round trip (the Week 4 lesson).
- **No notification** for a duplicate (`ON CONFLICT` returned no row) or for a future `run_at` (nobody can run it yet).
- **The payload is the queue name**, so the listener wakes the pool serving that queue (Extension 1). The send never blocks: if the pool's 1-slot channel is full, a loop is about to claim anyway.
- **The fallback poll (5 s)** is still needed. Notifications are lost while the listener is disconnected, and jobs that become due later (delayed jobs, retries after backoff, jobs the reaper requeued, jobs released at shutdown) send no NOTIFY.
- **One dedicated connection, not a pooled one:** `LISTEN` belongs to a connection, and a pooled connection is reused by others and can be closed by the pool at any time.
- **PgBouncer in transaction-pooling mode doesn't support LISTEN**, so set `LISTEN_NOTIFY=false` there.

## Measured: enqueue-to-start latency, before and after

Same machine as `week4/README.md` (i5-13450HX, Docker Desktop on WSL2), full
compose stack (3 workers, `WORKER_QUEUES=critical:5,default:3,low:2`, so 9
loops serve `default`). "Before" is the same build with `LISTEN_NOTIFY=false`,
i.e. Week 4 polling. The numbers come from `cmd/loadtest -interval ...`'s
`start:` line, which uses database timestamps.

| Load | Mode | Start p50 | Start p95 | Start p99 |
| --- | --- | --- | --- | --- |
| 100 jobs, one every 300 ms (run 1) | polling | 46.0 ms | 219.9 ms | 296.8 ms |
| | **LISTEN/NOTIFY** | **7.8 ms** | **10.4 ms** | **11.7 ms** |
| 100 jobs, one every 300 ms (run 2) | polling | 49.6 ms | 301.5 ms | 381.4 ms |
| | **LISTEN/NOTIFY** | **8.5 ms** | **11.7 ms** | **17.7 ms** |
| 30 jobs, one every 2 s (workers fully idle) | polling | 106.5 ms | 388.1 ms | 389.6 ms |
| | **LISTEN/NOTIFY** | **7.9 ms** | **17.4 ms** | **64.2 ms** |

**About 6x lower p50 and up to 20x lower p95.** Polling's p50 is lower than
"up to 1.6 s" suggests because 9 loops poll at independent, jittered times,
so one of them usually comes round soon. The tail (p95) is where polling
hurts. Under a flood (the Week 4 load test) there's no difference: busy
loops claim again straight away and never wait.

**Idle database load** (all transactions the database committed per second
over 10 s with 3 idle workers, nothing enqueued): **36/s polling vs 16/s with
LISTEN/NOTIFY.** The rest is the 5 s fallback poll of 30 loops plus the
reapers. Raising `fallbackPoll` would cut it further, at the cost of slower
pickup for delayed jobs and retries.

To repeat:

```bash
docker compose run --rm --entrypoint /app/loadtest api -api http://api:8080 -key $KEY \
  -n 100 -interval 300ms -db "postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable"
# then add LISTEN_NOTIFY: "false" to the worker's environment, `docker compose up -d worker`, run again
```

## How to test

```bash
go vet ./...
make test        # go test -race ./...  (Docker must be running)
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (65
test and subtest results). `TestListen_WakesIdleWorkerAtOnce` logged start
delays of 2.2–9.2 ms.

**Mutation check:** with the `pg_notify` join removed from `CreateJob`,
`TestNotify_OnNewReadyJobsOnly` fails (no notification) and
`TestListen_WakesIdleWorkerAtOnce` fails with *"job 0 waited 4.01s before
starting"*, which is the fallback poll.

## "Done when" checks

| Check | Proof |
| --- | --- |
| Enqueue-to-start p50 before/after, in the README | table above |
| A new ready job notifies with its queue; duplicates and future jobs don't; Replay does; a rolled-back NOTIFY is never delivered | `TestNotify_OnNewReadyJobsOnly` |
| An idle worker starts a new job within milliseconds | `TestListen_WakesIdleWorkerAtOnce` (each start < 1 s; the fallback would be 5 s) |
| The fallback poll still finds jobs that send no NOTIFY | `TestListen_FallbackPollFindsDelayedJob` |
| The listener survives its connection being killed | `TestListen_ReconnectsAfterConnectionKilled` (`pg_terminate_backend`, then a job starts in < 1 s) |
| Every earlier check | their tests, unchanged (they run without a listener, i.e. polling) |

## Differences from HANDBOOK.md

1. **The NOTIFY is in the insert's own statement** (a `LEFT JOIN LATERAL` calling `pg_notify`), not a separate `NOTIFY` in a multi-statement transaction. Same commit-only delivery, one round trip instead of four. The payload is the queue name, and nothing is sent for a future `run_at`.
2. **`Replay` notifies too**, because a replayed job is ready to run now.
3. **One wake channel per pool with a buffer of 1**, not one unbuffered channel. An unbuffered non-blocking send is dropped if it arrives between a loop's empty claim and its `select`, and the job then waits for the 5 s fallback poll. The buffer keeps that one wake-up. Per-pool channels mean a `critical` job wakes a `critical` loop.
4. **Wake every pool after each (re)connect**, to catch jobs whose notifications were sent while the listener was down.
5. **`LISTEN_NOTIFY=false`** turns the listener off (for PgBouncer in transaction mode, and to measure before/after). Without a listener (`ListenDSN` empty, as in older tests) loops keep the Week 2 poll backoff instead of a 5 s wait.
6. **The connection is closed with a fresh 1 s context** and the reconnect waits 2 s. Connect failures are logged, not fatal: the worker keeps working by polling.
7. **`cmd/loadtest`** gains `-interval` and a `start:` latency line (rounded to 0.1 ms).
8. Everything in the Week 1–4 and Extension 1 "Differences" lists still applies.
