# Week 3: Failure handling

You can `kill -9` a worker in the middle of a job and the job still finishes
on another worker, and a "zombie" worker that wakes up late can't corrupt
anything. Read `docs/design-at-least-once.md` first: it explains the whole
week on one page.

Builds on `week2/`.

## What was added or changed

| Path | What |
| --- | --- |
| `internal/store/claim.go` | `ClaimJob` is now one CTE statement: claim the job **and** insert its `job_attempts` row |
| `internal/store/lifecycle.go` | All **fenced** (`WHERE id AND locked_by AND attempts AND status='running'`, `ErrLostOwnership` on 0 rows): `Complete`, `Fail` (requeue with backoff, or `dead`), `Kill` (always `dead`), `Release` (back to `queued` now), `ExtendLease` (returns `bool`). Each finishing call closes its `job_attempts` row in the same transaction. Plus `ReapExpired` (one CTE: requeue or `dead`, mark attempts `lost`) and `Replay` (`dead` → `queued`, attempts 0; `ErrNotFound` / `ErrNotDead`) |
| `internal/worker/backoff.go` | `retryDelay`: full jitter, `time.Second << min(attempt, 10)`, max 10 min |
| `internal/worker/errors.go` | `PermanentError`, `Permanent`, `isPermanent` |
| `internal/worker/heartbeat.go` | Renews the lease every lease/3 (fenced); cancels the job if the lease is lost |
| `internal/worker/reaper.go` | `ReapExpired` every 5 s, started by `Run` |
| `internal/worker/worker.go` | `Run(stopCtx, jobsCtx)`; `execute` with heartbeat, a fresh 5 s context for the final write, Complete / Release / Kill / Fail; unknown type = permanent; panics recovered |
| `cmd/worker/main.go` | Two contexts; SIGTERM stops claiming, 20 s drain, then cancel and release; exit 0 |
| `internal/api/jobs.go`, `server.go` | `POST /jobs/{id}/replay`: 200, 404 or 409 |
| `internal/store/lifecycle_test.go` | Zombie test and every lifecycle rule |
| `internal/worker/shutdown_test.go` | In-process shutdown, permanent-error and heartbeat tests |
| `internal/worker/crash_test.go` | Real-process `kill -9` and SIGTERM tests (Linux/macOS) |
| `docs/design-at-least-once.md` | The one-page design note |

## One job's life now

```
ClaimJob ── running, attempts+1, lease = now()+30s, job_attempts row opened (one statement)
   │
   ├─ heartbeat every 10s: ExtendLease (fenced) ── 0 rows? cancel the handler
   │
   ├─ handler returns nil            → Complete   (succeeded)
   ├─ shutting down (jobsCtx done)   → Release    (queued now, attempt 'lost')
   ├─ Permanent(err) / unknown type  → Kill       (dead)
   └─ other error / timeout / panic  → Fail       (queued at now()+retryDelay, or dead at max_attempts)

worker dies → no heartbeats → lease expires → any worker's reaper → queued (attempt 'lost')
zombie writes with an old (locked_by, attempts) → 0 rows → ErrLostOwnership → result dropped
```

## How to run it

As in Week 2 (`make db-up`, `make migrate`, `make keygen`, `make run-api`,
`make run-worker` × 2). Then try the handbook's crash demo: enqueue
`{"type":"sleep","payload":{"ms":60000}}`, find the worker running it, and kill
that worker's terminal. Within about 35 s the other worker logs
`reaper rescued jobs with expired leases` and runs it.

Replay a dead job:

```bash
curl -i -X POST localhost:8080/jobs/<id>/replay -H "Authorization: Bearer $KEY"   # 200, 404 or 409
```

## How to test

```bash
go vet ./...
make test     # go test -race ./...  (Docker must be running)
```

`crash_test.go` sends real Unix signals, so it has a `//go:build linux || darwin`
line and is skipped on Windows. Run it in WSL or in the Linux container
(see `week1/README.md`):

```bash
docker run --rm -v "$PWD:/src" -w /src -v /var/run/docker.sock:/var/run/docker.sock \
  -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal golang:1.26 \
  sh -c 'go vet ./... && go test -race -v ./...'
```

Verified for this reference in that container: **all 21 tests pass under
`-race`**, including both crash tests (kill -9 ≈ 23 s, SIGTERM ≈ 9 s).

**Proof the key tests can fail** (each run on a throwaway copy):

- With the fencing condition removed (`WHERE id = $1` only), `TestZombieCannotComplete` fails: `zombie Complete: err = <nil>, want ErrLostOwnership`.
- With the heartbeat goroutine not started, `TestHeartbeat_KeepsLongJobAlive` fails: the 7 s job keeps being reaped and restarted every few seconds and is still not `succeeded` after 20 s.

## "Done when" checks

| Check | Test |
| --- | --- |
| **kill -9**: a SIGKILLed worker's job finishes on a second worker; attempts show `lost` then `succeeded` (`LEASE_SECONDS=3`) | `TestCrash_Kill9_JobFinishesOnAnotherWorker` |
| **Zombie**: after reap + re-claim, the old owner's `Complete` (and `Fail`, `ExtendLease`) is rejected with `ErrLostOwnership`; the row still says `locked_by = 'B', status = 'running'` | `TestZombieCannotComplete` |
| **SIGTERM**: the in-flight job completes, exit code 0, a job enqueued after the signal stays `queued` | `TestCrash_SIGTERM_DrainsAndExitsZero` (and in-process `TestShutdown_DrainFinishesInFlightJob`) |
| Drain timeout: still-running jobs are released, not abandoned | `TestShutdown_ReleasesUnfinishedJob` |
| `Fail` sets a future `run_at` | `TestFail_SetsFutureRunAt` |
| Last attempt → `dead` | `TestFail_LastAttemptIsDead` |
| `Replay` on a non-dead job → `ErrNotDead` (and dead → queued, not found) | `TestReplay_NonDeadIsErrNotDead` |
| `POST /jobs/{id}/replay` → 200 / 404 / 409 | `TestReplay_Statuses` |
| Permanent errors and unknown types → `dead` at once; normal errors and panics are retried | `TestExecute_PermanentErrorKills`, `TestKill_IsDeadImmediately` |
| Heartbeat keeps a job longer than its lease from being stolen | `TestHeartbeat_KeepsLongJobAlive` |
| Reaper leaves healthy jobs alone; poison job → `dead` at max attempts; attempt marked `lost` | `TestReapExpired_DeadAtMaxAttempts` |
| Claim writes the attempt row in the same statement | `TestClaimJob` |
| `Release` makes the job claimable at once | `TestRelease_RequeuesNow` |
| Still exactly once with 3 workers | `TestExactlyOnce_1000Jobs_3Workers` |
| Design note | `docs/design-at-least-once.md` |

## Differences from HANDBOOK.md

1. **`Release` marks its attempt `lost`** (with error `released during worker shutdown`). The handbook doesn't say which outcome a released attempt gets, and the schema's CHECK only allows `succeeded`, `failed` or `lost`. `Release` does **not** decrement `attempts`: the fencing token must only ever increase.
2. **Attempt rows are matched with `finished_at IS NULL`** as well as `job_id` and `attempt`. `Replay` resets `attempts` to 0 (as the handbook says), so attempt numbers repeat after a replay. Only the open row may be closed.
3. **`execute` checks `isPermanent` itself**, and an unknown job type is returned as `Permanent(...)` by a small `runHandler` helper, so it goes straight to `dead` instead of using all 5 attempts. The handbook's "Putting it together" version has no permanent branch and no unknown-type check, though its build steps ask for both.
4. **Handler panics are recovered** in `runHandler` and treated as a normal (retryable) failure, so one buggy handler can't crash the worker process with other jobs in flight.
5. **The heartbeat and reaper don't log errors caused by their own context ending** (normal at job end and shutdown).
6. **`cmd/worker` connects with its own 10 s timeout** instead of the signal context, and uses `time.NewTimer` (stopped when unneeded) instead of `time.After` for the drain timeout. It also logs `shutdown complete`.
7. **`ReapExpired` is a single CTE statement** that also marks the attempts `lost` (the handbook shows the jobs UPDATE and describes the attempts update in words). One statement means one transaction.
8. **Extra tests** beyond the handbook's list: `TestKill_IsDeadImmediately`, `TestRelease_RequeuesNow`, `TestExtendLease`, `TestReapExpired_DeadAtMaxAttempts`, `TestReplay_Statuses`, and the in-process `shutdown_test.go`, so the shutdown path is also tested on Windows.
9. **`crash_test.go` has a build constraint** (`linux || darwin`) so `go vet` and `go test` still work on Windows, where those signals don't exist.
