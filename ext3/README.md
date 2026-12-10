# Extension 3: Cron and recurring schedules

Builds on `ext2/` (and `week4/`: see `week4/README.md` for the architecture,
setup, load/chaos tests and benchmarks).

"Send the daily report at 09:00" must create **exactly one** job per day,
even with 3 worker processes all running the scheduler. This uses only tools
the core already has: `FOR UPDATE SKIP LOCKED` and a unique idempotency key.

## What was added

| File | What |
| --- | --- |
| `migrations/004_schedules.up.sql` (+ down) | `schedules` table (handbook SQL) and partial index `schedules_due_idx (next_run_at) WHERE enabled` |
| `internal/store/schedules.go` (new) | `Schedule`, `NextRun` (robfig/cron, in the schedule's time zone), `CreateSchedule`, `ListSchedules`, `DeleteSchedule`, `FireDueSchedules` |
| `internal/worker/scheduler.go` (new) | Every worker process calls `FireDueSchedules` every 5 s (`Config.ScheduleInterval`) |
| `internal/api/schedules.go` (new) | `POST /schedules` (201/400/409/413/422), `GET /schedules`, `DELETE /schedules/{id}` (204/404) |
| `cmd/api`, `cmd/worker` | `import _ "time/tzdata"`: time zones work inside the distroless image |
| `go.mod` | `github.com/robfig/cron/v3 v3.0.1` |

## How to use

```bash
curl -X POST localhost:8080/schedules -H "Authorization: Bearer $KEY" -d '{
  "name": "daily-report", "cron": "0 9 * * *", "timezone": "Asia/Kolkata",
  "type": "webhook", "payload": {"url": "http://receiver:9000/hook", "body": {"report": "daily"}}}'
# -> 201 {"id": "...", "next_run_at": "2026-12-11T03:30:00Z", ...}   (09:00 India = 03:30 UTC)

curl localhost:8080/schedules -H "Authorization: Bearer $KEY"
curl -X DELETE localhost:8080/schedules/<id> -H "Authorization: Bearer $KEY"   # 204
```

`cron` takes standard 5-field expressions (`*/15 * * * *`) and descriptors
(`@daily`, `@hourly`, `@every 30s`). Each fired job is an ordinary job owned
by the schedule's API key, with idempotency key `schedule:<id>:<slot unix>`,
so `GET /jobs/{id}` works for it.

## Why exactly one job per slot

`FireDueSchedules`, in one transaction:

1. `SELECT ... WHERE enabled AND next_run_at <= now() ... FOR UPDATE SKIP LOCKED`: the first scheduler locks a due row and the others skip it. By the time they look again, it isn't due any more.
2. Insert the job with idempotency key = schedule ID + slot time, `ON CONFLICT DO NOTHING`. Even if two schedulers somehow both fired the slot, the unique constraint keeps one job.
3. Set `next_run_at` to the next slot, then commit. The job and the new `next_run_at` land together, so a crash can't produce one without the other.

No leader election and no single point of failure: every worker runs a
scheduler, and any of them can fire any schedule.

**Missed runs are skipped.** The next slot is computed from *now* (the
database clock), not from the slot that just fired. After an outage, an
hourly schedule fires once and jumps to the next future slot.
(`TestFireDueSchedules_SkipsMissedRuns`: due an hour ago on `*/5`, fires
once, not 12 times.) The alternative is catching up (one job per missed
slot), which can flood a system that just came back.

## How to test

```bash
go vet ./...
make test        # go test -race ./...  (Docker must be running)
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (72
test and subtest results). The 3-scheduler test logged *"4 jobs for slots
[1796905729 1796905730 1796905731 1796905732]"*: four consecutive seconds,
each fired once.

**Mutation check (two layers of protection):** with `FOR UPDATE SKIP LOCKED`
removed, `TestFireDueSchedules_ConcurrentSchedulersOneJobPerSlot` fails with
*"schedule processed 10 times, 1 jobs"*. All 10 schedulers fired the same
slot, and only the idempotency key kept it to one job. The live 3-scheduler
test still passed, thanks to that same second layer. Each layer alone keeps
one job per slot; together they also avoid the wasted duplicate work.

## "Done when" checks

| Check | Proof |
| --- | --- |
| 3 schedulers, one job per slot | `TestScheduler_ThreeSchedulersOneJobPerSlot`: 3 workers (scheduler every 100 ms), `@every 1s` for 4.5 s, 3–5 jobs whose slots are consecutive seconds |
| Concurrent schedulers process a due row exactly once | `TestFireDueSchedules_ConcurrentSchedulersOneJobPerSlot`: 10 goroutines at once, 5 rounds, total processed = 1, jobs = 1, `next_run_at` moved |
| Missed runs are skipped; the job belongs to the schedule's key and carries its payload | `TestFireDueSchedules_SkipsMissedRuns` |
| Disabled schedules never fire | `TestFireDueSchedules_DisabledNotFired` |
| Time zones and daylight saving (New York, 7 vs 8 March 2026), `*/15`, `@every`, bad input | `TestNextRun` |
| API: 201 with `next_run_at`, 409 duplicate name, 422 bad cron / time zone / payload, list, 204/404 delete, keys isolated | `TestSchedules_API` |
| Every earlier check | their tests, unchanged |

## Differences from HANDBOOK.md

1. **"Now" for the next slot is the database's `now()`**, selected in the same query as the due rows, not the worker's `time.Now()`. That's the one-clock rule from Week 3. `CreateSchedule` computes the first slot with the API server's clock, which only decides the first slot.
2. **`FireDueSchedules` returns the number of schedule rows it processed**, so tests can see whether two schedulers processed the same row. It reads rows into a small `dueSchedule` struct with `pgx.RowToStructByPos`.
3. **Fired jobs wake workers** (Extension 2): after the transaction commits, `FireDueSchedules` asks the store's notifier to NOTIFY the `default` queue once. The worker process starts its own notifier for this.
4. **A schedule whose expression can no longer be parsed is disabled** instead of failing every scheduler on every tick. That can't happen today, because the API validates first.
5. **`NextRun` is exported** and used by the API for validation (422 with the reason). `@every` and other robfig descriptors are accepted, because `cron.ParseStandard` allows them.
6. **`import _ "time/tzdata"`** in `cmd/api` and `cmd/worker` embeds the zone database (~450 KB), so `Asia/Kolkata` works in a minimal container.
7. **Schedules always use the `default` queue and priority 0.** The handbook's table has no queue column, and adding one would be an easy follow-up.
8. Everything in the Week 1–4 and Extension 1–2 "Differences" lists still applies.
