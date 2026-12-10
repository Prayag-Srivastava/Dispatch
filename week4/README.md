# Dispatch

A reliable background job queue in Go, backed by PostgreSQL. Clients submit
jobs over an authenticated HTTP API. Workers claim them with
`FOR UPDATE SKIP LOCKED`, run them with timeouts, survive crashes through
leases, heartbeats and a reaper, retry failures with exponential backoff and
jitter, and deliver HMAC-signed webhooks through an SSRF guard.
**Postgres is the only queue and source of truth**: no Redis, no Kafka.

This folder is the complete Week 4 state (it builds on `week3/`). The design
note is in [`docs/design-at-least-once.md`](docs/design-at-least-once.md).

## Architecture

```mermaid
flowchart LR
    C[Client app] -- "POST /jobs<br/>Bearer key + Idempotency-Key" --> API[API server<br/>cmd/api]
    API -- "INSERT ... ON CONFLICT DO NOTHING" --> PG[(PostgreSQL<br/>jobs · job_attempts · api_keys)]
    subgraph Workers["Workers (3 replicas, cmd/worker)"]
      W1[claim loops] --- HB[heartbeat] --- R[reaper]
    end
    Workers -- "claim: UPDATE ... FOR UPDATE SKIP LOCKED<br/>complete / fail: fenced UPDATE" --> PG
    Workers -- "signed POST<br/>(SSRF-guarded dialer)" --> RCV[Webhook receiver<br/>cmd/receiver]
    LB[Load balancer / orchestrator] -. "/healthz · /readyz" .-> API
```

Job lifecycle: `queued` → (claim) `running` → `succeeded`, or → `queued`
again with a future `run_at` (retry), or → `dead` (max attempts or permanent
error; `POST /jobs/{id}/replay` brings it back). A worker that dies leaves an
expired lease, and the reaper requeues the job.

## What Week 4 added

| Path | What |
| --- | --- |
| `internal/store/store.go` | `AttemptResult` (HTTP status, latency) and `Ping` |
| `internal/store/lifecycle.go` | `Complete`, `Fail`, `Kill` take `res *AttemptResult` and save it on the attempt row; `finishAttempt` is now **one statement** (the pprof improvement, below) |
| `internal/worker/result.go` | `withResult` / `ResultFrom`, `withJobID` / `JobIDFrom` (set in `execute`), `NewTestContext` for handler tests |
| `internal/webhook/sign.go` | `Sign` over `"timestamp.body"`; `Verify` with `hmac.Equal` and a 5-minute window |
| `internal/webhook/ssrf.go` | `SafeClient(allowPrivate)`: dialer `Control` check after DNS (`Unmap` first) via `blockedIP`, 10 s timeout, no proxy, redirects not followed |
| `internal/webhook/handler.go` | `NewHandler(client, secret)`: payload `{"url","body"}`, http/https only, `X-Dispatch-Timestamp` / `X-Dispatch-Signature: v1=<hex>` / `X-Dispatch-Event-Id`, 64 KB response cap, fills `ResultFrom`; 2xx ok, 5xx/429/network retryable, other 4xx permanent |
| `cmd/receiver` | `:9000`, `POST /hook`: verifies and answers 200 or 401 |
| `internal/api/server.go` | `/healthz` (no DB) and `/readyz` (2 s ping, 503), outside auth |
| `cmd/worker` | Registers the `webhook` handler (`WEBHOOK_SECRET`, `ALLOW_PRIVATE_WEBHOOKS`); pprof when `PPROF_ADDR` is set |
| `Dockerfile`, `.dockerignore` | Multi-stage build → distroless `nonroot` with `api`, `worker`, `receiver`, `keygen`, `loadtest` |
| `docker-compose.yml` | postgres (healthcheck), migrate, api, worker ×3 (`stop_grace_period: 30s`), receiver |
| `cmd/loadtest` | `-api -key -n 10000 -c 50 -db`: enqueue over HTTP, poll the DB, report throughput and p50/p95/p99 |
| `scripts/chaos.sh` | Kills a random worker every 3 s during a load test, scales back to 3, verifies with SQL |

## Setup

```bash
docker compose up -d --build                     # postgres, migrations, api, 3 workers, receiver
docker compose ps                                # 3 worker containers
curl localhost:8080/readyz                       # {"status":"ready"}
docker compose run --rm --entrypoint /app/keygen api -name docker   # prints dk_...
```

> **Windows / Git Bash:** Git Bash rewrites `/app/keygen` into
> `C:/Program Files/Git/app/keygen`, and the container fails with
> `exec: "C:/Program": no such file`. Run `export MSYS_NO_PATHCONV=1` first
> (`scripts/chaos.sh` does this itself). Also see Week 1's note about a
> native Postgres on port 5432.

Send a webhook:

```bash
curl -X POST localhost:8080/jobs -H "Authorization: Bearer $KEY" -H "Idempotency-Key: hook-1" \
  -d '{"type":"webhook","payload":{"url":"http://receiver:9000/hook","body":{"hello":"world"}}}'
docker compose logs receiver      # INFO valid event_id=<job id> body="{\"hello\": \"world\"}"
```

Checked by hand for this reference:

- The receiver logged `valid` with `event_id` = the job ID, and the attempt row has `http_status = 200`, `latency_ms = 3`.
- A worker started with `ALLOW_PRIVATE_WEBHOOKS=false` refused the same webhook. The job went straight to `dead` after 1 attempt with `last_error = webhook: Post "http://receiver:9000/hook": dial tcp 172.21.0.2:9000: ssrf guard: blocked address 172.21.0.2`.
- `/healthz` and `/readyz` returned 200, `docker compose ps` showed 3 workers, and the image is 114 MB.

## Tests

```bash
go vet ./...
make test            # go test -race ./...   (Docker must be running)
```

Verified in `golang:1.26` on Linux (see `week1/README.md` for the command;
`crash_test.go` needs Linux/macOS signals): **all 31 tests pass under `-race`**.

## Load and chaos tests

```bash
docker compose run --rm --entrypoint /app/loadtest api \
  -api http://api:8080 -key $KEY -n 10000 -c 50 \
  -db "postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable"

KEY=$KEY ./scripts/chaos.sh                 # N=10000 by default
```

### Benchmarks (measured, not estimated)

**Machine:** Intel Core i5-13450HX (10 cores / 16 threads), 15.7 GB RAM,
Windows 11; Docker Desktop 29.7.2 on WSL2 (kernel 6.6.87.2), 16 CPUs and
7.6 GB visible to Docker. Everything ran in the compose stack on this one
laptop (Postgres 16, API, 3 workers with `WORKER_CONCURRENCY=10`, load
generator), with other containers of mine also running. Treat the numbers
as relative, not as a server benchmark.

**Load test** (`cmd/loadtest`, 10,000 `echo` jobs, 50 clients, fresh
database, final code). Three runs in a row, median in **bold**:

| Run | Throughput (end to end) | p50 | p95 | p99 | Lost |
| --- | --- | --- | --- | --- | --- |
| 1 | 1,828 jobs/s | 571 ms | 790 ms | 796 ms | 0 |
| **2** | **1,674 jobs/s** | **486 ms** | **617 ms** | **627 ms** | **0** |
| 3 | 1,533 jobs/s | 937 ms | 1,009 ms | 1,020 ms | 0 |

End-to-end throughput here is capped by how fast 50 HTTP clients can
enqueue (about 2,100–2,400 requests/s on this machine), so the workers are
only just behind; latency is mostly time spent waiting in that small backlog.
Note how every run is slower than the one before: the table grows by 10,000
updated rows per run (dead tuples, a bigger index), which is the "keep the hot
table small" point under Scaling.

**Chaos test** (`scripts/chaos.sh`, 10,000 jobs per run, a random worker
SIGKILLed every 3 s and replaced):

| Run | Workers killed | Jobs succeeded | Jobs lost | Jobs with >1 attempt | Attempts marked `lost` | Duration |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 5 | 10,000 / 10,000 | **0** | 3 | 3 | 35.4 s |
| 2 | 6 | 10,000 / 10,000 | **0** | 4 | 4 | 34.6 s |
| 3 | 6 | 10,000 / 10,000 | **0** | 3 | 3 | 32.5 s |

**Zero jobs lost across 17 random `kill -9`s (3 runs, 30,000 jobs).** Every
job that ran more than once is explained by an attempt marked `lost` (it was
in flight on a killed worker). Fewer jobs than kills were affected because
some kills hit a worker between jobs or after the queue was empty. The ~33 s
duration is the 30 s lease: a job held by a killed worker waits for its lease
to expire before the reaper rescues it. That's the price of a lease long
enough to ride out GC pauses and DB hiccups.

### The pprof-driven improvement: finishing a job in 1 round trip, not 4

1. **Measure.** A "drain" test: enqueue 10,000 jobs with workers stopped, start 3 workers, time first attempt start → last finish.
2. **Profile** (`PPROF_ADDR=:6060` on the workers, a 30,000-job drain, `go tool pprof -top` on an 8 s CPU profile of one worker):
   - The worker used only **25% of one core** (2.01 s of samples in 8 s): it was **waiting, not computing**.
   - **53%** of samples were under `store.(*Store).Complete` → `finishAttempt` → `pgx.BeginFunc`, almost all of it syscalls writing to and reading from the Postgres socket. `BEGIN`/`COMMIT` alone (`execSimpleProtocol`) were 26%.
   - A goroutine profile taken at the same moment showed **9 of 10 claim loops parked inside `finishAttempt`**, 1 in `ClaimJob`.
   - Diagnosis: each finished job cost `BEGIN` + `UPDATE jobs` + `UPDATE job_attempts` + `COMMIT` = **4 round trips**, versus 1 for the claim.
3. **Fix.** `finishAttempt` became one data-modifying CTE (`WITH finished AS (UPDATE jobs ... fenced RETURNING ...), attempt AS (UPDATE job_attempts ... FROM finished) SELECT count(*) FROM finished`). It's still atomic (one statement), still fenced (0 rows → `ErrLostOwnership`), and every test still passes.
4. **Measure again**, A/B: two images (`before` = transaction, `after` = CTE), each on a **fresh database**, 3 drain runs then 3 load runs:

| | Drain run 1 | Drain run 2 | Drain run 3 | **Drain median** | Load median | Load p95 (median run) |
| --- | --- | --- | --- | --- | --- | --- |
| Before (4 round trips) | 3,169 | 2,763 | 2,448 | **2,763 jobs/s** | 1,658 jobs/s | 962 ms |
| After (1 round trip) | 3,734 | 3,179 | 2,593 | **3,179 jobs/s** | 1,674 jobs/s | 617 ms |

Result: **+15% worker drain throughput** (median), and "after" beat "before"
in the same position in every pair. End-to-end load-test throughput barely
moves because enqueueing is the cap there, but latency dropped because the
backlog drains faster. An honest caveat: run-to-run noise on a laptop is about
±15%, so this is a real but modest gain. Batch claiming (removing most of the
remaining per-job claim round trip) is the obvious next step.

To repeat the profiling yourself:

```bash
# add PPROF_ADDR: ":6060" to the worker's environment, then while a load runs:
docker run --rm --network week4_default -v "$PWD:/out" curlimages/curl -s \
  -o /out/cpu.pprof "http://week4-worker-1:6060/debug/pprof/profile?seconds=10"
go tool pprof -top cpu.pprof
```

## "Done when" checks

| Check | Proof |
| --- | --- |
| Signature: valid passes; changed body, changed timestamp, wrong secret, 10-minute-old timestamp fail | `TestVerify` |
| SSRF: 127.0.0.1, 10.1.2.3, 172.16.0.1, 192.168.1.1, 169.254.169.254, ::1, fc00::1, ::ffff:127.0.0.1, 0.0.0.0 blocked; 93.184.216.34, 2606:4700::1111 allowed | `TestBlockedIP` |
| The guard works on real connections; redirects aren't followed | `TestSafeClient_BlocksLoopback`, `TestSafeClient_DoesNotFollowRedirects` |
| Webhook outcomes: 2xx ok, 5xx/429 retryable, other 4xx permanent; bad scheme/payload and blocked addresses permanent | `TestHandler_Outcomes`, `TestHandler_RejectsBadInput` |
| Signed exact bytes, event ID = job ID, status + latency reported; response read capped | `TestHandler_SignsAndReports`, `TestHandler_ResponseReadIsCapped` |
| `http_status` / `latency_ms` saved on the attempt row; `JobIDFrom` works | `TestExecute_SavesAttemptResult` |
| `/healthz` never touches the DB; `/readyz` → 503 without a DB; no API key needed | `TestHealthChecks` |
| Receiver logs "valid"; a guarded worker fails the job with the SSRF error | manual run above |
| Docker stack: 3 workers, `/readyz` 200 | manual run above |
| Real throughput, latency and zero lost jobs under chaos in the README | tables above |
| Every Week 1–3 check | their tests, unchanged |

## Tradeoffs

- **Postgres as the queue** gives transactional enqueue (an app can insert its business row and its job in one transaction), one system to run, durability by default, and SQL to inspect jobs. The cost is lower peak throughput than Redis or Kafka. River (Go) and Oban (Elixir) make the same choice.
- **At-least-once, not exactly-once.** A job can run twice after a crash or a zombie, so handlers must be idempotent (webhooks carry `X-Dispatch-Event-Id`).
- **Polling.** Idle workers poll with jittered backoff (up to ~1.6 s), so a new job can wait that long on an idle system. Extension 2 (LISTEN/NOTIFY) fixes that.
- **One clock.** Every lease decision uses Postgres's `now()`; worker clocks never matter.
- **Per-process circuit state** (Extension 4) and in-memory pools are simple but not shared between workers.

## Scaling 10x

The bottleneck is Postgres: every claim and finish hits the same table and
index. Roughly in order:

1. **Fewer round trips per job.** Done for finishing (1 statement instead of 4); next is batch claiming (`LIMIT n` in the claim, a fetcher handing jobs to idle loops).
2. **LISTEN/NOTIFY** instead of polling (Extension 2), keeping a slow fallback poll.
3. **Separate queues** per job type with their own pools (Extension 1).
4. **Keep the hot table small:** archive or partition finished jobs by time; tune autovacuum (constant updates leave dead tuples, and this benchmark visibly slowed down as the table grew).
5. **Shard by tenant** across Postgres servers.
6. Past hundreds of thousands of jobs per second, a log (Kafka), giving up transactional enqueue.

## What I'd change

- Batch claiming with a single fetcher goroutine per process.
- A `processed_events`-style dedup table example in the receiver.
- Metrics (`/metrics`, Extension 5) instead of reading numbers from SQL.
- Make the drain timeout and reaper interval configurable.
- Block more special ranges in the SSRF guard (100.64.0.0/10 CGNAT, 0.0.0.0/8, 198.18.0.0/15).

## Differences from HANDBOOK.md

1. **`finishAttempt` is a single CTE statement**, not a `pgx.BeginFunc` transaction (the pprof improvement above). Same atomicity and fencing, 1 round trip instead of 4. This is the one deliberate change to Week 3 SQL.
2. **SSRF-blocked addresses and 3xx responses are permanent errors.** The handbook makes "other 4xx" permanent and network errors retryable. A blocked address is a network error that no retry can fix, so it is detected with `errors.Is(err, ErrBlockedAddress)` and sent to `dead`. A 3xx can't succeed either, because redirects aren't followed. The handbook's own check, "the job must fail with the SSRF error in `last_error`", still holds.
3. **`ErrBlockedAddress` sentinel** in `ssrf.go`, wrapped with `%w` by the dialer, so callers and tests can recognise the SSRF guard's error.
4. **`worker.NewTestContext`** is an extra exported helper, so the webhook package can test its handler with a job ID and result in the context (`withResult`/`withJobID` are unexported).
5. **The SafeClient transport also sets** `TLSHandshakeTimeout`, `MaxIdleConns` and `IdleConnTimeout`, plus `User-Agent: Dispatch-Webhook/1.0`. The handbook's transport only sets the dialer and `Proxy: nil`.
6. **Webhook error messages include a 200-byte snippet** of the receiver's response (from the 64 KB that is read), so `last_error` says what the receiver complained about.
7. **An empty `body` is sent as `{}`.**
8. **`Dockerfile` uses `golang:1.26`** (the handbook shows 1.24) because the dependencies need Go 1.26 (see Week 1). The image is 114 MB, not ~15 MB, because it holds five separate statically linked binaries, each carrying its own copy of the Go runtime and dependencies.
9. **`cmd/loadtest` adds a `-timeout` flag** (default 10 min), tags its jobs with a random run ID in the idempotency key so only that run is measured, and also reports enqueue rate and jobs with more than one attempt.
10. **`scripts/chaos.sh`** exports `MSYS_NO_PATHCONV=1` (needed under Git Bash), uses `--no-recreate` when scaling back to 3, selects the run's jobs by start time, and also reports attempts marked `lost`, so every duplicate can be matched to a kill.
11. **`.env.example` adds** `WEBHOOK_SECRET`, `ALLOW_PRIVATE_WEBHOOKS` and `PPROF_ADDR`. The worker reads them with `os.Getenv`, as in the handbook.
12. **Extra tests:** `TestHealthChecks`, `TestExecute_SavesAttemptResult`, the four webhook handler tests, and the two `SafeClient` network tests.
13. Everything in the Week 1–3 "Differences" lists still applies.
