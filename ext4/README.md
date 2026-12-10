# Extension 4: Circuit breaker for webhook hosts

Builds on `ext3/` (and `week4/`: see `week4/README.md` for the architecture,
setup, load/chaos tests and benchmarks).

If a customer's server is down, every webhook to it fails after a 10 s
timeout, tying up worker goroutines for nothing. A **circuit breaker** per
host notices repeated failures and stops calling that host for a while,
like a fuse.

```
           5 consecutive failures                 30 s passed
 CLOSED ───────────────────────────► OPEN ───────────────────────► HALF-OPEN
   ▲  calls go through,               fail fast,                    exactly ONE
   │  failures counted                no request sent               trial call
   │                                                                 │      │
   └─────────────────────── trial succeeds ─────────────────────────┘      │
                             OPEN (new 30 s) ◄──── trial fails ─────────────┘
```

## What was added

| File | What |
| --- | --- |
| `internal/webhook/breaker.go` (new) | `Breakers` (one breaker per host, map + mutex), `Allow(host) (done func(Outcome), error)`, `ErrCircuitOpen`, outcomes `Success` / `Failure` / `Ignore`, `State` |
| `internal/webhook/breaker_test.go` (new) | One test per state change (fake clock, no sleeping), concurrency under `-race`, handler integration |
| `internal/webhook/handler.go` | `NewHandler(client, secret, breakers)`: checks `Allow(u.Host)` before the request and reports the outcome |
| `cmd/worker/main.go` | `webhook.NewBreakers(5, 30*time.Second)` |

## What counts as a failure

| Result of the call | Breaker outcome | Why |
| --- | --- | --- |
| 2xx | Success | healthy |
| 4xx (400, 404, ...) and 3xx | **Success** | the host answered; the *request* was wrong. Repeated 404s must not block a working host |
| 5xx, 429, timeout, connection refused, DNS error | Failure | the host is down or struggling |
| SSRF guard refused to dial; our own job deadline or shutdown | Ignore | says nothing about the host; only frees a trial slot |

When the breaker is open, the handler returns `ErrCircuitOpen` as a
**retryable** error, so the job is rescheduled with the normal backoff
(Week 3) and tried again later. Jobs still count attempts. During a long
outage they reach `max_attempts` and go `dead` as before, and can be
replayed. The breaker saves worker time; it doesn't extend a job's life.

**Per worker process, in memory.** Three workers each learn separately (each
may make 5 failing calls before its breaker opens). That's simpler than
sharing state through Postgres, and losing it on restart is harmless.

## How to test

```bash
go vet ./...
make test        # go test -race ./...  (Docker must be running)
go test -race ./internal/webhook/   # just the breaker: no Docker needed
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (83
test and subtest results; 11 of them are breaker tests).

**Mutation checks:**

- With the handbook's original `record` (always clearing the trial flag), `TestBreaker_StaleCallDoesNotClearTrial` fails: *"trial still running: Allow = <nil>, want ErrCircuitOpen"*.
- Counting 4xx as a failure makes `TestHandler_4xxDoesNotTripBreaker` fail: *"404s opened the breaker"*.

## "Done when" checks (unit tests for each state change, under `-race`)

| Transition / property | Test |
| --- | --- |
| closed → open after exactly 5 consecutive failures; open refuses | `TestBreaker_OpensAfterThresholdFailures` |
| a success resets the count (failures must be consecutive) | `TestBreaker_SuccessResetsCount` |
| open → half-open only after 30 s; exactly one trial | `TestBreaker_HalfOpenAllowsOneTrial` |
| half-open → closed on trial success; healthy hosts forgotten | `TestBreaker_TrialSuccessCloses` |
| half-open → open on trial failure, for a full new cooldown | `TestBreaker_TrialFailureReopens` |
| an ignored outcome frees the trial without changing state | `TestBreaker_IgnoreReleasesTrial` |
| a slow call from before the trip can't free the trial slot | `TestBreaker_StaleCallDoesNotClearTrial` |
| hosts are independent, case-insensitive | `TestBreaker_PerHost` |
| 50 goroutines: no race, exactly one trial | `TestBreaker_Concurrent` |
| handler: 6th call fails fast without a request; the error is retryable | `TestHandler_BreakerFailsFast` |
| handler: 4xx never trips the breaker | `TestHandler_4xxDoesNotTripBreaker` |
| Every earlier check | their tests (webhook tests pass `nil` breakers) |

## Differences from HANDBOOK.md

1. **`Allow` returns a `done` callback** instead of a separate `record(ok)`. The callback remembers whether its call was the half-open trial. With the handbook's `record`, any call finishing (even one that started before the breaker opened) sets `trialOut = false` and lets a second trial in while the first is still running. A test reproduces that.
2. **Three outcomes, not `ok bool`.** `Ignore` covers our own cancellations and SSRF refusals, so a shutdown can't count as a host failure, or close a breaker by accident.
3. **4xx/3xx count as success for the breaker** (the host is up), 429 as a failure. The handbook leaves this open.
4. **Healthy hosts are removed from the map**, so it only holds currently failing hosts instead of growing with every host ever called.
5. **Threshold and cooldown are parameters** (`NewBreakers(5, 30*time.Second)`), and the clock can be replaced in tests.
6. **Host keys are lower-cased `host[:port]`** from the URL.
7. **`NewHandler` takes the breakers as a third argument** (`nil` = none), so Week 4's handler tests run unchanged apart from that argument.
8. Everything in the Week 1–4 and Extension 1–3 "Differences" lists still applies.
