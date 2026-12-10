# Extension 7: Rate limiting per API key

Builds on `ext6/` (and `week4/`: see `week4/README.md` for the architecture,
setup, load/chaos tests and benchmarks).

One client must not flood the queue and starve everyone else. Each API key
gets a **token bucket**: up to `RATE_LIMIT_CAPACITY` tokens (default 100),
refilled at `RATE_LIMIT_PER_SECOND` (default 20). Every authenticated request
takes one token. An empty bucket means **429 Too Many Requests** with a
`Retry-After` header. So a client can burst 100 requests, then keep going at
20 per second.

## What was added

| File | What |
| --- | --- |
| `migrations/006_rate_limits.up/down.sql` (new) | `rate_limits(api_key_id PK, tokens float8, updated_at)` |
| `internal/store/ratelimit.go` (new) | `TakeToken`: the whole check-and-take in **one atomic statement**; on refusal, how long until the next token |
| `internal/api/middleware.go` | `RateLimit` middleware, **after `Auth`** (it limits per key): 429 + `Retry-After`, `X-RateLimit-Remaining` on allowed responses |
| `internal/api/server.go` | `Limits{Capacity, PerSecond}`; `NewRouter(store, limits)`. The zero value turns limiting off |
| `internal/config/config.go` | `RATE_LIMIT_CAPACITY`, `RATE_LIMIT_PER_SECOND` (decimals allowed; `0` = off) |
| `cmd/api/main.go` | Passes the limits; refuses to start with capacity < 1 while limiting is on |
| `docker-compose.yml`, `.env.example` | The two variables (overridable from the shell) |
| `cmd/loadtest` | Says what to do when it gets 429 |

## How it works

```sql
INSERT INTO rate_limits AS rl (api_key_id, tokens, updated_at)
VALUES ($1, $2 - 1, now())                       -- first request: bucket created full, minus this one
ON CONFLICT (api_key_id) DO UPDATE
SET tokens = LEAST($2, rl.tokens + GREATEST(0, extract(epoch FROM now() - rl.updated_at)) * $3) - 1,
    updated_at = GREATEST(rl.updated_at, now())
WHERE LEAST($2, rl.tokens + GREATEST(0, extract(epoch FROM now() - rl.updated_at)) * $3) >= 1
RETURNING tokens;
-- a row back = allowed; no row = bucket empty -> 429
```

(`$2` = capacity, `$3` = refill per second; the real code has `::float8` casts.)

- **Refill without a timer.** The row stores the level at `updated_at`. The refill since then is `elapsed seconds × rate`, capped at the capacity, computed when the next request arrives.
- **Atomic.** Postgres locks the key's row and decides on the current row. A second request waits for the lock, then sees the token already taken. So this is correct across any number of API servers. `TestTakeToken_ConcurrentExactlyCapacity` fires 100 requests at a bucket of 20 and expects exactly 20 through.
- **`SET LOCAL synchronous_commit = off`** for this transaction only. A key's requests all lock the same row until commit, so commit latency is what limits one key's throughput (measured below).
- **The database clock** (`now()`) is used, so API servers with skewed clocks still agree.
- **`Retry-After`** = `(1 − level) / rate`, rounded up to whole seconds (minimum 1). That's computed only on the refusal path, with one extra read.
- **Fail open.** If the limiter's query fails, the request goes through and the error is logged. The limiter protects the system, but it shouldn't be the reason the API is down.

### The three ways to build this (the interview part)

| Where the bucket lives | Cost | Accuracy across API servers | When |
| --- | --- | --- | --- |
| **Postgres** (this) | One write per request, on the same database as the queue. One key's requests serialize on its row | Exact | Moderate traffic, no extra infrastructure |
| **Redis** (a Lua script doing the same math, atomically) | One fast network round trip | Exact | High traffic. Losing the counters on a Redis restart is harmless |
| **In memory per server** (`golang.org/x/time/rate`) | None | Approximate: N servers allow N × the limit | Very high traffic, or a coarse safety net |

## How to run

```bash
docker compose up -d --build     # limits: 100 burst, 20/s per key
KEY=$(docker compose run --rm --entrypoint /app/keygen api -name rl)   # Git Bash: prefix MSYS_NO_PATHCONV=1
for i in $(seq 120); do
  curl -s -o /dev/null -w "%{http_code}\n" localhost:8080/jobs/00000000-0000-0000-0000-000000000000 \
       -H "Authorization: Bearer $KEY"
done | sort | uniq -c            # about 100 x 404 (allowed), the rest 429
```

**For the Week 4 load and chaos tests, turn the limit off.** Otherwise
10,000 jobs from one key are throttled to 20 per second:

```bash
RATE_LIMIT_PER_SECOND=0 docker compose up -d
```

## Seen working (live run for this reference)

Compose stack, machine as in `week4/README.md`.

**Burst** (150 parallel requests from one key, default limits 100 / 20 per
second): **102 allowed, 48 got 429 with `Retry-After: 1`**, in 0.18 s. That's
the 100-token burst plus about 2 refilled during the burst. 1.1 s later the
key was served again. (A sequential `curl` loop on Windows sends only about
20 requests/s, the refill rate, so it never empties the bucket. Use parallel
requests to see the 429s.)

### What the limiter costs (measured)

Week 4 load test (10,000 jobs, 50 clients, **all on one key**) with the limiter
off, and with it on but a bucket so large it never refuses. That isolates
the cost of the check itself. Rounds alternated off/on; numbers are enqueue
rates (req/s):

| Version | Off | On | On / off |
| --- | --- | --- | --- |
| First version: normal (synchronous) commit | 2,064 · 1,710 | 302 · 313 | **15–18%** |
| Final: `SET LOCAL synchronous_commit = off` (fresh stack) | 2,267 · 1,574 | 1,479 · 1,298 | **65–82%** |

**Why the first version was so slow:** every request of one key updates
the same row. Each transaction holds that row's lock until it commits, and
a normal commit waits for the WAL flush to disk. So the key's requests ran
one at a time, about 3 ms each. Different keys use different rows and don't
block each other.

**The fix** turns off the wait for the flush for this one transaction. The
row lock is now released as soon as the commit is written to memory. The
cost: a Postgres crash can lose the last fraction of a second of token
updates, so a few extra requests get through. That's harmless for a rate
limiter. Job writes keep full durability.

**What's left** (about 20–35% here) is still one row per key, so one key's
requests are still serialized, just with a much shorter lock. If a single
key must go well beyond ~1,000 requests/s, that's the point where you
switch to Redis or an in-memory limiter (table below).

Run-to-run noise on this laptop is ±20%, so compare the ratios within a
round, not single numbers.

## How to test

```bash
go vet ./...
make test        # go test -race ./...  (Docker must be running)
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (105
test and subtest results). After the `synchronous_commit` change, the store,
API and config packages were run again: all pass.

**Mutation check:** `TakeToken` was replaced with read-the-level-in-Go,
decide, write back. `TestTakeToken_ConcurrentExactlyCapacity` then failed:
**100 of 100 concurrent requests allowed, want exactly 20**. Every request
read "20 tokens", and each wrote back 19.

## "Done when" checks

| Check | Proof |
| --- | --- |
| A burst gets 429 + `Retry-After`, then recovers | `TestRateLimit_BurstGets429ThenRecovers` (bucket 10, 2/s: 10 allowed, the rest 429 with `Retry-After: 1`; served again after 1 s) |
| Exactly `capacity` requests pass under concurrency (no race) | `TestTakeToken_ConcurrentExactlyCapacity` |
| The bucket starts full, refills at the rate, and reports the right wait | `TestTakeToken_BurstThenRefill` |
| Keys are limited independently; no key is still 401 | `TestTakeToken_KeysAreIndependent`, `TestRateLimit_BurstGets429ThenRecovers` |
| `0` per second turns it off; env parsing | `TestRateLimit_OffWhenZero`, `TestLoad_RateLimit` |
| Every earlier check | their tests, unchanged |

## Differences from HANDBOOK.md

1. **An upsert instead of a plain UPDATE.** The handbook's UPDATE needs the row to exist already, and doesn't say who creates it. `INSERT … ON CONFLICT DO UPDATE … WHERE` creates the bucket full on a key's first request and is still one atomic statement. "No row back" still means refused.
2. **`GREATEST(0, elapsed)` and `updated_at = GREATEST(updated_at, now())`.** `now()` is when the statement started. A request that waited for the row lock can have an earlier `now()` than the request that just updated the row. Without the guards, the negative elapsed time would remove tokens and move `updated_at` backwards.
3. **Explicit `::float8` casts.** `extract(epoch …)` returns `numeric` on Postgres 14+.
4. **`Retry-After` is computed** from the current level (one extra read, only when refusing). The handbook doesn't say how. Allowed responses also carry `X-RateLimit-Remaining`.
5. **Fail open** on a limiter database error (logged). The handbook doesn't say.
6. **Configuration** (not in the handbook): `RATE_LIMIT_CAPACITY` (100) and `RATE_LIMIT_PER_SECOND` (20), the handbook's example values; `0` per second turns it off. `NewRouter` takes a `Limits` value (zero = off); the earlier API tests pass `Limits{}`. The API refuses to start with a capacity below 1 while limiting is on.
7. **`SET LOCAL synchronous_commit = off`** around the upsert (so 4 round trips instead of 1). Measured: single-key throughput went from 15–18% of no-limiter to 65–82%. A crash can lose the last moment of token updates, which only lets a few extra requests through.
8. **Every authenticated route is limited**, reads included. Health checks aren't (they're outside the `Auth` group).
9. Everything in the Week 1–4 and Extension 1–6 "Differences" lists still applies.
