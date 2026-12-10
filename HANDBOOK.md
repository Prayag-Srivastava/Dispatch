# Dispatch handbook: learn, build and explain a Go job queue

Dec 10, 2026 · @Prayag Srivastava

In 30 days you'll build **Dispatch**, a job queue that survives crashes, and learn to explain every part of it in an interview. This page is your teacher, your build guide and your interview prep in one place.

&#91;embedded content: 30-day roadmap · 5 phases, 4 gates\]

### Your progress

Tick each one off when its gate passes. Don't start the next until the current one is ticked.

- [ ] Prelude: worker pool passes `-race`
- [ ] Week 1: 50 identical requests create exactly 1 job
- [ ] Week 2: 1,000 jobs, 3 workers, each job runs exactly once
- [ ] Week 3: kill -9 test and zombie test pass
- [ ] Week 4: load test and chaos numbers in the README
- [ ] Interview ready: all flashcards answered without opening them

### Jump to

- [Your progress](#your-progress)
- [Jump to](#jump-to)
- [How to use this handbook](#how-to-use-this-handbook)
- [Build steps: file by file](#build-steps-file-by-file)
  - [Setup (once, about 1 hour)](#setup-once-about-1-hour)
  - [Prelude (2 days) → compare with dispatch-reference/prelude/](#prelude-2-days--compare-with-dispatch-referenceprelude)
  - [Week 1, Day 1: project skeleton and database](#week-1-day-1-project-skeleton-and-database)
  - [Week 1, Day 2: config, database pool, store, API keys](#week-1-day-2-config-database-pool-store-api-keys)
  - [Week 1, Days 3–4: creating and reading jobs over HTTP](#week-1-days-34-creating-and-reading-jobs-over-http)
  - [Week 1, Days 5–6: tests with real Postgres](#week-1-days-56-tests-with-real-postgres)
  - [Week 1, Day 7: teach-back and compare](#week-1-day-7-teach-back-and-compare)
  - [Week 2, Days 1–2: the claim query and the index](#week-2-days-12-the-claim-query-and-the-index)
  - [Week 2, Days 3–5: the worker](#week-2-days-35-the-worker)
  - [Week 2, Days 6–7: the exactly-once test](#week-2-days-67-the-exactly-once-test)
  - [Week 3, Days 1–2: attempts history, fencing and the zombie test](#week-3-days-12-attempts-history-fencing-and-the-zombie-test)
  - [Week 3, Days 3–4: heartbeat, reaper, retries](#week-3-days-34-heartbeat-reaper-retries)
  - [Week 3, Days 5–6: graceful shutdown, replay, crash tests](#week-3-days-56-graceful-shutdown-replay-crash-tests)
  - [Week 3, Day 7: design note, teach-back, compare](#week-3-day-7-design-note-teach-back-compare)
  - [Week 4, Days 1–2: signing and the SSRF guard](#week-4-days-12-signing-and-the-ssrf-guard)
  - [Week 4, Days 3–4: the webhook job and the receiver](#week-4-days-34-the-webhook-job-and-the-receiver)
  - [Week 4, Day 5: health checks and Docker](#week-4-day-5-health-checks-and-docker)
  - [Week 4, Days 6–7: load test, chaos test, pprof](#week-4-days-67-load-test-chaos-test-pprof)
  - [Week 4, Days 8–9: README and mock interviews](#week-4-days-89-readme-and-mock-interviews)
  - [Extensions: files for each](#extensions-files-for-each)
- [The big picture](#the-big-picture)
  - [Why companies need a job queue](#why-companies-need-a-job-queue)
  - [The parts of Dispatch](#the-parts-of-dispatch)
  - [The data model](#the-data-model)
  - [The life of a job](#the-life-of-a-job)
- [Prelude: the Go you need (2 days)](#prelude-the-go-you-need-2-days)
  - [Slices and maps](#slices-and-maps)
  - [Structs, pointers and methods](#structs-pointers-and-methods)
  - [Interfaces](#interfaces)
  - [Errors as values](#errors-as-values)
  - [Goroutines](#goroutines)
  - [Channels and select](#channels-and-select)
  - [WaitGroup and Mutex](#waitgroup-and-mutex)
  - [Data races](#data-races)
  - [context](#context)
  - [Exercise: the worker pool](#exercise-the-worker-pool)
- [Week 1: HTTP, data integrity, idempotency, auth](#week-1-http-data-integrity-idempotency-auth)
  - [HTTP basics you must know](#http-basics-you-must-know)
  - [Databases: ACID, transactions, isolation](#databases-acid-transactions-isolation)
  - [The migrations](#the-migrations)
  - [Idempotent job creation](#idempotent-job-creation)
  - [The HTTP handler](#the-http-handler)
  - [API keys: why hash them, and why SHA-256 is fine here](#api-keys-why-hash-them-and-why-sha-256-is-fine-here)
  - [Request IDs and structured logs](#request-ids-and-structured-logs)
  - [Testing with real Postgres](#testing-with-real-postgres)
  - [SQL practice: failure rate per job type](#sql-practice-failure-rate-per-job-type)
  - [Common bugs in Week 1](#common-bugs-in-week-1)
- [Week 2: Workers, concurrency and database locking](#week-2-workers-concurrency-and-database-locking)
  - [Goroutines vs OS threads, and why the pool is bounded](#goroutines-vs-os-threads-and-why-the-pool-is-bounded)
  - [Row locks: FOR UPDATE, SKIP LOCKED, NOWAIT](#row-locks-for-update-skip-locked-nowait)
  - [The claim query](#the-claim-query)
  - [The partial index](#the-partial-index)
  - [The worker pool code](#the-worker-pool-code)
  - [Polling with backoff and jitter](#polling-with-backoff-and-jitter)
  - [How context cancellation reaches a blocked query](#how-context-cancellation-reaches-a-blocked-query)
  - [Connection pool sizing](#connection-pool-sizing)
  - [The "Done when" test](#the-done-when-test)
  - [Common bugs in Week 2](#common-bugs-in-week-2)
- [Week 3: Failure handling (the most important week)](#week-3-failure-handling-the-most-important-week)
  - [Delivery guarantees: why "exactly once" is impossible](#delivery-guarantees-why-exactly-once-is-impossible)
  - [Leases and heartbeats](#leases-and-heartbeats)
  - [The reaper](#the-reaper)
  - [Why the database clock, never the app server's clock](#why-the-database-clock-never-the-app-servers-clock)
  - [Zombie workers and fencing tokens](#zombie-workers-and-fencing-tokens)
  - [Retries, exponential backoff and jitter](#retries-exponential-backoff-and-jitter)
  - [Poison messages and dead letters](#poison-messages-and-dead-letters)
  - [The dual-write problem and the outbox pattern](#the-dual-write-problem-and-the-outbox-pattern)
  - [Graceful shutdown on SIGTERM](#graceful-shutdown-on-sigterm)
  - [Putting it together: one job's execution](#putting-it-together-one-jobs-execution)
  - [The "Done when" tests](#the-done-when-tests)
  - [Common bugs in Week 3](#common-bugs-in-week-3)
- [Week 4: Webhooks, security, observability, deployment](#week-4-webhooks-security-observability-deployment)
  - [Signing webhooks with HMAC](#signing-webhooks-with-hmac)
  - [SSRF: the biggest security risk in a webhook service](#ssrf-the-biggest-security-risk-in-a-webhook-service)
  - [Health checks: liveness vs readiness](#health-checks-liveness-vs-readiness)
  - [Metrics and percentiles](#metrics-and-percentiles)
  - [Finding performance problems with pprof](#finding-performance-problems-with-pprof)
  - [Docker and configuration](#docker-and-configuration)
  - [Load testing and chaos testing](#load-testing-and-chaos-testing)
  - [Scaling Dispatch 10x](#scaling-dispatch-10x)
  - [Common bugs in Week 4](#common-bugs-in-week-4)
- [After Dispatch: extensions if you finish early](#after-dispatch-extensions-if-you-finish-early)
  - [Extension 1: Priorities and named queues](#extension-1-priorities-and-named-queues)
  - [Extension 2: LISTEN/NOTIFY instead of polling](#extension-2-listennotify-instead-of-polling)
  - [Extension 3: Cron and recurring schedules](#extension-3-cron-and-recurring-schedules)
  - [Extension 4: Circuit breaker for webhook hosts](#extension-4-circuit-breaker-for-webhook-hosts)
  - [Extension 5: Prometheus metrics and Grafana](#extension-5-prometheus-metrics-and-grafana)
  - [Extension 6: Workflow DAGs (the standout feature)](#extension-6-workflow-dags-the-standout-feature)
  - [Extension 7: Rate limiting per API key](#extension-7-rate-limiting-per-api-key)
  - [Extension 8: React dashboard](#extension-8-react-dashboard)
  - [Why Dispatch doesn't use Redis as the queue](#why-dispatch-doesnt-use-redis-as-the-queue)
  - [Interview questions for the extensions](#interview-questions-for-the-extensions)
- [Interview answers: 34 flashcards to quiz yourself](#interview-answers-34-flashcards-to-quiz-yourself)
  - [Prelude (2 cards)](#prelude-2-cards)
  - [Week 1 (8 cards)](#week-1-8-cards)
  - [Week 2 (7 cards)](#week-2-7-cards)
  - [Week 3 (8 cards)](#week-3-8-cards)
  - [Week 4 (9 cards)](#week-4-9-cards)
- [Presenting the project](#presenting-the-project)
  - [The 2-minute walkthrough](#the-2-minute-walkthrough)
  - [Resume bullets](#resume-bullets)
  - [Tough follow-up questions](#tough-follow-up-questions)
  - [Being honest about AI help](#being-honest-about-ai-help)
  - [Last 2 days: mock interviews](#last-2-days-mock-interviews)
- [Cheat sheet](#cheat-sheet)
  - [The 10 sentences that explain Dispatch](#the-10-sentences-that-explain-dispatch)
  - [Glossary](#glossary)
  - [Numbers to remember](#numbers-to-remember)
  - [Before you send any resume](#before-you-send-any-resume)

## How to use this handbook

This handbook teaches you everything behind Dispatch, so that after reading it you can build the project yourself and explain every part of it in an interview. Read one week's section before you build that week, not all at once.

**The two things you have:**

| What | What it is for |
| --- | --- |
| This handbook | Understanding: concepts in simple words, the key code explained line by line, interview answers |
| The reference repo (built by Claude Code on your laptop) | Checking: the full, tested application, one folder per week (`prelude/` to `week4/`) |

The reference repo is built from this handbook: Claude Code gets a Markdown copy of it as `HANDBOOK.md` and must use the same file paths, function names, SQL and design. So the code here and the code there match in structure and names. Small details (a variable name inside a function, the exact wording of a log line) may still differ; when they do, the repo's version is the tested one.

**Your daily routine (5 hours):**

1. **Learn (1 hour):** read the part of this handbook for today's task.
2. **Build (3 hours):** close the handbook and write the code yourself in your own project folder.
3. **Teach back (1 hour):** write the answers to that week's interview questions in your `NOTES.md` without looking. Then compare with the answers in this handbook and fix the gaps.

**Rules for using the reference code (this is what makes you learn):**

- Never open the reference repo before you have tried the task yourself.
- Open it only when (a) your tests pass and you want to compare approaches, or (b) you have been stuck for 30 minutes.
- If you look at reference code to get unstuck, close it, wait 10 minutes, and write it again from memory. If you can't, you haven't learned it yet.
- Run the reference tests against your own code. A passing test is the real proof that your code works.

**When you are stuck, go in this order:** re-read the concept in this handbook, read the error message slowly, add `slog` or `fmt.Println` lines to see what is actually happening, check the "Common bugs" list for that week, then look at the reference code.

**Your own project's layout** (the same shape as the reference repo):

```
dispatch/
  go.mod  Makefile  docker-compose.yml  .env.example  Dockerfile (Week 4)
  migrations/
    001_init.up.sql / 001_init.down.sql          Week 1
    002_queue_index.up.sql / .down.sql           Week 2
  cmd/
    api/main.go         starts the HTTP server                  Week 1
    keygen/main.go      creates an API key                      Week 1
    worker/main.go      starts a worker process                 Week 2
    receiver/main.go    test webhook receiver                   Week 4
    loadtest/main.go    load test                               Week 4
  internal/
    config/config.go    reads environment variables             Week 1
    db/db.go            opens the connection pool               Week 1
    store/              ALL SQL lives here
      store.go          Store type, Job type, errors            Week 1
      apikeys.go        CreateAPIKey, APIKeyIDByHash            Week 1
      jobs.go           CreateJob, GetJob                       Week 1
      claim.go          ClaimJob                                Week 2
      lifecycle.go      Complete, Fail, Kill, Release, ExtendLease,
                        ReapExpired, Replay                     Weeks 2-3
    api/
      server.go         router (NewRouter)                      Week 1
      middleware.go     Auth, request logging                   Week 1
      respond.go        writeJSON, writeError                   Week 1
      jobs.go           CreateJob, GetJob, Replay handlers      Weeks 1-3
    worker/
      handlers.go       HandlerFunc, demo handlers              Week 2
      backoff.go        pollBackoff, sleep, retryDelay          Weeks 2-3
      worker.go         Worker, Run, loop, execute              Weeks 2-3
      heartbeat.go      heartbeat                               Week 3
      reaper.go         reaper loop                             Week 3
      errors.go         Permanent error wrapper                 Week 3
      result.go         ResultFrom, JobIDFrom (context helpers) Week 4
    webhook/
      sign.go  ssrf.go  handler.go                              Week 4
    testutil/postgres.go   Testcontainers helper                Week 1
  scripts/   explain.sql (Week 2), chaos.sh (Week 4)
  docs/design-at-least-once.md                                  Week 3
  NOTES.md   your teach-back answers
```

The reference repo uses exactly these paths and names, so you can open the same file in both and compare. The exact build order is in "Build steps: file by file", the next section.

## Build steps: file by file

This is your daily build guide: which folder, which file, what goes in it, which command checks it, and which reference file to compare with. Read the concept section first, then follow these steps with the handbook closed. "Compare" means: open the same path in the reference repo's folder for that week, only after your version works or you've been stuck 30 minutes.

The code in the concept sections is the real project code for the important parts (the SQL, the claim, leases, fencing, signing). Some of it has `...` where routine lines go; you fill those in. The small setup files that aren't in the concept sections are written out in full below. The reference repo has every file complete.

### Setup (once, about 1 hour)

1. Install **Go** (1.22 or newer, from go.dev/dl) and **Docker Desktop**, and start Docker. Check: `go version` and `docker run hello-world`.
2. Install the migration tool: `go install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@latest`. Check: `migrate -version`.
3. Keep two folders side by side, never mixed:

```
projects/
  dispatch/              YOUR code (you type everything here)
  dispatch-reference/    built by Claude Code (read-only answer key)
```

On Windows, run all commands in **Git Bash** or WSL so `make` and the shell commands work. If `make` isn't available, run the command inside each Makefile target by hand.

### Prelude (2 days) → compare with `dispatch-reference/prelude/`

1. `mkdir prelude && cd prelude && go mod init prelude` (a throwaway folder, separate from `dispatch/`).
2. Create `main.go` with the worker pool from "Exercise: the worker pool". Run `go run -race .`. You should see `ok=... failed=...` adding up to 100.
3. Make it testable: move the logic out of `main` into `func runPool(ctx context.Context, workers, jobs int) (ok, failed int)`, and have `main` just call it and print.
4. Create `main_test.go`. Run `go get go.uber.org/goleak`, then write a test that starts with `defer goleak.VerifyNone(t)`, calls `runPool(ctx, 5, 100)`, and checks `ok+failed == 100`. Run `go test -race .`. goleak fails the test if any goroutine is still running at the end.
5. Write the two Prelude answers in a `NOTES.md`. Compare.

### Week 1, Day 1: project skeleton and database

1. Create the project:

```bash
mkdir dispatch && cd dispatch
git init
go mod init github.com/<your-github-username>/dispatch
```

2. Create `docker-compose.yml` (just Postgres for now; Week 4 adds the rest):

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: dispatch
      POSTGRES_PASSWORD: dispatch
      POSTGRES_DB: dispatch
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
volumes:
  pgdata:
```

Run `docker compose up -d`, then check: `docker compose exec postgres psql -U dispatch -c 'select 1'`.

3. Create `.env.example`, then copy it: `cp .env.example .env` (add `.env` to `.gitignore`):

```
DATABASE_URL=postgres://dispatch:dispatch@localhost:5432/dispatch?sslmode=disable
HTTP_ADDR=:8080
WORKER_CONCURRENCY=10
LEASE_SECONDS=30
JOB_TIMEOUT_SECONDS=60
```

4. Create `migrations/001_init.up.sql` with the three tables from "The migrations" (Week 1). Create `migrations/001_init.down.sql`:

```sql
DROP TABLE IF EXISTS job_attempts;
DROP TABLE IF EXISTS jobs;
DROP TABLE IF EXISTS api_keys;
```

5. Create the `Makefile` (the indented lines must start with a **tab**, not spaces):

```makefile
include .env
export

db-up:
	docker compose up -d postgres
migrate:
	migrate -path migrations -database "$(DATABASE_URL)" up
migrate-down:
	migrate -path migrations -database "$(DATABASE_URL)" down 1
run-api:
	go run ./cmd/api
run-worker:
	go run ./cmd/worker
keygen:
	go run ./cmd/keygen -name local
test:
	go test -race ./...
```

Run `make migrate`. Check: `docker compose exec postgres psql -U dispatch -c '\d jobs'` shows every column and the unique constraint. Try `make migrate-down` then `make migrate` again: both must work.

6. Commit: `git add . && git commit -m "Project skeleton and initial schema"`.

### Week 1, Day 2: config, database pool, store, API keys

1. `go get github.com/jackc/pgx/v5 github.com/go-chi/chi/v5`
2. Create `internal/config/config.go`:

```go
package config

import (
    "os"
    "strconv"
    "time"
)

type Config struct {
    DatabaseURL  string
    HTTPAddr     string
    Concurrency  int
    LeaseSeconds int
    JobTimeout   time.Duration
}

// Load reads configuration from environment variables (12-factor style).
func Load() Config {
    return Config{
        DatabaseURL:  getenv("DATABASE_URL", "postgres://dispatch:dispatch@localhost:5432/dispatch?sslmode=disable"),
        HTTPAddr:     getenv("HTTP_ADDR", ":8080"),
        Concurrency:  getint("WORKER_CONCURRENCY", 10),
        LeaseSeconds: getint("LEASE_SECONDS", 30),
        JobTimeout:   time.Duration(getint("JOB_TIMEOUT_SECONDS", 60)) * time.Second,
    }
}

func getenv(key, def string) string {
    if v := os.Getenv(key); v != "" {
        return v
    }
    return def
}

func getint(key string, def int) int {
    if n, err := strconv.Atoi(os.Getenv(key)); err == nil {
        return n
    }
    return def
}
```

3. Create `internal/db/db.go`:

```go
package db

import (
    "context"
    "fmt"
    "time"

    "github.com/jackc/pgx/v5/pgxpool"
)

// Connect opens a connection pool and checks the database answers.
func Connect(ctx context.Context, url string, maxConns int32) (*pgxpool.Pool, error) {
    cfg, err := pgxpool.ParseConfig(url)
    if err != nil {
        return nil, fmt.Errorf("parse database url: %w", err)
    }
    cfg.MaxConns = maxConns
    pool, err := pgxpool.NewWithConfig(ctx, cfg)
    if err != nil {
        return nil, fmt.Errorf("create pool: %w", err)
    }
    pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
    defer cancel()
    if err := pool.Ping(pingCtx); err != nil {
        pool.Close()
        return nil, fmt.Errorf("ping database: %w", err)
    }
    return pool, nil
}
```

4. Create `internal/store/store.go`:

```go
package store

import (
    "encoding/json"
    "errors"
    "time"

    "github.com/jackc/pgx/v5/pgxpool"
)

var (
    ErrNotFound            = errors.New("not found")
    ErrIdempotencyMismatch = errors.New("idempotency key reused with a different payload")
)

type Store struct {
    pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Job is what the API returns. Fields with json:"-" are internal only.
type Job struct {
    ID          string          `json:"id"`
    Type        string          `json:"type"`
    Payload     json.RawMessage `json:"payload"`
    Status      string          `json:"status"`
    RunAt       time.Time       `json:"run_at"`
    Attempts    int             `json:"attempts"`
    MaxAttempts int             `json:"max_attempts"`
    LastError   *string         `json:"last_error,omitempty"` // pointer: can be NULL
    CreatedAt   time.Time       `json:"created_at"`
    PayloadHash []byte          `json:"-"`
}

// NewJob is the input to CreateJob.
type NewJob struct {
    APIKeyID    string
    IdemKey     string
    PayloadHash []byte
    Type        string
    Payload     json.RawMessage
    RunAt       *time.Time // nil = now
}
```

5. Create `internal/store/apikeys.go`:

```go
package store

import (
    "context"
    "crypto/rand"
    "crypto/sha256"
    "encoding/base64"
    "errors"
    "fmt"

    "github.com/jackc/pgx/v5"
)

// CreateAPIKey makes a random key, stores only its hash, and returns the key
// once. If the caller loses it, a new one must be created.
func (s *Store) CreateAPIKey(ctx context.Context, name string) (string, error) {
    raw := make([]byte, 32)
    if _, err := rand.Read(raw); err != nil {
        return "", err
    }
    key := "dk_" + base64.RawURLEncoding.EncodeToString(raw)
    sum := sha256.Sum256([]byte(key))
    if _, err := s.pool.Exec(ctx,
        `INSERT INTO api_keys (name, key_hash) VALUES ($1, $2)`, name, sum[:]); err != nil {
        return "", fmt.Errorf("insert api key: %w", err)
    }
    return key, nil
}

func (s *Store) APIKeyIDByHash(ctx context.Context, hash []byte) (string, error) {
    var id string
    err := s.pool.QueryRow(ctx,
        `SELECT id::text FROM api_keys WHERE key_hash = $1`, hash).Scan(&id)
    if errors.Is(err, pgx.ErrNoRows) {
        return "", ErrNotFound
    }
    return id, err
}
```

6. Create `cmd/keygen/main.go`: read a `-name` flag (`flag.String`), `config.Load()`, `db.Connect(ctx, cfg.DatabaseURL, 2)`, call `store.New(pool).CreateAPIKey`, and print the key. Run `make keygen`. Save the key somewhere; you'll use it with curl. Check in psql that `api_keys` has a row with a 32-byte hash and no plain key.
7. Commit. Compare `internal/store/apikeys.go` and `cmd/keygen/main.go`.

### Week 1, Days 3–4: creating and reading jobs over HTTP

1. Create `internal/store/jobs.go` with `CreateJob` from "Idempotent job creation", plus:
   - `getByIdemKey(ctx, apiKeyID, idemKey)`: `SELECT ... FROM jobs WHERE api_key_id = $1 AND idempotency_key = $2`.
   - `GetJob(ctx, apiKeyID, id)`: `SELECT ... WHERE id = $1 AND api_key_id = $2`; return `ErrNotFound` on `pgx.ErrNoRows`. Filtering by `api_key_id` stops clients reading each other's jobs. Select the same columns in all three so one scan helper (`scanJob`) can fill a `Job`.
2. Create `internal/api/respond.go`:

```go
package api

import (
    "encoding/json"
    "net/http"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
    w.Header().Set("Content-Type", "application/json")
    w.WriteHeader(status)
    _ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
    writeJSON(w, status, map[string]string{"error": msg})
}
```

3. Create `internal/api/middleware.go` with the `Auth` middleware from "API keys", plus these helpers:

```go
type apiKeyCtxKey struct{} // private type: no other package can collide with it

func apiKeyFrom(ctx context.Context) string {
    id, _ := ctx.Value(apiKeyCtxKey{}).(string)
    return id
}

// logRequests writes one structured log line per request, with its request ID.
func logRequests(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        start := time.Now()
        ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor) // captures the status code
        next.ServeHTTP(ww, r)
        slog.Info("request",
            "request_id", middleware.GetReqID(r.Context()),
            "method", r.Method, "path", r.URL.Path,
            "status", ww.Status(), "duration_ms", time.Since(start).Milliseconds())
    })
}
```

(`middleware` here is `github.com/go-chi/chi/v5/middleware`.)

4. Create `internal/api/jobs.go` with the `CreateJob` handler from "The HTTP handler" and a `GetJob` handler: read `chi.URLParam(r, "id")`, call `h.store.GetJob(r.Context(), apiKeyFrom(r.Context()), id)`, and return 404 for `ErrNotFound`. Treat an ID that isn't a valid UUID as 404 too (Postgres rejects it with an error otherwise): `go get github.com/google/uuid` and check `uuid.Parse(id)` first.
5. Create `internal/api/server.go`:

```go
package api

import (
    "net/http"

    "github.com/go-chi/chi/v5"
    "github.com/go-chi/chi/v5/middleware"

    "github.com/<your-github-username>/dispatch/internal/store"
)

type Handler struct {
    store *store.Store
}

func NewRouter(s *store.Store) http.Handler {
    h := &Handler{store: s}
    r := chi.NewRouter()
    r.Use(middleware.RequestID) // gives every request an ID
    r.Use(middleware.Recoverer) // a panic becomes a 500, not a crashed server
    r.Use(logRequests)

    r.Group(func(r chi.Router) { // everything in here needs an API key
        r.Use(h.Auth)
        r.Post("/jobs", h.CreateJob)
        r.Get("/jobs/{id}", h.GetJob)
    })
    return r
}
```

6. Create `cmd/api/main.go`:

```go
package main

import (
    "context"
    "errors"
    "log/slog"
    "net/http"
    "os"
    "os/signal"
    "syscall"
    "time"

    "github.com/<your-github-username>/dispatch/internal/api"
    "github.com/<your-github-username>/dispatch/internal/config"
    "github.com/<your-github-username>/dispatch/internal/db"
    "github.com/<your-github-username>/dispatch/internal/store"
)

func main() {
    cfg := config.Load()
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()

    pool, err := db.Connect(ctx, cfg.DatabaseURL, 10)
    if err != nil {
        slog.Error("database", "err", err)
        os.Exit(1)
    }
    defer pool.Close()

    srv := &http.Server{
        Addr:              cfg.HTTPAddr,
        Handler:           api.NewRouter(store.New(pool)),
        ReadHeaderTimeout: 5 * time.Second, // protects against slow-client attacks
        ReadTimeout:       10 * time.Second,
        WriteTimeout:      10 * time.Second,
        IdleTimeout:       60 * time.Second,
    }
    go func() {
        slog.Info("api listening", "addr", cfg.HTTPAddr)
        if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
            slog.Error("listen", "err", err)
            stop()
        }
    }()

    <-ctx.Done() // wait for Ctrl+C or SIGTERM
    shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    _ = srv.Shutdown(shutdownCtx) // stop accepting, finish in-flight requests
    slog.Info("api stopped")
}
```

7. Try it. Run `make run-api` in one terminal, then in another (use your key):

```bash
KEY=dk_yourkeyhere
# 1) new job -> 201
curl -i -X POST localhost:8080/jobs -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: k1" -d '{"type":"echo","payload":{"msg":"hi"}}'
# 2) same again -> 200, same id
# 3) same key, different payload -> 422
curl -i -X POST localhost:8080/jobs -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: k1" -d '{"type":"echo","payload":{"msg":"bye"}}'
# 4) no key -> 401;  5) no Idempotency-Key -> 400
# 6) GET the job -> 200;  GET a random UUID -> 404
curl -i localhost:8080/jobs/<id> -H "Authorization: Bearer $KEY"
```

Each of those must give the status in the comment. Commit. Compare `internal/store/jobs.go` and `internal/api/`.

### Week 1, Days 5–6: tests with real Postgres

1. `go get github.com/testcontainers/testcontainers-go/modules/postgres`
2. Create `internal/testutil/postgres.go` with `func StartPostgres(t *testing.T) *pgxpool.Pool`:

```go
package testutil

import (
    "context"
    "os"
    "path/filepath"
    "runtime"
    "sort"
    "testing"

    "github.com/jackc/pgx/v5/pgxpool"
    "github.com/testcontainers/testcontainers-go/modules/postgres"

    "github.com/<your-github-username>/dispatch/internal/db"
)

// StartPostgres starts a throwaway Postgres in Docker, applies every
// migrations/*.up.sql file in order, and removes the container when the test ends.
func StartPostgres(t *testing.T) *pgxpool.Pool {
    t.Helper()
    ctx := context.Background()
    ctr, err := postgres.Run(ctx, "postgres:16",
        postgres.WithDatabase("dispatch"),
        postgres.WithUsername("dispatch"),
        postgres.WithPassword("dispatch"),
        postgres.BasicWaitStrategies(),
    )
    if err != nil {
        t.Fatalf("start postgres: %v", err)
    }
    t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })

    url, err := ctr.ConnectionString(ctx, "sslmode=disable")
    if err != nil {
        t.Fatal(err)
    }
    pool, err := db.Connect(ctx, url, 20)
    if err != nil {
        t.Fatal(err)
    }
    t.Cleanup(pool.Close)

    // Find the migrations folder relative to THIS file, wherever the test runs from.
    _, here, _, _ := runtime.Caller(0)
    dir := filepath.Join(filepath.Dir(here), "..", "..", "migrations")
    files, _ := filepath.Glob(filepath.Join(dir, "*.up.sql"))
    sort.Strings(files) // 001_, 002_, ... in order
    for _, f := range files {
        sql, err := os.ReadFile(f)
        if err != nil {
            t.Fatal(err)
        }
        if _, err := pool.Exec(ctx, string(sql)); err != nil {
            t.Fatalf("migration %s: %v", filepath.Base(f), err)
        }
    }
    return pool
}
```

3. Create `internal/api/jobs_test.go`. Add a helper `newTestServer(t)` that calls `testutil.StartPostgres(t)`, creates a key with `CreateAPIKey`, and wraps `NewRouter(store.New(pool))` in `httptest.NewServer`. Then write:
   - `TestIdempotentCreate_50Concurrent` (the "Done when" test in Week 1), also checking `SELECT count(*) FROM jobs` is exactly 1.
   - `TestCreateJob_Statuses`: one sub-test each (`t.Run`) for 201, 200, 422, 400 (no header), 401 (bad key), 413 (2 MB body).
   - `TestGetJob_OtherKeyIs404`: a job created with key A is 404 for key B.
4. Run `make test` (Docker must be running). The first run downloads the Postgres image and is slow.
5. Create `queries/failure_rate.sql` with the query from "SQL practice", and a test in `internal/store/queries_test.go` that inserts a few `job_attempts` rows (2 failed, 2 succeeded for one type) and checks it returns 50.0.

### Week 1, Day 7: teach-back and compare

1. Write all 8 Week 1 answers in `NOTES.md` without looking.
2. Compare with "Interview answers" and fix the gaps.
3. Now compare your whole project with `dispatch-reference/week1/`, file by file. Run the reference tests against your code by copying `internal/api/jobs_test.go` from the reference into your project (adjust the import path to your module name). Any failure is a bug to fix in your code.
4. Commit and tag: `git tag week1`.

### Week 2, Days 1–2: the claim query and the index

1. Create `migrations/002_queue_index.up.sql` with the partial index from "The partial index", and `002_queue_index.down.sql` with `DROP INDEX IF EXISTS jobs_queued_idx;`. Run `make migrate`.
2. Create `internal/store/claim.go`:
   - `var ErrNoJob = errors.New("no job available")`
   - Add `LockedBy string` and `LeaseExpiresAt time.Time` (both `json:"-"`) to `Job` in `store.go`.
   - `func (s *Store) ClaimJob(ctx context.Context, workerID string, leaseSeconds int) (*Job, error)` running the SQL from "The claim query". Return `ErrNoJob` on `pgx.ErrNoRows`.
3. Create `scripts/explain.sql`: insert 100,000 succeeded jobs and 100 queued ones with `generate_series` (you'll need an api\_keys row first), run `ANALYZE jobs;`, then the `EXPLAIN ANALYZE` from Week 2. Run it with `docker compose exec -T postgres psql -U dispatch < scripts/explain.sql` and check for `Index Scan using jobs_queued_idx`. Paste the plan into `NOTES.md`.
4. Create `internal/store/lifecycle.go` with simple first versions (fencing comes in Week 3; keep these names and arguments so Week 3 only changes the SQL):
   - `Complete(ctx, job *Job, workerID string) error`: `UPDATE jobs SET status='succeeded', locked_by=NULL, lease_expires_at=NULL, updated_at=now() WHERE id=$1`.
   - `Fail(ctx, job *Job, workerID string, cause error, delay time.Duration) error`: back to `queued` with `run_at = now() + delay`, or `dead` when `attempts >= max_attempts`; save `cause.Error()` in `last_error`.

### Week 2, Days 3–5: the worker

1. Create `internal/worker/handlers.go`:

```go
package worker

import (
    "context"
    "encoding/json"
    "errors"
    "math/rand/v2"
    "time"
)

// HandlerFunc runs one job. It must respect ctx (stop when it's cancelled).
type HandlerFunc func(ctx context.Context, payload json.RawMessage) error

// DemoHandlers are used for testing and the load test.
func DemoHandlers() map[string]HandlerFunc {
    return map[string]HandlerFunc{
        "echo": func(ctx context.Context, p json.RawMessage) error { return nil },
        "sleep": func(ctx context.Context, p json.RawMessage) error {
            var in struct{ Ms int `json:"ms"` }
            _ = json.Unmarshal(p, &in)
            select {
            case <-time.After(time.Duration(in.Ms) * time.Millisecond):
                return nil
            case <-ctx.Done():
                return ctx.Err()
            }
        },
        "fail_sometimes": func(ctx context.Context, p json.RawMessage) error {
            if rand.IntN(2) == 0 {
                return errors.New("random failure")
            }
            return nil
        },
    }
}
```

2. Create `internal/worker/backoff.go` with `pollBackoff` and `sleep` from "Polling with backoff and jitter".
3. Create `internal/worker/worker.go` with the `Worker` struct, `Run`, `loop` and `execute` from "The worker pool code", plus a constructor:

```go
type Config struct {
    ID           string        // unique per process, e.g. hostname-<random>
    Concurrency  int
    LeaseSeconds int
    JobTimeout   time.Duration
}

func New(cfg Config, s *store.Store, handlers map[string]HandlerFunc) *Worker { ... }
```

4. Create `cmd/worker/main.go`: `config.Load()`, `db.Connect` (pool size about `Concurrency + 5`), a worker ID from `os.Hostname()` plus a short random suffix, `signal.NotifyContext`, then `worker.New(...).Run(ctx)`.
5. Try it: `make run-api` in terminal 1; `make run-worker` in terminals 2, 3 and 4. Enqueue 200 jobs in a loop:

```bash
for i in $(seq 1 200); do
  curl -s -X POST localhost:8080/jobs -H "Authorization: Bearer $KEY" \
    -H "Idempotency-Key: load-$i" -d '{"type":"sleep","payload":{"ms":200}}' > /dev/null
done
```

Watch the three workers share the work. Check: `SELECT status, count(*) FROM jobs GROUP BY status;`.

### Week 2, Days 6–7: the exactly-once test

1. Create `internal/worker/worker_test.go` with `TestExactlyOnce_1000Jobs_3Workers` (the "Done when" test in Week 2): create an `executions(job_id uuid)` table in the test, register a handler that inserts its job ID there, insert 1,000 jobs directly with SQL, start 3 `Worker`s in goroutines with a cancellable context, poll until no job is `queued` or `running`, cancel, and assert the two queries. Give the jobs' `job_id` in the payload so the handler knows it.
2. `make test`, then write the 7 Week 2 answers, compare with `dispatch-reference/week2/`, commit, `git tag week2`.

### Week 3, Days 1–2: attempts history, fencing and the zombie test

1. Change `ClaimJob` so it also inserts the `job_attempts` row (attempt number, worker ID, `started_at`) **in the same statement or transaction** as the claim. A CTE does it in one statement: `WITH claimed AS (UPDATE ... RETURNING ...) INSERT INTO job_attempts (job_id, attempt, worker_id) SELECT id, attempts, locked_by FROM claimed RETURNING ...`. Or use `pgx.BeginFunc` with two statements.
2. Rewrite `internal/store/lifecycle.go` with the fenced versions from Week 3:
   - `var ErrLostOwnership = errors.New("lost ownership of job")`
   - `Complete`, `Fail` with the fencing `WHERE` and the `RowsAffected() == 0` check. Each also updates its `job_attempts` row (`finished_at`, `outcome`, `error`) in the same transaction.
   - `Release(ctx, job, workerID)`: fenced, back to `queued` with `run_at = now()`, for shutdown.
   - `ExtendLease(ctx, jobID, workerID string, attempts, leaseSeconds int) (bool, error)`: the fenced heartbeat UPDATE; `true` if one row was updated.
   - `ReapExpired(ctx) (int, error)`: the reaper SQL; also marks the open `job_attempts` rows of those jobs as `lost`. Returns how many jobs it rescued.
   - `Replay(ctx, apiKeyID, jobID string) (*Job, error)`: `WHERE id = $1 AND api_key_id = $2 AND status = 'dead'`; return `ErrNotFound` or a new `ErrNotDead` so the handler can choose 404 or 409.
3. Create `internal/store/lifecycle_test.go` with the **zombie test** from Week 3's "Done when" tests. Also test: `Fail` sets a future `run_at`; `Fail` on the last attempt sets `dead`; `Replay` on a non-dead job returns `ErrNotDead`.

### Week 3, Days 3–4: heartbeat, reaper, retries

1. Add `retryDelay` (from "Retries, exponential backoff and jitter") to `internal/worker/backoff.go`.
2. Create `internal/worker/errors.go`:

```go
package worker

import "errors"

// PermanentError marks a failure that retrying can't fix (bad payload, HTTP 400).
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent wraps err so the worker sends the job straight to dead.
func Permanent(err error) error { return &PermanentError{Err: err} }

func isPermanent(err error) bool {
    var p *PermanentError
    return errors.As(err, &p)
}
```

Add `Kill(ctx, job *Job, workerID string, cause error) error` to `lifecycle.go`: the same fenced update as `Fail`, but it always sets `dead`. In `execute`, call `Kill` when `isPermanent(err)` is true, otherwise `Fail`.

3. Create `internal/worker/heartbeat.go` with `heartbeat` from "Leases and heartbeats".
4. Create `internal/worker/reaper.go`: a loop that calls `store.ReapExpired` every 5 seconds until its context ends, logging how many jobs it rescued. Start it from `Run` as one extra goroutine.
5. Update `execute` in `worker.go` to the version in "Putting it together: one job's execution".
6. Try it: start 2 workers, enqueue a `sleep` job of 60,000 ms, and kill the worker running it with Ctrl+C twice or by closing its terminal. Within about 35 seconds, the other worker logs that the reaper rescued it and runs it.

### Week 3, Days 5–6: graceful shutdown, replay, crash tests

1. Change `Run` to take two contexts, `Run(stopCtx, jobsCtx context.Context)`: claim loops stop when `stopCtx` ends; `execute` uses `jobsCtx`. Update `cmd/worker/main.go` to the shutdown code from "Graceful shutdown on SIGTERM".
2. Add the `Replay` handler in `internal/api/jobs.go` and the route `r.Post("/jobs/{id}/replay", h.Replay)` in `server.go`: 200 with the job, 404, or 409.
3. Create `internal/worker/crash_test.go` with the **kill -9** and **SIGTERM** tests. Build the binary inside the test with `exec.Command("go", "build", "-o", bin, "../../cmd/worker")`, then start it with `exec.Command(bin)` and `cmd.Env` pointing `DATABASE_URL` at the test database and `LEASE_SECONDS=3`. `cmd.Process.Kill()` sends SIGKILL; `cmd.Process.Signal(syscall.SIGTERM)` sends SIGTERM. (These two tests need Linux or macOS signals; on Windows, run them in WSL.)
4. `make test` must pass under `-race`.

### Week 3, Day 7: design note, teach-back, compare

1. Write `docs/design-at-least-once.md` in your own words (about one page).
2. Write the 8 Week 3 answers in `NOTES.md`, then compare with "Interview answers".
3. Compare with `dispatch-reference/week3/`, especially `internal/store/lifecycle.go` and `internal/worker/worker.go`. Copy the reference's `lifecycle_test.go` and `crash_test.go` into your project and make them pass.
4. Commit, `git tag week3`.

### Week 4, Days 1–2: signing and the SSRF guard

1. Create `internal/webhook/sign.go` with `Sign(secret []byte, ts int64, body []byte) string` and `Verify(secret []byte, tsHeader, sigHeader string, body []byte) bool` from "Signing webhooks with HMAC" (exported names, capital letters, because the receiver uses them too).
2. Create `internal/webhook/sign_test.go`: valid signature passes; changed body fails; changed timestamp fails; a 10-minute-old timestamp fails.
3. Create `internal/webhook/ssrf.go` with `func SafeClient(allowPrivate bool) *http.Client`, using the dialer from "SSRF" (skip the IP check when `allowPrivate` is true), a 10s timeout, and `CheckRedirect` returning `http.ErrUseLastResponse` so redirects aren't followed.
4. Create `internal/webhook/ssrf_test.go`: a table test over IPs that must be blocked (`127.0.0.1`, `10.1.2.3`, `172.16.0.1`, `192.168.1.1`, `169.254.169.254`, `::1`, `fc00::1`, `::ffff:127.0.0.1`, `0.0.0.0`) and allowed (`93.184.216.34`, `2606:4700::1111`). Put the check in its own function `blockedIP(ip netip.Addr) bool` so it's easy to test without the network.

### Week 4, Days 3–4: the webhook job and the receiver

1. Record per-attempt details. Add to `internal/store/store.go`:

```go
// AttemptResult holds extra details a handler can report for job_attempts.
type AttemptResult struct {
    HTTPStatus *int
    LatencyMs  *int
}
```

`Complete`, `Fail` and `Kill` get a last parameter `res *AttemptResult` and save it on the attempt row (NULL when `res` is nil).

2. Create `internal/worker/result.go` so handlers can report results without changing `HandlerFunc`:

```go
package worker

import (
    "context"

    "github.com/<your-github-username>/dispatch/internal/store"
)

type resultKey struct{}

// execute puts an empty result in ctx; a handler may fill it in.
func withResult(ctx context.Context, r *store.AttemptResult) context.Context {
    return context.WithValue(ctx, resultKey{}, r)
}

// ResultFrom is called by handlers (e.g. webhook) to report details.
func ResultFrom(ctx context.Context) *store.AttemptResult {
    r, _ := ctx.Value(resultKey{}).(*store.AttemptResult)
    return r
}
```

3. Create `internal/webhook/handler.go` with `func NewHandler(client *http.Client, secret []byte) worker.HandlerFunc`. The payload is `{"url": "...", "body": {...}}`. It: checks the scheme is http or https (else `worker.Permanent`); signs the body; sends the POST with the three headers and `http.NewRequestWithContext(ctx, ...)`; reads at most 64 KB of the response with `io.LimitReader`; fills `worker.ResultFrom(ctx)` with status and latency; returns nil for 2xx, a normal error for 5xx/429/network errors, and `worker.Permanent(...)` for other 4xx. For `X-Dispatch-Event-Id`, add `withJobID(ctx, id)` and `JobIDFrom(ctx) string` to `result.go` the same way, set it in `execute`, and read it in the handler.
4. Register it in `cmd/worker/main.go`: `handlers["webhook"] = webhook.NewHandler(webhook.SafeClient(allowPrivate), []byte(os.Getenv("WEBHOOK_SECRET")))`, where `allowPrivate` comes from `ALLOW_PRIVATE_WEBHOOKS=true` (default false).
5. Create `cmd/receiver/main.go`: an HTTP server on `:9000` with `POST /hook` that reads the raw body, calls `webhook.Verify`, logs "valid" or "rejected", and answers 200 or 401.
6. Try it: run the receiver, a worker with `ALLOW_PRIVATE_WEBHOOKS=true`, and enqueue `{"type":"webhook","payload":{"url":"http://localhost:9000/hook","body":{"hello":"world"}}}`. The receiver should log "valid". Then restart the worker without that variable: the job must fail with the SSRF error in `last_error`.

### Week 4, Day 5: health checks and Docker

1. Add `func (s *Store) Ping(ctx context.Context) error` and, in `server.go`, outside the auth group: `r.Get("/healthz", ...)` that always returns 200, and `r.Get("/readyz", ...)` that pings with a 2-second timeout and returns 200 or 503.
2. Create the `Dockerfile` from "Docker and configuration" and extend the build line to all binaries: `api`, `worker`, `receiver`, `keygen`, `loadtest`.
3. Replace `docker-compose.yml` with the full stack:

```yaml
services:
  postgres:
    image: postgres:16
    environment: { POSTGRES_USER: dispatch, POSTGRES_PASSWORD: dispatch, POSTGRES_DB: dispatch }
    ports: ["5432:5432"]
    volumes: [pgdata:/var/lib/postgresql/data]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U dispatch"]
      interval: 2s
      retries: 30
  migrate:
    image: migrate/migrate:v4.17.1
    volumes: [./migrations:/migrations]
    command: ["-path", "/migrations", "-database", "postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable", "up"]
    depends_on: { postgres: { condition: service_healthy } }
  api:
    build: .
    entrypoint: ["/app/api"]
    environment:
      DATABASE_URL: postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable
    ports: ["8080:8080"]
    depends_on: { migrate: { condition: service_completed_successfully } }
  worker:
    build: .
    entrypoint: ["/app/worker"]
    environment:
      DATABASE_URL: postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable
      WEBHOOK_SECRET: dev-secret
      ALLOW_PRIVATE_WEBHOOKS: "true"   # local only: the receiver is on the private Docker network
    deploy: { replicas: 3 }
    stop_grace_period: 30s
    depends_on: { migrate: { condition: service_completed_successfully } }
  receiver:
    build: .
    entrypoint: ["/app/receiver"]
    environment: { WEBHOOK_SECRET: dev-secret }
volumes:
  pgdata:
```

Run `docker compose up --build`. Check: `docker compose ps` shows 3 workers, and `curl localhost:8080/readyz` returns 200. Create a key with `docker compose run --rm --entrypoint /app/keygen api -name docker`.

### Week 4, Days 6–7: load test, chaos test, pprof

1. Create `cmd/loadtest/main.go` with flags `-api`, `-key`, `-n` (default 10000), `-c` (concurrent clients, default 50) and `-db` (database URL). It enqueues `-n` `echo` jobs over HTTP using `-c` goroutines, then polls the database until none are `queued` or `running`, then computes from the database: throughput = n / (last `finished_at` − first `created_at`), and p50/p95/p99 of (`finished_at` of the successful attempt − job `created_at`), by sorting the durations in Go.
2. Create `scripts/chaos.sh`: while the load test runs, every 3 seconds pick a random worker container (`docker compose ps -q worker | shuf -n 1`), `docker kill` it, then `docker compose up -d --scale worker=3` to replace it; count the kills. At the end, run SQL that checks every job is `succeeded`, and count jobs with more than one attempt.
3. Add pprof to `cmd/worker/main.go`: if `PPROF_ADDR` is set (e.g. `localhost:6060`), `go http.ListenAndServe(addr, nil)` with `import _ "net/http/pprof"`. Run the load test, take a 30s CPU profile, find the biggest cost, improve it (batch claiming is the likely one), and record before/after numbers.

### Week 4, Days 8–9: README and mock interviews

1. Write `README.md`: what Dispatch is, the architecture diagram (a Mermaid `flowchart` block renders on GitHub), setup with `docker compose up`, how to run tests/load/chaos, a benchmark table with your machine specs, tradeoffs, scaling 10x, and what you'd change.
2. Compare with `dispatch-reference/week4/`, copy its tests into your project and make them pass, commit, `git tag week4`. Push to GitHub.
3. Mock interviews (see "Presenting the project").

### Extensions: files for each

Each extension starts from your finished Week 4 code. Compare each with `dispatch-reference/extN/`.

| Ext | New or changed files | Check |
| --- | --- | --- |
| 1 Priorities | `migrations/003_priorities.up.sql` (+ down); `store/claim.go` (queue filter, order); `config/config.go` (`WORKER_QUEUES`); `worker/worker.go` (one pool per queue) | Test: `low` keeps progressing while `critical` is flooded |
| 2 LISTEN/NOTIFY | `store/jobs.go` (`NOTIFY` in the insert transaction); new `worker/listener.go`; `worker/worker.go` (wake channel) | Enqueue-to-start p50 before/after, in the README |
| 3 Cron | `migrations/004_schedules.up.sql`; new `store/schedules.go`, `worker/scheduler.go`, `api/schedules.go` (create, list, delete) | Test: 3 schedulers, one job per slot |
| 4 Circuit breaker | new `webhook/breaker.go` (+ `breaker_test.go`); `webhook/handler.go` checks it per host | Unit tests for each state change, under `-race` |
| 5 Metrics | new `internal/metrics/metrics.go`; `worker/worker.go` records them; `deploy/prometheus.yml`, `deploy/grafana/` dashboard; compose adds prometheus and grafana | Dashboard shows throughput, failure rate, p95, lag |
| 6 Workflows | `migrations/005_workflows.up.sql`; new `internal/workflow/dag.go` (+ test), `store/workflows.go`, `api/workflows.go`; `store/lifecycle.go` (advance inside `Complete`) | Diamond test, cycle 422, 100 concurrent runs |
| 7 Rate limiting | `migrations/006_rate_limits.up.sql`; new `store/ratelimit.go`; `api/middleware.go` (`RateLimit` after `Auth`) | Burst gets 429 + `Retry-After`, then recovers |
| 8 Dashboard | `api/jobs.go` (list with cursor, stats); new `dashboard/` (Vite + React + TypeScript) | Replay button moves a dead job to queued |

## The big picture

Dispatch is a service that runs slow or unreliable work in the background, so that the app which asked for the work can reply to its user immediately. Everything in this project exists to make sure that work runs, even when machines crash.

### Why companies need a job queue

Imagine a user signs up on a website. The site must save the user, send a welcome email, resize their profile photo and notify a CRM. If the HTTP request does all of that, the user waits 5 seconds, and if the email server is down, the whole signup fails.

With a job queue, the request saves the user, adds three jobs ("send email", "resize photo", "notify CRM") to the queue, and replies in 50 ms. Separate **worker** processes pick up those jobs and run them. If the email server is down, the email job is **retried** later. The user never notices.

Real examples: Sidekiq (Ruby), Celery (Python), BullMQ (Node), and in Go, River (which also uses Postgres, like Dispatch). Stripe, Shopify and GitHub run millions of background jobs a day.

### The parts of Dispatch

| Part | What it does |
| --- | --- |
| **API server** (`cmd/api`) | Receives `POST /jobs` from client apps, checks the API key, saves the job in Postgres, returns the job ID |
| **PostgreSQL** | The single source of truth. Holds every job, its state, its attempts, and API keys |
| **Workers** (`cmd/worker`, you run 3 copies) | Each one repeatedly claims a job from Postgres, runs it, and records the result |
| **Heartbeat** (inside each worker) | While a job runs, tells Postgres "I'm still alive and working on this" |
| **Reaper** (inside workers) | Finds jobs whose worker died and puts them back in the queue |
| **Webhook receiver** (`cmd/receiver`, Week 4) | A test server that receives signed webhooks and verifies them |

&#91;embedded content: Dispatch architecture · 5 parts\]

The key design choice: **Postgres is the queue.** There is no Redis or Kafka. Workers don't talk to each other; they coordinate only through rows and locks in the database. That makes the system simpler and safer (one place holds the truth), at the cost of some maximum throughput. You will be asked about this tradeoff in interviews (see Week 4 and the interview section).

### The data model

Three tables hold everything.

**`jobs`** — one row per job:

| Column | Meaning |
| --- | --- |
| `id` | Unique job ID |
| `api_key_id` | Which client created it |
| `idempotency_key`, `payload_hash` | Stop the same job being created twice (Week 1) |
| `type`, `payload` | What to do (`"webhook"`) and its data (JSON) |
| `status` | `queued`, `running`, `succeeded`, `failed`, or `dead` |
| `run_at` | Earliest time it may run (used for delays and retry backoff) |
| `attempts`, `max_attempts` | How many times it has been tried, and the limit |
| `locked_by`, `lease_expires_at` | Which worker owns it right now, and until when (Week 3) |
| `last_error` | Error text from the last failure |
| `created_at`, `updated_at` | Timestamps |

**`job_attempts`** — one row per try of a job: when it started and ended, which worker ran it, whether it succeeded, the error, and for webhooks the HTTP status code and latency. This is your audit log.

**`api_keys`** — one row per client: a name and the **SHA-256 hash** of the key (never the key itself).

### The life of a job

Every job moves through a small set of states. Learn this cycle by heart; almost every interview question about the project is about one of its arrows.

&#91;embedded content: job lifecycle · 4 states, 6 transitions\]

1. A client calls `POST /jobs`. The job is saved as **`queued`** with `run_at = now()`.
2. A worker **claims** it: status becomes **`running`**, `attempts` goes up by 1, `locked_by` = the worker's ID, and `lease_expires_at` = now + 30 seconds.
3. While running, the worker's **heartbeat** pushes `lease_expires_at` forward every 10 seconds.
4. The handler finishes:
   - Success → **`succeeded`**. Done forever.
   - Failure, attempts left → back to **`queued`** with `run_at` in the future (backoff).
   - Failure, no attempts left → **`dead`**. A human can **replay** it, which moves it back to `queued`.
5. If the worker crashes, the heartbeat stops, the lease expires, and the **reaper** moves the job back to `queued` so another worker can run it.

## Prelude: the Go you need (2 days)

You only need a small part of Go for this project, but you need it well: concurrency (goroutines, channels, `context`) is where Go interviews dig deepest. Learn each idea below, run its example, then build the worker pool exercise at the end.

| At a glance |  |
| --- | --- |
| You'll learn | Goroutines, channels, `select`, `WaitGroup`, `Mutex`, `context`, errors |
| You'll build | A 5-worker pool processing 100 jobs with timeouts and clean shutdown |
| You've won when | `go run -race .` reports nothing and no goroutine leaks |
| Interview hook | "What's a goroutine leak and how do you catch one?" |

### Slices and maps

A **slice** is a small view (pointer, length, capacity) onto a hidden array. Two slices can share the same array, so changing one can change the other.

```go
a := make([]int, 3, 10) // len 3, room for 10
b := append(a, 99)      // fits in capacity: b shares a's array
b[0] = 7
fmt.Println(a[0])        // 7 — surprise! a and b share memory
```

Rule: if you need an independent copy, use `copy()` or `slices.Clone()`.

A **map** is a hash table. Reading and writing a map from two goroutines at once without a lock is a **data race** and Go may crash with `fatal error: concurrent map writes`. Protect shared maps with a `sync.Mutex`, or keep the map owned by one goroutine. Dispatch's handler registry is a map that is written once at startup and only read after, which is safe.

### Structs, pointers and methods

```go
type Worker struct {
    ID   string
    pool *pgxpool.Pool
}

// Pointer receiver: the method works on the real Worker, not a copy.
func (w *Worker) Run(ctx context.Context) error { ... }
```

Use pointer receivers when the method changes the struct or the struct is big or holds things like a pool or a mutex (a mutex must never be copied).

### Interfaces

An interface is a list of methods. Any type that has those methods satisfies it automatically; there is no `implements` keyword.

```go
type Store interface {
    ClaimJob(ctx context.Context, workerID string) (*Job, error)
}
```

The worker depends on `Store`, not on Postgres directly. In tests you can pass a fake store. Keep interfaces small and define them where they are used.

### Errors as values

Go has no exceptions. Functions return an `error` as the last value, and you check it every time.

```go
var ErrNotFound = errors.New("job not found")

func (s *Store) GetJob(ctx context.Context, id string) (*Job, error) {
    err := s.pool.QueryRow(ctx, q, id).Scan(...)
    if errors.Is(err, pgx.ErrNoRows) {
        return nil, ErrNotFound
    }
    if err != nil {
        // %w wraps the original error so callers can still inspect it
        return nil, fmt.Errorf("get job %s: %w", id, err)
    }
    ...
}

// In the HTTP handler:
if errors.Is(err, store.ErrNotFound) { /* 404 */ }
```

- `fmt.Errorf("...: %w", err)` adds context but keeps the original error inside.
- `errors.Is(err, target)` checks if `target` is anywhere in the chain.
- `errors.As(err, &pgErr)` pulls out a specific error type, for example a `*pgconn.PgError` to read the Postgres error code `23505` (unique violation).

### Goroutines

A goroutine is a function running concurrently, started with `go`. It is very cheap (starts with about 2 KB of stack, versus about 1 MB for an OS thread), and the Go runtime schedules thousands of goroutines onto a few OS threads.

```go
go func() {
    sendEmail(user)
}()
```

The danger is the **goroutine leak**: a goroutine that never ends because it waits forever on a channel nobody will write to, or a lock nobody will release. Leaked goroutines hold memory and connections forever. You detect leaks by watching `runtime.NumGoroutine()` grow over time, by checking `/debug/pprof/goroutine`, or in tests with `go.uber.org/goleak`. You prevent them by always giving every goroutine a way to stop: a `ctx.Done()` case, or a channel that gets closed.

### Channels and select

A channel is a pipe between goroutines.

- **Unbuffered** `make(chan Job)`: a send waits until someone receives. It is a handoff.
- **Buffered** `make(chan Job, 10)`: a send only waits when 10 items are already waiting. It is a small queue.
- **Closing** `close(ch)` means "no more values". Receivers get the remaining values, then `for job := range ch` ends. Only the sender closes, and only once. Sending on a closed channel panics.

`select` waits on several channel operations at once and runs whichever is ready first:

```go
select {
case job := <-jobs:
    process(job)
case <-ctx.Done():
    return ctx.Err() // someone cancelled us: stop
case <-time.After(2 * time.Second):
    // nothing arrived in 2 seconds
}
```

### WaitGroup and Mutex

`sync.WaitGroup` waits for a group of goroutines to finish. Call `wg.Add(1)` before starting each one, `defer wg.Done()` inside it, and `wg.Wait()` to block until all are done. In Go 1.25+ you can use `wg.Go(func(){...})`, which does Add and Done for you.

`sync.Mutex` lets only one goroutine at a time run a piece of code: `mu.Lock(); defer mu.Unlock()`.

### Data races

A **data race** happens when two goroutines touch the same memory at the same time and at least one of them writes, with nothing (lock or channel) ordering them. The result is unpredictable and the bug may show up once in a thousand runs. Always run tests with `go test -race ./...`: the race detector watches memory accesses while the program runs and reports races with the exact lines.

```go
count := 0
for i := 0; i < 1000; i++ {
    go func() { count++ }() // RACE: many goroutines write count
}
// Fix: protect with a mutex, or use atomic.Int64, or collect results via a channel.
```

### context

`context.Context` carries a **cancellation signal** and a **deadline** through your program. Every function that does I/O (database, HTTP) takes `ctx` as its first argument.

```go
ctx, cancel := context.WithTimeout(parent, 5*time.Second)
defer cancel() // always call cancel, or the timer leaks

err := handler(ctx, job) // the handler must respect ctx
```

When the timeout passes or the parent is cancelled, `ctx.Done()` closes and `ctx.Err()` returns `context.DeadlineExceeded` or `context.Canceled`. pgx and `net/http` watch `ctx`: a blocked query or request is cancelled when `ctx` ends. Cancellation flows downward: cancelling a parent cancels all children.

`signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)` gives you a context that is cancelled when you press Ctrl+C or the process is asked to stop. That is how graceful shutdown starts.

### Exercise: the worker pool

**Task:** 5 workers process 100 jobs. Each job sleeps a random time, with a 1-second timeout per job. Ctrl+C stops everything cleanly. It must pass `go run -race .`.

**Hints:**

1. A buffered channel of jobs, filled by one producer goroutine that closes it at the end.
2. Each worker does `for job := range jobs { ... }`.
3. Each job gets `context.WithTimeout(ctx, time.Second)`, and the job function uses `select` on `time.After(d)` and `ctx.Done()`.
4. A `WaitGroup` waits for all 5 workers. Results go into a results channel, or into counters protected by a mutex.

**Reference solution** (try first!):

```go
package main

import (
    "context"
    "fmt"
    "math/rand/v2"
    "os"
    "os/signal"
    "sync"
    "syscall"
    "time"
)

func doJob(ctx context.Context, id int) error {
    d := time.Duration(rand.IntN(1500)) * time.Millisecond
    select {
    case <-time.After(d): // the "work"
        return nil
    case <-ctx.Done(): // timed out or cancelled
        return fmt.Errorf("job %d: %w", id, ctx.Err())
    }
}

func main() {
    // Cancelled on Ctrl+C or SIGTERM.
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()

    jobs := make(chan int, 10)

    // Producer: sends 100 jobs, then closes the channel.
    go func() {
        defer close(jobs)
        for i := 1; i <= 100; i++ {
            select {
            case jobs <- i:
            case <-ctx.Done(): // stop producing on shutdown
                return
            }
        }
    }()

    var wg sync.WaitGroup
    var mu sync.Mutex
    ok, failed := 0, 0

    for w := 1; w <= 5; w++ {
        wg.Add(1)
        go func(w int) {
            defer wg.Done()
            for id := range jobs { // ends when jobs is closed and empty
                jctx, cancel := context.WithTimeout(ctx, time.Second)
                err := doJob(jctx, id)
                cancel()
                mu.Lock()
                if err != nil {
                    failed++
                } else {
                    ok++
                }
                mu.Unlock()
            }
        }(w)
    }

    wg.Wait()
    fmt.Printf("ok=%d failed=%d\n", ok, failed)
}
```

Why there is no leak: the producer stops on `ctx.Done()` and always closes `jobs`; workers end when `jobs` is closed; `main` waits for all workers. Every goroutine has a way out.

**Done when:** it prints a total of 100 (or fewer after Ctrl+C) and `go run -race .` reports nothing.

## Week 1: HTTP, data integrity, idempotency, auth

By the end of Week 1, a client can create a job over HTTP with an API key, and sending the same request twice (even at the exact same instant) creates only one job. The database, not your Go code, is what guarantees this.

| At a glance |  |
| --- | --- |
| You'll learn | HTTP methods and status codes, ACID, isolation, indexes, idempotency, hashing keys |
| You'll build | Migrations, API key auth, `POST /jobs` with idempotency, `GET /jobs/{id}`, real-Postgres tests |
| You've won when | 50 identical requests at once create exactly 1 job |
| Interview hook | "Two identical requests arrive at the same instant. What happens?" |

### HTTP basics you must know

| Method | Meaning | Idempotent? |
| --- | --- | --- |
| GET | Read something | Yes (and safe: changes nothing) |
| PUT | Replace a resource completely with what I send | Yes: sending it 5 times leaves the same result |
| DELETE | Remove a resource | Yes: once it's gone, deleting again changes nothing |
| POST | Create something, or trigger an action | **No**: 5 POSTs can create 5 jobs |
| PATCH | Change part of a resource | Not guaranteed ("add 1 to count" isn't) |

**Idempotent** means doing it once or many times has the same effect on the server. This matters because networks fail: a client sends `POST /jobs`, the job is created, but the response is lost. The client doesn't know if it worked, so it retries. Without protection, you now have two jobs (two emails, two charges). The fix used by Stripe and others is the **`Idempotency-Key`** header: the client generates a unique key per logical request and sends the same key on every retry. The server remembers keys and returns the original result for a repeat.

**Status codes Dispatch uses:**

| Code | When |
| --- | --- |
| 201 Created | New job created |
| 200 OK | Repeat of an earlier request (same key, same payload): return the existing job |
| 400 Bad Request | Malformed JSON, missing `Idempotency-Key` header |
| 401 Unauthorized | Missing or invalid API key |
| 404 Not Found | Job doesn't exist (or belongs to another API key: don't reveal it exists) |
| 409 Conflict | The request clashes with current state (e.g. replaying a job that isn't dead) |
| 413 Payload Too Large | Body bigger than the limit |
| 422 Unprocessable Entity | Valid JSON but breaks a rule, like reusing an idempotency key with a different payload |

### Databases: ACID, transactions, isolation

A **transaction** groups SQL statements so they all happen or none do. **ACID** describes what a transaction guarantees:

- **Atomicity:** all or nothing. If the process crashes halfway, nothing is applied.
- **Consistency:** the data always obeys your rules (constraints like `NOT NULL`, `UNIQUE`, `CHECK`).
- **Isolation:** concurrent transactions don't see each other's half-finished work.
- **Durability:** once committed, it survives a crash (Postgres writes it to the write-ahead log first).

**Isolation levels.** Postgres's default is **Read Committed**: each statement sees only data committed before that statement began. It prevents dirty reads (seeing uncommitted data), but allows **non-repeatable reads** (the same SELECT twice in one transaction can return different results), **lost updates** (two transactions read a value, both write, one write is lost) and **write skew**. Stronger levels are Repeatable Read and Serializable; they prevent more anomalies but can fail transactions with serialization errors that you must retry. Dispatch stays on Read Committed and uses **constraints and row locks** to stay correct.

**Indexes.** An index is a sorted structure (usually a B-tree) that lets Postgres find rows without scanning the whole table, like a book's index. They aren't free: every INSERT and UPDATE must also update every index on the table, and indexes take disk and memory. An index hurts when the table is write-heavy and the index is rarely used, or when a query returns most of the table anyway (a full scan is then faster).

**UUID or bigserial for primary keys?** `bigserial` (1, 2, 3...) is small, fast and keeps the index compact, but it reveals how many jobs exist and is guessable. Random UUIDs (v4) are unguessable and can be made anywhere without asking the database, but they're bigger and their randomness scatters index inserts, which slows big tables. **UUIDv7** (time-ordered) gives most of both benefits. Dispatch uses UUIDs (v7 if you generate them in Go with `github.com/google/uuid`, or `gen_random_uuid()` in Postgres).

### The migrations

```sql
-- migrations/001_init.up.sql
CREATE TABLE api_keys (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name       text NOT NULL,
    key_hash   bytea NOT NULL UNIQUE,       -- SHA-256 of the key, never the key
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE jobs (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    api_key_id       uuid NOT NULL REFERENCES api_keys(id),
    idempotency_key  text NOT NULL,
    payload_hash     bytea NOT NULL,
    type             text NOT NULL,
    payload          jsonb NOT NULL,
    status           text NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued','running','succeeded','failed','dead')),
    run_at           timestamptz NOT NULL DEFAULT now(),
    attempts         int NOT NULL DEFAULT 0,
    max_attempts     int NOT NULL DEFAULT 5,
    locked_by        text,
    lease_expires_at timestamptz,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    -- THE idempotency guarantee: one key per client, enforced by the database
    UNIQUE (api_key_id, idempotency_key)
);

CREATE TABLE job_attempts (
    id          bigserial PRIMARY KEY,
    job_id      uuid NOT NULL REFERENCES jobs(id),
    attempt     int NOT NULL,
    worker_id   text NOT NULL,
    started_at  timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    outcome     text CHECK (outcome IN ('succeeded','failed','lost')),
    error       text,
    http_status int,                 -- for webhooks (Week 4)
    latency_ms  int
);
```

Why each piece matters: `CHECK` stops a typo like `'sucess'` ever being saved. `REFERENCES` stops attempts pointing to jobs that don't exist. The `UNIQUE (api_key_id, idempotency_key)` is the heart of Week 1.

### Idempotent job creation

**Why "SELECT, then INSERT if not found" is broken:** two identical requests arrive at the same instant. Request A runs `SELECT ... WHERE idempotency_key = 'k1'`: nothing found. Request B runs the same SELECT a millisecond later: still nothing, because A hasn't inserted yet. Both INSERT. You now have two jobs. This is a **race condition** called check-then-act. An in-memory map with a mutex doesn't fix it either: you run several API servers, each with its own memory, and a restart forgets everything.

**The fix: let the unique constraint decide.** Postgres guarantees that only one row with that key can ever exist, across all servers and all connections.

```go
// internal/store/jobs.go
func (s *Store) CreateJob(ctx context.Context, in NewJob) (job *Job, created bool, err error) {
    // 1. Try to insert. If the key already exists, DO NOTHING (no error, no row returned).
    err = s.pool.QueryRow(ctx, `
        INSERT INTO jobs (api_key_id, idempotency_key, payload_hash, type, payload, run_at)
        VALUES ($1, $2, $3, $4, $5, COALESCE($6, now()))
        ON CONFLICT (api_key_id, idempotency_key) DO NOTHING
        RETURNING id, status, created_at`,
        in.APIKeyID, in.IdemKey, in.PayloadHash, in.Type, in.Payload, in.RunAt,
    ).Scan(&id, &status, &createdAt)

    if err == nil {
        return &Job{...}, true, nil // we created it -> 201
    }
    if !errors.Is(err, pgx.ErrNoRows) {
        return nil, false, fmt.Errorf("insert job: %w", err)
    }

    // 2. The key exists (maybe inserted a microsecond ago by a parallel request).
    //    Read the existing row and compare payload hashes.
    existing, err := s.getByIdemKey(ctx, in.APIKeyID, in.IdemKey)
    if err != nil {
        return nil, false, err
    }
    if !bytes.Equal(existing.PayloadHash, in.PayloadHash) {
        return nil, false, ErrIdempotencyMismatch // -> 422
    }
    return existing, false, nil // same request again -> 200, same job ID
}
```

**What happens when 50 identical requests arrive at once:** all 50 run the INSERT. Postgres lets exactly one insert the row. The other 49 find a conflicting row: if that first transaction hasn't committed yet, they **wait** for it, then see the conflict and do nothing. Each of the 49 then reads the row that now exists and returns its ID. Result: one row, 50 responses with the same ID.

**Why hash the payload?** So you can detect a client bug: reusing key `k1` for a *different* job. Hash the raw request body with SHA-256 and store the 32 bytes. Comparing 32 bytes is cheaper than comparing big JSON documents.

### The HTTP handler

```go
func (h *Handler) CreateJob(w http.ResponseWriter, r *http.Request) {
    idemKey := r.Header.Get("Idempotency-Key")
    if idemKey == "" || len(idemKey) > 255 {
        writeError(w, http.StatusBadRequest, "Idempotency-Key header required")
        return
    }

    // Cap the body: a 2 GB request must not exhaust memory.
    r.Body = http.MaxBytesReader(w, r.Body, 1<<20) // 1 MB
    body, err := io.ReadAll(r.Body)
    if err != nil {
        var tooBig *http.MaxBytesError
        if errors.As(err, &tooBig) {
            writeError(w, http.StatusRequestEntityTooLarge, "body too large")
            return
        }
        writeError(w, http.StatusBadRequest, "cannot read body")
        return
    }

    var req struct {
        Type    string          `json:"type"`
        Payload json.RawMessage `json:"payload"`
        RunAt   *time.Time      `json:"run_at"`
    }
    dec := json.NewDecoder(bytes.NewReader(body))
    dec.DisallowUnknownFields() // reject typos like "tpye"
    if err := dec.Decode(&req); err != nil {
        writeError(w, http.StatusBadRequest, "invalid JSON")
        return
    }
    if req.Type == "" || len(req.Payload) == 0 || req.Payload[0] != '{' {
        writeError(w, http.StatusUnprocessableEntity, "type and object payload required")
        return
    }

    sum := sha256.Sum256(body)
    job, created, err := h.store.CreateJob(r.Context(), store.NewJob{
        APIKeyID: apiKeyFrom(r.Context()), // set by the auth middleware
        IdemKey: idemKey, PayloadHash: sum[:], Type: req.Type,
        Payload: req.Payload, RunAt: req.RunAt,
    })
    switch {
    case errors.Is(err, store.ErrIdempotencyMismatch):
        writeError(w, http.StatusUnprocessableEntity, "idempotency key reused with different payload")
    case err != nil:
        slog.ErrorContext(r.Context(), "create job", "err", err)
        writeError(w, http.StatusInternalServerError, "internal error")
    case created:
        writeJSON(w, http.StatusCreated, job)
    default:
        writeJSON(w, http.StatusOK, job)
    }
}
```

Never send raw database errors to the client (they leak table names and internals); log them, return a generic 500.

### API keys: why hash them, and why SHA-256 is fine here

If your database leaks (a backup, an SQL injection), plain-text API keys would let attackers call your API as every client. So store only `SHA-256(key)`. On each request, hash the key the client sent and look up the hash.

Why is fast SHA-256 OK for API keys but **not** for passwords? Passwords are short and human-chosen, so attackers can guess billions per second from a word list; passwords need deliberately slow hashes (bcrypt, argon2) plus salt. Your API keys are 32 random bytes generated by your server: there are 2^256 possibilities, so guessing is impossible however fast the hash is. Speed matters too: the API key is checked on every request.

```go
// Generate a key (shown to the client ONCE, never stored):
raw := make([]byte, 32)
rand.Read(raw) // crypto/rand, never math/rand for secrets
key := "dk_" + base64.RawURLEncoding.EncodeToString(raw)
hash := sha256.Sum256([]byte(key)) // store hash[:] in api_keys.key_hash

// Middleware: check on every request
func (h *Handler) Auth(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
        if !ok || key == "" {
            writeError(w, http.StatusUnauthorized, "missing API key")
            return
        }
        sum := sha256.Sum256([]byte(key))
        id, err := h.store.APIKeyIDByHash(r.Context(), sum[:])
        if err != nil {
            writeError(w, http.StatusUnauthorized, "invalid API key")
            return
        }
        ctx := context.WithValue(r.Context(), apiKeyCtxKey{}, id)
        next.ServeHTTP(w, r.WithContext(ctx))
    })
}
```

The lookup is by an exact hash in an indexed `UNIQUE` column, so there is no timing leak to worry about here.

### Request IDs and structured logs

When something fails in production, you need to find every log line from that one request. Give each request an ID (reuse the client's `X-Request-ID` if sent, otherwise generate one), return it in the response header, and include it in every log line. `chi`'s `middleware.RequestID` does this; pull it out with `middleware.GetReqID(ctx)` and add it to your `slog` calls. Structured logs (`slog.Info("job created", "job_id", id, "request_id", rid)`) produce key-value pairs (or JSON with `slog.NewJSONHandler`) that tools can search, instead of free text.

### Testing with real Postgres

Use **Testcontainers** (`github.com/testcontainers/testcontainers-go/modules/postgres`): each test run starts a throwaway Postgres in Docker, runs your migrations, and removes it afterwards. Mocking the database would hide exactly the bugs you care about (constraints, locks).

**The "Done when" test** (the important part):

```go
func TestIdempotentCreate_50Concurrent(t *testing.T) {
    srv, key := newTestServer(t) // httptest server + real Postgres
    body := `{"type":"echo","payload":{"msg":"hi"}}`

    var wg sync.WaitGroup
    ids := make([]string, 50)
    for i := range 50 {
        wg.Add(1)
        go func(i int) {
            defer wg.Done()
            req, _ := http.NewRequest("POST", srv.URL+"/jobs", strings.NewReader(body))
            req.Header.Set("Authorization", "Bearer "+key)
            req.Header.Set("Idempotency-Key", "same-key")
            resp, err := http.DefaultClient.Do(req)
            if err != nil { t.Error(err); return }
            defer resp.Body.Close()
            var j struct{ ID string `json:"id"` }
            json.NewDecoder(resp.Body).Decode(&j)
            ids[i] = j.ID // each goroutine writes its own index: no race
        }(i)
    }
    wg.Wait()

    for _, id := range ids {
        if id != ids[0] { t.Fatalf("different IDs: %s vs %s", id, ids[0]) }
    }
    // and: SELECT count(*) FROM jobs must be exactly 1
}
```

### SQL practice: failure rate per job type

```sql
SELECT j.type,
       count(*) FILTER (WHERE a.outcome = 'failed') AS failed,
       count(*)                                     AS total,
       round(100.0 * count(*) FILTER (WHERE a.outcome = 'failed') / count(*), 1) AS failure_pct
FROM job_attempts a
JOIN jobs j ON j.id = a.job_id
WHERE a.started_at > now() - interval '1 hour'
  AND a.outcome IS NOT NULL
GROUP BY j.type
ORDER BY failure_pct DESC;
```

`100.0` (not `100`) forces decimal division; integer division would give 0.

### Common bugs in Week 1

- **Two jobs created under load** → you're doing SELECT-then-INSERT, or the unique constraint is missing or on the wrong columns.
- **Test passes alone, fails with `-race`** → goroutines in your test write to a shared variable (use one slice index per goroutine, or a mutex).
- **422 on every retry** → you're hashing something that changes per request (like a timestamp you added), not the raw body.
- **`ON CONFLICT` returns no row and you return 500** → `pgx.ErrNoRows` is expected there; it means "already exists", not an error.
- **Logs show the raw API key** → never log the `Authorization` header.

## Week 2: Workers, concurrency and database locking

By the end of Week 2, three separate worker processes pull jobs from the same table and every job runs exactly once, because Postgres row locks (not Go code) stop two workers from taking the same job.

| At a glance |  |
| --- | --- |
| You'll learn | Row locks, `SKIP LOCKED`, partial indexes, `EXPLAIN ANALYZE`, backpressure, connection pools |
| You'll build | The claim query, a worker pool, handler registry, polling with jitter |
| You've won when | 1,000 jobs across 3 workers each run exactly once |
| Interview hook | "How do two workers avoid taking the same job?" |

### Goroutines vs OS threads, and why the pool is bounded

Goroutines are cheap, so why not start one per job? Because the **work itself** isn't cheap. Each running job may hold a database connection, open an HTTP connection, and use memory. 10,000 goroutines all calling a webhook endpoint at once would exhaust your connection pool, overwhelm the target server and run your machine out of memory.

A **bounded worker pool** (say 10 goroutines per process) limits how much work runs at once. When all 10 are busy, the worker simply doesn't claim more jobs; they wait safely in Postgres. That is **backpressure**: a slow consumer pushes back on the producer instead of drowning. In Dispatch, the queue table absorbs bursts and workers drain it at a steady rate.

### Row locks: FOR UPDATE, SKIP LOCKED, NOWAIT

The core problem: two workers both look for a queued job at the same moment. **SELECT, then UPDATE is broken** for the same reason as Week 1's check-then-act: both SELECT the same oldest job, both UPDATE it to `running`, and the job runs twice.

Postgres row locks fix this. Inside a transaction, `SELECT ... FOR UPDATE` locks the rows it returns until the transaction ends. Variants decide what happens when a row is **already locked** by someone else:

| Clause | If the row is locked | Use it for |
| --- | --- | --- |
| `FOR UPDATE` | Wait until the other transaction finishes | You must update *this specific* row (e.g. a bank balance) and are happy to queue up |
| `FOR UPDATE NOWAIT` | Fail immediately with an error | Interactive actions where waiting is worse than an error ("someone else is editing this") |
| `FOR UPDATE SKIP LOCKED` | Pretend the row isn't there and move to the next | **Work queues**: any free job will do, so skip the busy ones |

With plain `FOR UPDATE`, all workers would line up behind the same first job (lock contention). With `SKIP LOCKED`, worker A locks job 1, worker B skips it and locks job 2, worker C takes job 3. No waiting, no duplicates.

&#91;embedded content: SKIP LOCKED · 2 workers, 3 jobs\]

### The claim query

```sql
UPDATE jobs
SET status = 'running',
    attempts = attempts + 1,
    locked_by = $1,                                  -- this worker's ID
    lease_expires_at = now() + make_interval(secs => $2),
    updated_at = now()
WHERE id = (
    SELECT id FROM jobs
    WHERE status = 'queued' AND run_at <= now()
    ORDER BY run_at
    LIMIT 1
    FOR UPDATE SKIP LOCKED                           -- the magic line
)
RETURNING id, type, payload, attempts, max_attempts;
```

Read it inside-out: the subquery finds the oldest ready job that nobody else has locked and locks it; the outer UPDATE marks it as ours. Because it is one statement, it is one transaction: there is no gap between "find" and "take". If no row comes back (`pgx.ErrNoRows`), the queue is empty.

(The `lease_expires_at` and `attempts` columns matter in Week 3. Set them now anyway.)

**Batch claiming** (an optimization for Week 4): `LIMIT 10` in the subquery and `WHERE id IN (...)` claims 10 jobs in one round trip.

### The partial index

The claim query runs constantly, so it must be fast even with millions of finished jobs in the table.

```sql
CREATE INDEX jobs_queued_idx ON jobs (run_at) WHERE status = 'queued';
```

This is a **partial index**: it only contains rows where `status = 'queued'`. Succeeded and dead jobs (the vast majority, over time) aren't in it at all. So it stays tiny, fits in memory, is cheap to maintain, and is sorted by `run_at`, exactly what `ORDER BY run_at LIMIT 1` needs.

Prove it with `EXPLAIN ANALYZE` (it actually runs the query and shows the real plan and timings):

```sql
EXPLAIN ANALYZE
SELECT id FROM jobs WHERE status = 'queued' AND run_at <= now()
ORDER BY run_at LIMIT 1 FOR UPDATE SKIP LOCKED;
```

You want to see `Index Scan using jobs_queued_idx` rather than `Seq Scan on jobs`. On a nearly empty test table, Postgres may choose a Seq Scan because scanning 10 rows is cheaper than using an index; insert \~100k rows and run `ANALYZE jobs` first to see the real plan.

### The worker pool code

```go
// internal/worker/worker.go
type HandlerFunc func(ctx context.Context, payload json.RawMessage) error

type Worker struct {
    id          string                 // e.g. hostname + random suffix
    store       *store.Store
    handlers    map[string]HandlerFunc // written at startup, read-only after: safe
    concurrency int
    jobTimeout  time.Duration
}

func (w *Worker) Run(ctx context.Context) error {
    var wg sync.WaitGroup
    for i := 0; i < w.concurrency; i++ {
        wg.Add(1)
        go func() {
            defer wg.Done()
            w.loop(ctx)
        }()
    }
    wg.Wait() // returns once every loop has seen ctx cancelled and finished its job
    return nil
}

func (w *Worker) loop(ctx context.Context) {
    idle := 0
    for ctx.Err() == nil {
        job, err := w.store.ClaimJob(ctx, w.id, leaseSeconds)
        if errors.Is(err, store.ErrNoJob) || err != nil {
            if err != nil && !errors.Is(err, store.ErrNoJob) {
                slog.Error("claim failed", "err", err)
            }
            idle++
            sleep(ctx, pollBackoff(idle)) // wait longer each empty poll
            continue
        }
        idle = 0
        w.execute(ctx, job)
    }
}

func (w *Worker) execute(ctx context.Context, job *store.Job) {
    h, ok := w.handlers[job.Type]
    if !ok {
        w.store.Fail(ctx, job, errors.New("unknown job type")) // will end up dead
        return
    }
    jctx, cancel := context.WithTimeout(ctx, w.jobTimeout)
    defer cancel()
    if err := h(jctx, job.Payload); err != nil {
        w.store.Fail(ctx, job, err)
        return
    }
    w.store.Complete(ctx, job)
}
```

### Polling with backoff and jitter

When the queue is empty, workers must not hammer Postgres with a claim query in a tight loop (that's thousands of useless queries per second). Instead, wait a little longer after each empty poll, up to a cap, and add **jitter** (randomness) so that 30 workers that started together don't all poll at the same instant.

```go
func pollBackoff(idle int) time.Duration {
    base := 50 * time.Millisecond
    d := base << min(idle, 5)      // 100ms, 200ms, ... up to 1.6s
    d = min(d, 2*time.Second)
    return d/2 + rand.N(d/2)        // jitter: a random point in [d/2, d)
}

// sleep that wakes up early if ctx is cancelled (for fast shutdown)
func sleep(ctx context.Context, d time.Duration) {
    t := time.NewTimer(d)
    defer t.Stop()
    select {
    case <-t.C:
    case <-ctx.Done():
    }
}
```

As soon as a job is found, `idle` resets to 0, so a busy queue is drained at full speed. (A real alternative is Postgres `LISTEN/NOTIFY`, which wakes workers when a job is inserted; see Week 4's scaling discussion.)

### How context cancellation reaches a blocked query

You pass `ctx` to `pool.QueryRow(ctx, ...)`. If `ctx` is cancelled while the query is running, pgx notices and sends Postgres a **cancel request** on a separate connection, and the query returns `context.Canceled`. That's why `ctx` must be passed into every database and HTTP call: without it, a shutdown or timeout can't interrupt anything.

### Connection pool sizing

`pgxpool` keeps a set of open connections and lends one to each query. Opening a Postgres connection is expensive (each one is a separate OS process on the server, using several MB of memory).

- **10 connections, 50 worker goroutines:** each goroutine only holds a connection *during* a query (the claim, the complete), not while the handler runs. So 50 goroutines can share 10 connections fine. If they all need one at the same instant, the extra goroutines **wait** in `pool.Acquire` until one is free (respecting `ctx`). If a handler holds a transaction open during slow work, the pool empties and everything stalls; so never keep a transaction open while running a job.
- **Why not 1,000 connections?** Postgres gets *slower*, not faster: 1,000 processes compete for a few CPU cores and disks, context switching and lock contention grow, and memory runs out. Postgres also has a `max_connections` limit (100 by default), shared by all your API servers and workers. A common starting point is about 2 to 4 connections per CPU core of the database server, shared by everything.

Set it in Go with `config.MaxConns = 10` on a `pgxpool.Config`, read from an environment variable.

### The "Done when" test

Enqueue 1,000 jobs whose handler records its execution (for example `INSERT INTO executions(job_id) VALUES ($1)`). Start three `Worker` instances (different IDs, sharing the database) under `go test -race`. Wait until no job is `queued` or `running`, then assert:

```sql
SELECT count(*) FROM executions;                         -- exactly 1000
SELECT job_id FROM executions GROUP BY job_id HAVING count(*) > 1;  -- zero rows
```

### Common bugs in Week 2

- **Jobs run twice** → SELECT and UPDATE in separate statements without a transaction, or you forgot `FOR UPDATE`.
- **Workers take turns instead of running in parallel** → `FOR UPDATE` without `SKIP LOCKED`, so they queue behind one lock.
- **Everything freezes under load** → the pool is exhausted: you're holding a connection or transaction while the handler runs, or forgot to `rows.Close()` (use `QueryRow` or `defer rows.Close()`).
- **Database CPU at 100% with an empty queue** → no backoff when idle.
- **Shutdown takes 2 seconds even when idle** → `time.Sleep` instead of the ctx-aware `sleep` above.
- **Jobs never picked up** → `run_at` set in the future by a timezone bug: always use `timestamptz` and the database's `now()`.

## Week 3: Failure handling (the most important week)

By the end of Week 3, you can kill a worker with `kill -9` in the middle of a job and the job still finishes on another worker, and a "zombie" worker that wakes up late cannot corrupt anything. Most backend interview questions about this project come from this week, so read it twice.

| At a glance |  |
| --- | --- |
| You'll learn | Delivery guarantees, leases, heartbeats, fencing, clock skew, backoff with jitter, outbox, shutdown |
| You'll build | Heartbeat, reaper, fenced updates, retries, dead jobs and replay, graceful shutdown |
| You've won when | `kill -9` mid-job loses nothing and a zombie worker can't overwrite anything |
| Interview hook | "A worker freezes past its lease, then wakes up. What happens?" |

### Delivery guarantees: why "exactly once" is impossible

There are three possible promises:

| Guarantee | Meaning | Risk |
| --- | --- | --- |
| At-most-once | Each job runs 0 or 1 times | Jobs can be **lost** |
| At-least-once | Each job runs 1 or more times | Jobs can **run twice** |
| Exactly-once | Each job runs exactly 1 time | Impossible in general |

Why is exactly-once impossible? Picture a worker that sends an email, then crashes before it can write "succeeded" to the database. From outside, "crashed before sending" and "crashed after sending, before recording" look **identical**: the job is `running` and the worker is gone. The system must choose: retry (risking a second email) or don't (risking no email). No algorithm can tell the two cases apart, because the side effect (the email) and the record (the database) are in two different systems that can't commit together.

**Dispatch guarantees at-least-once**, the same as Sidekiq, SQS and most real queues. It never loses a job. In exchange, a job may occasionally run twice, so **handlers must be idempotent**: running them twice must have the same effect as once. You get "effectively exactly-once" by combining at-least-once delivery with idempotent handlers. Examples:

- Charging a card: pass the job ID as the payment provider's idempotency key (Stripe and Razorpay support this).
- Writing to a table: use `INSERT ... ON CONFLICT DO NOTHING` with the job ID as a unique column.
- Sending a webhook: include a unique event ID so the receiver can ignore duplicates.

### Leases and heartbeats

How does the system know a worker died? It can't ask a dead process. So instead of locking a job forever, a worker **leases** it for a short time (30 seconds): `lease_expires_at = now() + 30s` at claim time. A lease is a lock with an expiry date.

While the job runs, a **heartbeat** goroutine renews the lease every 10 seconds (a third of the lease, so two missed beats are tolerated before expiry). If the worker dies, the heartbeats stop, and 30 seconds later the lease has expired.

```go
// Runs alongside the handler. Stops when ctx is cancelled (job finished).
// If we discover we lost the job, it cancels the job's context.
func (w *Worker) heartbeat(ctx context.Context, job *store.Job, cancelJob context.CancelFunc) {
    t := time.NewTicker(w.lease / 3)
    defer t.Stop()
    for {
        select {
        case <-ctx.Done():
            return
        case <-t.C:
            ok, err := w.store.ExtendLease(ctx, job.ID, w.id, job.Attempts, w.lease)
            if err != nil {
                slog.Warn("heartbeat failed", "job_id", job.ID, "err", err)
                continue // a transient DB error: try again next tick
            }
            if !ok { // 0 rows updated: someone else owns this job now
                slog.Warn("lease lost, abandoning job", "job_id", job.ID)
                cancelJob()
                return
            }
        }
    }
}
```

```sql
-- ExtendLease: fenced, so a worker can only extend a lease it still owns
UPDATE jobs SET lease_expires_at = now() + make_interval(secs => $4), updated_at = now()
WHERE id = $1 AND locked_by = $2 AND attempts = $3 AND status = 'running';
```

### The reaper

The reaper is a loop (run in every worker process, every few seconds) that rescues jobs whose lease has expired:

```sql
UPDATE jobs
SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
    locked_by = NULL,
    lease_expires_at = NULL,
    run_at = now(),
    last_error = 'lease expired (worker presumed dead)',
    updated_at = now()
WHERE status = 'running' AND lease_expires_at < now()
RETURNING id;
```

It's safe to run in many processes at once: each UPDATE locks the rows it changes, and a second reaper re-checks the WHERE condition after the lock is released and finds nothing left to do. Mark the matching `job_attempts` row with `outcome = 'lost'` so the history shows what happened.

Note the `attempts >= max_attempts` check: a job that crashes the worker every time (a poison message, below) must not be retried forever.

### Why the database clock, never the app server's clock

Every lease comparison uses Postgres's `now()`. If worker A's clock runs 40 seconds fast and computed `lease_expires_at` itself, the reaper (using a different clock) could think a healthy job's lease had already expired and hand it to a second worker. Clocks on different machines drift and can even jump backwards (NTP corrections). **One clock (the database's) for all lease decisions** removes clock skew from the picture entirely.

### Zombie workers and fencing tokens

This is the scenario interviewers love:

1. Worker A claims job 42 (`attempts = 1`, lease until 10:00:30).
2. Worker A **pauses** for 60 seconds: a long garbage-collection pause, the laptop sleeps, the VM is frozen, or the network to Postgres drops. A is not dead, just frozen. Its heartbeats can't get through.
3. At 10:00:31 the reaper sees the expired lease and requeues job 42.
4. Worker B claims it (`attempts = 2`, `locked_by = B`) and starts running it.
5. Worker A wakes up, finishes its (old) run, and tries to mark job 42 as `succeeded`, or worse, as `failed`, overwriting B's work.

&#91;embedded content: zombie worker and fencing · 5 steps\]

Worker A is a **zombie**: it believes it owns a job it lost. The fix is a **fencing token**: a number that increases every time ownership changes, and that every write must present. Dispatch uses `attempts` (plus `locked_by`) as the token:

```sql
-- Complete: only succeeds if I STILL own THIS attempt
UPDATE jobs
SET status = 'succeeded', locked_by = NULL, lease_expires_at = NULL, updated_at = now()
WHERE id = $1 AND locked_by = $2 AND attempts = $3 AND status = 'running';
```

Worker A sends `locked_by = 'A', attempts = 1`. The row now says `locked_by = 'B', attempts = 2`, so **0 rows are updated**. A's Go code checks `tag.RowsAffected() == 0`, logs "lost ownership, discarding result", and moves on. B's run is untouched.

```go
tag, err := s.pool.Exec(ctx, completeSQL, job.ID, workerID, job.Attempts)
if err != nil {
    return fmt.Errorf("complete job: %w", err)
}
if tag.RowsAffected() == 0 {
    return ErrLostOwnership // the zombie case: do NOT retry, just drop it
}
```

Fencing protects the **database state**. It can't undo side effects A already caused (A's email was sent): that's why handlers must be idempotent too. Fencing and idempotency together make the system correct.

### Retries, exponential backoff and jitter

When a handler fails, retry it later, not immediately: if the webhook server is overloaded, hitting it again at once makes things worse. **Exponential backoff** doubles the wait each attempt: 2s, 4s, 8s, 16s... **Jitter** adds randomness to each wait.

Why jitter? The **thundering herd**: a downstream service goes down for a minute and 10,000 jobs fail at the same moment. Without jitter, all 10,000 retry at exactly +2s, then all at +4s, hammering the service in synchronized waves just as it tries to recover. With jitter, the retries spread out evenly over time.

```go
// "Full jitter": a random wait between 0 and the exponential cap.
func retryDelay(attempt int) time.Duration {
    // min(attempt, 10) first: time.Second<<40 would overflow and go negative.
    capD := min(time.Second<<min(attempt, 10), 10*time.Minute) // 2s, 4s, 8s ... max 10 min
    return rand.N(capD)
}
```

```sql
-- Fail: retry later, or give up (also fenced!)
UPDATE jobs
SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
    run_at = now() + make_interval(secs => $4),   -- the backoff delay
    last_error = $5,
    locked_by = NULL, lease_expires_at = NULL, updated_at = now()
WHERE id = $1 AND locked_by = $2 AND attempts = $3 AND status = 'running';
```

The retry is just a normal queued job with a future `run_at`. The claim query's `run_at <= now()` makes it invisible until then. No timers in memory, so retries survive restarts.

**Which errors should be retried?** Temporary ones: timeouts, connection errors, HTTP 5xx, HTTP 429 (rate limited). **Not** permanent ones: invalid payload, HTTP 400/401/404 from a webhook target. Retrying those just wastes attempts. You can mark an error permanent (e.g. a `Permanent(err)` wrapper checked with `errors.As`) and send the job straight to `dead`.

### Poison messages and dead letters

A **poison message** is a job that can never succeed: its payload crashes the handler, or it references something deleted. Retrying it forever wastes worker time and can block the queue. So after `max_attempts`, it moves to the **`dead`** state (a "dead-letter queue"). It stays there for a human to inspect `last_error` and the `job_attempts` history. After fixing the cause, they call:

```
POST /jobs/{id}/replay   ->  status 'queued', attempts 0, run_at now()
```

The replay endpoint returns **409 Conflict** if the job isn't `dead` (you can't replay a running or succeeded job), and must update with `WHERE id = $1 AND status = 'dead'` so two replays at once don't race.

### The dual-write problem and the outbox pattern

Suppose a different design: an app saves an order in its database, then publishes "order created" to a separate queue like Kafka. If the process crashes **between** the two writes, the order exists but no message was sent (or, in the other order, a message for an order that was never saved). Two separate systems can't be updated atomically. That's the **dual-write problem**.

The **outbox pattern** fixes it: in the **same database transaction** as the order, insert a row into an `outbox` table. Either both are saved or neither is. A separate relay process reads the outbox and publishes to the queue, marking rows as sent. If it crashes after publishing but before marking, it publishes again on restart: at-least-once again, so consumers must be idempotent.

**Dispatch doesn't have this problem for enqueueing**: the queue *is* a Postgres table. A client app using the same database can insert its business data and a Dispatch job in one transaction. That's one of the strongest arguments for a Postgres-backed queue (River and Oban use the same idea). Be ready to explain the outbox anyway.

### Graceful shutdown on SIGTERM

When you deploy a new version, Docker or Kubernetes sends `SIGTERM`, waits a grace period (10s in Docker, 30s in Kubernetes by default), then sends `SIGKILL`. A graceful shutdown uses that window well:

1. **Stop claiming new jobs.** The claim loops see their context is cancelled and exit after their current job.
2. **Let in-flight jobs finish**, but only up to a drain timeout (shorter than the grace period, e.g. 20s of a 30s grace).
3. Jobs still running at the drain timeout get their context cancelled. The worker **releases** them (back to `queued`, fenced) so another worker picks them up right away instead of waiting 30s for the lease to expire.
4. Close the database pool and exit 0.

The subtle part: **two contexts**. If the jobs used the same context as the claim loop, SIGTERM would cancel every running job instantly.

```go
func main() {
    // Cancelled on SIGTERM / Ctrl+C: stops CLAIMING.
    stopCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
    defer stop()

    // Separate context for RUNNING jobs: cancelled only after the drain timeout.
    jobsCtx, cancelJobs := context.WithCancel(context.Background())
    defer cancelJobs()

    done := make(chan struct{})
    go func() {
        w.Run(stopCtx, jobsCtx) // loops stop claiming when stopCtx ends
        close(done)
    }()

    <-stopCtx.Done()
    slog.Info("shutdown: draining in-flight jobs")
    select {
    case <-done: // all jobs finished in time
    case <-time.After(20 * time.Second):
        cancelJobs() // force handlers to stop; they release their jobs
        <-done
    }
    pool.Close()
}
```

The complete/fail/release database calls should use a fresh short context (`context.WithTimeout(context.Background(), 5*time.Second)`), not the cancelled one, or the final status update itself would be cancelled.

**What if the process gets `kill -9` (SIGKILL) instead?** Nothing runs: no cleanup at all. That's exactly what leases and the reaper are for. Graceful shutdown is an optimization; the lease is the safety net.

### Putting it together: one job's execution

```go
func (w *Worker) execute(jobsCtx context.Context, job *store.Job) {
    jctx, cancel := context.WithTimeout(jobsCtx, w.jobTimeout)
    defer cancel()

    hbCtx, stopHB := context.WithCancel(jctx)
    go w.heartbeat(hbCtx, job, cancel) // cancel the job if we lose the lease
    err := w.handlers[job.Type](jctx, job.Payload)
    stopHB()

    dbCtx, dbCancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer dbCancel()
    switch {
    case err == nil:
        err = w.store.Complete(dbCtx, job, w.id)
    case jobsCtx.Err() != nil: // we're shutting down: hand the job back
        err = w.store.Release(dbCtx, job, w.id)
    default:
        err = w.store.Fail(dbCtx, job, w.id, err, retryDelay(job.Attempts))
    }
    if errors.Is(err, store.ErrLostOwnership) {
        slog.Warn("lost ownership; result discarded", "job_id", job.ID)
    }
}
```

### The "Done when" tests

**kill -9 test:** build the worker binary and start it as a subprocess (`exec.Command`) with a short lease (e.g. 3s). Enqueue a job whose handler sleeps 10s. Wait until the job is `running`, then `cmd.Process.Kill()` (which is SIGKILL). Start a second worker. Assert the job reaches `succeeded` within the lease time plus a few seconds, and that `job_attempts` shows attempt 1 as `lost` and attempt 2 as `succeeded`.

**Zombie test** (no processes needed): claim a job as worker A (attempts = 1). Force its lease to expire (`UPDATE jobs SET lease_expires_at = now() - interval '1 second'`). Run the reaper. Claim it as worker B (attempts = 2). Now call `Complete` as A with attempts 1: assert it returns `ErrLostOwnership` and the row still says `locked_by = 'B', status = 'running'`.

**SIGTERM test:** start the worker subprocess, give it a 5s job, send `syscall.SIGTERM` after 1s. Assert the job completes, the process exits with code 0, and a job enqueued after the signal is still `queued`.

**Design note:** commit `docs/design-at-least-once.md`, about one page in your own words: the delivery guarantee, why exactly-once is impossible, leases, fencing, why handlers must be idempotent, and how the outbox relates. Writing it is the best interview practice of the month.

### Common bugs in Week 3

- **A long job runs twice even though no worker died** → the heartbeat isn't running, or the lease is shorter than the job and nothing renews it.
- **A zombie overwrites a newer result** → your complete/fail UPDATE has no fencing condition, or you ignore `RowsAffected() == 0`.
- **Retries happen instantly** → `run_at` isn't set into the future on failure, or the claim query doesn't check `run_at <= now()`.
- **A crashing job loops forever** → the reaper doesn't check `attempts >= max_attempts`.
- **SIGTERM kills running jobs immediately** → jobs share the claim loop's context.
- **The final "succeeded" update fails during shutdown with `context canceled`** → use a fresh context for the final DB write.
- **Heartbeat goroutine leaks** → it isn't stopped when the handler returns (`stopHB()`).

## Week 4: Webhooks, security, observability, deployment

By the end of Week 4, Dispatch delivers signed webhooks safely, reports its health, runs as 3 worker containers, and you have measured numbers (throughput, latency, zero lost jobs under chaos) to put on your resume.

| At a glance |  |
| --- | --- |
| You'll learn | HMAC signing, timing attacks, SSRF, health checks, metrics and percentiles, pprof, Docker |
| You'll build | Signed webhooks, SSRF guard, receiver, Docker stack, load test, chaos test |
| You've won when | Real throughput and latency numbers, and zero lost jobs under chaos, are in your README |
| Interview hook | "How would you scale this 10x?" |

### Signing webhooks with HMAC

A webhook is an HTTP POST that Dispatch sends to a customer's URL. The receiver must be sure that (1) it really came from Dispatch and (2) nobody changed it on the way. Anyone on the internet can POST to their URL, so they need proof.

**HMAC-SHA256** is a hash that mixes in a secret key: `HMAC(secret, message)`. Only someone who knows the secret can produce the right value, and changing a single byte of the message changes the result completely. Dispatch and the receiver share a secret; Dispatch sends the HMAC in a header; the receiver computes it again and compares.

**Why add a timestamp?** Without one, an attacker who captures one valid webhook can resend it a thousand times (a **replay attack**), and the signature still checks out. So Dispatch signs `timestamp + "." + body` and sends the timestamp in a header too. The receiver rejects anything older than 5 minutes. Changing the timestamp breaks the signature, so it can't be faked. This is exactly how Stripe signs webhooks.

```go
// Sender (Dispatch)
func sign(secret []byte, ts int64, body []byte) string {
    mac := hmac.New(sha256.New, secret)
    fmt.Fprintf(mac, "%d.", ts)
    mac.Write(body)
    return hex.EncodeToString(mac.Sum(nil))
}

ts := time.Now().Unix()
req.Header.Set("X-Dispatch-Timestamp", strconv.FormatInt(ts, 10))
req.Header.Set("X-Dispatch-Signature", "v1="+sign(secret, ts, body))
req.Header.Set("X-Dispatch-Event-Id", job.ID) // lets receivers drop duplicates

// Receiver
func verify(secret []byte, tsHeader, sigHeader string, body []byte) bool {
    ts, err := strconv.ParseInt(tsHeader, 10, 64)
    if err != nil || time.Since(time.Unix(ts, 0)).Abs() > 5*time.Minute {
        return false // missing, malformed, or too old: possible replay
    }
    want := "v1=" + sign(secret, ts, body)
    return hmac.Equal([]byte(want), []byte(sigHeader)) // constant time!
}
```

**Why `hmac.Equal` and not `==`?** Normal string comparison stops at the first different byte. An attacker can measure tiny differences in response time: a guess with the right first byte takes slightly longer to reject. By trying values byte by byte, they can rebuild a valid signature. This is a **timing attack**. `hmac.Equal` (and `subtle.ConstantTimeCompare`) always compares every byte, so the time reveals nothing.

The webhook handler also needs: a **timeout** on the HTTP client (`http.Client{Timeout: 10 * time.Second}`, plus the job's ctx), no automatic following of redirects to unchecked hosts, a cap on how much of the response body it reads, and a `job_attempts` row per attempt with the HTTP status and latency. Treat 2xx as success, 5xx/429/timeouts as retryable, other 4xx as permanent.

### SSRF: the biggest security risk in a webhook service

**Server-Side Request Forgery (SSRF)** means tricking your server into making requests on the attacker's behalf. Dispatch makes HTTP requests to **URLs that customers choose**. A malicious customer sets their webhook URL to:

- `http://169.254.169.254/latest/meta-data/iam/` → the AWS metadata service, which hands out cloud credentials to anything running on that machine
- `http://localhost:5432` or `http://10.0.0.5:6379` → your internal database or Redis, which trust "inside" traffic
- `http://admin.internal/delete-everything` → internal admin panels

Your worker sits inside your network, so it can reach all of these, and the attacker reads the results in the `job_attempts` log. That's how the 2019 Capital One breach happened.

**The guard: block private addresses, checked at connect time.** Checking the hostname string isn't enough (`evil.com` can resolve to `127.0.0.1`), and checking DNS once before the request isn't enough either: with **DNS rebinding**, the attacker's DNS answers with a public IP for your check and `127.0.0.1` a second later for the real connection. So check the **actual IP being dialed**, inside the dialer:

```go
func safeDialer() *net.Dialer {
    return &net.Dialer{
        Timeout: 5 * time.Second,
        // Control runs after DNS resolution, right before connecting,
        // with the exact IP address that will be used.
        Control: func(network, address string, _ syscall.RawConn) error {
            host, _, err := net.SplitHostPort(address)
            if err != nil {
                return err
            }
            ip, err := netip.ParseAddr(host)
            if err != nil {
                return err
            }
            ip = ip.Unmap() // treat ::ffff:127.0.0.1 as 127.0.0.1
            if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
                ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
                return fmt.Errorf("ssrf guard: blocked address %s", ip)
            }
            return nil
        },
    }
}

client := &http.Client{
    Timeout:   10 * time.Second,
    Transport: &http.Transport{DialContext: safeDialer().DialContext, Proxy: nil},
}
```

`IsPrivate` covers 10/8, 172.16/12, 192.168/16 and IPv6 fc00::/7. `IsLinkLocalUnicast` covers 169.254/16, which includes the cloud metadata address. Allow only `http` and `https` schemes. For local testing (your receiver on localhost), add an environment flag that allows loopback, off by default. Also block redirects (`CheckRedirect` returning an error) or the attacker redirects you to `localhost` after the check; with the dialer guard, redirects are checked too, but blocking them is simpler.

### Health checks: liveness vs readiness

- **`/healthz` (liveness):** "Is this process alive and not stuck?" Just return 200. It must **not** check the database: if Postgres is down for a minute, a liveness check that fails makes Kubernetes restart every API server in a loop, which helps nothing.
- **`/readyz` (readiness):** "Can this process serve traffic right now?" Ping the database with a short timeout. If it fails, the load balancer stops sending requests here until it passes again, but the process isn't restarted. During shutdown, make `/readyz` fail first so traffic drains away.

### Metrics and percentiles

Three metric types (Prometheus vocabulary):

| Type | What it is | Dispatch example |
| --- | --- | --- |
| Counter | Only goes up (resets on restart) | `dispatch_jobs_processed_total{type, outcome}` |
| Gauge | Goes up and down; a current value | `dispatch_queue_depth` (queued jobs right now), in-flight jobs |
| Histogram | Counts observations into buckets, to compute percentiles | `dispatch_job_duration_seconds`, enqueue-to-start latency |

**Percentiles.** p50 (median) = half of the requests were faster than this. p95 = 95% were faster; 1 in 20 was slower. p99 = 1 in 100 was slower. **Averages lie**: 99 requests at 10 ms and one at 5 seconds average 60 ms, which describes nobody. That one slow request might be your most important customer, and at scale p99 happens constantly: a page that makes 100 backend calls almost always hits a p99 somewhere. So you report p50, p95 and p99.

If time allows, expose `/metrics` with `github.com/prometheus/client_golang`. It's optional in the plan; the load test numbers matter more.

### Finding performance problems with pprof

`net/http/pprof` exposes live profiles of a running Go program. Serve it on an internal-only port (never public):

```go
import _ "net/http/pprof"
go http.ListenAndServe("localhost:6060", nil)
```

Then: `go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30` (where does CPU time go?), `.../heap` (what is using memory?), `.../goroutine` (how many goroutines, and where are they stuck?).

**Finding a memory leak:** take a heap profile, wait while traffic runs, take another, and compare (`go tool pprof -base heap1.pb.gz heap2.pb.gz`): whatever grew is the leak. Also watch the goroutine count: if it only grows, goroutines are leaking (each holds its stack and anything it references). Typical causes: goroutines blocked on a channel forever, tickers never stopped, maps that only grow, HTTP response bodies not closed.

**Your required improvement:** run the load test, profile, find the biggest cost, fix it, and record before/after numbers. Likely candidates in Dispatch: claiming one job per round trip (switch to batch claiming), a missing index (check `EXPLAIN ANALYZE`), too small a connection pool, JSON encoding in a hot loop.

### Docker and configuration

A **multi-stage Dockerfile** builds with the full Go toolchain (\~800 MB) but ships only the compiled binary (\~15 MB), which is smaller, faster to deploy and has fewer things to attack:

```dockerfile
FROM golang:1.24 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download            # cached layer: only reruns when deps change
COPY . .
RUN CGO_ENABLED=0 go build -o /out/api ./cmd/api && \
    CGO_ENABLED=0 go build -o /out/worker ./cmd/worker

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /app/
USER nonroot
ENTRYPOINT ["/app/api"]
```

In `docker-compose.yml`, run Postgres, the API, the receiver, and the worker with `deploy: replicas: 3` (overriding the entrypoint to `/app/worker`).

**12-factor config** means all configuration comes from **environment variables** (`DATABASE_URL`, `WORKER_CONCURRENCY`, `LEASE_SECONDS`, `WEBHOOK_SECRET`...), not files baked into the image. The same image then runs in dev, staging and production; only the environment differs. Secrets never go in the code or the image.

### Load testing and chaos testing

**Load test** (a Go program in `cmd/loadtest`): enqueue 10,000 jobs as fast as possible with N concurrent clients, record each job's creation time, then poll until all are done. Report:

- **Throughput:** jobs completed per second, end to end.
- **Latency:** p50/p95/p99 of (finished time minus created time).

Compute percentiles by sorting the durations and picking the value at index `len*95/100`. Run it 3 times and report the median run. Write down the machine (CPU, RAM) next to the numbers, because they mean nothing without it.

**Chaos test:** while the load test runs, a script kills a random worker container every few seconds (`docker kill`, which is SIGKILL by default) and restarts it. Afterwards, verify with SQL that all 10,000 jobs are `succeeded` (none stuck in `running`, none missing) and count how many jobs ran more than once (expected: a few, because of at-least-once; each must be explained by a kill). "Zero jobs lost across N kill runs" is your strongest resume line.

Never invent numbers. If an interviewer asks how you measured, you must be able to explain the setup.

### Scaling Dispatch 10x

An interviewer will ask this. Know the bottleneck first: with many workers, every claim hits the same table and the same index, so **Postgres** is the limit, usually around a few thousand jobs per second on one server. Options, roughly in order:

1. **Batch claiming:** take 10 to 100 jobs per query, which cuts round trips 10 to 100x.
2. **LISTEN/NOTIFY instead of polling:** the API runs `NOTIFY jobs` after inserting, and idle workers `LISTEN` and wake instantly. Lower latency and fewer empty polls (keep a slow poll as a fallback, since notifications can be missed).
3. **Separate queues per job type,** each with its own workers, so slow webhook jobs can't starve fast ones.
4. **Keep the hot table small:** move finished jobs to an archive table, or **partition** `jobs` by time so old partitions can be dropped instantly instead of with slow DELETEs (dead rows from constant updates bloat a queue table; tune autovacuum).
5. **Shard by tenant:** different customers' jobs live on different Postgres servers.
6. Past that scale (hundreds of thousands per second), use a log-based system like Kafka, and accept losing Postgres's transactional enqueue.

The honest tradeoff: Postgres as a queue gives you transactions, simplicity and one less system to run, in exchange for lower peak throughput than Redis or Kafka. For most companies' job volume, that's the right trade.

### Common bugs in Week 4

- **Signature always fails at the receiver** → the body was re-encoded (JSON re-marshalled changes spacing or key order): sign and verify the exact raw bytes.
- **The receiver test fails in Docker** → your SSRF guard correctly blocks the private Docker network; enable the local-testing flag only in the compose file.
- **The chaos test finds jobs stuck in `running`** → the reaper isn't running in the surviving workers, or the lease is very long.
- **Load test numbers vary wildly** → your laptop is doing other things; run 3 times and report the median.
- **`/healthz` fails when the database is down** → liveness must not depend on the database.

## After Dispatch: extensions if you finish early

Only start these after all four week gates pass. A finished, tested core beats a half-built big system every time. They come from the bigger GoForge plan, ordered by how much each one teaches per day of work. Each one lives in its own folder in the reference repo (`ext1/` to `ext8/`, each building on the last).

| # | Extension | Days | What it proves |
| --- | --- | --- | --- |
| 1 | Priorities and named queues | 1–2 | Index design, starvation |
| 2 | LISTEN/NOTIFY instead of polling | 1–2 | Push vs pull, latency |
| 3 | Cron and recurring schedules | 2 | Distributed scheduling without duplicates |
| 4 | Circuit breaker for webhook hosts | 1–2 | Resilience patterns |
| 5 | Prometheus metrics and Grafana | 1–2 | Observability |
| 6 | Workflow DAGs (fan-out, fan-in) | 4–5 | Graph algorithms plus transactional state, the standout feature |
| 7 | Rate limiting per API key | 1–2 | Token bucket, 429 handling |
| 8 | React dashboard | 2 | Uses your frontend strength; least backend learning, so last |

What I deliberately left out of GoForge: **gRPC** (no part of Dispatch needs worker-to-coordinator calls, because workers coordinate through Postgres), **cobra CLI** (nice but teaches little), and **Redis as the queue** (explained at the end of this section, because the reason is itself a great interview answer).

### Extension 1: Priorities and named queues

**Concept.** Some jobs matter more (a password-reset email) than others (a weekly report). Add a `priority` (higher runs first) and a `queue` name so different workers can serve different queues.

```sql
ALTER TABLE jobs ADD COLUMN priority smallint NOT NULL DEFAULT 0,
                 ADD COLUMN queue text NOT NULL DEFAULT 'default';

DROP INDEX jobs_queued_idx;
CREATE INDEX jobs_queued_idx ON jobs (queue, priority DESC, run_at)
    WHERE status = 'queued';

-- claim: only my queues, highest priority first, then oldest
... WHERE status = 'queued' AND run_at <= now() AND queue = ANY($3)
    ORDER BY priority DESC, run_at LIMIT 1 FOR UPDATE SKIP LOCKED ...
```

The index column order matches the query exactly: filter by `queue`, then sort by `priority DESC, run_at`. Postgres can walk the index in order and stop at the first unlocked row.

**The trap: starvation.** With strict priority, if high-priority jobs never stop arriving, low-priority jobs never run. Two fixes:

- **Separate worker pools per queue**: `WORKER_QUEUES=critical:5,default:3,low:1` gives each queue its own goroutines, so `low` always makes progress. This is what Sidekiq does. Recommended.
- **Aging**: sort by `priority + (seconds waited / 60)` so old jobs slowly rise. This is harder to index, so mention it in interviews rather than build it.

### Extension 2: LISTEN/NOTIFY instead of polling

**Concept.** Polling means a new job waits up to the poll interval (up to 2s when idle) before a worker sees it, and idle workers still query constantly. Postgres has a built-in pub/sub: `NOTIFY channel` sends a message to every connection that ran `LISTEN channel`.

```sql
-- In the API's insert transaction (delivered only when the transaction COMMITS,
-- so a worker is never woken for a job that was rolled back):
NOTIFY dispatch_jobs;
```

```go
// One dedicated connection per worker process (NOT from the pool: LISTEN
// is tied to the connection, and a pooled connection gets reused by others).
func listen(ctx context.Context, dsn string, wake chan<- struct{}) {
    for ctx.Err() == nil {
        conn, err := pgx.Connect(ctx, dsn)
        if err != nil {
            sleep(ctx, 2*time.Second)
            continue
        }
        _, err = conn.Exec(ctx, "LISTEN dispatch_jobs")
        for err == nil {
            _, err = conn.WaitForNotification(ctx) // blocks until a NOTIFY
            select {
            case wake <- struct{}{}: // wake one idle claim loop
            default: // everyone is already busy: drop it, they'll find the job
            }
        }
        conn.Close(context.Background())
    }
}

// In the claim loop, replace sleep(ctx, pollBackoff(idle)) with:
select {
case <-wake:
case <-time.After(5 * time.Second): // fallback poll: NOTIFY can be missed
case <-ctx.Done():
}
```

**Why keep a fallback poll?** Notifications are lost while the listener is disconnected, and jobs with a future `run_at` (retries, delays) never trigger a NOTIFY when they become due. Also note that LISTEN doesn't work through PgBouncer in transaction-pooling mode, a common production setup.

**Measure it:** enqueue-to-start latency (p50) before and after. This gives you a great README line.

### Extension 3: Cron and recurring schedules

**Concept.** "Send the daily report at 9:00" must create **exactly one** job per day, even with 3 worker processes all running the scheduler. You already know the tools: `SKIP LOCKED` and a unique idempotency key.

```sql
CREATE TABLE schedules (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    api_key_id  uuid NOT NULL REFERENCES api_keys(id),
    name        text NOT NULL,
    cron_expr   text NOT NULL,          -- '0 9 * * *'
    timezone    text NOT NULL DEFAULT 'UTC',
    job_type    text NOT NULL,
    payload     jsonb NOT NULL,
    next_run_at timestamptz NOT NULL,
    enabled     boolean NOT NULL DEFAULT true,
    UNIQUE (api_key_id, name)
);
CREATE INDEX schedules_due_idx ON schedules (next_run_at) WHERE enabled;
```

```go
// Runs every few seconds in every worker process. Safe to run everywhere.
func (s *Store) FireDueSchedules(ctx context.Context) error {
    return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
        rows, err := tx.Query(ctx, `
            SELECT id, api_key_id, cron_expr, timezone, job_type, payload, next_run_at
            FROM schedules
            WHERE enabled AND next_run_at <= now()
            ORDER BY next_run_at LIMIT 100
            FOR UPDATE SKIP LOCKED`) // another scheduler skips these rows
        if err != nil {
            return err
        }
        due, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Schedule])
        if err != nil {
            return err
        }
        for _, sc := range due {
            // Idempotency key = schedule + the exact slot time. Even if two
            // schedulers somehow both fire, the unique constraint keeps one job.
            key := fmt.Sprintf("schedule:%s:%d", sc.ID, sc.NextRunAt.Unix())
            if _, err := tx.Exec(ctx, insertJobSQL, sc.APIKeyID, key, sc.JobType, sc.Payload); err != nil {
                return err
            }
            next, err := nextRun(sc.CronExpr, sc.Timezone, time.Now())
            if err != nil {
                return err
            }
            if _, err := tx.Exec(ctx,
                `UPDATE schedules SET next_run_at = $2 WHERE id = $1`, sc.ID, next); err != nil {
                return err
            }
        }
        return nil // commit: the jobs and the new next_run_at land together
    })
}
```

Parse cron expressions with `github.com/robfig/cron/v3` (`cron.ParseStandard(expr)`, then `.Next(t)` in the schedule's time zone). Computing the next run from `time.Now()` means **missed runs are skipped** (if the system was down at 9:00, it doesn't run 9:00 at 11:00). That's a policy choice; some systems catch up instead. Know both options.

Why does this need no locks beyond `SKIP LOCKED`? The schedule row's lock lasts the whole transaction, and the job insert and the `next_run_at` update commit together, so a crash can't produce a job without moving the schedule forward, or the reverse.

### Extension 4: Circuit breaker for webhook hosts

**Concept.** If a customer's server is down, every webhook to it fails after a 10s timeout, tying up workers for nothing. A **circuit breaker** notices repeated failures and stops calling that host for a while, like a fuse.

- **Closed** (normal): calls go through; count consecutive failures.
- **Open** (tripped after, say, 5 failures in a row): don't call at all; fail fast for 30s.
- **Half-open** (after 30s): let one trial call through. Success closes it, failure opens it again.

```go
type breaker struct {
    mu       sync.Mutex
    failures int
    openedAt time.Time
    trialOut bool // a half-open trial call is in progress
}

var ErrCircuitOpen = errors.New("circuit open")

func (b *breaker) allow(now time.Time) error {
    b.mu.Lock()
    defer b.mu.Unlock()
    if b.failures < 5 {
        return nil // closed
    }
    if now.Sub(b.openedAt) < 30*time.Second || b.trialOut {
        return ErrCircuitOpen // open, or a trial is already running
    }
    b.trialOut = true // half-open: allow exactly one trial
    return nil
}

func (b *breaker) record(ok bool, now time.Time) {
    b.mu.Lock()
    defer b.mu.Unlock()
    b.trialOut = false
    if ok {
        b.failures = 0
        return
    }
    b.failures++
    if b.failures >= 5 {
        b.openedAt = now // (re)open
    }
}
```

Keep one breaker per host in a `map[string]*breaker` protected by a mutex. When the breaker is open, the webhook handler returns a retryable error so the job gets rescheduled with backoff. The breaker lives in each worker's memory, so each worker learns separately; that's acceptable and much simpler than sharing state. Be ready to say so.

### Extension 5: Prometheus metrics and Grafana

**Concept.** Logs tell you what happened to one job; metrics tell you how the whole system is doing over time. Prometheus scrapes your `/metrics` endpoint every 15s and stores the numbers; Grafana draws them.

```go
var (
    jobsProcessed = promauto.NewCounterVec(prometheus.CounterOpts{
        Name: "dispatch_jobs_processed_total",
        Help: "Jobs finished, by type and outcome.",
    }, []string{"type", "outcome"}) // keep labels low-cardinality: never job_id!

    jobDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
        Name:    "dispatch_job_duration_seconds",
        Buckets: prometheus.ExponentialBuckets(0.01, 2, 12), // 10ms .. ~20s
    }, []string{"type"})

    queueDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
        Name: "dispatch_queue_depth",
    }, []string{"queue"})
)

// After each job:
jobsProcessed.WithLabelValues(job.Type, "succeeded").Inc()
jobDuration.WithLabelValues(job.Type).Observe(time.Since(start).Seconds())

// Every 10s in one goroutine: queue depth and lag from SQL
// SELECT queue, count(*), extract(epoch FROM now() - min(run_at))
// FROM jobs WHERE status='queued' AND run_at <= now() GROUP BY queue;

http.Handle("/metrics", promhttp.Handler())
```

**Queue lag** (how long the oldest ready job has waited) is the single most useful queue metric: rising lag means workers can't keep up. Add Prometheus and Grafana to `docker-compose.yml` and build one dashboard: throughput, failure rate, p95 duration (`histogram_quantile(0.95, rate(dispatch_job_duration_seconds_bucket[5m]))`), queue lag. A screenshot of it during the chaos test is a great README image.

**Cardinality warning:** every distinct label combination is a separate time series. A `job_id` label would create millions and take Prometheus down.

### Extension 6: Workflow DAGs (the standout feature)

**Concept.** A workflow is a set of steps with dependencies, forming a **DAG** (directed acyclic graph). Step B and C depend on A (**fan-out**: they run in parallel after A); D depends on both B and C (**fan-in**: D waits for both).

```json
POST /workflows
{ "name": "onboarding",
  "steps": {
    "create_user":     { "type": "echo" },
    "send_email":      { "type": "webhook", "depends_on": ["create_user"] },
    "provision_trial": { "type": "echo",    "depends_on": ["create_user"] },
    "notify_slack":    { "type": "webhook", "depends_on": ["send_email", "provision_trial"] } } }
```

**Step 1: validate the graph with Kahn's algorithm.** Reject unknown dependencies and cycles (A depends on B depends on A would wait forever).

```go
// Returns an error if the graph has a cycle. Kahn's algorithm: repeatedly
// remove steps with no remaining dependencies; if some never get removed,
// they're in a cycle.
func validateDAG(steps map[string][]string) error { // step -> depends_on
    indeg := map[string]int{}
    children := map[string][]string{}
    for s, deps := range steps {
        indeg[s] += 0
        for _, d := range deps {
            if _, ok := steps[d]; !ok {
                return fmt.Errorf("step %q depends on unknown step %q", s, d)
            }
            indeg[s]++
            children[d] = append(children[d], s)
        }
    }
    var ready []string
    for s, n := range indeg {
        if n == 0 {
            ready = append(ready, s)
        }
    }
    visited := 0
    for len(ready) > 0 {
        s := ready[len(ready)-1]
        ready = ready[:len(ready)-1]
        visited++
        for _, c := range children[s] {
            indeg[c]--
            if indeg[c] == 0 {
                ready = append(ready, c)
            }
        }
    }
    if visited != len(steps) {
        return errors.New("workflow has a cycle")
    }
    return nil
}
```

**Step 2: store it.** In **one transaction**: insert the run, insert every step with `remaining_deps` = its number of dependencies, and enqueue a job for every step with `remaining_deps = 0`.

```sql
CREATE TABLE workflow_runs (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    api_key_id uuid NOT NULL REFERENCES api_keys(id),
    name       text NOT NULL,
    status     text NOT NULL DEFAULT 'running'
               CHECK (status IN ('running','succeeded','failed')),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workflow_steps (
    run_id         uuid NOT NULL REFERENCES workflow_runs(id),
    name           text NOT NULL,
    job_type       text NOT NULL,
    payload        jsonb NOT NULL,
    depends_on     text[] NOT NULL DEFAULT '{}',
    remaining_deps int NOT NULL,
    job_id         uuid REFERENCES jobs(id),   -- set when enqueued
    status         text NOT NULL DEFAULT 'pending',
    PRIMARY KEY (run_id, name)
);
ALTER TABLE jobs ADD COLUMN workflow_run_id uuid, ADD COLUMN workflow_step text;
```

**Step 3: advance on completion, in the same transaction as `Complete`.** When a step's job succeeds, decrement `remaining_deps` on every step that depends on it, and enqueue the ones that reach 0:

```sql
UPDATE workflow_steps
SET remaining_deps = remaining_deps - 1
WHERE run_id = $1 AND $2 = ANY(depends_on)     -- $2 = the finished step's name
RETURNING name, job_type, payload, remaining_deps;
-- then, in Go: for each returned row with remaining_deps = 0, insert its job
-- (idempotency key = 'wf:' || run_id || ':' || name) and set its job_id
```

**Why fan-in is safe:** B and C may finish at the same instant on different workers. Each runs this UPDATE; the row for D is locked by the first, the second waits, then decrements the **already-decremented** value. Exactly one of them sees `remaining_deps = 0` and enqueues D. No lost update, because `remaining_deps - 1` is computed by Postgres on the current row, not read into Go and written back.

**Why it must be the same transaction as `Complete`:** if the job is marked succeeded and the worker crashes before advancing the workflow, D is never enqueued and the workflow hangs forever. That's the dual-write problem again, solved by putting both writes in one transaction. This is the best interview story in the whole extension. (The fencing condition still applies: if the fenced `Complete` updates 0 rows, roll back and don't advance.)

**Failure:** if a step's job goes `dead`, mark the run `failed` and the remaining steps `cancelled`. When the last step succeeds (no step left that isn't `succeeded`), mark the run `succeeded`. Add `GET /workflows/{id}` that returns every step's status.

**Done when (tests):** the diamond workflow above runs A, then B and C in parallel, then D exactly once; a cycle is rejected with 422; 100 concurrent diamond workflows all finish with every D run exactly once, under `-race`.

### Extension 7: Rate limiting per API key

**Concept.** One client must not flood the queue with a million jobs and starve everyone else. A **token bucket** allows bursts but caps the average: each key has a bucket of up to N tokens, refilled at R tokens per second; each request takes one token; an empty bucket means **429 Too Many Requests** with a `Retry-After` header.

The whole bucket update can be one atomic SQL statement, so it works across many API servers without races:

```sql
-- rate_limits(api_key_id PK, tokens float8, updated_at timestamptz)
-- capacity $2 (e.g. 100), refill rate $3 per second (e.g. 20)
UPDATE rate_limits
SET tokens = LEAST($2, tokens + extract(epoch FROM now() - updated_at) * $3) - 1,
    updated_at = now()
WHERE api_key_id = $1
  AND LEAST($2, tokens + extract(epoch FROM now() - updated_at) * $3) >= 1
RETURNING tokens;
-- a row back = allowed; no row = bucket empty -> 429
```

This adds a database write per request. At high scale, rate limiters move to Redis (an atomic Lua script doing the same math) or to an in-memory bucket per API server (`golang.org/x/time/rate`), which is approximate across servers but has no network cost. Knowing these three options and their tradeoffs is the real interview value.

### Extension 8: React dashboard

Add read-only endpoints (`GET /jobs?status=dead&limit=50`, `GET /stats` with counts per status and queue lag) and a small React page showing queue depth, recent failures, and a Replay button for dead jobs. It's quick for you and makes demos visual, but it teaches the least backend, so do it last. Paginate with a cursor (`WHERE created_at < $last ORDER BY created_at DESC LIMIT 50`) rather than `OFFSET`, which gets slower the deeper you go. That's a nice backend detail to mention.

### Why Dispatch doesn't use Redis as the queue

The GoForge plan writes each task to Postgres **and** pushes it to Redis. That's the **dual-write problem** from Week 3: if the process crashes between the two writes, Postgres says a task is queued but Redis never got it, so it never runs. If Redis restarts without persistence, its queue is gone while Postgres still says `queued`. Now you have two sources of truth that can disagree, and you need a reconciliation job to repair them. That's more code and more failure cases than the whole Dispatch core.

Redis earns its place when you need far higher throughput than Postgres can give (tens of thousands of jobs per second), or for things that are fine to lose or rebuild: rate-limit counters, caches. So in an interview, the strong answer is: "I chose one source of truth on purpose, and here's the exact point where I'd add Redis." If you want Redis on your resume, use it for Extension 7's rate limiter, where losing state is harmless.

### Interview questions for the extensions

**How do you prevent low-priority jobs from starving?** Separate worker pools per queue so every queue always gets some capacity, or aging so waiting jobs gradually rise in priority.

**Why keep polling after adding LISTEN/NOTIFY?** Notifications are lost while a listener is disconnected, and delayed or retried jobs becoming due never send a NOTIFY. A slow fallback poll catches both.

**How do you make sure a cron job fires once with several schedulers?** Lock due schedule rows with SKIP LOCKED, insert the job with an idempotency key made of schedule ID plus slot time, and move `next_run_at` in the same transaction.

**What are a circuit breaker's three states?** Closed (calls pass, failures counted), open (calls fail fast for a cool-down), half-open (one trial call decides whether to close or reopen).

**Why must advancing a workflow be in the same transaction as completing the step?** Otherwise a crash between them leaves the step done but its dependents never enqueued, and the workflow hangs: the dual-write problem.

**How is fan-in safe when two parents finish at once?** The decrement is a single UPDATE computed on the current row under a row lock, so the two decrements serialize and exactly one sees zero.

**Why is a high-cardinality metric label dangerous?** Every label combination is its own time series, so a label like job ID creates millions of series and exhausts Prometheus's memory.

**Token bucket vs fixed window?** A fixed window (100 per minute) allows 200 requests in two seconds around the minute boundary; a token bucket smooths that while still allowing controlled bursts.

## Interview answers: 34 flashcards to quiz yourself

These 34 flashcards cover every must-answer question in your plan. **Say your answer out loud (or write it in `NOTES.md`) before you click to open the card.** Each answer gives the direct answer, the reason, then a Dispatch example, the way you'd say it in an interview. Don't memorize them word for word: one follow-up question breaks a memorized answer. Track your score: a card counts only if your answer covered the same points.

### Prelude (2 cards)

- 1\. Why does a goroutine leak happen, and how do you detect it?

  A goroutine leaks when it can never finish, usually because it's blocked forever: waiting to receive from a channel nobody will send on, sending to a channel nobody reads, or waiting on a lock. It keeps its memory and anything it references. I detect it by watching `runtime.NumGoroutine()` or the pprof goroutine profile grow over time, and in tests with goleak. I prevent it by giving every goroutine an exit: a `ctx.Done()` case in its `select`, or a channel that gets closed. In Dispatch, the heartbeat goroutine is stopped with its own context when the handler returns.
- 2\. What is a data race?

  Two goroutines access the same memory at the same time, at least one writes, and nothing orders the accesses (no mutex, no channel). The result is unpredictable and may only fail rarely. I run every test with `go test -race`. Fixes: a mutex, an atomic, or letting one goroutine own the data and communicate through channels.

### Week 1 (8 cards)

- 1\. PUT vs POST vs PATCH: which are idempotent?

  PUT replaces a whole resource, so repeating it gives the same result: idempotent. POST creates or triggers something, so repeating it can create duplicates: not idempotent. PATCH changes part of a resource and may or may not be idempotent ("set name to X" is, "add 1" isn't). GET and DELETE are idempotent too. Dispatch makes POST /jobs safe to retry with an Idempotency-Key header.
- 2\. Two identical requests arrive at the same instant. Walk through what happens.

  Both run `INSERT ... ON CONFLICT (api_key_id, idempotency_key) DO NOTHING`. Postgres lets one insert the row. The other sees a conflicting row; if the first transaction hasn't committed yet, it waits for it, then does nothing and returns no row. My code then reads the existing row, checks the payload hash matches, and returns the same job ID with 200. One row, two responses with the same ID. I have a test that does this with 50 concurrent requests.
- 3\. Why is "SELECT, then INSERT if not found" broken?

  It's a check-then-act race. Both requests can run the SELECT before either inserts, both see nothing, and both insert. The check and the action must be one atomic operation, which is what a unique constraint with `ON CONFLICT` gives you.
- 4\. Why a unique constraint for idempotency instead of an in-memory map?

  The map lives in one process. With several API servers, each has its own map, so two servers accept the same key. A restart forgets everything, and memory grows forever. The database constraint is shared by every server, survives restarts, and is enforced atomically by Postgres.
- 5\. What does ACID mean? What's Postgres's default isolation level, and what anomaly can it allow?

  Atomicity: all or nothing. Consistency: constraints always hold. Isolation: concurrent transactions don't see each other's partial work. Durability: committed data survives crashes. Postgres's default is Read Committed: each statement sees data committed before it started. It prevents dirty reads but allows non-repeatable reads, lost updates and write skew. Dispatch stays correct at Read Committed by relying on unique constraints and row locks rather than read-then-write logic.
- 6\. When does an index hurt performance?

  Every insert and update must also update every index, so indexes slow writes and use space. An index hurts on write-heavy tables when it's rarely used for reads, or when queries return a large part of the table, where a sequential scan is cheaper anyway. That's why Dispatch's queue index is partial: it only holds queued rows, so it stays small.
- 7\. UUID or bigserial primary key? Tradeoffs?

  Bigserial is compact and fast with ordered inserts, but it's guessable and leaks volume. Random UUIDs are unguessable and can be generated anywhere, but they're twice as big and random inserts fragment the index. UUIDv7 is time-ordered, so it keeps most of the index locality while staying unguessable. I used UUIDs for job IDs because they're exposed in the API.
- 8\. Why hash API keys? Why is SHA-256 OK for keys but not for passwords?

  If the database leaks, plain keys let attackers act as every client; hashes don't. Passwords need slow hashes like bcrypt because they're short and human-chosen, so attackers can try billions of guesses. My API keys are 32 random bytes: 2^256 possibilities, so brute force is impossible no matter how fast the hash. A fast hash also matters because the key is checked on every request.

### Week 2 (7 cards)

- 1\. How do two workers avoid claiming the same job? What breaks with SELECT then UPDATE?

  The claim is one statement: an UPDATE whose subquery selects the oldest ready job `FOR UPDATE SKIP LOCKED`. The first worker locks the row; the second skips it and takes the next. With a separate SELECT then UPDATE, both workers can select the same job before either updates it, and it runs twice.
- 2\. Compare FOR UPDATE, SKIP LOCKED and NOWAIT. When would you use each?

  All lock the selected rows. If a row is already locked: FOR UPDATE waits, NOWAIT errors immediately, SKIP LOCKED skips it. FOR UPDATE when you need that exact row (an account balance). NOWAIT when waiting is worse than failing fast (an edit lock in a UI). SKIP LOCKED for work queues, where any free job will do.
- 3\. Why bound the number of goroutines? What is backpressure?

  Goroutines are cheap but the work isn't: each job may use a DB connection, sockets and memory. Unlimited goroutines would exhaust the connection pool and overload downstream services. Backpressure means a consumer that's at capacity stops taking new work, so the pressure pushes back to the producer instead of crashing the consumer. In Dispatch, busy workers simply stop claiming, and jobs wait safely in Postgres.
- 4\. How does context cancellation reach a database query that's blocked?

  The ctx is passed into the pgx call. When it's cancelled, pgx sends Postgres a cancel request for that query over a separate connection and returns `context.Canceled`. That only works because ctx is passed through every layer.
- 5\. Your pool has 10 connections and you run 50 workers. What happens?

  It works, as long as connections are held only during queries. Workers hold a connection for the claim and the status update, not while the handler runs. When more than 10 need one at once, the rest wait in the pool until one is free or their ctx expires. If I held a transaction open during the handler, 10 slow jobs would block all 50 workers and the API.
- 6\. Why is the queue index partial (WHERE status = 'queued')?

  The claim query only looks for queued jobs, and over time almost all rows are finished. A partial index `WHERE status = 'queued'` contains only the rows the query needs, sorted by run\_at, so it stays tiny and in memory and costs little to maintain. EXPLAIN ANALYZE shows an index scan on it instead of a sequential scan.
- 7\. Why shouldn't the connection pool be 1,000?

  Each Postgres connection is a separate server process with its own memory. Past a few times the number of CPU cores, more connections only add context switching and lock contention, so throughput goes down. Postgres also has a max\_connections limit shared by every server. A small pool with queueing in the app is faster.

### Week 3 (8 cards)

- 1\. Why is exactly-once delivery impossible? What can you guarantee instead?

  The side effect and the record of it live in different systems that can't commit together. If a worker crashes after doing the work but before recording it, it looks exactly like a crash before doing the work, so the system must either retry and risk a duplicate or not retry and risk losing it. Dispatch guarantees at-least-once and requires idempotent handlers, which gives effectively-once results.
- 2\. A worker pauses longer than its lease, then finishes. What happens? How does fencing help?

  While it's frozen, its lease expires, the reaper requeues the job and another worker claims it, which increments attempts. When the old worker wakes and tries to mark the job complete, the update requires `locked_by = me AND attempts = my attempt`. Both changed, so 0 rows update and it discards its result. That's fencing. It protects the database state; the duplicate side effect is handled by idempotent handlers. Its heartbeat would also fail the same check and cancel the job.
- 3\. Why use the database's now() for leases instead of each server's clock?

  App servers' clocks drift and can jump. If each worker computed lease expiry with its own clock, a worker with a fast clock could make the reaper reclaim healthy jobs, or a slow one could keep dead leases alive. Using one clock, the database's, for setting and checking leases removes clock skew entirely.
- 4\. What is the thundering herd problem? Why does jitter help?

  When many clients fail together, for example when a service goes down, and they all retry on the same schedule, they hit the recovering service in synchronized waves and knock it over again. Jitter randomizes each retry delay so the retries spread out evenly. Dispatch uses exponential backoff with full jitter, and jitter on idle polling too.
- 5\. What is a poison message? What should the system do with one?

  A job that can never succeed, like a malformed payload that crashes the handler. Retrying forever wastes capacity. Dispatch caps attempts; after max\_attempts the job goes to the dead state with its error and attempt history, so a human can inspect it, fix the cause and replay it. Errors known to be permanent, like a 400 response, go to dead immediately.
- 6\. You write to the DB, then publish to a queue, and crash in between. What happens? How does the outbox fix it?

  The data is saved but the message is lost (or the reverse), because two systems can't be updated atomically: the dual-write problem. The outbox pattern writes the message into an outbox table in the same transaction as the data, and a relay publishes outbox rows afterwards, retrying until done, so delivery is at-least-once. Dispatch avoids the problem for enqueueing because the queue is a Postgres table: an app can insert its data and the job in one transaction.
- 7\. Walk through what happens to in-flight jobs on SIGTERM, step by step.

  The signal cancels the claim context, so workers stop taking new jobs. Running jobs have a separate context, so they continue. The process waits up to a drain timeout. Jobs that finish are completed normally. Jobs still running at the timeout get their context cancelled and are released back to queued with a fenced update, so another worker picks them up right away. Final DB writes use a fresh short context. Then the pool closes and the process exits 0. If it gets SIGKILL instead, nothing runs, and the lease expiry and reaper recover the jobs.
- 8\. Which retries are safe? Why must handlers be idempotent?

  Retrying an idempotent operation is always safe; retrying a non-idempotent one can duplicate effects like charges or emails. Since Dispatch is at-least-once, any job can run twice (worker crash after the side effect, zombie, or lost success update), so handlers must be idempotent: use the job ID as an idempotency key downstream, upserts, or dedup by event ID. Retry only temporary errors like timeouts, 5xx and 429.

### Week 4 (9 cards)

- 1\. How do you sign and verify a webhook? Why include a timestamp?

  The sender computes HMAC-SHA256 with a shared secret over `timestamp.body` and sends the signature and timestamp as headers. The receiver recomputes it over the raw body and compares in constant time. The timestamp stops replay attacks: a captured webhook can't be resent later because the receiver rejects old timestamps, and changing the timestamp breaks the signature.
- 2\. Why use hmac.Equal instead of ==?

  `==` stops at the first differing byte, so response time leaks how many leading bytes were right, and an attacker can rebuild a valid signature byte by byte. hmac.Equal takes the same time regardless of where they differ.
- 3\. What is SSRF, and how does a webhook service expose you to it?

  Server-side request forgery: making a server send requests to places the attacker can't reach directly. A webhook service fetches customer-supplied URLs from inside your network, so a customer can point it at the cloud metadata service, internal databases or admin panels. Dispatch blocks loopback, private, link-local, multicast and unspecified IPs in the dialer's Control function, which checks the actual IP after DNS resolution, so DNS rebinding doesn't bypass it. It also blocks redirects and non-HTTP schemes.
- 4\. Explain p50, p95 and p99. Why do averages mislead?

  pN is the latency that N% of requests are faster than. p50 is the typical experience; p99 is the slow tail, 1 in 100. Averages hide the tail: a few very slow requests and many fast ones produce an average that describes nobody. At scale, users hit the tail constantly, so I report p50, p95 and p99.
- 5\. How would you find a memory leak in a running Go service?

  Expose pprof on an internal port. Take a heap profile, let traffic run, take another and diff them with `-base` to see what grew. Check the goroutine count and profile for leaked goroutines. Common causes are blocked goroutines, unstopped tickers, ever-growing maps and unclosed response bodies.
- 6\. What's the difference between liveness and readiness checks?

  Liveness asks if the process is alive; failing it gets the process restarted, so it should not check dependencies. Readiness asks if it can serve traffic now; failing it removes it from the load balancer without a restart, so it checks the database. If liveness checked the database, a database blip would restart every server.
- 7\. Counters, gauges, histograms: give an example of each for this system.

  A counter only increases: jobs processed by type and outcome. A gauge is a current value that goes up and down: queue depth, in-flight jobs. A histogram puts observations into buckets so you can compute percentiles: job duration, enqueue-to-start latency.
- 8\. How would you scale Dispatch 10x?

  First find the bottleneck, which is Postgres. Then: batch claiming to cut round trips, LISTEN/NOTIFY to replace polling, separate queues and worker pools per job type, keep the hot table small by archiving or partitioning finished jobs and tuning autovacuum, and shard by tenant across databases. Beyond that, move to a log-based system like Kafka and give up transactional enqueue.
- 9\. What would you change if you rebuilt it?

  Give your own honest answer, from something you actually ran into. Ideas: use LISTEN/NOTIFY from the start instead of polling; add per-tenant rate limits and fairness so one customer can't flood the queue; store webhook secrets per customer and support rotation; set a job timeout per job type instead of one global value; archive finished jobs from day one. The interviewer is testing whether you can criticize your own work.

## Presenting the project

In an interview, "tell me about a project" is your chance to steer the next 20 minutes toward topics you've prepared. Lead with the problem and one hard failure case, and the interviewer will follow you into Week 3, where you're strongest.

### The 2-minute walkthrough

Practice this out loud until it takes under 2 minutes. Fill in your real numbers.

1. **The problem (15s):** "Apps need to run slow or unreliable work, like sending webhooks, outside the request. I built Dispatch, a background job queue in Go on PostgreSQL, focused on never losing a job when machines crash."
2. **The design (30s):** "Clients enqueue over an authenticated HTTP API with idempotency keys, so retries never create duplicates. Postgres is the queue: workers claim jobs with `FOR UPDATE SKIP LOCKED`, so many workers pull from one table without ever taking the same job. Delivery is at-least-once."
3. **One failure you handled (45s):** "The interesting part was crashes. Workers hold a lease on each job and renew it with heartbeats. If a worker is killed, the lease expires and a reaper requeues the job. The tricky case is a worker that freezes, say a long GC pause, and wakes up after its job was given to someone else. I use the attempt number as a fencing token: every completion update must match the current owner and attempt, so the zombie's write is rejected. I tested it by killing random workers during a 10,000-job load test: zero jobs lost."
4. **One tradeoff (20s):** "Using Postgres instead of Redis or Kafka caps throughput at around X jobs per second on my machine, but it gives transactional enqueue and one fewer system to operate. If I needed 10x, I'd add batch claiming and LISTEN/NOTIFY, then partition the table."

### Resume bullets

Put Dispatch **first** in your Projects section, and move Go and backend skills to the front of your skills list. Only use numbers you measured:

- Built **Dispatch**, a distributed background job queue in **Go** and **PostgreSQL**, using `FOR UPDATE SKIP LOCKED` for contention-free job claiming; sustained **\[X\] jobs/sec** at **\[Y\] ms p95** across 3 worker replicas.
- Implemented lease-based crash recovery with heartbeats, fencing tokens against zombie workers, exponential backoff with jitter, and dead-letter replay; **zero jobs lost** across **\[N\]** random worker-kill chaos runs.
- Shipped idempotent enqueue backed by unique constraints (verified with 50 concurrent duplicate requests), HMAC-signed webhooks with replay protection and an SSRF guard, and a race-free integration test suite using Testcontainers.

### Tough follow-up questions

Interviewers dig into whatever you mention. Be ready for these:

| They ask | What a strong answer covers |
| --- | --- |
| "Why not just use Redis or RabbitMQ?" | Transactional enqueue with app data, one less system, durable by default, SQL for inspecting jobs; cost is lower peak throughput. Mention River/Oban use the same approach |
| "What if Postgres goes down?" | Enqueue fails (clients get 5xx and retry with their idempotency key); workers' claims fail and they back off; nothing is lost because nothing was acknowledged. HA needs a replica with failover |
| "Can a job run twice? When?" | Yes: crash after the side effect but before recording success, a zombie, or a lost network reply to the complete update. That's why handlers are idempotent |
| "How do you pick the lease length?" | Longer than the usual heartbeat gap plus DB hiccups (heartbeat every lease/3), but short enough that recovery after a crash is quick. 30s lease, 10s heartbeat |
| "What happens to a job that takes 2 hours?" | Heartbeats keep the lease alive; the per-job timeout must be raised for that job type. Better: break it into smaller jobs |
| "How do you stop one customer flooding the queue?" | Not built yet (honest): per-tenant rate limits, fair scheduling across tenants, separate queues |
| "How do you test concurrency bugs?" | `-race` on every test, real Postgres via Testcontainers, the 50-concurrent idempotency test, 3 workers x 1,000 jobs exactly-once test, kill -9 and zombie tests |
| "Where did you get stuck?" | A real story from your NOTES.md: what broke, how you found it, what you learned |

### Being honest about AI help

You used a reference implementation as an answer key. If asked, say it plainly: "I wrote it myself and compared against a reference when I was stuck, then rewrote those parts from memory." What matters to an interviewer is that you can explain and change every line. If there's any part you can't explain, go back and rebuild it before the interview.

### Last 2 days: mock interviews

Ask a friend to fire questions from the interview section at you in random order, and record yourself. For every answer that rambles, skips the failure case, or says "basically" three times, rewrite it in two or three sentences and say it again.

## Cheat sheet

Read this the morning of an interview. If any line doesn't make sense, go back to its week.

### The 10 sentences that explain Dispatch

1. Postgres is the queue; workers coordinate only through rows and locks.
2. Enqueue is idempotent: a unique constraint on (api\_key, idempotency\_key) plus `ON CONFLICT DO NOTHING`.
3. Workers claim with one UPDATE using `FOR UPDATE SKIP LOCKED`, so no two workers get the same job.
4. A partial index on queued jobs keeps the claim fast as the table grows.
5. A claimed job has a lease (30s) that a heartbeat renews (every 10s).
6. If a worker dies, the lease expires and the reaper requeues the job.
7. Every status update is fenced by `locked_by` and `attempts`, so a zombie worker can't overwrite a newer run.
8. Failures retry with exponential backoff and full jitter via a future `run_at`; after max attempts, jobs go to `dead` and can be replayed.
9. Delivery is at-least-once, so handlers must be idempotent.
10. Webhooks are HMAC-signed with a timestamp, sent through a dialer that blocks private IPs.

### Glossary

| Term | In one line |
| --- | --- |
| Idempotent | Doing it twice has the same effect as once |
| Check-then-act race | Reading, deciding, then writing, while someone else writes in between |
| ACID | Atomic, Consistent, Isolated, Durable: what a transaction guarantees |
| Read Committed | Postgres default: each statement sees only committed data |
| Partial index | An index over only the rows matching a WHERE clause |
| SKIP LOCKED | Skip rows another transaction has locked instead of waiting |
| Backpressure | A busy consumer stops taking work, so pressure moves back upstream |
| Lease | A lock with an expiry time |
| Heartbeat | A periodic "still alive" that renews the lease |
| Reaper | Background loop that requeues jobs with expired leases |
| Zombie worker | A worker that wakes up believing it still owns a job it lost |
| Fencing token | An increasing number every write must present; stale holders are rejected |
| At-least-once | Never lost, may run twice |
| Exponential backoff | Each retry waits twice as long as the last |
| Jitter | Randomness in delays so clients don't act in sync |
| Thundering herd | Many clients retrying at once, overwhelming a recovering service |
| Poison message | A job that can never succeed |
| Dead-letter queue | Where jobs go after too many failures, for humans to inspect |
| Dual-write problem | Two systems can't be updated atomically |
| Outbox pattern | Write the message into the database in the same transaction; relay it later |
| Graceful shutdown | Stop taking work, finish or release in-flight work, then exit |
| HMAC | A hash keyed with a secret, proving origin and integrity |
| Replay attack | Resending a captured valid message |
| Timing attack | Learning secrets from how long comparisons take |
| SSRF | Tricking a server into requesting internal URLs |
| DNS rebinding | A hostname resolving to a safe IP when checked, an internal one when used |
| Liveness / readiness | "Restart me if this fails" / "don't send me traffic if this fails" |
| p95 | 95% of requests were faster than this |
| pprof | Go's built-in CPU, memory and goroutine profiler |
| 12-factor config | All config from environment variables |

### Numbers to remember

| What | Value in Dispatch |
| --- | --- |
| Lease length | 30 s |
| Heartbeat interval | 10 s (lease / 3) |
| Max attempts | 5 |
| Retry delay | random in \[0, 2^attempt s\], capped at 10 min |
| Idle poll backoff | 50 ms doubling to \~2 s, with jitter |
| Request body limit | 1 MB |
| Webhook timeout | 10 s |
| Signature max age | 5 min |
| Drain timeout on SIGTERM | 20 s (inside a 30 s grace period) |
| Postgres default max\_connections | 100 |

### Before you send any resume

- [ ] All four week gates passed, with tests under `-race`
- [ ] Load test and chaos numbers recorded in the README, with the machine they ran on
- [ ] `docs/design-at-least-once.md` committed
- [ ] README has the architecture diagram, setup steps, benchmarks and tradeoffs
- [ ] You can give the 2-minute walkthrough without notes
- [ ] You can answer every question in the interview section in your own words
