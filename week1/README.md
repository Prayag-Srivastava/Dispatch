# Week 1: HTTP, data integrity, idempotency, auth

A client can create a job over HTTP with an API key, and sending the same
request twice, even 50 times at the same instant, creates exactly **one** job.
The database's `UNIQUE (api_key_id, idempotency_key)` constraint guarantees
that, not Go code.

Module: `github.com/Prayag-Srivastava/dispatch` · Go 1.26+ (see Differences).

## What was added

| Path | What it does |
| --- | --- |
| `docker-compose.yml` | Postgres 16 only (Week 4 adds the rest) |
| `.env.example`, `Makefile` | Settings and the `db-up`, `migrate`, `migrate-down`, `run-api`, `run-worker`, `keygen`, `test` targets (`run-worker` arrives in Week 2) |
| `migrations/001_init.up.sql` / `.down.sql` | `api_keys`, `jobs`, `job_attempts` |
| `internal/config/config.go` | `config.Load()` reads env vars into `config.Config` |
| `internal/db/db.go` | `db.Connect(ctx, url, maxConns)`: pgxpool + ping |
| `internal/store/store.go` | `Store`, `New`, `Job`, `NewJob`, `ErrNotFound`, `ErrIdempotencyMismatch` |
| `internal/store/apikeys.go` | `CreateAPIKey` (random key, stores only SHA-256), `APIKeyIDByHash` |
| `internal/store/jobs.go` | `CreateJob` (INSERT ... ON CONFLICT DO NOTHING, then read), `getByIdemKey`, `GetJob`, `scanJob` |
| `internal/api/server.go` | `NewRouter`: RequestID, Recoverer, logging, auth group |
| `internal/api/middleware.go` | `Auth`, `apiKeyFrom`, `logRequests` (one slog line per request with `request_id`) |
| `internal/api/respond.go` | `writeJSON`, `writeError` |
| `internal/api/jobs.go` | `CreateJob` and `GetJob` handlers |
| `cmd/api/main.go` | HTTP server with timeouts and graceful shutdown |
| `cmd/keygen/main.go` | `-name` flag, prints a new key once |
| `internal/testutil/postgres.go` | `StartPostgres(t)`: Testcontainers Postgres + all migrations |
| `internal/api/jobs_test.go` | The three Week 1 tests |
| `queries/failure_rate.sql` + `internal/store/queries_test.go` | Failure rate per job type, tested |

## The API

All routes need `Authorization: Bearer <key>` (missing or wrong key → 401).

**`POST /jobs`** with header `Idempotency-Key: <your unique key>` and body
`{"type":"echo","payload":{...},"run_at":"2030-01-01T00:00:00Z"}` (`run_at` optional):

| Status | When |
| --- | --- |
| 201 | New job created |
| 200 | Same `Idempotency-Key` and byte-for-byte same body as before: the original job |
| 400 | No `Idempotency-Key` (or longer than 255), malformed JSON, unknown field, data after the JSON object |
| 413 | Body over 1 MB |
| 422 | Missing `type`, `payload` not an object, or the key was used before with a different body |

**`GET /jobs/{id}`**: 200 with the job, or 404 if it doesn't exist, belongs to another key, or isn't a UUID.

Every response carries `X-Request-Id`, and the same ID is in the server's log line.

## How to run it

```bash
cp .env.example .env
make db-up            # Postgres in Docker
make migrate          # needs the migrate CLI (see HANDBOOK "Setup")
make keygen           # prints dk_...; save it
make run-api
```

Then the handbook's curl checks (Week 1, Days 3–4):

```bash
KEY=dk_yourkeyhere
curl -i -X POST localhost:8080/jobs -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: k1" -d '{"type":"echo","payload":{"msg":"hi"}}'      # 201, then 200
curl -i -X POST localhost:8080/jobs -H "Authorization: Bearer $KEY" \
  -H "Idempotency-Key: k1" -d '{"type":"echo","payload":{"msg":"bye"}}'     # 422
curl -i localhost:8080/jobs/<id> -H "Authorization: Bearer $KEY"            # 200
```

> **Port 5432 on this machine:** a native Windows PostgreSQL service is already
> listening on 5432. With it running, `localhost:5432` (the `DATABASE_URL` in
> `.env`) reaches that server, not the Docker one, and `make migrate` /
> `make keygen` fail to log in. Either stop that service while you work on
> Dispatch, or change the compose port to `"5433:5432"` and use
> `localhost:5433` in `.env`.

No `migrate` CLI? Run it from Docker against the compose network:

```bash
docker run --rm -v "$PWD/migrations:/migrations" --network week1_default migrate/migrate:v4.17.1 \
  -path /migrations -database "postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable" up
```

## How to test

```bash
go vet ./...
make test        # = go test -race ./...  (Docker must be running)
```

Each test starts its own throwaway Postgres container (the first run downloads
`postgres:16` and is slow).

On Windows, `-race` needs a 64-bit gcc (see `prelude/README.md`). This stage
was verified in a Linux container that talks to Docker through its socket:

```bash
docker run --rm -v "$PWD:/src" -w /src -v /var/run/docker.sock:/var/run/docker.sock \
  -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal golang:1.26 \
  sh -c 'go vet ./... && go test -race -v ./...'
```

It was also checked by hand: compose Postgres, migrate up → down 1 → up,
keygen (row has a 32-byte hash and no plain key), and every curl status above.

## "Done when" checks

| Check | Test |
| --- | --- |
| 50 identical concurrent requests create exactly 1 job (one row, all 50 responses same ID, exactly one 201) | `TestIdempotentCreate_50Concurrent` |
| 201 new / 200 repeat / 422 different payload / 400 no key header / 401 bad key / 413 2 MB body | `TestCreateJob_Statuses` (sub-tests `201_new_job`, `200_same_key_same_payload`, `422_same_key_different_payload`, `400_no_Idempotency-Key`, `401_bad_key`, `413_2_MB_body`) |
| Unknown fields, trailing data, non-object payload, missing type, `run_at` | `TestCreateJob_Statuses` (extra sub-tests) |
| A job is 404 for another key, a random UUID and a non-UUID | `TestGetJob_OtherKeyIs404` |
| Failure-rate query: 2 failed + 2 succeeded → 50.0 | `TestFailureRateQuery` (`internal/store/queries_test.go`) |
| Keys stored only as SHA-256 | `CreateAPIKey`; checked by hand: `api_keys.key_hash` is 32 bytes |
| One log line per request with `request_id` | `logRequests` (visible in the test output) |

## Differences from HANDBOOK.md

1. **Go 1.26, not 1.22.** The current testcontainers-go (v0.45) and `golang.org/x/*` modules need Go 1.26, so `go.mod` says `go 1.26.0`. Your own copy can stay on an older Go if you pin older testcontainers versions.
2. **`Makefile` uses `-include .env`** instead of `include .env`, so `make test` doesn't fail before you've created `.env`. It also adds `.PHONY`.
3. **`CreateJob` returns every column.** The handbook's INSERT returns `id, status, created_at` and builds the rest of the `Job` by hand. This version uses `RETURNING <same columns as every SELECT>` and the shared `scanJob`, so the 201 response is complete (`run_at`, `attempts`, `max_attempts`), and the code is shorter.
4. **`Auth` returns 500, not 401, when the database lookup fails.** In the handbook any error is a 401, so a database outage would look like every client's key had become invalid. Only `ErrNotFound` is a 401 now.
5. **Trailing data after the JSON object is rejected (400).** `Decode` reads one value, so `{"type":"echo","payload":{}} junk` used to be accepted. Now `dec.Token()` must return `io.EOF`.
6. **`X-Request-Id` is returned in the response header.** The handbook's text says to do this, but chi's `RequestID` middleware doesn't do it on its own, so `logRequests` sets it.
7. **Error log lines include `request_id`**, so a 500 can be traced back to its request line.
8. **`APIKeyIDByHash` and the job queries wrap errors with `%w`** and context, matching the handbook's "Errors as values" advice (its `APIKeyIDByHash` returns the bare error).
9. **Tests use `newTestServerWithPool(t)`** (returns the pool too), next to the handbook's `newTestServer(t)` (server and key). The 50-request test also releases all goroutines at once through a closed channel and checks that exactly one response was 201.
10. **`keygen` requires `-name`** and prints only the key to stdout, so scripts can capture it.
