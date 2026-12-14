# Dispatch 

### A Distributed Background Job Queue Built in Go

Dispatch is a distributed background job processing system built using **Go and PostgreSQL**, designed to execute asynchronous tasks reliably across multiple worker processes.

It provides an HTTP API for submitting jobs, persistent job storage, concurrent worker execution, automatic retries, lease-based crash recovery, and protection against duplicate job submissions.

The goal is simple: **make background job execution reliable, even when workers crash, requests get retried, or multiple workers compete for the same workload.**

---

## Key Features

- **Persistent Job Queue:** PostgreSQL acts as the single source of truth for jobs and their execution state.
- **Concurrent Workers:** Multiple workers process jobs simultaneously using Go goroutines.
- **Safe Job Claiming:** Uses PostgreSQL `FOR UPDATE SKIP LOCKED` to prevent workers from claiming the same available job concurrently.
- **Idempotent Job Creation:** Prevents duplicate jobs when clients retry requests using idempotency keys.
- **Lease-Based Execution:** Workers acquire time-limited leases while processing jobs.
- **Heartbeat Mechanism:** Workers periodically renew their leases to indicate that they are still alive.
- **Crash Recovery:** Expired jobs are detected and recovered by a background reaper.
- **Fencing Tokens:** Prevents stale or zombie workers from modifying jobs after losing ownership.
- **Automatic Retries:** Failed jobs are retried using exponential backoff with jitter.
- **Dead Letter Queue:** Jobs exceeding their maximum retry attempts are moved to a terminal failed state for inspection and replay.
- **Secure API Authentication:** API keys are generated randomly and stored as SHA-256 hashes.
- **Signed Webhooks:** HMAC-SHA256 signatures with timestamp-based replay protection.
- **Observability:** Structured logging, health checks, performance profiling and load testing.
- **Graceful Shutdown:** Handles termination signals and safely drains or releases in-flight work.

---

## Architecture

Dispatch follows a PostgreSQL-backed distributed worker architecture.

```mermaid
flowchart TD
    A[Client Application] -->|HTTP Request| B[API Server]
    B -->|Authentication and Validation| C[Job Store]
    C -->|Persist Job| D[(PostgreSQL)]

    D --> E[Worker 1]
    D --> F[Worker 2]
    D --> G[Worker N]

    E --> H[Job Handler]
    F --> H
    G --> H

    E -->|Heartbeat / Completion| D
    F -->|Heartbeat / Completion| D
    G -->|Heartbeat / Completion| D

    I[Reaper] -->|Recover Expired Leases| D
    J[Scheduler / Retry Logic] -->|Requeue Eligible Jobs| D

    H --> K[Webhook Delivery]
    K --> L[External Service]
```

### Core Components

| Component | Responsibility |
|---|---|
| API Server | Accepts job submissions, authenticates clients and exposes job endpoints. |
| PostgreSQL | Stores jobs, attempts, API keys and execution state. |
| Worker Processes | Claim and execute jobs concurrently. |
| Job Store | Encapsulates database operations and job lifecycle transitions. |
| Heartbeat | Renews active worker leases. |
| Reaper | Detects expired leases and recovers abandoned jobs. |
| Retry Mechanism | Reschedules failed jobs using exponential backoff. |
| Webhook Sender | Delivers signed HTTP callbacks to external services. |

---

## Technology Stack

| Category | Technology |
|---|---|
| Language | Go |
| HTTP Framework | Chi |
| Database | PostgreSQL |
| Database Driver | pgx |
| Migrations | golang-migrate |
| Concurrency | Goroutines, Channels, Context |
| Job Coordination | PostgreSQL Row-Level Locking |
| Authentication | API Keys, SHA-256 |
| Webhook Security | HMAC-SHA256 |
| Testing | Go Testing, Testify, Testcontainers |
| Containerization | Docker, Docker Compose |
| Performance Analysis | Go pprof, k6 / Custom Load Testing |
| Logging | Go slog |

---

## How Dispatch Works

### 1. Job Submission

A client submits a job through the HTTP API.

Each request includes an API key for authentication and an idempotency key to prevent duplicate job creation.

### 2. Persistent Storage

The API validates the request and stores the job in PostgreSQL.

The job is persisted before the API responds, ensuring that accepted jobs survive application restarts.

### 3. Job Claiming

Workers continuously poll PostgreSQL for available jobs.

The claim operation uses:

`SELECT ... FOR UPDATE SKIP LOCKED`

This allows multiple workers to compete for jobs without blocking one another on already-claimed rows.

### 4. Job Execution

Once claimed, a worker executes the registered handler.

Each execution has a limited lease duration, and the worker periodically sends heartbeats to renew that lease.

### 5. Failure Recovery

If a worker crashes or stops renewing its lease, the reaper identifies the expired job.

The job can then be requeued for another execution.

### 6. Retry and Dead Letter Handling

Failed jobs are retried with exponential backoff and randomized jitter.

After exhausting the configured retry attempts, a job transitions to the dead state and can be inspected or replayed.

### 7. Completion

Successful jobs are marked as completed in PostgreSQL, along with their execution history.

---

## Reliability and Fault Tolerance

Reliability is one of the primary design goals of Dispatch.

### At-Least-Once Delivery

Dispatch follows an at-least-once execution model.

A job may execute more than once in certain failure scenarios, such as when a worker completes an external side effect but crashes before recording completion.

Therefore, job handlers should be designed to be idempotent wherever possible.

### Lease-Based Recovery

Workers acquire leases when claiming jobs. Heartbeats periodically extend those leases.

If a worker disappears, expired leases allow abandoned jobs to be recovered.

### Fencing Tokens

A worker that loses its lease must not be allowed to complete a job after another worker has reclaimed it.

Dispatch uses attempt-based fencing to reject stale worker updates.

### Retry Strategy

Failed jobs are rescheduled using exponential backoff with jitter to avoid synchronized retry spikes.

### Graceful Shutdown

On receiving SIGTERM or SIGINT, the worker stops accepting new work and safely handles in-flight execution within the configured shutdown timeout.

---

## Security

Dispatch incorporates several security mechanisms:

- API key authentication for protected endpoints.
- SHA-256 hashing of API keys before database storage.
- Request body size limits.
- HMAC-SHA256 webhook signing.
- Timestamp validation to prevent replay attacks.
- SSRF protection for outbound webhook requests.
- Environment-based configuration for sensitive values.

---

## API Reference

Base URL:

`http://localhost:8080`

### Authentication

Protected endpoints require an API key:

`Authorization: Bearer YOUR_API_KEY`

### Create a Job

`POST /jobs`

Headers:

```http
Authorization: Bearer YOUR_API_KEY
Idempotency-Key: unique-request-key
Content-Type: application/json
```

Request:

```json
{
  "type": "echo",
  "payload": {
    "message": "Hello from Dispatch"
  }
}
```

### Get Job Details

`GET /jobs/{id}`

Example:

```bash
curl http://localhost:8080/jobs/JOB_ID \
  -H "Authorization: Bearer YOUR_API_KEY"
```

### Health Checks

Use the health endpoints provided by the deployed API to check service liveness and readiness.

---

## Database Design

PostgreSQL maintains the persistent state of the queue.

The primary data structures include:

| Table | Purpose |
|---|---|
| `jobs` | Stores job payloads, status, scheduling and execution metadata. |
| `job_attempts` | Maintains execution history and attempt outcomes. |
| `api_keys` | Stores API key hashes and associated metadata. |

The database also uses indexes and constraints to support efficient job claiming and enforce idempotent job creation.

---

## Getting Started

### Prerequisites

Make sure you have installed:

- Go 1.26+
- Docker
- Docker Compose
- golang-migrate CLI
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/dispatch.git

cd dispatch
```

### 2. Configure Environment Variables

Create your local environment file:

```bash
cp .env.example .env
```

Configure the required variables:

```env
DATABASE_URL=postgres://dispatch:dispatch@localhost:5432/dispatch?sslmode=disable

HTTP_ADDR=:8080

WORKER_CONCURRENCY=10

LEASE_SECONDS=30

JOB_TIMEOUT_SECONDS=60
```

Keep `.env` out of version control.

### 3. Start PostgreSQL

```bash
docker compose up -d postgres
```

### 4. Run Database Migrations

```bash
make migrate
```

### 5. Generate an API Key

```bash
make keygen
```

Save the generated API key securely. It is displayed only once.

### 6. Start the API Server

```bash
make run-api
```

### 7. Start a Worker

In another terminal:

```bash
make run-worker
```

You can start multiple worker processes to process jobs concurrently.

---

## Testing

Dispatch uses unit tests and integration tests with real PostgreSQL instances through Testcontainers.

Run the complete test suite:

```bash
make test
```

Run tests with the Go race detector:

```bash
go test -race ./...
```

Run static analysis:

```bash
go vet ./...
```

Important reliability tests include:

- Concurrent idempotent job submissions.
- Multiple workers claiming jobs simultaneously.
- Worker crash and expired lease recovery.
- Zombie worker rejection using fencing tokens.
- Retry and dead-letter transitions.
- Graceful shutdown and in-flight job handling.

---

## Performance and Benchmarking

Dispatch includes a load-testing workflow to measure throughput and end-to-end job execution latency.

The benchmark measures:

- Jobs processed per second.
- p50 execution latency.
- p95 execution latency.
- p99 execution latency.
- Job recovery during worker failures.

### Benchmark Results

| Metric | Result |
|---|---|
| Total Jobs | [Measured value] |
| Worker Replicas | [Measured value] |
| Throughput | [X] jobs/sec |
| p50 Latency | [X] ms |
| p95 Latency | [X] ms |
| p99 Latency | [X] ms |
| Jobs Lost During Chaos Testing | [Measured value] |

**Test Environment**

- CPU: [Processor]
- RAM: [Memory]
- OS: [Operating System]
- Database: PostgreSQL [Version]

*Benchmark results should be populated using actual load-test executions.*

---

## Design Decisions and Trade-offs

### Why PostgreSQL instead of Redis or Kafka?

PostgreSQL provides durable storage, transactions, constraints and row-level locking.

Using PostgreSQL as the queue avoids introducing another infrastructure dependency and allows job creation and persistence to happen transactionally.

The trade-off is that database contention and polling overhead can eventually limit throughput.

### Why SKIP LOCKED?

`FOR UPDATE SKIP LOCKED` allows multiple workers to claim different available jobs concurrently without waiting for rows already locked by other workers.

### Why At-Least-Once Instead of Exactly-Once?

Exactly-once execution across external systems cannot be guaranteed simply by updating a database transaction.

Dispatch uses at-least-once delivery with idempotency, leases and fencing to provide reliable execution while handling unavoidable duplicate execution scenarios.

### How Would Dispatch Scale Further?

Potential improvements include:

- Batch job claiming to reduce database round trips.
- PostgreSQL LISTEN/NOTIFY to reduce polling overhead.
- Partitioning large job tables.
- Separating workload queues.
- Adding horizontal worker replicas.
- Introducing dedicated scheduling infrastructure if workload demands increase.

---

## Future Improvements

Potential extensions include:

- Priority-based job scheduling.
- Named queues.
- Cron and recurring jobs.
- Workflow DAG execution.
- Prometheus metrics and Grafana dashboards.
- Per-API-key rate limiting.
- React-based monitoring dashboard.
- Circuit breakers for webhook destinations.

---

## Project Goals

Dispatch was built to explore practical distributed systems concepts through implementation rather than relying solely on theoretical explanations.

Key engineering concepts explored:

- Concurrent programming in Go.
- Database transactions and isolation.
- Distributed job coordination.
- Fault tolerance and crash recovery.
- Lease management and fencing.
- Retry strategies and backoff algorithms.
- API security.
- Observability and performance engineering.

---

## Author

**Prayag Srivastava**

B.Tech CSE | IIIT Nagpur

[GitHub](https://github.com/YOUR_USERNAME) · [LinkedIn](https://www.linkedin.com/in/prayag-srivastava-30b57a333/)

---

*Built with Go, PostgreSQL and a focus on reliable distributed systems.*
