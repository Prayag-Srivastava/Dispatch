# Extension 5: Prometheus metrics and Grafana

Builds on `ext4/` (and `week4/`: see `week4/README.md` for the architecture,
setup, load/chaos tests and benchmarks).

Logs tell you what happened to one job; metrics tell you how the whole
system is doing over time. Every worker now serves `/metrics`. Prometheus
scrapes all three every 5 s, and a provisioned Grafana dashboard shows
throughput, failure rate, p95 duration and queue lag.

## What was added

| File | What |
| --- | --- |
| `internal/metrics/metrics.go` (new) | `dispatch_jobs_processed_total{type,outcome}`, `dispatch_job_duration_seconds{type}` (histogram, 10 ms–20 s), `dispatch_queue_depth{queue}`, `dispatch_queue_lag_seconds{queue}`; `JobFinished`, `SetQueueStats` |
| `internal/store/stats.go` (new) | `QueueStats`: depth and oldest-ready age per queue, one query on the partial index, database clock |
| `internal/worker/sampler.go` (new) | Refreshes the queue gauges every 10 s (`Config.StatsInterval`) |
| `internal/worker/reaper.go` | `dispatch_jobs_reaped_total`: jobs rescued from crashed workers (a kill -9'd worker records nothing itself, so this is where crashes show) |
| `internal/worker/worker.go` | `execute` records each attempt's outcome (`succeeded`, `failed`, `dead`, `released`, `lost`) and handler duration |
| `cmd/worker/main.go` | Serves `/metrics` on `METRICS_ADDR` (default `:2112`) on its own mux, separate from pprof |
| `deploy/prometheus.yml` | Scrapes every worker replica through Docker DNS (`dns_sd_configs`, name `worker`), so killed and replaced workers are found again |
| `deploy/grafana/` | Provisioned Prometheus data source and the **Dispatch** dashboard (6 panels) |
| `docker-compose.yml` | `prometheus` (`:9090`) and `grafana` (`:3000`, anonymous read-only viewing); workers get `METRICS_ADDR` |

## How to run

```bash
docker compose up -d --build
open http://localhost:3000        # the Dispatch dashboard is the home page (admin/admin to edit)
open http://localhost:9090/targets  # three dispatch-worker targets, all UP
# generate traffic: the Week 4 load test and chaos test
```

## The dashboard

| Panel | Query |
| --- | --- |
| Throughput (jobs/s) | `sum by (type) (rate(dispatch_jobs_processed_total{outcome="succeeded"}[1m]))` |
| Failure rate | `sum(rate(dispatch_jobs_processed_total{outcome=~"failed\|dead"}[5m])) / sum(rate(dispatch_jobs_processed_total[5m]))` |
| Handler duration p95 / p50 | `histogram_quantile(0.95, sum by (le, type) (rate(dispatch_job_duration_seconds_bucket[5m])))` |
| Queue lag | `max by (queue) (dispatch_queue_lag_seconds)` |
| Queue depth | `max by (queue) (dispatch_queue_depth)` |
| Outcomes and rescues | `sum by (outcome) (rate(dispatch_jobs_processed_total[1m]))` and `sum(rate(dispatch_jobs_reaped_total[1m]))`: rescues jump during the chaos test |

**Queue lag** (how long the oldest ready job has waited) is the single most
useful queue metric: rising lag means workers can't keep up. The p95 comes
from **histogram buckets summed across workers**, which you can't do with
per-worker averages or summaries.

**Cardinality:** labels are only job type, outcome and queue. A `job_id`
label would create one time series per job, millions of them, and take
Prometheus down.

## Seen working (live run for this reference)

Full compose stack on the machine described in `week4/README.md`: 40
`fail_sometimes` jobs, the Week 4 load test (10,000 jobs), then
`scripts/chaos.sh` (10,000 jobs, a random worker SIGKILLed every 3 s).

- **Load test:** 10,000 / 10,000 succeeded, **2,325 jobs/s end to end** (enqueue 2,317 req/s). That's back to Week 4's level, after the two fixes listed under Differences.
- **Chaos:** 6 workers killed, 10,000 / 10,000 succeeded, 0 lost, 5 jobs with more than one attempt. **`dispatch_jobs_reaped_total` rose by 5**, matching the 5 attempts the chaos script counted as lost.
- **Prometheus** had 3 `dispatch-worker` targets, all `up`, after the chaos run. DNS discovery found the replacement containers.
- **Every dashboard query** was evaluated through Prometheus's HTTP API and returned data: throughput by type, failure rate 0.4% (the `fail_sometimes` retries), p95 9.5 ms / p50 5 ms, lag and depth per queue, outcomes and rescues. During the chaos run, `default` lag peaked at **3.9 s** and depth at **590**.

![Grafana Dispatch dashboard during the load and chaos runs](docs/grafana-dashboard.jpg)

The first hump is the load test, the second the chaos run. The throughput
panels use `rate(...[1m])`, so a 4-second burst of 10,000 jobs shows as a
one-minute average of about 105 jobs/s, not 2,300. Use a shorter range or
`increase()` for short bursts. The failure-rate spike at the start is 40
`fail_sometimes` jobs over a tiny denominator.

## How to test

```bash
go vet ./...
make test        # go test -race ./...  (Docker must be running)
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (88
test and subtest results). The metrics tests compare before/after values,
because metrics are process-global.

## "Done when" checks

| Check | Proof |
| --- | --- |
| Dashboard shows throughput, failure rate, p95, lag | every dashboard query evaluated against the live Prometheus during load and chaos (above) |
| Each attempt is counted with the right outcome; durations recorded | `TestMetrics_RecordsOutcomesAndDuration` |
| Depth and lag come from SQL (future jobs excluded); served-but-empty queues read 0 | `TestSampler_QueueDepthAndLag` |
| A drained queue drops to 0; stale series disappear | `TestSetQueueStats` |
| Crash recovery is visible: a reaped job increments `dispatch_jobs_reaped_total` | `TestMetrics_ReaperCountsRescues` |
| `/metrics` serves exactly the names and labels the dashboard queries | `TestMetricsEndpoint` |
| All three workers are scraped, including replacements after chaos kills | Prometheus targets (above) |
| Every earlier check | their tests, unchanged |

## Differences from HANDBOOK.md

1. **Extra metrics `dispatch_queue_lag_seconds` and `dispatch_jobs_reaped_total`.** The handbook computes lag in its sample SQL but only defines a depth gauge. The reaped counter exists because a `kill -9`'d worker reports nothing; without it, the chaos test is invisible on the dashboard.
2. **More outcome labels**: `failed` (will retry), `dead`, `released` (shutdown) and `lost` (fencing rejected our write), not only succeeded/failed.
3. **Gauges are reset on every sample**, and queues this worker serves are reported as 0 when empty. Otherwise a drained queue would keep showing its last depth forever.
4. **Every worker samples queue stats** (one cheap query every 10 s), and the dashboard takes `max by (queue)`. No leader election is needed.
5. **`/metrics` gets its own `http.Server`** (`METRICS_ADDR`, default `:2112`, `ReadHeaderTimeout` set), separate from pprof's default mux. The port isn't published; Prometheus reaches it on the Docker network.
6. **Prometheus scrapes every 5 s** (the handbook says 15 s) so the local dashboard reacts quickly, and finds replicas with `dns_sd_configs`.
7. **Grafana is provisioned from files** (data source and dashboard JSON in `deploy/grafana/`), with anonymous read-only access for local use only.
8. **Images are pinned**: `prom/prometheus:v2.55.1`, `grafana/grafana:11.3.0`. `deploy/` is in `.dockerignore`.
9. **Two fixes found while measuring this extension, made in the earlier folders themselves** (each committed there, with its tag moved):
   - **ext2:** NOTIFY inside the insert serialized commits (339 vs 2,703 inserts/s). It's now sent after commit by a coalescing notifier. See `ext2/README.md`.
   - **ext1:** compose gave `default` only 3 loops per worker; it now has 10 (`critical:4,default:10,low:2`).
10. Everything in the Week 1–4 and Extension 1–4 "Differences" lists still applies.
