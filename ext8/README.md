# Extension 8: Dashboard

Builds on `ext7/` (and `week4/`: see `week4/README.md` for the architecture,
setup, load/chaos tests and benchmarks).

Two read-only endpoints, and a small React page that shows the job counts,
the queue backlog and the jobs themselves, with a **Replay** button for dead
jobs.

![Dashboard: dead jobs with Replay buttons](docs/dashboard-dead.jpg)

## What was added

| File | What |
| --- | --- |
| `migrations/007_job_listing.up/down.sql` (new) | `jobs_list_idx (api_key_id, created_at DESC, id DESC)` and `jobs_list_status_idx (api_key_id, status, created_at DESC, id DESC)` |
| `internal/store/listing.go` (new) | `ListJobs` (cursor pagination), `Cursor` with opaque `Encode`/`DecodeCursor`, `JobStats`, `JobStatuses` |
| `internal/api/listing.go` (new) | `GET /jobs?status=&limit=&cursor=`, `GET /stats` |
| `internal/api/server.go` | The two routes (behind `Auth` and `RateLimit`) |
| `dashboard/` (new) | Vite + React 19 + TypeScript (strict). `src/api.ts` (typed client), `src/App.tsx` (the page), `src/styles.css` (light and dark) |

## The endpoints

```
GET /jobs?status=dead&limit=50            -> {"jobs": [...], "next_cursor": "..."}
GET /jobs?status=dead&limit=50&cursor=... -> the next page; no next_cursor on the last one
GET /stats -> {"counts": {"queued": 1, "running": 0, "succeeded": 34, "failed": 0, "dead": 4},
               "queues": [{"queue": "default", "depth": 12, "lag_seconds": 3.2}]}
```

- Both show **only the calling key's jobs**, like `GET /jobs/{id}`.
- `limit` is 1–200 (default 50); an unknown `status` or bad `limit` is 422, a cursor we didn't produce is 400.
- `counts` always has all five statuses, zeros included. `queues` lists queues with jobs ready now; a job due later isn't lag.

### Cursor, not OFFSET

```sql
SELECT ... FROM jobs
WHERE api_key_id = $1 [AND status = $s] AND (created_at, id) < ($cursor_time, $cursor_id)
ORDER BY created_at DESC, id DESC
LIMIT 51          -- one extra row: if it comes back, there's a next page
```

- **Why not OFFSET:** `OFFSET 150000` makes Postgres walk past 150,000 rows and throw them away, so deep pages get slower and slower. A cursor starts each page with an index lookup at the right spot. Measured on 200,000 jobs (`EXPLAIN ANALYZE`, `SELECT id`, so the index alone answers):

  | Page | Plan | Time |
  | --- | --- | --- |
  | first page | Index Only Scan using `jobs_list_idx` | 0.079 ms |
  | row 150,000 with `OFFSET` | same index, 150,000 rows skipped | **40.6 ms** |
  | row 150,000 with the cursor | same index, starts at the cursor | **0.097 ms** |
  | first page of `status=dead` | Index Only Scan using `jobs_list_status_idx` | 0.167 ms |

  The real query fetches whole rows, so it adds 51 table lookups to each line. The plan shape is the same.
- **Why `(created_at, id)` and not just `created_at`:** many jobs can share a `created_at` (inserted in one transaction or the same microsecond). `created_at < $last` would skip the rest of the tied jobs at every page boundary. The mutation check below shows it.
- **New jobs don't shift pages:** with OFFSET, 10 jobs arriving at the top push 10 jobs from page 1 onto page 2, and you see them twice. A cursor continues after the last job you have.
- **Opaque cursor:** base64 of `time|id`. Clients pass it back and shouldn't build it.

## The dashboard

```bash
docker compose up -d --build                        # API on :8080
docker compose run --rm --entrypoint /app/keygen api -name dash   # Git Bash: prefix MSYS_NO_PATHCONV=1
cd dashboard
npm install
npm run dev                                         # http://localhost:5173, paste the key
```

- **No CORS needed:** the page calls `/api/...`, and Vite's dev server forwards those requests to the API, so the browser only ever talks to one origin. `DISPATCH_API=http://host:port npm run dev` points it elsewhere.
- **The key** is kept in `sessionStorage`: it survives a reload and is gone when the tab closes. That's fine for a local tool. A real product would use a login and an HTTP-only cookie.
- **What it shows:**
  - five status counts; click one to filter
  - a Queues table: ready jobs and the oldest one's wait, red over 60 s
  - a Jobs table: status tabs, workflow-step tags, last error, and **Replay** on dead jobs
  - "Load 50 more" (cursor)
- **Refresh:** every 5 s. The job list refreshes only while you're on the first page, so it never throws away pages you loaded. That's 0.4 requests/s, far under the Extension 7 rate limit.
- **Errors are shown in words:** invalid key (401), rate limited (429 with the `Retry-After` seconds), API unreachable.
- `npm run build` type-checks (`tsc --noEmit`, strict) and builds `dist/`. `npm run preview` serves the build with the same proxy.

## Seen working (live run for this reference)

Compose stack and `npm run dev`, driven in a browser:

- **Seed data:** 30 `echo` jobs, 4 `webhook` jobs with `ftp://` URLs (dead on the first attempt: a permanent error), one job scheduled for 2030 in `low`, and the Extension 6 diamond workflow.
- **The page** showed `queued 1, running 0, succeeded 34, failed 0, dead 4` (30 + 4 workflow steps succeeded), an empty Queues table (the 2030 job isn't ready), and the 4 dead jobs with their errors (first screenshot).
- **Replay** on a dead job showed "Replayed d626634c: it's queued again." A worker ran it right away and the same permanent error killed it again. The database shows **2 attempt rows** for that job.
- **The "all" tab** showed the workflow steps tagged with their names (second screenshot).
- **Paging:** after 60 more jobs, the list showed "50 shown" and a "Load 50 more" button. One click: **99 rows, 99 distinct**, "that's all", no button.
- No errors in the browser console.

![Dashboard: all jobs, including workflow steps](docs/dashboard-all.jpg)

## How to test

```bash
go vet ./...
make test                        # go test -race ./...  (Docker must be running)
cd dashboard && npm run build    # type-check + build
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (111
test and subtest results). The dashboard type-checks and builds. It has no
automated UI tests; it was checked in a browser as described above.

**Mutation check:** the cursor condition was changed to `created_at < $1`
only (the handbook's literal version). `TestListJobs_CursorPagesNoGapsNoRepeats`
then failed with **3 pages, 100 jobs; want 3 and 125**: 25 of the 60 jobs
sharing one `created_at` were skipped at a page boundary.

## "Done when" checks

The handbook gives this extension no test list. These are the checks used:

| Check | Proof |
| --- | --- |
| Cursor pages never skip or repeat a job, even with 60 tied `created_at` values; order is newest first; an exact multiple doesn't produce an empty last page | `TestListJobs_CursorPagesNoGapsNoRepeats` |
| A key sees only its own jobs | `TestListJobs_OnlyOwnJobs` |
| The cursor round-trips; garbage is rejected | `TestDecodeCursor_RejectsGarbage` |
| `GET /jobs` validates its parameters, pages over HTTP, filters by status; a dead job found there can be replayed | `TestListJobs_API` |
| Counts per status (zeros included), backlog of ready jobs per queue | `TestJobStats`, `TestStats_API` |
| The page shows counts, queues and jobs; Replay works; paging works | live browser run (above) |
| Every earlier check | their tests, unchanged |

## Differences from HANDBOOK.md

1. **The cursor is `(created_at, id)`**, not `created_at` alone, so tied timestamps aren't skipped (see the mutation check). It's opaque (base64) in the API.
2. **Two new indexes** (`007_job_listing`) matching the list's order, with and without status. The handbook doesn't mention indexes for this.
3. **`/jobs` and `/stats` are scoped to the calling API key.** The handbook doesn't say, but every other endpoint is per key. So `/stats` lag is the lag of this key's ready jobs, not the global lag (that's on the Extension 5 Grafana dashboard).
4. **`limit` is 1–200** (default 50). `next_cursor` comes from fetching `limit + 1` rows, so there's no extra count query, and no empty last page.
5. **Dashboard details** the handbook leaves open: Vite + React 19 + TypeScript 7; the dev-server proxy instead of CORS; the key in `sessionStorage`; 5 s refresh; dead jobs shown by default. The dashboard isn't in Docker Compose. It's a dev tool you run with `npm run dev`. No Makefile target was added (the Makefile's targets come from the handbook).
6. The `ext7` change to `store/ratelimit.go` (`synchronous_commit = off`) is included.
7. Everything in the Week 1–4 and Extension 1–7 "Differences" lists still applies.
