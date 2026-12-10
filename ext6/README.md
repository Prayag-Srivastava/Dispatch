# Extension 6: Workflow DAGs

Builds on `ext5/` (and `week4/`: see `week4/README.md` for the architecture,
setup, load/chaos tests and benchmarks).

A **workflow** is a set of steps with dependencies, forming a DAG (directed
acyclic graph). In the diamond below, `send_email` and `provision_trial`
both depend on `create_user`, so they run **in parallel** after it
(fan-out). `notify_slack` depends on both, so it waits for both (fan-in).

```
             create_user
             /         \
     send_email     provision_trial
             \         /
            notify_slack
```

Each step becomes an ordinary job once all of its dependencies have
succeeded. Workers don't know about workflows at all. The store advances
the workflow inside `Complete`.

## What was added

| File | What |
| --- | --- |
| `migrations/005_workflows.up/down.sql` (new) | `workflow_runs`, `workflow_steps` (with `remaining_deps`), `jobs.workflow_run_id` / `workflow_step`, and a trigger that fails the run when a step's job goes `dead` |
| `internal/workflow/dag.go` (new) | `Validate`: unknown dependencies, self and duplicate dependencies, and **cycles (Kahn's algorithm)**. Returns one valid run order |
| `internal/store/workflows.go` (new) | `CreateWorkflow` (run, steps and root jobs in one transaction), `advanceWorkflow`, `GetWorkflow` |
| `internal/store/lifecycle.go` | `Complete` of a workflow step = fenced complete **plus** advance, in **one transaction**. `finishAttempt` takes a `querier` (pool or transaction) |
| `internal/store/store.go`, `jobs.go` | `Job.WorkflowRunID`, `Job.WorkflowStep` (in the JSON when set) |
| `internal/api/workflows.go` (new) | `POST /workflows` (201, 400, 413, 422 for a cycle or bad graph), `GET /workflows/{id}` |

## How it works

**Create** (one transaction): insert the run; insert every step with
`remaining_deps` = its number of dependencies; enqueue a job for every step
with no dependencies. Either all of it exists or none of it does.

**Advance** (inside `Complete`'s transaction, after the fenced update):

```sql
UPDATE workflow_steps
SET remaining_deps = remaining_deps - 1
WHERE run_id = $1 AND $2 = ANY(depends_on) AND status = 'pending'
RETURNING name, job_type, payload, remaining_deps;
```

Every returned row with `remaining_deps = 0` gets its job, with the
idempotency key `wf:<run>:<step>`. When no step is left that isn't
`succeeded`, the run is `succeeded`.

- **Why fan-in is safe.** B and C can finish at the same instant. The first
  UPDATE locks D's row. The second waits for that lock, then decrements the
  value that's already been decremented, because Postgres computes
  `remaining_deps - 1` on the current row. Exactly one of them sees 0.
  `TestWorkflow_FanInExactlyOnce` races them 20 times. The mutation check
  below shows what happens with read-in-Go-then-write-back.
- **Why the same transaction as `Complete`.** If "step succeeded" committed
  and the worker crashed before advancing, D would never be enqueued and the
  workflow would hang forever: the dual-write problem. And if the fenced
  update matches 0 rows (a zombie), the whole transaction rolls back, so a
  zombie can't advance the workflow either (`TestWorkflow_ZombieCannotAdvance`).
- **Failure.** A step's job can go `dead` in three places: `Kill`, `Fail` on
  the last attempt, and the reaper on the last attempt. A trigger on
  `jobs.status` handles all three in the same transaction as the UPDATE.
  The step is marked `failed`, every `pending` step `cancelled`, and the run
  `failed`.

## How to run

```bash
docker compose up -d --build
KEY=$(docker compose run --rm --entrypoint /app/keygen api -name wf)   # Git Bash: prefix MSYS_NO_PATHCONV=1

curl -s -X POST localhost:8080/workflows -H "Authorization: Bearer $KEY" -d '{
  "name": "onboarding",
  "steps": {
    "create_user":     {"type": "echo"},
    "send_email":      {"type": "echo", "depends_on": ["create_user"]},
    "provision_trial": {"type": "echo", "depends_on": ["create_user"]},
    "notify_slack":    {"type": "echo", "depends_on": ["send_email", "provision_trial"]}}}'
# -> 201, run "running": create_user "queued", the others "pending"

curl -s localhost:8080/workflows/<id> -H "Authorization: Bearer $KEY"
# -> run "succeeded", every step "succeeded" with its job_id
```

A `webhook` step takes the usual payload: `"payload": {"url": "...", "body": {...}}`.

**Seen working (live run for this reference):** on the compose stack, the
diamond above came back `running` with only `create_user` queued. Two
seconds later it was `succeeded`, with all four steps `succeeded`. The
two-step cycle `a ↔ b` got **422**.

## How to test

```bash
go vet ./...
make test        # go test -race ./...  (Docker must be running)
```

Verified in `golang:1.26` on Linux: **all tests pass under `-race`** (99
test and subtest results).

From the test logs (2 runs):

- **Diamond:** A took 501 ms. B and C (500 ms each) overlapped by 500 ms, so they ran fully in parallel. D started 33–35 ms after the later of the two finished.
- **100 concurrent diamonds** (400 jobs, 3 workers × 8 loops, 5 ms steps): all succeeded 678–755 ms after the last was created. Every job ran exactly once.

**Mutation checks** (each change made, test run, change reverted):

| Change | Result |
| --- | --- |
| Read `remaining_deps` into Go, then write back `n-1` (lost update) | `TestWorkflow_FanInExactlyOnce` fails: `0 D jobs, remaining_deps 1`. Both parents read 2 and wrote 1, so D never runs and the workflow hangs |
| Drop the `jobs_dead_fails_workflow` trigger | `TestWorkflow_DeadStepFailsRun` fails: run still `running`, `d` still `pending` forever |

## "Done when" checks

| Check | Proof |
| --- | --- |
| The diamond runs A, then B and C in parallel, then D exactly once | `TestWorkflow_DiamondRunsInOrder` (real worker; checks start/end times and run counts) |
| A cycle is rejected with 422 | `TestWorkflows_API` (and `TestValidate_Rejects` for the algorithm) |
| 100 concurrent diamonds all finish, every D exactly once, under `-race` | `TestWorkflow_100ConcurrentDiamonds` |
| Fan-in enqueues D exactly once when B and C finish at the same instant | `TestWorkflow_FanInExactlyOnce` |
| Create stores the run and steps and enqueues only roots | `TestWorkflow_CreateEnqueuesRootsOnly` |
| A zombie's Complete doesn't advance the workflow | `TestWorkflow_ZombieCannotAdvance` |
| A dead step (Kill / last Fail / last reap) fails the run and cancels pending steps | `TestWorkflow_DeadStepFailsRun` |
| The last step's success marks the run succeeded | `TestWorkflow_LastStepSucceedsRun` |
| `GET /workflows/{id}` shows every step; other keys get 404 | `TestWorkflows_API` |
| Every earlier check | their tests, unchanged |

## Differences from HANDBOOK.md

1. **`validateDAG` is `workflow.Validate` in `internal/workflow/dag.go`** (the handbook gives no file). It also returns a valid run order, and rejects a step depending on itself, the same dependency listed twice, and an empty workflow. It processes ready steps in sorted FIFO order (the handbook pops a stack), so the order is the same on every run. The error lists the steps stuck in the cycle.
2. **Failure is handled by a database trigger** (`jobs_dead_fails_workflow`). The handbook says what must happen but not where. A job dies in three code paths (Kill, last Fail, reaper), and the trigger covers all three and any future one, atomically.
3. **`workflow_steps.status` has a CHECK constraint**: `pending`, `queued` (its job exists), `succeeded`, `failed`, `cancelled`.
4. **The advance UPDATE adds `AND status = 'pending'`**, so steps already cancelled by a failed run aren't touched. The "run succeeded" UPDATE checks `status = 'running'`, so a failed run stays failed.
5. **Only workflow steps use a transaction in `Complete`.** Ordinary jobs keep Week 4's single-statement CTE (the pprof fix). `finishAttempt` takes a `querier` so it can run on either the pool or a transaction.
6. **Wake-ups after commit.** Creating a workflow and advancing one call `notifyQueue` after the commit (Extension 2), so new step jobs start immediately.
7. **Request limits** (none in the handbook): 1–100 steps, step names `^[A-Za-z0-9_-]{1,64}$`, run name 1–100 characters, payload must be a JSON object (default `{}`), unknown fields rejected. Steps take an optional `payload`, because a `webhook` step needs its URL.
8. **Step jobs** go to the `default` queue with priority 0, and use the run's API key. Their JSON shows `workflow_run_id` and `workflow_step`.
9. **Known limits, by design:**
   - When the run fails, steps that are already `queued` or running still run to completion. Only `pending` steps are cancelled.
   - Replaying a dead step's job runs it again, but doesn't revive the failed run.
10. Everything in the Week 1–4 and Extension 1–5 "Differences" lists still applies.
