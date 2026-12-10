# Design note: at-least-once delivery in Dispatch

## The guarantee

Dispatch promises **at-least-once** execution: every accepted job runs to a
final state (`succeeded` or `dead`) at least once, even if workers crash. In
exchange, a job can occasionally run **more than once**. This is the same
promise Sidekiq, SQS and most real queues make.

## Why not exactly-once?

Picture a worker that sends an email and then crashes before it writes
"succeeded" to the database. From the outside, "crashed before sending" and
"crashed after sending, before recording" look identical: the job is
`running` and its worker is gone. The system has to choose between retrying
(possibly a second email) and not retrying (possibly no email). No algorithm
can tell the two cases apart, because the side effect (the email) and the
record (the database row) live in two systems that can't commit together.
Dispatch picks "retry": losing work is worse than repeating it.

## How a job is never lost

- **Leases.** A claim doesn't lock a job forever. It leases it until
  `lease_expires_at = now() + 30s`. A dead worker can't say it died, so a
  living one keeps proving it is alive: a **heartbeat** renews the lease
  every 10 s (a third of the lease, so two missed beats are tolerated).
- **The reaper.** Every worker process runs a loop that, every 5 s, moves
  `running` jobs with an expired lease back to `queued` (or `dead` once
  `attempts >= max_attempts`, so a job that crashes every worker can't loop
  forever). It marks the abandoned attempt `lost`. Many reapers can run at
  once safely: the UPDATE's row locks let exactly one rescue each job.
- **One clock.** Every lease comparison uses Postgres's `now()`, never a
  worker's clock, so clock skew between machines can't expire a healthy lease.
- **Graceful shutdown is only an optimization.** On SIGTERM a worker stops
  claiming, lets jobs finish for up to 20 s, then releases what's left so it
  restarts at once. On `kill -9` none of that runs, and the lease is the
  safety net.

## How a late worker can't corrupt anything: fencing

A worker can freeze (GC pause, sleeping laptop, network partition) past its
lease. Meanwhile the reaper requeues its job and another worker claims it.
When the frozen worker (a **zombie**) wakes up, it still thinks it owns the
job. Every write a worker makes about a job therefore carries a **fencing
token**:

```sql
WHERE id = $1 AND locked_by = $2 AND attempts = $3 AND status = 'running'
```

`attempts` increases on every claim, so `(locked_by, attempts)` names one
specific run. The zombie's token is stale, its UPDATE matches 0 rows, and it
gets `ErrLostOwnership` and drops its result. The attempt history is updated
in the same transaction, so the history and the job row can never disagree.

## Why handlers must be idempotent

Fencing protects the database, not the outside world: the zombie's email has
already been sent. So duplicates are possible (crash after the side effect,
a zombie, or a lost reply to the `Complete` UPDATE), and handlers must be
**idempotent**, meaning running twice has the same effect as running once:

- pass the job ID as the payment provider's idempotency key;
- write with `INSERT ... ON CONFLICT DO NOTHING` keyed by the job ID;
- send webhooks with a unique event ID (`X-Dispatch-Event-Id`, Week 4) so
  receivers can drop duplicates.

At-least-once delivery plus idempotent handlers gives *effectively*
exactly-once results.

## How the outbox pattern relates

The **dual-write problem**: an app that saves an order in its database and
then publishes a message to a separate queue can crash between the two
writes, leaving an order without a message (or the reverse). The **outbox
pattern** fixes it by writing the message into an `outbox` table in the same
transaction as the order and relaying it later (at-least-once again).

Dispatch doesn't have this problem for enqueueing, because the queue *is* a
Postgres table: an app sharing the database can insert its business row and
its Dispatch job in one transaction. Inside Dispatch, the same idea shows up
everywhere: the claim and its attempt row are one statement, and every
status change and its attempt-row update are one transaction.
