# Prelude: the worker pool

The warm-up exercise from HANDBOOK.md ("Exercise: the worker pool"). It is a
standalone program (standard library + `goleak` for tests), separate from
Dispatch itself.

**What it does:** 5 workers process 100 jobs. Each job sleeps a random time
between 0 and 1.5 s, with a 1-second timeout, so about a third of them fail.
Pressing Ctrl+C stops everything cleanly. At the end it prints
`ok=... failed=... total=...`.

## Files

| File | What's in it |
| --- | --- |
| `main.go` | `doJob` (the fake work), `runPool(ctx, workers, jobs) (ok, failed int)`, and `main`, which just calls `runPool` and prints |
| `main_test.go` | Two tests, both starting with `defer goleak.VerifyNone(t)` |

## How it fits together

```
producer goroutine ──► jobCh (buffered, 10) ──► worker 1..5 ──► ok / failed counters (mutex)
      │                                              │
      └── stops on ctx.Done(), always closes jobCh   └── each job: context.WithTimeout(ctx, 1s)
```

- The **producer** sends job IDs and **always** closes the channel (`defer close(jobCh)`), even when it stops early on Ctrl+C.
- Each **worker** does `for id := range jobCh`, which ends when the channel is closed and empty.
- `runPool` calls `wg.Wait()`, so it returns only after every worker has finished.
- Every job gets its own `context.WithTimeout(ctx, time.Second)`. Its parent is the Ctrl+C context, so Ctrl+C cancels running jobs too.

## Run it

```bash
cd prelude
go run .          # prints ok=.. failed=.. total=100 after ~13 s
go run -race .    # same, with the race detector (see the Windows note below)
```

Press Ctrl+C part way through: it stops within a moment and prints a total below 100.

## Test it

```bash
go vet ./...
go test -race -v .
```

### Windows note: `-race` needs a 64-bit C compiler

The race detector uses cgo. On Windows it needs a **64-bit** gcc on your PATH.
An old 32-bit MinGW (`C:\MinGW`) fails with
`cc1.exe: sorry, unimplemented: 64-bit mode not compiled in`. Three fixes:

1. Run in WSL (the handbook already recommends WSL or Git Bash), or
2. Install a 64-bit gcc (for example WinLibs or MSYS2's `mingw-w64-x86_64-gcc`) and put it first on PATH, or
3. Run the tests in a Linux container, which is how this reference was checked:

```bash
docker run --rm -v "$PWD:/src" -w /src golang:1.24 sh -c 'go vet ./... && go test -race -v . && go run -race .'
```

## Goroutine leaks, in plain words

A goroutine is a function running alongside the rest of your program. It
**leaks** when it can never finish: it waits forever for something that will
never happen, such as receiving from a channel nobody will send on (or close),
sending to a channel nobody reads, or waiting for a lock nobody releases. A
leaked goroutine keeps its memory, and anything it points to, for as long as
the program runs. In a server that runs for weeks, a few leaked goroutines per
request add up until the process runs out of memory.

How this program avoids leaks: **every goroutine has a way out.**

- The producer either finishes the loop or sees `ctx.Done()`; either way `defer close(jobCh)` runs.
- The workers end when `jobCh` is closed and empty.
- `doJob` waits in a `select` on its timer **and** `ctx.Done()`, so a timeout or Ctrl+C ends it immediately. (It uses `time.NewTimer` + `Stop` so the timer is freed at once.)
- `runPool` waits for all workers with `wg.Wait()` before returning.

How you catch leaks: `go.uber.org/goleak`. `defer goleak.VerifyNone(t)` checks,
at the end of the test, that no extra goroutine is still running. Try it:
delete `defer close(jobCh)` and run the test: the workers wait forever on the
open channel, and the test hangs (and would be reported by goleak). In a
running server you watch `runtime.NumGoroutine()` or the pprof goroutine
profile: a number that only grows is a leak.

## Data races, in plain words

A **data race** is two goroutines touching the same variable at the same time,
where at least one of them writes, and nothing (a lock or a channel) makes them
take turns. `count++` looks like one step but is really three: read, add,
write. Two goroutines can both read 5, both write 6, and one increment is lost.
The result changes from run to run, so the bug may appear once in a thousand
runs, usually in production.

In this program, all 5 workers update `ok` and `failed`. That's why each
update is wrapped in `mu.Lock()` / `mu.Unlock()`. Remove the mutex and run
`go run -race .`: the race detector prints `WARNING: DATA RACE` with the two
lines involved. Always run tests with `-race`. Other fixes: `sync/atomic`
counters, or send results to a channel that one goroutine owns.

## "Done when" checks

| Handbook "Done when" check | Proved by |
| --- | --- |
| Prints a total of 100 | `TestRunPool_AllJobsAccounted` (`ok+failed == 100`), and `go run .` |
| Fewer than 100 after Ctrl+C, stops cleanly | `TestRunPool_CancelStopsCleanly` (cancels after 200 ms, must return within 3 s, total ≤ 100) |
| No goroutine leaks | `defer goleak.VerifyNone(t)` in both tests |
| `go run -race .` reports nothing | `go test -race .` and `go run -race .` (checked in `golang:1.24` on Linux) |

## Differences from HANDBOOK.md

1. **Logic moved into `runPool`.** The handbook's reference solution has all the logic in `main`; its build steps then ask to move it into `runPool(ctx, workers, jobs) (ok, failed int)`. This folder is that second version.
2. **`time.NewTimer` + `Stop` instead of `time.After` in `doJob`.** Same behaviour; the timer is released as soon as the job returns instead of when it would have fired. Before Go 1.23 an unfired `time.After` timer stayed in memory until it fired, a classic small leak worth knowing.
3. **Workers don't take a worker-number argument.** The handbook passes `w` into each goroutine but never uses it; `go vet` doesn't mind, but it's dead code. (Since Go 1.22 each loop iteration has its own variable anyway, so passing it in is no longer needed to avoid the old loop-variable bug.)
4. **An extra test, `TestRunPool_CancelStopsCleanly`,** to prove the Ctrl+C path stops quickly and without leaks, which the handbook describes but doesn't test.
5. **`main` also prints `total` and the elapsed time**, to make the 100 easy to see.
6. **Module name is `prelude`** (as the handbook's step 1 says, `go mod init prelude`), not `github.com/Prayag-Srivastava/dispatch`: it's a throwaway exercise, not part of Dispatch. `go.mod` says `go 1.22`, the oldest version with `math/rand/v2` and the per-iteration loop variables this code relies on.
