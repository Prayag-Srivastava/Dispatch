// Command prelude is the warm-up exercise from HANDBOOK.md ("Exercise: the
// worker pool"): 5 workers process 100 jobs, each job sleeps a random time
// with a 1-second timeout, and Ctrl+C stops everything cleanly.
//
// It is deliberately standalone (stdlib only) so you can learn goroutines,
// channels, WaitGroup, Mutex and context before touching a database.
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

// jobTimeout is how long one job may run before we give up on it.
const jobTimeout = time.Second

// doJob is the "work". It sleeps a random time between 0 and 1.5s, so roughly
// one job in three is slower than the 1s timeout and fails.
//
// The important lesson: the job does NOT use time.Sleep. A time.Sleep can't be
// interrupted, so a cancelled job would keep running. Instead it waits in a
// select on two things at once: "my work is done" and "someone told me to stop".
func doJob(ctx context.Context, id int) error {
	d := time.Duration(rand.IntN(1500)) * time.Millisecond

	// time.NewTimer + Stop (instead of time.After) frees the timer as soon as
	// we return, even if we return early because ctx was cancelled.
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-t.C: // the work finished in time
		return nil
	case <-ctx.Done(): // timed out (DeadlineExceeded) or cancelled (Canceled)
		// %w wraps ctx.Err() so a caller could still check errors.Is(err, context.DeadlineExceeded).
		return fmt.Errorf("job %d: %w", id, ctx.Err())
	}
}

// runPool runs `jobs` jobs on `workers` goroutines and returns how many
// succeeded and how many failed. It returns only after EVERY goroutine it
// started has finished, which is why the goleak test can pass.
//
// If ctx is cancelled (Ctrl+C), the producer stops sending new jobs, jobs that
// are already running are cancelled, and ok+failed may be less than `jobs`.
func runPool(ctx context.Context, workers, jobs int) (ok, failed int) {
	// A buffered channel is a small queue between the producer and the workers.
	// The buffer (10) lets the producer run a little ahead of the workers.
	jobCh := make(chan int, 10)

	// Producer: sends job IDs 1..jobs, then closes the channel.
	//
	// Why close? `for id := range jobCh` in each worker only ends when the
	// channel is closed AND empty. If we forgot to close it, every worker would
	// wait forever: a goroutine leak.
	//
	// `defer close(jobCh)` runs on EVERY way out of this function, including the
	// early return on ctx.Done(), so the workers can always finish.
	go func() {
		defer close(jobCh)
		for i := 1; i <= jobs; i++ {
			select {
			case jobCh <- i: // a worker (or the buffer) took the job
			case <-ctx.Done(): // shutting down: stop producing
				return
			}
		}
	}()

	var (
		wg sync.WaitGroup // waits for all workers to finish
		mu sync.Mutex     // protects ok and failed (shared by all workers)
	)

	for w := 1; w <= workers; w++ {
		wg.Add(1) // Add BEFORE starting the goroutine, never inside it
		go func() {
			defer wg.Done() // runs when this worker returns, however it returns
			for id := range jobCh {
				// Each job gets its own deadline. Its parent is ctx, so Ctrl+C
				// (which cancels ctx) also cancels every running job.
				jctx, cancel := context.WithTimeout(ctx, jobTimeout)
				err := doJob(jctx, id)
				// Call cancel as soon as we're done, not with defer: a defer inside
				// a loop would only run when the whole worker returns, keeping
				// every job's timer alive until then.
				cancel()

				// ok and failed are written by 5 goroutines. Without the mutex
				// that is a data race, and `go run -race .` would report it.
				mu.Lock()
				if err != nil {
					failed++
				} else {
					ok++
				}
				mu.Unlock()
			}
		}()
	}

	// Block until every worker has seen the closed channel and returned.
	// After this line no goroutine started by runPool is still running, so
	// reading ok and failed without the mutex is safe.
	wg.Wait()
	return ok, failed
}

func main() {
	// ctx is cancelled when you press Ctrl+C (os.Interrupt) or the process is
	// asked to stop (SIGTERM). This is how graceful shutdown starts in Go.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	start := time.Now()
	ok, failed := runPool(ctx, 5, 100)
	fmt.Printf("ok=%d failed=%d total=%d in %s\n", ok, failed, ok+failed, time.Since(start).Round(time.Millisecond))
}
