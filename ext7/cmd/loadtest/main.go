// Command loadtest measures Dispatch end to end.
//
// It enqueues -n "echo" jobs over HTTP using -c concurrent clients, then
// watches the database until none of them is queued or running, and reports:
//
//   - throughput: n / (last finished_at - first created_at)
//   - latency p50 / p95 / p99 of (finished_at of the successful attempt - job created_at)
//   - start latency p50 / p95 / p99 of (first attempt started_at - created_at):
//     how long a job waited before a worker picked it up (Extension 2)
//
// -interval 500ms switches to a "trickle": one job at a time, a pause
// between each, so workers are idle when each job arrives. That's the case
// LISTEN/NOTIFY improves (under a flood, workers never wait anyway).
//
// Example (from inside the compose network):
//
//	docker compose run --rm --entrypoint /app/loadtest api \
//	  -api http://api:8080 -key dk_... -n 10000 -c 50 \
//	  -db "postgres://dispatch:dispatch@postgres:5432/dispatch?sslmode=disable"
//
// Every timestamp comes from Postgres (one clock), and only this run's jobs
// are measured (their idempotency keys share a random run ID).
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	apiURL := flag.String("api", "http://localhost:8080", "Dispatch API base URL")
	key := flag.String("key", "", "API key (dk_...)")
	n := flag.Int("n", 10000, "number of jobs to enqueue")
	c := flag.Int("c", 50, "concurrent HTTP clients")
	dbURL := flag.String("db", "postgres://dispatch:dispatch@localhost:5432/dispatch?sslmode=disable", "database URL (to watch jobs finish)")
	timeout := flag.Duration("timeout", 10*time.Minute, "give up if jobs haven't finished by then")
	interval := flag.Duration("interval", 0, "if > 0: enqueue one job at a time with this pause between (ignores -c)")
	flag.Parse()
	if *key == "" {
		fmt.Fprintln(os.Stderr, "usage: loadtest -key dk_... [-api URL] [-n 10000] [-c 50] [-db URL]")
		os.Exit(2)
	}
	if *interval > 0 {
		*c = 1
	}
	if err := run(*apiURL, *key, *dbURL, *n, *c, *timeout, *interval); err != nil {
		slog.Error("loadtest", "err", err)
		os.Exit(1)
	}
}

func run(apiURL, key, dbURL string, n, c int, timeout, interval time.Duration) error {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("connect db: %w", err)
	}
	defer pool.Close()

	b := make([]byte, 4)
	_, _ = rand.Read(b)
	runID := "load-" + hex.EncodeToString(b)
	fmt.Printf("run %s: enqueueing %d echo jobs with %d clients\n", runID, n, c)

	// --- 1. Enqueue with c goroutines pulling indexes from a channel. ---
	client := &http.Client{
		Timeout:   30 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: c}, // reuse connections
	}
	next := make(chan int)
	var failed atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for range c {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				if err := enqueue(client, apiURL, key, fmt.Sprintf("%s-%d", runID, i)); err != nil {
					if failed.Add(1) <= 5 { // don't flood the terminal
						slog.Warn("enqueue failed", "err", err)
					}
				}
			}
		}()
	}
	for i := range n {
		next <- i
		if interval > 0 {
			time.Sleep(interval) // trickle mode: workers go idle between jobs
		}
	}
	close(next)
	wg.Wait()
	enqueueDur := time.Since(start)
	fmt.Printf("enqueued %d jobs in %s (%.0f req/s), %d failed\n",
		n-int(failed.Load()), enqueueDur.Round(time.Millisecond),
		float64(n)/enqueueDur.Seconds(), failed.Load())

	// --- 2. Wait until none of this run's jobs is queued or running. ---
	pattern := runID + "-%"
	deadline := time.Now().Add(timeout)
	for {
		var pending int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs
			WHERE idempotency_key LIKE $1 AND status IN ('queued','running')`, pattern).Scan(&pending)
		if err != nil {
			return fmt.Errorf("poll: %w", err)
		}
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d jobs still pending after %s", pending, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}

	// --- 3. Compute the numbers from the database. ---
	var succeeded, notSucceeded, multiAttempt int
	var firstCreated, lastFinished time.Time
	err = pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE j.status = 'succeeded'),
		       count(*) FILTER (WHERE j.status <> 'succeeded'),
		       count(*) FILTER (WHERE (SELECT count(*) FROM job_attempts a WHERE a.job_id = j.id) > 1),
		       min(j.created_at),
		       (SELECT max(a.finished_at) FROM job_attempts a JOIN jobs j2 ON j2.id = a.job_id
		        WHERE j2.idempotency_key LIKE $1)
		FROM jobs j WHERE j.idempotency_key LIKE $1`, pattern).
		Scan(&succeeded, &notSucceeded, &multiAttempt, &firstCreated, &lastFinished)
	if err != nil {
		return fmt.Errorf("summary: %w", err)
	}

	rows, err := pool.Query(ctx, `
		SELECT extract(epoch FROM a.finished_at - j.created_at) * 1000
		FROM jobs j JOIN job_attempts a ON a.job_id = j.id AND a.outcome = 'succeeded'
		WHERE j.idempotency_key LIKE $1`, pattern)
	if err != nil {
		return fmt.Errorf("latencies: %w", err)
	}
	var lat []float64
	for rows.Next() {
		var ms float64
		if err := rows.Scan(&ms); err != nil {
			return err
		}
		lat = append(lat, ms)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	slices.Sort(lat) // percentiles: sort, then pick the value at len*p/100

	// Start latency: created -> first attempt started (time spent waiting).
	startLat, err := collectMs(ctx, pool, `
		SELECT extract(epoch FROM a.started_at - j.created_at) * 1000
		FROM jobs j JOIN job_attempts a ON a.job_id = j.id AND a.attempt = 1
		WHERE j.idempotency_key LIKE $1`, pattern)
	if err != nil {
		return fmt.Errorf("start latencies: %w", err)
	}

	total := lastFinished.Sub(firstCreated)
	fmt.Println(strings.Repeat("-", 50))
	fmt.Printf("jobs:        %d succeeded, %d not succeeded, %d with >1 attempt\n", succeeded, notSucceeded, multiAttempt)
	fmt.Printf("duration:    %s (first created -> last finished)\n", total.Round(time.Millisecond))
	fmt.Printf("throughput:  %.0f jobs/s end to end\n", float64(succeeded)/total.Seconds())
	fmt.Printf("latency:     p50 %s  p95 %s  p99 %s  (created -> finished)\n",
		pct(lat, 50), pct(lat, 95), pct(lat, 99))
	fmt.Printf("start:       p50 %s  p95 %s  p99 %s  (created -> picked up by a worker)\n",
		pctFine(startLat, 50), pctFine(startLat, 95), pctFine(startLat, 99))
	return nil
}

// collectMs runs a query returning one float column (milliseconds) and
// returns the values sorted.
func collectMs(ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) ([]float64, error) {
	rows, err := pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	vals, err := pgx.CollectRows(rows, pgx.RowTo[float64])
	if err != nil {
		return nil, err
	}
	slices.Sort(vals)
	return vals, nil
}

// pctFine is pct rounded to 0.1 ms: start latencies with NOTIFY are a few
// milliseconds, which whole-millisecond rounding would blur.
func pctFine(sorted []float64, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := min(len(sorted)*p/100, len(sorted)-1)
	return time.Duration(sorted[i] * float64(time.Millisecond)).Round(100 * time.Microsecond)
}

func enqueue(client *http.Client, apiURL, key, idemKey string) error {
	req, err := http.NewRequest(http.MethodPost, apiURL+"/jobs",
		strings.NewReader(`{"type":"echo","payload":{}}`))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Idempotency-Key", idemKey)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)              // drain so the connection is reused
	if resp.StatusCode == http.StatusTooManyRequests { // Extension 7
		return fmt.Errorf("status 429: rate limited; start the stack with RATE_LIMIT_PER_SECOND=0 for load tests")
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

// pct returns the p-th percentile of sorted values (milliseconds).
func pct(sorted []float64, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := min(len(sorted)*p/100, len(sorted)-1)
	return time.Duration(sorted[i] * float64(time.Millisecond)).Round(time.Millisecond)
}
