package worker

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// TestExecute_SavesAttemptResult: what a handler reports through ResultFrom
// (HTTP status, latency) is saved on its job_attempts row, and JobIDFrom
// gives the handler its own job ID.
func TestExecute_SavesAttemptResult(t *testing.T) {
	s, pool := setupDB(t)
	id := enqueue(t, pool, "k", "reporting", `{}`)

	gotID := make(chan string, 1)
	handlers := map[string]HandlerFunc{
		"reporting": func(ctx context.Context, _ json.RawMessage) error {
			gotID <- JobIDFrom(ctx)
			status, latency := 201, 42
			res := ResultFrom(ctx)
			res.HTTPStatus, res.LatencyMs = &status, &latency
			return nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wait := startWorker(New(Config{ID: "w1", Concurrency: 1}, s, handlers), ctx, ctx)
	waitForStatus(t, pool, id, "succeeded", 10*time.Second)
	cancel()
	wait()

	if got := <-gotID; got != id {
		t.Fatalf("JobIDFrom = %q, want %q", got, id)
	}
	var status, latency *int
	err := pool.QueryRow(context.Background(),
		`SELECT http_status, latency_ms FROM job_attempts WHERE job_id = $1`, id).Scan(&status, &latency)
	if err != nil {
		t.Fatal(err)
	}
	if status == nil || *status != 201 || latency == nil || *latency != 42 {
		t.Fatalf("attempt row http_status=%v latency_ms=%v, want 201 and 42", status, latency)
	}
}
