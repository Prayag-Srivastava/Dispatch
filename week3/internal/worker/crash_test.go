//go:build linux || darwin

// These tests send real Unix signals (SIGKILL, SIGTERM) to a real worker
// process, so they only build on Linux and macOS. On Windows run them in WSL
// or in a Linux container (see README.md).

package worker

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// buildWorker compiles cmd/worker into a temp folder and returns its path.
// We test the REAL binary, exactly as it runs in production.
func buildWorker(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "worker")
	out, err := exec.Command("go", "build", "-o", bin, "../../cmd/worker").CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// syncBuffer collects a subprocess's output; safe to read while it writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startWorkerProcess starts the worker binary against the test database.
// Its logs are printed if the test fails, to help debugging.
func startWorkerProcess(t *testing.T, bin, dbURL string, extraEnv ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		"DATABASE_URL="+dbURL,
		"WORKER_CONCURRENCY=2",
	)
	cmd.Env = append(cmd.Env, extraEnv...)
	logs := &syncBuffer{}
	cmd.Stdout, cmd.Stderr = logs, logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill() // no-op if it already exited
		if t.Failed() {
			t.Logf("worker pid %d logs:\n%s", cmd.Process.Pid, logs.String())
		}
	})
	return cmd
}

// TestCrash_Kill9_JobFinishesOnAnotherWorker is the "kill -9" test.
//
// Worker 1 claims a 10-second job and is killed with SIGKILL, which gives it
// NO chance to clean up. Its heartbeats stop, its 3-second lease expires, and
// worker 2's reaper requeues the job, which worker 2 then runs to the end.
// The attempts history must show attempt 1 'lost' and attempt 2 'succeeded'.
func TestCrash_Kill9_JobFinishesOnAnotherWorker(t *testing.T) {
	_, pool := setupDB(t)
	bin := buildWorker(t)
	dbURL := pool.Config().ConnString()
	id := enqueue(t, pool, "long", "sleep", `{"ms": 10000}`)

	w1 := startWorkerProcess(t, bin, dbURL, "LEASE_SECONDS=3")
	waitForStatus(t, pool, id, "running", 30*time.Second)

	if err := w1.Process.Kill(); err != nil { // SIGKILL: no cleanup runs at all
		t.Fatal(err)
	}
	_ = w1.Wait()

	startWorkerProcess(t, bin, dbURL, "LEASE_SECONDS=3")
	// Lease (3s) + reaper interval (5s) + the job itself (10s) + slack.
	waitForStatus(t, pool, id, "succeeded", 40*time.Second)

	if got := outcomes(t, pool, id); len(got) != 2 || got[0] != "lost" || got[1] != "succeeded" {
		t.Fatalf("attempt outcomes = %v, want [lost succeeded]", got)
	}
	var w1ID, w2ID string
	_ = pool.QueryRow(context.Background(),
		`SELECT min(worker_id), max(worker_id) FROM job_attempts WHERE job_id = $1`, id).Scan(&w1ID, &w2ID)
	if w1ID == w2ID {
		t.Fatalf("both attempts ran on worker %s, want two different workers", w1ID)
	}
}

// TestCrash_SIGTERM_DrainsAndExitsZero is the graceful-shutdown test.
//
// SIGTERM arrives 1 s into a 5 s job. The worker must stop claiming, let the
// job finish, exit with code 0, and leave a job enqueued after the signal
// untouched in 'queued'.
func TestCrash_SIGTERM_DrainsAndExitsZero(t *testing.T) {
	_, pool := setupDB(t)
	bin := buildWorker(t)
	id := enqueue(t, pool, "five-seconds", "sleep", `{"ms": 5000}`)

	w := startWorkerProcess(t, bin, pool.Config().ConnString())
	waitForStatus(t, pool, id, "running", 30*time.Second)
	time.Sleep(time.Second)

	if err := w.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	// Give the claim loops a moment to notice, then enqueue a new job: a
	// worker that is shutting down must not pick it up.
	time.Sleep(300 * time.Millisecond)
	later := enqueue(t, pool, "after-signal", "echo", `{}`)

	exited := make(chan error, 1)
	go func() { exited <- w.Wait() }()
	select {
	case err := <-exited:
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			t.Fatalf("worker exited with code %d, want 0", exitErr.ExitCode())
		} else if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not exit within 30s of SIGTERM")
	}

	waitForStatus(t, pool, id, "succeeded", time.Second) // finished, not abandoned
	waitForStatus(t, pool, later, "queued", time.Second) // never claimed
	if got := outcomes(t, pool, later); len(got) != 0 {
		t.Fatalf("job enqueued after SIGTERM has attempts %v, want none", got)
	}
}
