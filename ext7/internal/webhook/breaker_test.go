package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock lets tests move time forward instead of sleeping 30 s.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newTestBreakers() (*Breakers, *fakeClock) {
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	b := NewBreakers(5, 30*time.Second)
	b.now = clk.now
	return b, clk
}

// call runs one allowed call with the given outcome; it fails the test if
// the breaker refuses.
func call(t *testing.T, b *Breakers, host string, o Outcome) {
	t.Helper()
	done, err := b.Allow(host)
	if err != nil {
		t.Fatalf("Allow(%s) = %v, want allowed (state %s)", host, err, b.State(host))
	}
	done(o)
}

func wantState(t *testing.T, b *Breakers, host, want string) {
	t.Helper()
	if got := b.State(host); got != want {
		t.Fatalf("state = %s, want %s", got, want)
	}
}

// Closed -> open after exactly 5 consecutive failures; open refuses calls.
func TestBreaker_OpensAfterThresholdFailures(t *testing.T) {
	b, _ := newTestBreakers()
	for range 4 {
		call(t, b, "h", Failure)
		wantState(t, b, "h", "closed") // 1..4 failures: still closed
	}
	call(t, b, "h", Failure)
	wantState(t, b, "h", "open")
	if _, err := b.Allow("h"); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("open breaker: Allow = %v, want ErrCircuitOpen", err)
	}
}

// A success resets the count: failures must be CONSECUTIVE.
func TestBreaker_SuccessResetsCount(t *testing.T) {
	b, _ := newTestBreakers()
	for range 4 {
		call(t, b, "h", Failure)
	}
	call(t, b, "h", Success)
	for range 4 {
		call(t, b, "h", Failure)
	}
	wantState(t, b, "h", "closed")
}

// Open -> half-open after the cooldown, and only ONE trial goes through.
func TestBreaker_HalfOpenAllowsOneTrial(t *testing.T) {
	b, clk := newTestBreakers()
	for range 5 {
		call(t, b, "h", Failure)
	}
	clk.add(29 * time.Second)
	if _, err := b.Allow("h"); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("29 s after opening: Allow = %v, want ErrCircuitOpen", err)
	}
	clk.add(time.Second)
	wantState(t, b, "h", "half-open")
	done, err := b.Allow("h")
	if err != nil {
		t.Fatalf("trial: %v", err)
	}
	if _, err := b.Allow("h"); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("second call during the trial: Allow = %v, want ErrCircuitOpen", err)
	}
	done(Success)
}

// Half-open -> closed when the trial succeeds.
func TestBreaker_TrialSuccessCloses(t *testing.T) {
	b, clk := newTestBreakers()
	for range 5 {
		call(t, b, "h", Failure)
	}
	clk.add(30 * time.Second)
	call(t, b, "h", Success)
	wantState(t, b, "h", "closed")
	for range 3 {
		call(t, b, "h", Success) // calls flow normally again
	}
	if n := len(b.hosts); n != 0 {
		t.Fatalf("healthy host still tracked (%d entries); the map should only hold failing hosts", n)
	}
}

// Half-open -> open again, for a FULL new cooldown, when the trial fails.
func TestBreaker_TrialFailureReopens(t *testing.T) {
	b, clk := newTestBreakers()
	for range 5 {
		call(t, b, "h", Failure)
	}
	clk.add(30 * time.Second)
	call(t, b, "h", Failure)
	wantState(t, b, "h", "open")
	clk.add(29 * time.Second)
	wantState(t, b, "h", "open") // the cooldown restarted at the trial's failure
	clk.add(time.Second)
	wantState(t, b, "h", "half-open")
}

// Ignore (e.g. our shutdown cancelled the trial) frees the trial slot
// without closing or re-opening the breaker.
func TestBreaker_IgnoreReleasesTrial(t *testing.T) {
	b, clk := newTestBreakers()
	for range 5 {
		call(t, b, "h", Failure)
	}
	clk.add(30 * time.Second)
	call(t, b, "h", Ignore)
	wantState(t, b, "h", "half-open")
	call(t, b, "h", Success) // a new trial is allowed
	wantState(t, b, "h", "closed")
}

// A slow call that started while the breaker was CLOSED must not clear the
// half-open trial flag when it finally finishes.
func TestBreaker_StaleCallDoesNotClearTrial(t *testing.T) {
	b, clk := newTestBreakers()
	stale, err := b.Allow("h") // starts while closed
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		call(t, b, "h", Failure)
	}
	clk.add(30 * time.Second)
	trial, err := b.Allow("h")
	if err != nil {
		t.Fatal(err)
	}
	stale(Failure) // the old call fails now: re-opens, but must NOT free the trial slot
	clk.add(30 * time.Second)
	if _, err := b.Allow("h"); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("trial still running: Allow = %v, want ErrCircuitOpen", err)
	}
	trial(Success)
	wantState(t, b, "h", "closed")
}

// Hosts are independent; host names are case-insensitive.
func TestBreaker_PerHost(t *testing.T) {
	b, _ := newTestBreakers()
	for range 5 {
		call(t, b, "down.example.com", Failure)
	}
	wantState(t, b, "DOWN.example.com", "open")
	wantState(t, b, "up.example.com", "closed")
	call(t, b, "up.example.com", Success)
}

// Many goroutines at once: no data race (run with -race), and exactly one
// half-open trial is ever handed out.
func TestBreaker_Concurrent(t *testing.T) {
	b, clk := newTestBreakers()
	for range 5 {
		call(t, b, "h", Failure)
	}
	clk.add(30 * time.Second)
	var allowed atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := b.Allow("h"); err == nil {
				allowed.Add(1) // trial never finishes: nobody else may get in
			}
			_ = b.State("h")
		}()
	}
	close(start)
	wg.Wait()
	if n := allowed.Load(); n != 1 {
		t.Fatalf("%d trials allowed concurrently, want exactly 1", n)
	}
}

// TestHandler_BreakerFailsFast: against a host returning 500, the first 5
// jobs call it; the 6th fails fast with ErrCircuitOpen WITHOUT a request,
// and the error is retryable (not Permanent), so the job is retried later.
func TestHandler_BreakerFailsFast(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	breakers := NewBreakers(5, 30*time.Second)
	h := NewHandler(SafeClient(true), []byte("secret"), breakers)

	for i := range 5 {
		if err := h(context.Background(), payload(srv.URL, `{}`)); err == nil {
			t.Fatalf("call %d: want an error from a 500", i)
		}
	}
	err := h(context.Background(), payload(srv.URL, `{}`))
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("6th call: err = %v, want ErrCircuitOpen", err)
	}
	if isPermanent(err) {
		t.Fatal("ErrCircuitOpen must be retryable, not permanent")
	}
	if n := hits.Load(); n != 5 {
		t.Fatalf("server got %d requests, want 5 (the 6th must not be sent)", n)
	}
	u, _ := url.Parse(srv.URL)
	if s := breakers.State(u.Host); s != "open" {
		t.Fatalf("state %s, want open", s)
	}
}

// TestHandler_4xxDoesNotTripBreaker: a 404 means the host is up; repeated
// 4xx must never open the breaker.
func TestHandler_4xxDoesNotTripBreaker(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	breakers := NewBreakers(5, 30*time.Second)
	h := NewHandler(SafeClient(true), []byte("secret"), breakers)
	for range 10 {
		if err := h(context.Background(), payload(srv.URL, `{}`)); errors.Is(err, ErrCircuitOpen) {
			t.Fatal("404s opened the breaker")
		}
	}
}
