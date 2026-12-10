package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/testutil"
)

// get sends an authenticated GET and returns the response (body closed).
func get(t *testing.T, srv *httptest.Server, key, path string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, srv.URL+path, nil)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp
}

// TestRateLimit_BurstGets429ThenRecovers is the Extension 7 "Done when"
// check: a burst over the bucket size gets 429 with Retry-After, and after
// waiting that long the key is served again. Another key isn't affected, and
// a request without a key is still 401 (Auth runs first).
func TestRateLimit_BurstGets429ThenRecovers(t *testing.T) {
	pool := testutil.StartPostgres(t)
	st := store.New(pool)
	key, err := st.CreateAPIKey(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	other, err := st.CreateAPIKey(context.Background(), "b")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(NewRouter(st, Limits{Capacity: 10, PerSecond: 2}))
	t.Cleanup(srv.Close)

	// A job ID that doesn't exist: allowed requests get 404, refused ones 429.
	path := "/jobs/00000000-0000-0000-0000-000000000000"
	allowed, limited := 0, 0
	var retryAfter string
	for range 15 {
		resp := get(t, srv, key, path)
		switch resp.StatusCode {
		case http.StatusNotFound:
			allowed++
			if resp.Header.Get("X-RateLimit-Remaining") == "" {
				t.Fatal("allowed response without X-RateLimit-Remaining")
			}
		case http.StatusTooManyRequests:
			limited++
			retryAfter = resp.Header.Get("Retry-After")
		default:
			t.Fatalf("unexpected status %d", resp.StatusCode)
		}
	}
	// The burst takes well under 500 ms, so at 2 tokens/s at most one token
	// can refill during it.
	if allowed < 10 || allowed > 11 || limited != 15-allowed {
		t.Fatalf("%d allowed, %d limited; want 10 (or 11) allowed, the rest 429", allowed, limited)
	}
	secs, err := strconv.Atoi(retryAfter)
	if err != nil || secs != 1 {
		t.Fatalf("Retry-After %q, want 1 (a token every 0.5 s, rounded up to whole seconds)", retryAfter)
	}

	if code := get(t, srv, other, path).StatusCode; code != http.StatusNotFound {
		t.Fatalf("other key: %d, want 404 (its own full bucket)", code)
	}
	if code := get(t, srv, "", path).StatusCode; code != http.StatusUnauthorized {
		t.Fatalf("no key: %d, want 401", code)
	}

	time.Sleep(time.Duration(secs) * time.Second)
	if code := get(t, srv, key, path).StatusCode; code != http.StatusNotFound {
		t.Fatalf("after Retry-After: %d, want 404 (served again)", code)
	}
}

// TestRateLimit_OffWhenZero: Limits{} never refuses (the default in the
// other API tests).
func TestRateLimit_OffWhenZero(t *testing.T) {
	srv, key := newTestServer(t)
	for i := range 200 {
		if code := get(t, srv, key, "/jobs/00000000-0000-0000-0000-000000000000").StatusCode; code != http.StatusNotFound {
			t.Fatalf("request %d: %d", i, code)
		}
	}
}
