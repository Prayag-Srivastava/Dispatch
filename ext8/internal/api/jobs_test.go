package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/testutil"
)

// newTestServer starts a real Postgres, creates an API key, and serves the
// router on a random local port. Everything is cleaned up when the test ends.
func newTestServer(t *testing.T) (*httptest.Server, string) {
	srv, key, _ := newTestServerWithPool(t)
	return srv, key
}

// newTestServerWithPool is newTestServer that also returns the pool, for tests
// that need to check the database directly or create more keys.
func newTestServerWithPool(t *testing.T) (*httptest.Server, string, *pgxpool.Pool) {
	t.Helper()
	pool := testutil.StartPostgres(t)
	key, err := store.New(pool).CreateAPIKey(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(NewRouter(store.New(pool), Limits{})) // no rate limit
	t.Cleanup(srv.Close)
	return srv, key, pool
}

// postJob sends POST /jobs. An empty key or idemKey leaves that header out.
func postJob(t *testing.T, srv *httptest.Server, key, idemKey, body string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/jobs", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	raw, _ := io.ReadAll(resp.Body)
	_ = json.Unmarshal(raw, &out) // error responses are JSON too
	return resp.StatusCode, out
}

func getJob(t *testing.T, srv *httptest.Server, key, id string) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/jobs/"+id, nil)
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// TestIdempotentCreate_50Concurrent is the Week 1 "Done when" test: 50
// identical requests at the same instant create exactly ONE job, and all 50
// responses carry the same job ID.
func TestIdempotentCreate_50Concurrent(t *testing.T) {
	srv, key, pool := newTestServerWithPool(t) // httptest server + real Postgres
	body := `{"type":"echo","payload":{"msg":"hi"}}`

	var wg sync.WaitGroup
	ids := make([]string, 50)
	statuses := make([]int, 50)
	start := make(chan struct{}) // closed once: releases all 50 goroutines together
	for i := range 50 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			req, _ := http.NewRequest("POST", srv.URL+"/jobs", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+key)
			req.Header.Set("Idempotency-Key", "same-key")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Error(err) // t.Error (not Fatal) is safe from other goroutines
				return
			}
			defer resp.Body.Close()
			var j struct {
				ID string `json:"id"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&j)
			ids[i] = j.ID // each goroutine writes its own index: no race
			statuses[i] = resp.StatusCode
		}(i)
	}
	close(start)
	wg.Wait()

	created := 0
	for i, id := range ids {
		if id == "" || id != ids[0] {
			t.Fatalf("response %d: id %q, want %q (all the same, non-empty)", i, id, ids[0])
		}
		switch statuses[i] {
		case http.StatusCreated:
			created++
		case http.StatusOK:
		default:
			t.Fatalf("response %d: status %d, want 201 or 200", i, statuses[i])
		}
	}
	if created != 1 {
		t.Fatalf("%d responses were 201 Created, want exactly 1", created)
	}

	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM jobs`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("jobs table has %d rows, want exactly 1", n)
	}
}

// TestCreateJob_Statuses checks each status code POST /jobs can return.
// The sub-tests run in order and share one server.
func TestCreateJob_Statuses(t *testing.T) {
	srv, key := newTestServer(t)
	body := `{"type":"echo","payload":{"msg":"hi"}}`
	var firstID string

	t.Run("201 new job", func(t *testing.T) {
		code, out := postJob(t, srv, key, "k1", body)
		if code != http.StatusCreated {
			t.Fatalf("status %d, want 201 (%v)", code, out)
		}
		firstID, _ = out["id"].(string)
		if out["status"] != "queued" {
			t.Fatalf("status field %v, want queued", out["status"])
		}
	})
	t.Run("200 same key same payload", func(t *testing.T) {
		code, out := postJob(t, srv, key, "k1", body)
		if code != http.StatusOK || out["id"] != firstID {
			t.Fatalf("got %d id=%v, want 200 id=%s", code, out["id"], firstID)
		}
	})
	t.Run("422 same key different payload", func(t *testing.T) {
		code, _ := postJob(t, srv, key, "k1", `{"type":"echo","payload":{"msg":"bye"}}`)
		if code != http.StatusUnprocessableEntity {
			t.Fatalf("status %d, want 422", code)
		}
	})
	t.Run("400 no Idempotency-Key", func(t *testing.T) {
		code, _ := postJob(t, srv, key, "", body)
		if code != http.StatusBadRequest {
			t.Fatalf("status %d, want 400", code)
		}
	})
	t.Run("401 bad key", func(t *testing.T) {
		code, _ := postJob(t, srv, "dk_not-a-real-key", "k2", body)
		if code != http.StatusUnauthorized {
			t.Fatalf("status %d, want 401", code)
		}
		code, _ = postJob(t, srv, "", "k2", body) // no Authorization header at all
		if code != http.StatusUnauthorized {
			t.Fatalf("no key: status %d, want 401", code)
		}
	})
	t.Run("413 2 MB body", func(t *testing.T) {
		big := `{"type":"echo","payload":{"pad":"` + strings.Repeat("x", 2<<20) + `"}}`
		code, _ := postJob(t, srv, key, "k3", big)
		if code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status %d, want 413", code)
		}
	})

	// Extra validation cases (not in the handbook's list, but cheap to check).
	t.Run("400 unknown field", func(t *testing.T) {
		code, _ := postJob(t, srv, key, "k4", `{"tpye":"echo","payload":{}}`)
		if code != http.StatusBadRequest {
			t.Fatalf("status %d, want 400", code)
		}
	})
	t.Run("400 trailing data", func(t *testing.T) {
		code, _ := postJob(t, srv, key, "k5", body+` junk`)
		if code != http.StatusBadRequest {
			t.Fatalf("status %d, want 400", code)
		}
	})
	t.Run("422 payload not an object", func(t *testing.T) {
		code, _ := postJob(t, srv, key, "k6", `{"type":"echo","payload":[1,2]}`)
		if code != http.StatusUnprocessableEntity {
			t.Fatalf("status %d, want 422", code)
		}
	})
	t.Run("422 missing type", func(t *testing.T) {
		code, _ := postJob(t, srv, key, "k7", `{"payload":{}}`)
		if code != http.StatusUnprocessableEntity {
			t.Fatalf("status %d, want 422", code)
		}
	})
	t.Run("201 with run_at", func(t *testing.T) {
		code, out := postJob(t, srv, key, "k8", `{"type":"echo","payload":{},"run_at":"2030-01-02T03:04:05Z"}`)
		if code != http.StatusCreated {
			t.Fatalf("status %d, want 201 (%v)", code, out)
		}
		if out["run_at"] != "2030-01-02T03:04:05Z" {
			t.Fatalf("run_at %v, want 2030-01-02T03:04:05Z", out["run_at"])
		}
	})
}

// TestGetJob_OtherKeyIs404: a job created with key A is invisible to key B.
func TestGetJob_OtherKeyIs404(t *testing.T) {
	srv, keyA, pool := newTestServerWithPool(t)
	keyB, err := store.New(pool).CreateAPIKey(context.Background(), "other")
	if err != nil {
		t.Fatal(err)
	}

	code, out := postJob(t, srv, keyA, "k1", `{"type":"echo","payload":{}}`)
	if code != http.StatusCreated {
		t.Fatalf("create: status %d", code)
	}
	id := out["id"].(string)

	if got := getJob(t, srv, keyA, id); got != http.StatusOK {
		t.Fatalf("owner GET: %d, want 200", got)
	}
	if got := getJob(t, srv, keyB, id); got != http.StatusNotFound {
		t.Fatalf("other key GET: %d, want 404", got)
	}
	if got := getJob(t, srv, keyA, "6f1c9a52-0000-4000-8000-000000000000"); got != http.StatusNotFound {
		t.Fatalf("random UUID: %d, want 404", got)
	}
	if got := getJob(t, srv, keyA, "not-a-uuid"); got != http.StatusNotFound {
		t.Fatalf("invalid UUID: %d, want 404", got)
	}
}

// TestReplay_Statuses: POST /jobs/{id}/replay answers 409 for a job that
// isn't dead, 200 (and requeues it) for a dead one, 404 for unknown,
// non-UUID or another key's job.
func TestReplay_Statuses(t *testing.T) {
	srv, key, pool := newTestServerWithPool(t)
	otherKey, err := store.New(pool).CreateAPIKey(context.Background(), "other")
	if err != nil {
		t.Fatal(err)
	}
	_, out := postJob(t, srv, key, "k1", `{"type":"echo","payload":{}}`)
	id := out["id"].(string)

	replay := func(k, id string) (int, map[string]any) {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/jobs/"+id+"/replay", nil)
		req.Header.Set("Authorization", "Bearer "+k)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, body
	}

	if code, _ := replay(key, id); code != http.StatusConflict {
		t.Fatalf("replay queued job: %d, want 409", code)
	}
	if _, err := pool.Exec(context.Background(), `UPDATE jobs SET status = 'dead', attempts = 5 WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if code, _ := replay(otherKey, id); code != http.StatusNotFound {
		t.Fatalf("replay with another key: %d, want 404", code)
	}
	code, body := replay(key, id)
	if code != http.StatusOK || body["status"] != "queued" || body["attempts"] != float64(0) {
		t.Fatalf("replay dead job: %d %v, want 200 queued attempts 0", code, body)
	}
	if code, _ := replay(key, "6f1c9a52-0000-4000-8000-000000000000"); code != http.StatusNotFound {
		t.Fatalf("replay unknown job: %d, want 404", code)
	}
	if code, _ := replay(key, "nope"); code != http.StatusNotFound {
		t.Fatalf("replay non-UUID: %d, want 404", code)
	}
}

// TestHealthChecks: /healthz never touches the database (always 200);
// /readyz pings it (200, then 503 once the database is unreachable).
// Neither needs an API key.
func TestHealthChecks(t *testing.T) {
	srv, _, pool := newTestServerWithPool(t)
	get := func(path string) int {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := get("/healthz"); got != http.StatusOK {
		t.Fatalf("/healthz = %d, want 200", got)
	}
	if got := get("/readyz"); got != http.StatusOK {
		t.Fatalf("/readyz = %d, want 200", got)
	}
	pool.Close() // simulate the database going away
	if got := get("/readyz"); got != http.StatusServiceUnavailable {
		t.Fatalf("/readyz with no database = %d, want 503", got)
	}
	if got := get("/healthz"); got != http.StatusOK {
		t.Fatalf("/healthz with no database = %d, want 200 (liveness must not depend on the DB)", got)
	}
}

// TestCreateJob_PriorityAndQueue: priority and queue are optional (0 and
// "default"), are stored and returned, and bad values are 422.
func TestCreateJob_PriorityAndQueue(t *testing.T) {
	srv, key := newTestServer(t)

	code, body := postJob(t, srv, key, "plain", `{"type":"echo","payload":{}}`)
	if code != http.StatusCreated || body["priority"] != float64(0) || body["queue"] != "default" {
		t.Fatalf("defaults: %d %v", code, body)
	}
	code, body = postJob(t, srv, key, "urgent", `{"type":"echo","payload":{},"priority":10,"queue":"critical"}`)
	if code != http.StatusCreated || body["priority"] != float64(10) || body["queue"] != "critical" {
		t.Fatalf("explicit: %d %v", code, body)
	}
	for name, b := range map[string]string{
		"priority too big": `{"type":"echo","payload":{},"priority":40000}`,
		"queue with space": `{"type":"echo","payload":{},"queue":"a b"}`,
		"queue uppercase":  `{"type":"echo","payload":{},"queue":"Critical"}`,
	} {
		if code, _ := postJob(t, srv, key, name, b); code != http.StatusUnprocessableEntity {
			t.Errorf("%s: %d, want 422", name, code)
		}
	}
}

// do sends a request with an API key and returns status and body.
func do(t *testing.T, srv *httptest.Server, key, method, path, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// TestSchedules_API: create (201 with next_run_at), duplicate name 409,
// bad cron / time zone / payload 422, list, delete 204 then 404, and another
// API key can neither see nor delete the schedule.
func TestSchedules_API(t *testing.T) {
	srv, key, pool := newTestServerWithPool(t)
	other, err := store.New(pool).CreateAPIKey(context.Background(), "other")
	if err != nil {
		t.Fatal(err)
	}
	good := `{"name":"daily","cron":"0 9 * * *","timezone":"Asia/Kolkata","type":"echo","payload":{"a":1}}`

	code, body := do(t, srv, key, http.MethodPost, "/schedules", good)
	if code != http.StatusCreated || !strings.Contains(body, `"next_run_at"`) {
		t.Fatalf("create: %d %s", code, body)
	}
	var sc struct {
		ID        string    `json:"id"`
		NextRunAt time.Time `json:"next_run_at"`
	}
	if err := json.Unmarshal([]byte(body), &sc); err != nil {
		t.Fatal(err)
	}
	if h, m := sc.NextRunAt.UTC().Hour(), sc.NextRunAt.UTC().Minute(); h != 3 || m != 30 {
		t.Fatalf("09:00 Asia/Kolkata should be 03:30 UTC, got %s", sc.NextRunAt.UTC())
	}

	cases := map[string]struct {
		body string
		want int
	}{
		"duplicate name": {good, http.StatusConflict},
		"bad cron":       {`{"name":"x","cron":"99 * * * *","type":"echo","payload":{}}`, http.StatusUnprocessableEntity},
		"bad time zone":  {`{"name":"x","cron":"@daily","timezone":"Nowhere/City","type":"echo","payload":{}}`, http.StatusUnprocessableEntity},
		"no type":        {`{"name":"x","cron":"@daily","payload":{}}`, http.StatusUnprocessableEntity},
		"payload array":  {`{"name":"x","cron":"@daily","type":"echo","payload":[]}`, http.StatusUnprocessableEntity},
		"unknown field":  {`{"name":"x","cron":"@daily","type":"echo","payload":{},"when":"now"}`, http.StatusBadRequest},
		"malformed JSON": {`{"name":`, http.StatusBadRequest},
	}
	for name, c := range cases {
		if code, body := do(t, srv, key, http.MethodPost, "/schedules", c.body); code != c.want {
			t.Errorf("%s: %d %s, want %d", name, code, body, c.want)
		}
	}

	if code, body := do(t, srv, key, http.MethodGet, "/schedules", ""); code != 200 || !strings.Contains(body, sc.ID) {
		t.Fatalf("list: %d %s", code, body)
	}
	if code, body := do(t, srv, other, http.MethodGet, "/schedules", ""); code != 200 || body != "[]\n" {
		t.Fatalf("other key's list: %d %q, want []", code, body)
	}
	if code, _ := do(t, srv, other, http.MethodDelete, "/schedules/"+sc.ID, ""); code != http.StatusNotFound {
		t.Fatalf("other key's delete: %d, want 404", code)
	}
	if code, _ := do(t, srv, key, http.MethodDelete, "/schedules/"+sc.ID, ""); code != http.StatusNoContent {
		t.Fatalf("delete: %d, want 204", code)
	}
	if code, _ := do(t, srv, key, http.MethodDelete, "/schedules/"+sc.ID, ""); code != http.StatusNotFound {
		t.Fatalf("delete again: %d, want 404", code)
	}
	if code, _ := do(t, srv, key, http.MethodDelete, "/schedules/not-a-uuid", ""); code != http.StatusNotFound {
		t.Fatalf("delete non-UUID: %d, want 404", code)
	}
}

// TestWorkflows_API: a cycle and other bad graphs are 422; the diamond is
// 201 with only the root queued; GET shows every step; other keys get 404.
func TestWorkflows_API(t *testing.T) {
	srv, key, pool := newTestServerWithPool(t)
	other, err := store.New(pool).CreateAPIKey(context.Background(), "other")
	if err != nil {
		t.Fatal(err)
	}
	bad := map[string]string{
		"cycle":         `{"name":"x","steps":{"a":{"type":"echo","depends_on":["b"]},"b":{"type":"echo","depends_on":["a"]}}}`,
		"unknown dep":   `{"name":"x","steps":{"a":{"type":"echo","depends_on":["ghost"]}}}`,
		"self dep":      `{"name":"x","steps":{"a":{"type":"echo","depends_on":["a"]}}}`,
		"no type":       `{"name":"x","steps":{"a":{}}}`,
		"array payload": `{"name":"x","steps":{"a":{"type":"echo","payload":[1]}}}`,
		"bad step name": `{"name":"x","steps":{"a b":{"type":"echo"}}}`,
		"no steps":      `{"name":"x","steps":{}}`,
		"no name":       `{"steps":{"a":{"type":"echo"}}}`,
	}
	for name, body := range bad {
		code, resp := do(t, srv, key, http.MethodPost, "/workflows", body)
		if code != http.StatusUnprocessableEntity {
			t.Errorf("%s: %d %s, want 422", name, code, resp)
		}
		if name == "cycle" && !strings.Contains(resp, "cycle") {
			t.Errorf("cycle: response %s should say why", resp)
		}
	}
	if code, _ := do(t, srv, key, http.MethodPost, "/workflows", `{"name":`); code != http.StatusBadRequest {
		t.Errorf("malformed JSON: %d, want 400", code)
	}

	code, body := do(t, srv, key, http.MethodPost, "/workflows", `{"name":"onboarding","steps":{
		"create_user":{"type":"echo"},
		"send_email":{"type":"echo","payload":{"to":"a@b.c"},"depends_on":["create_user"]},
		"provision_trial":{"type":"echo","depends_on":["create_user"]},
		"notify_slack":{"type":"echo","depends_on":["send_email","provision_trial"]}}}`)
	if code != http.StatusCreated {
		t.Fatalf("create: %d %s", code, body)
	}
	var run store.WorkflowRun
	if err := json.Unmarshal([]byte(body), &run); err != nil {
		t.Fatal(err)
	}
	statuses := map[string]string{}
	for _, st := range run.Steps {
		statuses[st.Name] = st.Status
	}
	if run.Status != "running" || len(run.Steps) != 4 || statuses["create_user"] != "queued" || statuses["notify_slack"] != "pending" {
		t.Fatalf("created run: %+v", run)
	}
	if code, body := do(t, srv, key, http.MethodGet, "/workflows/"+run.ID, ""); code != 200 || !strings.Contains(body, `"notify_slack"`) {
		t.Fatalf("get: %d %s", code, body)
	}
	if code, _ := do(t, srv, other, http.MethodGet, "/workflows/"+run.ID, ""); code != http.StatusNotFound {
		t.Fatalf("other key: %d, want 404", code)
	}
	if code, _ := do(t, srv, key, http.MethodGet, "/workflows/nope", ""); code != http.StatusNotFound {
		t.Fatalf("non-UUID: %d, want 404", code)
	}
}
