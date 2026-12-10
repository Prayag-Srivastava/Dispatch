package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"testing"
)

// TestListJobs_API: validation, paging over HTTP with next_cursor, the
// status filter, and replaying a dead job found through the list (what the
// dashboard's Replay button does).
func TestListJobs_API(t *testing.T) {
	srv, key, pool := newTestServerWithPool(t)
	for i := range 7 {
		if code, _ := postJob(t, srv, key, fmt.Sprint("k", i), `{"type":"echo","payload":{}}`); code != http.StatusCreated {
			t.Fatalf("create: %d", code)
		}
	}
	for path, want := range map[string]int{
		"/jobs?status=nope":   http.StatusUnprocessableEntity,
		"/jobs?limit=0":       http.StatusUnprocessableEntity,
		"/jobs?limit=201":     http.StatusUnprocessableEntity,
		"/jobs?limit=x":       http.StatusUnprocessableEntity,
		"/jobs?cursor=bogus!": http.StatusBadRequest,
	} {
		if code, body := do(t, srv, key, http.MethodGet, path, ""); code != want {
			t.Errorf("%s: %d %s, want %d", path, code, body, want)
		}
	}

	var page struct {
		Jobs []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"jobs"`
		NextCursor string `json:"next_cursor"`
	}
	seen := map[string]bool{}
	path := "/jobs?limit=3"
	for pages := 1; ; pages++ {
		code, body := do(t, srv, key, http.MethodGet, path, "")
		if code != http.StatusOK {
			t.Fatalf("list: %d %s", code, body)
		}
		page.NextCursor = ""
		if err := json.Unmarshal([]byte(body), &page); err != nil {
			t.Fatal(err)
		}
		for _, j := range page.Jobs {
			seen[j.ID] = true
		}
		if page.NextCursor == "" {
			if pages != 3 || len(seen) != 7 {
				t.Fatalf("%d pages, %d distinct jobs; want 3 and 7", pages, len(seen))
			}
			break
		}
		path = "/jobs?limit=3&cursor=" + url.QueryEscape(page.NextCursor)
	}

	// Kill one job, find it with ?status=dead, replay it.
	var deadID string
	if err := pool.QueryRow(context.Background(),
		`UPDATE jobs SET status = 'dead' WHERE id = (SELECT id FROM jobs LIMIT 1) RETURNING id::text`).Scan(&deadID); err != nil {
		t.Fatal(err)
	}
	_, body := do(t, srv, key, http.MethodGet, "/jobs?status=dead", "")
	_ = json.Unmarshal([]byte(body), &page)
	if len(page.Jobs) != 1 || page.Jobs[0].ID != deadID || page.NextCursor != "" {
		t.Fatalf("dead list: %s", body)
	}
	if code, _ := do(t, srv, key, http.MethodPost, "/jobs/"+deadID+"/replay", ""); code != http.StatusOK {
		t.Fatalf("replay: %d", code)
	}
	if _, body := do(t, srv, key, http.MethodGet, "/jobs?status=dead", ""); body != `{"jobs":[]}`+"\n" {
		t.Fatalf("after replay: %q, want an empty list", body)
	}
}

// TestStats_API: every status is present (zeros too) and queues is a list.
func TestStats_API(t *testing.T) {
	srv, key := newTestServer(t)
	postJob(t, srv, key, "s1", `{"type":"echo","payload":{}}`)
	postJob(t, srv, key, "s2", `{"type":"echo","payload":{},"queue":"low"}`)
	code, body := do(t, srv, key, http.MethodGet, "/stats", "")
	if code != http.StatusOK {
		t.Fatalf("%d %s", code, body)
	}
	var st struct {
		Counts map[string]int `json:"counts"`
		Queues []struct {
			Queue string `json:"queue"`
			Depth int    `json:"depth"`
		} `json:"queues"`
	}
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatal(err)
	}
	if len(st.Counts) != 5 || st.Counts["queued"] != 2 || st.Counts["dead"] != 0 {
		t.Fatalf("counts %v", st.Counts)
	}
	if len(st.Queues) != 2 || st.Queues[0].Queue != "default" || st.Queues[1].Queue != "low" {
		t.Fatalf("queues %+v", st.Queues)
	}
	if code, _ := do(t, srv, "", http.MethodGet, "/stats", ""); code != http.StatusUnauthorized {
		t.Fatalf("no key: %d, want 401", code)
	}
}
