package metrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestSetQueueStats: a fresh sample replaces the old one, so a queue that
// emptied drops to 0 (known queue) or disappears (unknown queue) instead of
// showing its last depth forever.
func TestSetQueueStats(t *testing.T) {
	SetQueueStats([]QueueStat{{"default", 7, 12.5}, {"other", 3, 1}}, []string{"default", "low"})
	if v := testutil.ToFloat64(QueueDepth.WithLabelValues("default")); v != 7 {
		t.Fatalf("default depth %v, want 7", v)
	}
	if v := testutil.ToFloat64(QueueLag.WithLabelValues("default")); v != 12.5 {
		t.Fatalf("default lag %v, want 12.5", v)
	}
	if v := testutil.ToFloat64(QueueDepth.WithLabelValues("low")); v != 0 {
		t.Fatalf("known empty queue depth %v, want 0", v)
	}

	SetQueueStats(nil, []string{"default", "low"}) // everything drained
	if v := testutil.ToFloat64(QueueDepth.WithLabelValues("default")); v != 0 {
		t.Fatalf("drained default depth %v, want 0", v)
	}
	if n := testutil.CollectAndCount(QueueDepth); n != 2 {
		t.Fatalf("%d depth series, want 2 (the stale 'other' series must be gone)", n)
	}
}

// TestMetricsEndpoint: the names and labels Grafana's queries use are what
// /metrics actually serves.
func TestMetricsEndpoint(t *testing.T) {
	JobFinished("echo", OutcomeSucceeded, 30*time.Millisecond)
	JobsReaped.Add(2)
	SetQueueStats([]QueueStat{{"default", 1, 2}}, nil)
	srv := httptest.NewServer(promhttp.Handler())
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	for _, want := range []string{
		`dispatch_jobs_processed_total{outcome="succeeded",type="echo"}`,
		`dispatch_job_duration_seconds_bucket{type="echo",le="0.04"} `,
		`dispatch_queue_depth{queue="default"} 1`,
		`dispatch_queue_lag_seconds{queue="default"} 2`,
		`dispatch_jobs_reaped_total 2`,
	} {
		if !strings.Contains(string(b), want) {
			t.Errorf("/metrics is missing %s", want)
		}
	}
}
