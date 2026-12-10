// Package metrics defines Dispatch's Prometheus metrics (Extension 5).
//
// Logs tell you what happened to ONE job; metrics tell you how the whole
// system is doing over time. Each worker serves these on /metrics;
// Prometheus scrapes them every few seconds and Grafana draws them.
//
// These package-level variables are the one place global state is allowed:
// Prometheus metrics are registered once per process (promauto registers
// them in the default registry when the package loads).
//
// CARDINALITY WARNING: every distinct combination of label values is a
// separate time series that Prometheus keeps in memory. Labels here are
// low-cardinality on purpose: job type, outcome, queue name. NEVER a job ID,
// URL or error message: millions of series would take Prometheus down.
package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Outcome label values for JobsProcessed.
const (
	OutcomeSucceeded = "succeeded" // Complete
	OutcomeFailed    = "failed"    // Fail: will be retried (or dead if it was the last attempt)
	OutcomeDead      = "dead"      // Kill: permanent error
	OutcomeReleased  = "released"  // shutdown handed it back
	OutcomeLost      = "lost"      // fencing rejected our write: another worker owns it now
)

var (
	// JobsProcessed counts finished attempts. rate() of it is throughput;
	// failed+dead over all is the failure rate.
	JobsProcessed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "dispatch_jobs_processed_total",
		Help: "Job attempts finished by this worker, by job type and outcome.",
	}, []string{"type", "outcome"})

	// JobDuration is how long handlers ran. A histogram (counts per bucket)
	// lets Prometheus compute percentiles ACROSS workers:
	//   histogram_quantile(0.95, sum by (le) (rate(dispatch_job_duration_seconds_bucket[5m])))
	JobDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "dispatch_job_duration_seconds",
		Help:    "Handler run time, by job type.",
		Buckets: prometheus.ExponentialBuckets(0.01, 2, 12), // 10ms .. ~20s
	}, []string{"type"})

	// JobsReaped counts jobs rescued from a dead worker (expired lease).
	// A kill -9'd worker writes nothing, so this, not an outcome label, is
	// where crashes show up: it jumps during the chaos test.
	JobsReaped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dispatch_jobs_reaped_total",
		Help: "Jobs whose lease expired and were requeued (or killed) by this worker's reaper.",
	})

	// QueueDepth is how many jobs are ready to run now, per queue.
	QueueDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "dispatch_queue_depth",
		Help: "Jobs queued and due now, per queue.",
	}, []string{"queue"})

	// QueueLag is how long the oldest ready job has waited: THE most useful
	// queue metric. Rising lag means workers can't keep up.
	QueueLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "dispatch_queue_lag_seconds",
		Help: "Age of the oldest job that is queued and due, per queue (0 when empty).",
	}, []string{"queue"})
)

// JobFinished records one finished attempt.
func JobFinished(jobType, outcome string, d time.Duration) {
	JobsProcessed.WithLabelValues(jobType, outcome).Inc()
	JobDuration.WithLabelValues(jobType).Observe(d.Seconds())
}

// QueueStat is one queue's depth and lag.
type QueueStat struct {
	Queue      string
	Depth      int
	LagSeconds float64
}

// SetQueueStats replaces the queue gauges with a fresh sample.
//
// Reset first: a queue that just emptied isn't in the SQL result any more,
// and without the reset its gauge would keep showing the last depth forever.
// knownQueues (the queues this process serves) are always reported, as 0
// when empty, so a drained queue shows 0 instead of disappearing.
func SetQueueStats(stats []QueueStat, knownQueues []string) {
	QueueDepth.Reset()
	QueueLag.Reset()
	for _, q := range knownQueues {
		QueueDepth.WithLabelValues(q).Set(0)
		QueueLag.WithLabelValues(q).Set(0)
	}
	for _, s := range stats {
		QueueDepth.WithLabelValues(s.Queue).Set(float64(s.Depth))
		QueueLag.WithLabelValues(s.Queue).Set(s.LagSeconds)
	}
}
