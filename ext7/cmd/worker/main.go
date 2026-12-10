// Command worker claims jobs from Postgres and runs them.
// Run several copies: Postgres row locks make them share the work safely.
//
// Shutdown (SIGTERM from Docker/Kubernetes, or Ctrl+C):
//  1. stop claiming new jobs;
//  2. let in-flight jobs finish, for up to drainTimeout;
//  3. cancel whatever is still running; those jobs are Released (requeued);
//  4. close the pool and exit 0.
//
// SIGKILL (kill -9) runs none of this. That's what leases and the reaper are
// for: graceful shutdown is an optimization, the lease is the safety net.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof/* on http.DefaultServeMux
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata" // embeds the time zone database: the distroless image has none we can rely on (Extension 3)

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Prayag-Srivastava/dispatch/internal/config"
	"github.com/Prayag-Srivastava/dispatch/internal/db"
	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/webhook"
	"github.com/Prayag-Srivastava/dispatch/internal/worker"
)

// drainTimeout must be shorter than the platform's grace period (Docker
// compose here uses stop_grace_period: 30s; Kubernetes defaults to 30s), so
// we have time to release jobs before SIGKILL arrives.
const drainTimeout = 20 * time.Second

func main() {
	cfg := config.Load()

	// One pool of claim loops per queue (Extension 1). Refuse to start on a
	// malformed WORKER_QUEUES rather than silently ignoring a queue.
	queuePools, err := config.ParseQueues(cfg.WorkerQueues, cfg.Concurrency)
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(1)
	}
	pools := make([]worker.Pool, len(queuePools))
	total := 0
	for i, q := range queuePools {
		pools[i] = worker.Pool{Queues: []string{q.Name}, Concurrency: q.Concurrency}
		total += q.Concurrency
	}

	// Cancelled on SIGTERM / Ctrl+C: stops CLAIMING.
	stopCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	// Separate context for RUNNING jobs: cancelled only after the drain timeout.
	jobsCtx, cancelJobs := context.WithCancel(context.Background())
	defer cancelJobs()

	// Connect with a plain timeout, not stopCtx: we want to start even if a
	// signal races with startup, and fail clearly if the DB is unreachable.
	connectCtx, cancelConnect := context.WithTimeout(context.Background(), 10*time.Second)
	// One connection per claim loop at most, plus a few for the heartbeats
	// and the reaper.
	pool, err := db.Connect(connectCtx, cfg.DatabaseURL, int32(total+5))
	cancelConnect()
	if err != nil {
		slog.Error("database", "err", err)
		os.Exit(1)
	}

	// Prometheus metrics (Extension 5) on METRICS_ADDR (default :2112), on
	// their OWN mux, so they never share a port with pprof.
	metricsAddr := os.Getenv("METRICS_ADDR")
	if metricsAddr == "" {
		metricsAddr = ":2112"
	}
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		srv := &http.Server{Addr: metricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		slog.Info("metrics listening", "addr", metricsAddr)
		if err := srv.ListenAndServe(); err != nil {
			slog.Error("metrics server", "err", err)
		}
	}()

	// pprof: live CPU/heap/goroutine profiles, only when PPROF_ADDR is set
	// (e.g. localhost:6060). Never expose this port publicly: profiles reveal
	// internals and can be used to load the process.
	if addr := os.Getenv("PPROF_ADDR"); addr != "" {
		go func() {
			slog.Info("pprof listening", "addr", addr)
			if err := http.ListenAndServe(addr, nil); err != nil {
				slog.Error("pprof", "err", err)
			}
		}()
	}

	handlers := worker.DemoHandlers()
	// Webhooks. ALLOW_PRIVATE_WEBHOOKS=true turns OFF the SSRF guard: only for
	// local testing, where the receiver is on localhost / the Docker network.
	allowPrivate := os.Getenv("ALLOW_PRIVATE_WEBHOOKS") == "true"
	secret := []byte(os.Getenv("WEBHOOK_SECRET"))
	if len(secret) == 0 {
		slog.Warn("WEBHOOK_SECRET is empty: webhooks will be signed with an empty key")
	}
	if allowPrivate {
		slog.Warn("ALLOW_PRIVATE_WEBHOOKS=true: SSRF guard disabled (local testing only)")
	}
	// Extension 4: one circuit breaker per webhook host, in this process's
	// memory: open after 5 consecutive failures, retry one call after 30 s.
	breakers := webhook.NewBreakers(5, 30*time.Second)
	handlers["webhook"] = webhook.NewHandler(webhook.SafeClient(allowPrivate), secret, breakers)

	// Extension 2: wake on NOTIFY (plus a slow fallback poll), unless turned off.
	listenDSN := ""
	if cfg.ListenNotify {
		listenDSN = cfg.DatabaseURL
	} else {
		slog.Info("LISTEN_NOTIFY=false: polling only")
	}
	// The scheduler (Extension 3) inserts jobs from this process, so this
	// store sends NOTIFYs too (Extension 2), until we stop claiming.
	st := store.New(pool)
	st.StartNotifier(stopCtx)
	w := worker.New(worker.Config{
		ID:           workerID(),
		Concurrency:  cfg.Concurrency,
		LeaseSeconds: cfg.LeaseSeconds,
		JobTimeout:   cfg.JobTimeout,
		Pools:        pools,
		ListenDSN:    listenDSN,
	}, st, handlers)

	done := make(chan struct{})
	go func() {
		_ = w.Run(stopCtx, jobsCtx) // loops stop claiming when stopCtx ends
		close(done)
	}()

	select {
	case <-done: // Run ended by itself (doesn't happen in normal operation)
	case <-stopCtx.Done():
		slog.Info("shutdown: draining in-flight jobs", "timeout", drainTimeout)
		timer := time.NewTimer(drainTimeout)
		select {
		case <-done: // all jobs finished in time
			timer.Stop()
		case <-timer.C:
			slog.Warn("shutdown: drain timeout, cancelling running jobs")
			cancelJobs() // force handlers to stop; execute releases their jobs
			<-done
		}
	}
	pool.Close()
	slog.Info("shutdown complete")
}

// workerID is the hostname plus a short random suffix. The suffix matters:
// two worker processes on the same machine (or a restarted container with the
// same hostname) must never share an ID, because the ID marks job ownership
// and is half of the fencing token.
func workerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "worker"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return host + "-" + hex.EncodeToString(b)
}
