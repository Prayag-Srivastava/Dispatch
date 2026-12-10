// Command api runs the Dispatch HTTP API.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata" // embeds the time zone database: the distroless image has none we can rely on (Extension 3)

	"github.com/Prayag-Srivastava/dispatch/internal/api"
	"github.com/Prayag-Srivastava/dispatch/internal/config"
	"github.com/Prayag-Srivastava/dispatch/internal/db"
	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

func main() {
	cfg := config.Load()
	// ctx is cancelled on Ctrl+C or SIGTERM (what Docker sends on stop).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Extension 7: a bucket smaller than one token could never allow anything.
	if cfg.RateLimitPerSecond > 0 && cfg.RateLimitCapacity < 1 {
		slog.Error("config", "err", "RATE_LIMIT_CAPACITY must be at least 1 when rate limiting is on")
		os.Exit(1)
	}

	pool, err := db.Connect(ctx, cfg.DatabaseURL, 10)
	if err != nil {
		slog.Error("database", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	// Extension 2: wake workers with NOTIFY for new jobs (sent after each
	// commit, bursts coalesced: see store/notifier.go).
	st := store.New(pool)
	st.StartNotifier(ctx)

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.NewRouter(st, api.Limits{ // Extension 7
			Capacity: cfg.RateLimitCapacity, PerSecond: cfg.RateLimitPerSecond}),
		ReadHeaderTimeout: 5 * time.Second, // protects against slow-client (Slowloris) attacks
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		slog.Info("api listening", "addr", cfg.HTTPAddr)
		// ListenAndServe always returns an error; ErrServerClosed is the normal
		// one we get after Shutdown, so it isn't a failure.
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("listen", "err", err)
			stop() // e.g. port already in use: wake main so it exits
		}
	}()

	<-ctx.Done() // wait for Ctrl+C or SIGTERM
	// A fresh context: ctx is already cancelled, and Shutdown needs time to work.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx) // stop accepting, finish in-flight requests
	slog.Info("api stopped")
}
