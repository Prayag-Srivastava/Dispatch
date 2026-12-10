package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
)

// fallbackPoll is how long an idle claim loop waits for a wake-up before it
// polls anyway (Extension 2). NOTIFY alone is not enough:
//   - notifications sent while the listener is disconnected are lost;
//   - a job with a future run_at (a delayed job, a retry after backoff, a job
//     the reaper requeued) sends no NOTIFY when it becomes due.
//
// The slow poll catches both. It can be slow because it's only the backup.
const fallbackPoll = 5 * time.Second

// listenReconnectDelay is the pause before reconnecting a dropped listener.
const listenReconnectDelay = 2 * time.Second

// listen holds ONE dedicated connection that runs LISTEN dispatch_jobs and
// turns each notification into a wake-up for the pool serving that queue.
//
// Why not a pooled connection? LISTEN belongs to a connection. A pooled
// connection is handed to other queries between uses, and the pool may
// close it at any time; our subscription would silently disappear.
//
// It reconnects forever until ctx (stopCtx) ends. After every (re)connect it
// wakes every pool once: jobs inserted while we were disconnected sent
// notifications nobody heard.
func (w *Worker) listen(ctx context.Context) {
	for ctx.Err() == nil {
		conn, err := pgx.Connect(ctx, w.listenDSN)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("listener: connect failed, polling until it's back", "worker_id", w.id, "err", err)
			}
			sleep(ctx, listenReconnectDelay)
			continue
		}
		_, err = conn.Exec(ctx, "LISTEN "+store.NotifyChannel)
		if err == nil {
			slog.Info("listener: listening", "worker_id", w.id, "channel", store.NotifyChannel)
			w.wakeAll()
		}
		for err == nil {
			// Blocks until a NOTIFY arrives, the connection breaks, or ctx ends.
			var n *pgconn.Notification
			n, err = conn.WaitForNotification(ctx)
			if err == nil {
				w.wakeQueue(n.Payload) // payload = the new job's queue
			}
		}
		if ctx.Err() == nil {
			slog.Warn("listener: connection lost, reconnecting", "worker_id", w.id, "err", err)
		}
		// Close with a fresh context: ctx may be the reason we're here.
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = conn.Close(closeCtx)
		cancel()
		sleep(ctx, listenReconnectDelay)
	}
}

// wakeQueue wakes one idle claim loop of the pool serving queue, if any.
//
// The send never blocks: if the pool's channel already holds a wake-up,
// a loop is about to claim anyway, so a second one adds nothing. Busy loops
// don't need waking: after each job they claim again before waiting.
func (w *Worker) wakeQueue(queue string) {
	ch, ok := w.wake[queue]
	if !ok {
		return // a queue this process doesn't serve
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// wakeAll wakes one loop in every pool.
func (w *Worker) wakeAll() {
	for q := range w.wake {
		w.wakeQueue(q)
	}
}

// waitIdle is what a claim loop does after finding no job.
//
// Without a listener (tests, or LISTEN_NOTIFY=false) it is the Week 2
// backoff. With one, it sleeps until a wake-up, the fallback poll, or
// shutdown, whichever comes first.
func (w *Worker) waitIdle(ctx context.Context, wake <-chan struct{}, idle int) {
	if wake == nil {
		sleep(ctx, pollBackoff(idle))
		return
	}
	t := time.NewTimer(fallbackPoll)
	defer t.Stop()
	select {
	case <-wake:
	case <-t.C:
	case <-ctx.Done():
	}
}
