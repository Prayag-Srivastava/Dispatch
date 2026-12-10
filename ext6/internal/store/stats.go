package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Prayag-Srivastava/dispatch/internal/metrics"
)

// QueueStats returns, per queue, how many jobs are ready to run now and how
// long the oldest of them has waited (Extension 5). Measured with the
// database clock. Queues with nothing ready are absent.
//
// It reads only queued rows, so the partial index jobs_queued_idx serves it.
func (s *Store) QueueStats(ctx context.Context) ([]metrics.QueueStat, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT queue, count(*), extract(epoch FROM now() - min(run_at))::float8
		FROM jobs
		WHERE status = 'queued' AND run_at <= now()
		GROUP BY queue`)
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}
	stats, err := pgx.CollectRows(rows, pgx.RowToStructByPos[metrics.QueueStat])
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}
	return stats, nil
}
