package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
)

// The bucket's level right now: what it had at updated_at, plus the refill
// since then, capped at the capacity. GREATEST(0, ...) because two requests
// can race: one whose statement started slightly earlier may run after the
// other has already moved updated_at forward, and a negative elapsed time
// would REMOVE tokens.
const bucketLevel = `LEAST($2::float8,
	rl.tokens + GREATEST(0, extract(epoch FROM now() - rl.updated_at))::float8 * $3::float8)`

// TakeToken takes one token from apiKeyID's bucket (Extension 7). Buckets
// hold up to capacity tokens and refill at perSecond tokens per second.
//
// It returns allowed=true and the tokens left, or allowed=false and how long
// until a token is available (for the Retry-After header).
//
// The whole check-and-take is ONE atomic statement, so it's correct with any
// number of API servers and concurrent requests: Postgres locks the key's
// row, computes the level from the CURRENT row, and decides. Nothing is read
// into Go and written back, so two requests can't both take the last token.
//
// It's an upsert, so the bucket is created full on a key's first request:
//   - no row yet: INSERT it with capacity - 1 tokens (this request's token taken)
//   - row exists: DO UPDATE takes a token, but only WHERE the level is >= 1.
//     When that WHERE is false, nothing is updated and NO row comes back:
//     the bucket is empty.
//
// WHY synchronous_commit = off. All requests of one key update the SAME
// row, and each holds that row's lock until it commits. A normal commit
// waits for the WAL to be flushed to disk (~3 ms here), so one key's
// requests run strictly one after another: measured, 50 clients on one key
// fell from ~2,000 to ~300 requests/s. SET LOCAL synchronous_commit = off
// (this transaction only) lets the commit return before the flush. The
// cost: if Postgres crashes, the last fraction of a second of token updates
// can be lost, so a few extra requests get through. For a rate-limit
// counter that's harmless; for jobs it would not be, so jobs keep the
// default.
func (s *Store) TakeToken(ctx context.Context, apiKeyID string, capacity, perSecond float64) (allowed bool, remaining float64, retryAfter time.Duration, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// See "WHY synchronous_commit = off" above.
		if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `
			INSERT INTO rate_limits AS rl (api_key_id, tokens, updated_at)
			VALUES ($1, $2::float8 - 1, now())
			ON CONFLICT (api_key_id) DO UPDATE
			SET tokens = `+bucketLevel+` - 1,
			    updated_at = GREATEST(rl.updated_at, now())
			WHERE `+bucketLevel+` >= 1
			RETURNING tokens`,
			apiKeyID, capacity, perSecond).Scan(&remaining)
	})
	if err == nil {
		return true, remaining, 0, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, 0, 0, fmt.Errorf("take token for key %s: %w", apiKeyID, err)
	}

	// Empty. Only now (the rare path) read the level to say when the next
	// token arrives: (1 - level) / perSecond seconds.
	var level float64
	if err := s.pool.QueryRow(ctx, `SELECT `+bucketLevel+` FROM rate_limits rl WHERE api_key_id = $1`,
		apiKeyID, capacity, perSecond).Scan(&level); err != nil {
		return false, 0, 0, fmt.Errorf("read bucket for key %s: %w", apiKeyID, err)
	}
	wait := math.Max(0, 1-level) / perSecond
	return false, level, time.Duration(wait * float64(time.Second)), nil
}
