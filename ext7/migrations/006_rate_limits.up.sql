-- Extension 7: rate limiting per API key (token bucket).
--
-- One row per API key: how many tokens its bucket had at updated_at. The
-- refill since then is computed on the fly from the elapsed time, so nothing
-- has to "tick" in the background. The row is created on the key's first
-- request (see store/ratelimit.go).
CREATE TABLE rate_limits (
    api_key_id uuid PRIMARY KEY REFERENCES api_keys(id),
    tokens     float8 NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
