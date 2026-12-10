package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/Prayag-Srivastava/dispatch/internal/worker"
)

// maxResponseBytes caps how much of the receiver's response we read. A
// hostile receiver could stream gigabytes; we only need the status code and
// a short snippet for the error message.
const maxResponseBytes = 64 << 10 // 64 KB

// NewHandler returns the handler for jobs of type "webhook".
//
// Payload: {"url": "https://example.com/hook", "body": {...any JSON...}}
//
// Results:
//
//	2xx                              -> success
//	5xx, 429, timeout, network error -> normal error: retried with backoff
//	other 4xx, 3xx, bad payload/URL,
//	blocked (SSRF) address           -> worker.Permanent: straight to dead
//	host's circuit breaker is open   -> ErrCircuitOpen, retried with backoff (Extension 4)
//
// breakers may be nil (no circuit breaking).
func NewHandler(client *http.Client, secret []byte, breakers *Breakers) worker.HandlerFunc {
	return func(ctx context.Context, payload json.RawMessage) error {
		var in struct {
			URL  string          `json:"url"`
			Body json.RawMessage `json:"body"`
		}
		if err := json.Unmarshal(payload, &in); err != nil {
			return worker.Permanent(fmt.Errorf("invalid webhook payload: %w", err))
		}
		u, err := url.Parse(in.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			// file://, gopher://, ftp:// ... are never allowed.
			return worker.Permanent(fmt.Errorf("webhook url must be an http(s) URL, got %q", in.URL))
		}
		body := []byte(in.Body)
		if len(body) == 0 {
			body = []byte("{}")
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
		if err != nil {
			return worker.Permanent(fmt.Errorf("build webhook request: %w", err))
		}
		// Sign the exact bytes we send, with the current timestamp.
		ts := time.Now().Unix()
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "Dispatch-Webhook/1.0")
		req.Header.Set("X-Dispatch-Timestamp", strconv.FormatInt(ts, 10))
		req.Header.Set("X-Dispatch-Signature", "v1="+Sign(secret, ts, body))
		// The job ID is stable across retries, so the receiver can use it to
		// drop duplicate deliveries (at-least-once means duplicates happen).
		req.Header.Set("X-Dispatch-Event-Id", worker.JobIDFrom(ctx))

		// Extension 4: don't even try a host whose breaker is open. The error
		// is retryable, so the job comes back later with backoff instead of
		// tying up this goroutine for a 10 s timeout.
		done := func(Outcome) {}
		if breakers != nil {
			if done, err = breakers.Allow(u.Host); err != nil {
				return fmt.Errorf("webhook %s: %w", u.Host, err)
			}
		}

		start := time.Now()
		resp, err := client.Do(req)
		latency := int(time.Since(start).Milliseconds())
		res := worker.ResultFrom(ctx) // nil when called outside a worker
		if res != nil {
			res.LatencyMs = &latency
		}
		if err != nil {
			if errors.Is(err, ErrBlockedAddress) {
				done(Ignore) // we refused to dial; says nothing about the host
				return worker.Permanent(fmt.Errorf("webhook: %w", err))
			}
			if ctx.Err() != nil {
				done(Ignore) // OUR deadline or shutdown, not the host's fault
			} else {
				done(Failure)
			}
			// Timeout, connection refused, DNS failure: probably temporary.
			return fmt.Errorf("webhook request: %w", err)
		}
		defer resp.Body.Close()
		// Read (at most 64 KB of) the body so the connection can be reused,
		// and keep a short snippet for the error message.
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))

		status := resp.StatusCode
		if res != nil {
			res.HTTPStatus = &status
		}
		switch {
		case status >= 200 && status < 300:
			done(Success)
			return nil
		case status == http.StatusTooManyRequests || status >= 500:
			done(Failure) // the host is up but struggling: count it
			return fmt.Errorf("webhook: receiver returned %d: %s", status, snippet(respBody))
		default:
			// 400, 401, 404, 410...: the receiver says the request itself is
			// wrong. Sending it again won't change that. (3xx lands here too:
			// we don't follow redirects.) For the breaker the host is UP.
			done(Success)
			return worker.Permanent(fmt.Errorf("webhook: receiver returned %d: %s", status, snippet(respBody)))
		}
	}
}

// snippet returns the start of a response body for an error message.
func snippet(b []byte) string {
	const max = 200
	if len(b) > max {
		return string(b[:max]) + "..."
	}
	return string(b)
}
