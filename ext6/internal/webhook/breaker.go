package webhook

import (
	"errors"
	"strings"
	"sync"
	"time"
)

// ErrCircuitOpen means the breaker for this host is open: recent calls kept
// failing, so we don't call it now (Extension 4). The webhook handler
// returns it as a RETRYABLE error: the job is rescheduled with backoff and
// tried again later, when the host may be back.
var ErrCircuitOpen = errors.New("circuit open")

// Outcome is what a call told us about the host's health.
type Outcome int

const (
	// Success: the host answered (2xx, or a 4xx: it's up, the request was wrong).
	Success Outcome = iota
	// Failure: timeout, connection error, 5xx or 429: the host is struggling.
	Failure
	// Ignore: says nothing about the host (our job was cancelled at
	// shutdown, the SSRF guard refused to dial). Only releases a trial.
	Ignore
)

// Breakers keeps one circuit breaker per webhook host (Extension 4).
//
// If a customer's server is down, every webhook to it fails after a 10 s
// timeout, tying up worker goroutines for nothing. A breaker notices
// repeated failures and stops calling that host for a while, like a fuse:
//
//	CLOSED    (normal) calls go through; consecutive failures are counted.
//	OPEN      after `threshold` failures in a row: fail fast, no call, for `cooldown`.
//	HALF-OPEN after the cooldown: let exactly ONE trial call through.
//	          Success closes the breaker; failure opens it for another cooldown.
//
// The state lives in each worker process's memory, so each worker learns
// separately (3 workers may each make 5 failing calls before all are open).
// That's acceptable and far simpler than sharing state through Postgres.
type Breakers struct {
	threshold int
	cooldown  time.Duration
	now       func() time.Time // replaceable in tests

	mu    sync.Mutex
	hosts map[string]*breaker // only hosts with failures; healthy hosts are removed
}

type breaker struct {
	failures int       // consecutive failures
	openedAt time.Time // when it last opened (valid when failures >= threshold)
	trialOut bool      // a half-open trial call is in progress
}

// NewBreakers returns per-host breakers that open after `threshold`
// consecutive failures and stay open for `cooldown` (the handbook uses 5 and
// 30 s).
func NewBreakers(threshold int, cooldown time.Duration) *Breakers {
	return &Breakers{threshold: threshold, cooldown: cooldown, now: time.Now, hosts: map[string]*breaker{}}
}

// Allow asks whether a call to host may go ahead. If yes, the caller MUST
// call done exactly once with the call's outcome. If the breaker is open (or
// a half-open trial is already running) it returns ErrCircuitOpen.
//
// done is a closure that remembers whether THIS call was the half-open
// trial, so a slow call that started before the breaker opened can't clear
// another call's trial flag when it finishes.
func (b *Breakers) Allow(host string) (done func(Outcome), err error) {
	host = strings.ToLower(host)
	b.mu.Lock()
	defer b.mu.Unlock()
	br := b.hosts[host]
	if br == nil || br.failures < b.threshold {
		return func(o Outcome) { b.record(host, o, false) }, nil // closed
	}
	if b.now().Sub(br.openedAt) < b.cooldown || br.trialOut {
		return nil, ErrCircuitOpen // open, or a trial is already running
	}
	br.trialOut = true // half-open: allow exactly one trial
	return func(o Outcome) { b.record(host, o, true) }, nil
}

func (b *Breakers) record(host string, o Outcome, trial bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	br := b.hosts[host]
	if br == nil {
		br = &breaker{}
		b.hosts[host] = br
	}
	if trial {
		br.trialOut = false
	}
	switch o {
	case Success:
		// Healthy again: forget the host entirely. That also keeps the map
		// small: it only ever holds hosts that are currently failing.
		delete(b.hosts, host)
	case Failure:
		br.failures++
		if br.failures >= b.threshold {
			br.openedAt = b.now() // (re)open: a full cooldown from now
		}
	case Ignore:
		if br.failures == 0 && !br.trialOut {
			delete(b.hosts, host) // nothing to remember
		}
	}
}

// State reports "closed", "open" or "half-open" for host (for tests and logs).
func (b *Breakers) State(host string) string {
	host = strings.ToLower(host)
	b.mu.Lock()
	defer b.mu.Unlock()
	br := b.hosts[host]
	switch {
	case br == nil || br.failures < b.threshold:
		return "closed"
	case b.now().Sub(br.openedAt) < b.cooldown:
		return "open"
	default:
		return "half-open"
	}
}
