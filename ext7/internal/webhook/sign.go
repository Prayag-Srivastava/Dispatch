// Package webhook delivers jobs of type "webhook": a signed HTTP POST to a
// URL the customer chose, through a client that refuses internal addresses.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"
)

// maxSignatureAge is how old a signed request may be before Verify rejects it.
const maxSignatureAge = 5 * time.Minute

// Sign returns the hex HMAC-SHA256 of "<timestamp>.<body>" under secret.
//
// HMAC mixes a secret key into a hash: only someone who knows the secret can
// produce the right value, and changing one byte of the message changes the
// result completely. Dispatch and the receiver share the secret, so a valid
// signature proves (1) the request came from Dispatch and (2) nobody changed
// it on the way.
//
// Why sign the timestamp too? Without it, an attacker who captures one valid
// webhook could resend it forever (a replay attack). With it, the receiver
// rejects old timestamps, and changing the timestamp breaks the signature.
// This is how Stripe signs webhooks.
//
// The body must be the EXACT bytes sent: re-encoding JSON (different spacing
// or key order) would change the signature.
func Sign(secret []byte, ts int64, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	fmt.Fprintf(mac, "%d.", ts)
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks the X-Dispatch-Timestamp and X-Dispatch-Signature headers
// against the raw body. It is what a receiver runs (see cmd/receiver).
func Verify(secret []byte, tsHeader, sigHeader string, body []byte) bool {
	ts, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil || time.Since(time.Unix(ts, 0)).Abs() > maxSignatureAge {
		return false // missing, malformed, or too old (or too far in the future): possible replay
	}
	want := "v1=" + Sign(secret, ts, body)
	// hmac.Equal compares in CONSTANT time. A normal == stops at the first
	// different byte, so an attacker timing many guesses could learn the
	// signature byte by byte (a timing attack). hmac.Equal always compares
	// every byte, so the time reveals nothing.
	return hmac.Equal([]byte(want), []byte(sigHeader))
}
