package webhook

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"
)

// ErrBlockedAddress is returned (wrapped) when the SSRF guard refuses to
// connect. The webhook handler treats it as permanent: retrying won't help.
var ErrBlockedAddress = errors.New("ssrf guard: blocked address")

// SSRF (Server-Side Request Forgery): Dispatch makes HTTP requests to URLs
// that CUSTOMERS choose, from inside our network. A malicious customer could
// point a webhook at:
//
//   - http://169.254.169.254/... the cloud metadata service, which hands out
//     credentials to anything on the machine (the 2019 Capital One breach);
//   - http://localhost:5432 or http://10.0.0.5:6379, internal services that
//     trust "inside" traffic;
//   - internal admin panels.
//
// Checking the URL's hostname isn't enough (evil.com can resolve to
// 127.0.0.1), and resolving DNS once before the request isn't enough either
// (DNS rebinding: public IP for the check, 127.0.0.1 a moment later for the
// real connection). So we check the ACTUAL IP being dialed, inside the
// dialer, after DNS resolution.

// blockedIP reports whether connecting to ip must be refused.
// It is a separate function so it can be tested without any network.
func blockedIP(ip netip.Addr) bool {
	ip = ip.Unmap()           // treat ::ffff:127.0.0.1 as 127.0.0.1
	return ip.IsLoopback() || // 127.0.0.0/8, ::1
		ip.IsPrivate() || // 10/8, 172.16/12, 192.168/16, fc00::/7
		ip.IsLinkLocalUnicast() || // 169.254/16 (cloud metadata!), fe80::/10
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified() // 0.0.0.0, :: (often means "this host")
}

// safeDialer refuses to connect to blocked addresses.
func safeDialer() *net.Dialer {
	return &net.Dialer{
		Timeout: 5 * time.Second,
		// Control runs after DNS resolution, right before connecting,
		// with the exact IP address that will be used. Every connection
		// (including each IP the resolver returns, and redirects if we
		// followed them) passes through here.
		Control: func(network, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return err
			}
			ip, err := netip.ParseAddr(host)
			if err != nil {
				return err
			}
			if blockedIP(ip) {
				return fmt.Errorf("%w %s", ErrBlockedAddress, ip.Unmap())
			}
			return nil
		},
	}
}

// SafeClient returns the HTTP client for webhooks: a 10 s overall timeout,
// no proxy, redirects not followed, and (unless allowPrivate) the SSRF guard
// on every connection.
//
// allowPrivate exists ONLY for local testing, where the receiver runs on
// localhost or on Docker's private network. It is off by default.
func SafeClient(allowPrivate bool) *http.Client {
	dialer := safeDialer()
	if allowPrivate {
		dialer.Control = nil
	}
	return &http.Client{
		Timeout: 10 * time.Second, // the job's ctx may cut it shorter
		Transport: &http.Transport{
			DialContext:         dialer.DialContext,
			Proxy:               nil, // never send customer URLs through an env-configured proxy
			TLSHandshakeTimeout: 5 * time.Second,
			MaxIdleConns:        100,
			IdleConnTimeout:     90 * time.Second,
		},
		// Don't follow redirects: an attacker's server could answer
		// "302 Location: http://localhost/admin". The dialer would block that
		// too, but not following redirects at all is simpler and clearer.
		// ErrUseLastResponse returns the 3xx response itself to the caller.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
