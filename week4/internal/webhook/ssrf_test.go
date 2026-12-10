package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
)

func TestBlockedIP(t *testing.T) {
	tests := []struct {
		ip      string
		blocked bool
	}{
		{"127.0.0.1", true},        // loopback
		{"10.1.2.3", true},         // private
		{"172.16.0.1", true},       // private
		{"192.168.1.1", true},      // private
		{"169.254.169.254", true},  // link-local: cloud metadata service
		{"::1", true},              // IPv6 loopback
		{"fc00::1", true},          // IPv6 unique local (private)
		{"::ffff:127.0.0.1", true}, // IPv4-mapped IPv6 loopback: must Unmap first
		{"0.0.0.0", true},          // unspecified
		{"224.0.0.1", true},        // multicast
		{"fe80::1", true},          // IPv6 link-local
		{"93.184.216.34", false},   // public (example.com)
		{"2606:4700::1111", false}, // public IPv6 (Cloudflare)
		{"8.8.8.8", false},
	}
	for _, tt := range tests {
		t.Run(tt.ip, func(t *testing.T) {
			if got := blockedIP(netip.MustParseAddr(tt.ip)); got != tt.blocked {
				t.Fatalf("blockedIP(%s) = %v, want %v", tt.ip, got, tt.blocked)
			}
		})
	}
}

// TestSafeClient_BlocksLoopback makes a real request to a local test server:
// the guarded client must refuse to connect, the unguarded one must succeed.
func TestSafeClient_BlocksLoopback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	_, err := SafeClient(false).Do(req)
	if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("guarded client: err = %v, want ErrBlockedAddress", err)
	}

	resp, err := SafeClient(true).Do(req)
	if err != nil {
		t.Fatalf("allowPrivate client: %v", err)
	}
	resp.Body.Close()
}

// TestSafeClient_DoesNotFollowRedirects: a 302 is returned as-is.
func TestSafeClient_DoesNotFollowRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer srv.Close()

	resp, err := SafeClient(true).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status %d, want 302 (redirect not followed)", resp.StatusCode)
	}
}
