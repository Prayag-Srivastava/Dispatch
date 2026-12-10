package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Prayag-Srivastava/dispatch/internal/worker"
)

// isPermanent mirrors the worker's check (which is unexported).
func isPermanent(err error) bool {
	var p *worker.PermanentError
	return errors.As(err, &p)
}

func payload(url, body string) json.RawMessage {
	return json.RawMessage(`{"url":"` + url + `","body":` + body + `}`)
}

// TestHandler_Outcomes runs the handler against a local receiver that answers
// with different status codes. allowPrivate=true because the receiver is on
// 127.0.0.1 (exactly what the SSRF guard would otherwise block).
func TestHandler_Outcomes(t *testing.T) {
	// atomic: the server goroutine reads it while the test goroutine writes
	// it. A plain int would be a data race (go test -race reports it).
	var status atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(status.Load()))
		_, _ = io.WriteString(w, "receiver says hi")
	}))
	defer srv.Close()
	h := NewHandler(SafeClient(true), []byte("secret"), nil)

	tests := []struct {
		status        int
		wantErr, perm bool
	}{
		{200, false, false},
		{204, false, false},
		{500, true, false}, // retryable
		{503, true, false}, // retryable
		{429, true, false}, // rate limited: retryable
		{400, true, true},  // permanent
		{404, true, true},  // permanent
		{410, true, true},  // permanent
	}
	for _, tt := range tests {
		status.Store(int32(tt.status))
		err := h(context.Background(), payload(srv.URL, `{"a":1}`))
		if (err != nil) != tt.wantErr || isPermanent(err) != tt.perm {
			t.Errorf("status %d: err = %v (permanent=%v), want error=%v permanent=%v",
				tt.status, err, isPermanent(err), tt.wantErr, tt.perm)
		}
	}
}

// TestHandler_SignsAndReports checks the headers and the exact body the
// receiver gets, and that the result (status, latency) is reported.
func TestHandler_SignsAndReports(t *testing.T) {
	secret := []byte("secret")
	var verified bool
	var eventID, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		eventID = r.Header.Get("X-Dispatch-Event-Id")
		verified = Verify(secret, r.Header.Get("X-Dispatch-Timestamp"), r.Header.Get("X-Dispatch-Signature"), b)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	// Run it the way the worker does: with a job ID and a result in ctx.
	res, ctx := worker.NewTestContext(context.Background(), "job-123")
	err := NewHandler(SafeClient(true), secret, nil)(ctx, payload(srv.URL, `{"hello": "world"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !verified {
		t.Fatal("receiver could not verify the signature")
	}
	if gotBody != `{"hello": "world"}` {
		t.Fatalf("receiver got body %q, want the exact original bytes", gotBody)
	}
	if eventID != "job-123" {
		t.Fatalf("X-Dispatch-Event-Id = %q, want job-123", eventID)
	}
	if res.HTTPStatus == nil || *res.HTTPStatus != 202 || res.LatencyMs == nil {
		t.Fatalf("result = %+v, want status 202 and a latency", res)
	}
}

func TestHandler_RejectsBadInput(t *testing.T) {
	h := NewHandler(SafeClient(false), []byte("secret"), nil)
	for _, p := range []string{
		`not json`,
		`{"url":"file:///etc/passwd","body":{}}`,
		`{"url":"gopher://example.com","body":{}}`,
		`{"url":"","body":{}}`,
		`{"url":"http://127.0.0.1:9/hook","body":{}}`,       // blocked by the SSRF guard
		`{"url":"http://169.254.169.254/latest","body":{}}`, // cloud metadata
	} {
		err := h(context.Background(), json.RawMessage(p))
		if !isPermanent(err) {
			t.Errorf("payload %s: err = %v, want a permanent error", p, err)
		}
		if strings.Contains(p, "127.0.0.1") && !errors.Is(err, ErrBlockedAddress) {
			t.Errorf("payload %s: err = %v, want ErrBlockedAddress", p, err)
		}
	}
}

func TestHandler_ResponseReadIsCapped(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		_, _ = io.WriteString(w, strings.Repeat("x", 1<<20)) // 1 MB error page
	}))
	defer srv.Close()
	err := NewHandler(SafeClient(true), nil, nil)(context.Background(), payload(srv.URL, `{}`))
	if err == nil || len(err.Error()) > 300 {
		t.Fatalf("err length %d, want a short message with a snippet", len(err.Error()))
	}
}
