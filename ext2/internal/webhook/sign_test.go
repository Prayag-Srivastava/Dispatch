package webhook

import (
	"strconv"
	"testing"
	"time"
)

func TestVerify(t *testing.T) {
	secret := []byte("s3cret")
	body := []byte(`{"hello":"world"}`)
	now := time.Now().Unix()
	ts := strconv.FormatInt(now, 10)
	sig := "v1=" + Sign(secret, now, body)

	if !Verify(secret, ts, sig, body) {
		t.Fatal("valid signature rejected")
	}
	if Verify(secret, ts, sig, []byte(`{"hello":"w0rld"}`)) {
		t.Fatal("changed body accepted")
	}
	if Verify(secret, strconv.FormatInt(now+1, 10), sig, body) {
		t.Fatal("changed timestamp accepted")
	}
	if Verify([]byte("other-secret"), ts, sig, body) {
		t.Fatal("wrong secret accepted")
	}

	old := time.Now().Add(-10 * time.Minute).Unix()
	if Verify(secret, strconv.FormatInt(old, 10), "v1="+Sign(secret, old, body), body) {
		t.Fatal("10-minute-old timestamp accepted (replay)")
	}
	if Verify(secret, "not-a-number", sig, body) || Verify(secret, "", sig, body) {
		t.Fatal("malformed timestamp accepted")
	}
	if Verify(secret, ts, Sign(secret, now, body), body) {
		t.Fatal("signature without the v1= prefix accepted")
	}
}
