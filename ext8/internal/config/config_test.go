package config

import (
	"reflect"
	"testing"
)

// TestParseQueues: WORKER_QUEUES turns into pools in order; anything
// malformed is an error (a silently ignored queue would never be served).
func TestParseQueues(t *testing.T) {
	got, err := ParseQueues("critical:5, default:3,low:1", 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []QueuePool{{"critical", 5}, {"default", 3}, {"low", 1}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	got, err = ParseQueues("", 7)
	if err != nil || !reflect.DeepEqual(got, []QueuePool{{"default", 7}}) {
		t.Fatalf("empty: got %v, %v; want one default pool of 7", got, err)
	}

	for _, bad := range []string{"critical", "critical:0", "critical:-1", "critical:x",
		"Critical:1", "a b:1", "low:1,low:2", "critical:5,"} {
		if _, err := ParseQueues(bad, 1); err == nil {
			t.Errorf("ParseQueues(%q) = nil error, want an error", bad)
		}
	}
}

// TestLoad_RateLimit: defaults 100 / 20 per second; decimals and 0 (off)
// are read; a typo falls back to the default.
func TestLoad_RateLimit(t *testing.T) {
	c := Load()
	if c.RateLimitCapacity != 100 || c.RateLimitPerSecond != 20 {
		t.Fatalf("defaults %v / %v, want 100 / 20", c.RateLimitCapacity, c.RateLimitPerSecond)
	}
	t.Setenv("RATE_LIMIT_CAPACITY", "5")
	t.Setenv("RATE_LIMIT_PER_SECOND", "0.5")
	if c := Load(); c.RateLimitCapacity != 5 || c.RateLimitPerSecond != 0.5 {
		t.Fatalf("got %v / %v, want 5 / 0.5", c.RateLimitCapacity, c.RateLimitPerSecond)
	}
	t.Setenv("RATE_LIMIT_PER_SECOND", "0")
	if c := Load(); c.RateLimitPerSecond != 0 {
		t.Fatalf("0 should turn it off, got %v", c.RateLimitPerSecond)
	}
	t.Setenv("RATE_LIMIT_PER_SECOND", "2o")
	if c := Load(); c.RateLimitPerSecond != 20 {
		t.Fatalf("typo should fall back to 20, got %v", c.RateLimitPerSecond)
	}
}
