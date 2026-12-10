package store_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestTakeToken_BurstThenRefill: a full bucket of 5 allows 5 requests, the
// 6th is refused with a wait of at most one refill interval, and after that
// wait a request is allowed again.
func TestTakeToken_BurstThenRefill(t *testing.T) {
	s, _, keyID := newStore(t)
	ctx := context.Background()
	for i := range 5 {
		ok, left, _, err := s.TakeToken(ctx, keyID, 5, 10) // 5 tokens, +10/s
		if err != nil || !ok {
			t.Fatalf("request %d: ok=%v err=%v", i+1, ok, err)
		}
		if i == 0 && left != 4 {
			t.Fatalf("first request: %v tokens left, want 4 (bucket created full)", left)
		}
	}
	ok, _, wait, err := s.TakeToken(ctx, keyID, 5, 10)
	if err != nil || ok {
		t.Fatalf("6th request: ok=%v err=%v, want refused", ok, err)
	}
	if wait <= 0 || wait > 100*time.Millisecond {
		t.Fatalf("wait %v, want (0, 100ms]: one token takes 100ms at 10/s", wait)
	}
	time.Sleep(wait + 20*time.Millisecond)
	if ok, _, _, err := s.TakeToken(ctx, keyID, 5, 10); err != nil || !ok {
		t.Fatalf("after waiting: ok=%v err=%v, want allowed", ok, err)
	}
}

// TestTakeToken_ConcurrentExactlyCapacity: 100 requests at the same instant
// against a bucket of 20 that (almost) doesn't refill. Exactly 20 may pass.
// A read-then-write implementation lets far more through.
func TestTakeToken_ConcurrentExactlyCapacity(t *testing.T) {
	s, _, keyID := newStore(t)
	ctx := context.Background()
	if _, _, _, err := s.TakeToken(ctx, keyID, 21, 0.0001); err != nil { // create the row: 20 left
		t.Fatal(err)
	}
	var allowed atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ok, _, _, err := s.TakeToken(ctx, keyID, 21, 0.0001)
			if err != nil {
				t.Error(err)
			}
			if ok {
				allowed.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := allowed.Load(); got != 20 {
		t.Fatalf("%d of 100 concurrent requests allowed, want exactly 20", got)
	}
}

// TestTakeToken_KeysAreIndependent: one key emptying its bucket doesn't
// affect another key.
func TestTakeToken_KeysAreIndependent(t *testing.T) {
	s, pool, keyA := newStore(t)
	ctx := context.Background()
	if _, err := s.CreateAPIKey(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	var keyB string
	if err := pool.QueryRow(ctx, `SELECT id::text FROM api_keys WHERE id <> $1`, keyA).Scan(&keyB); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		_, _, _, _ = s.TakeToken(ctx, keyA, 3, 0.001)
	}
	if ok, _, _, _ := s.TakeToken(ctx, keyA, 3, 0.001); ok {
		t.Fatal("key A should be empty")
	}
	if ok, _, _, err := s.TakeToken(ctx, keyB, 3, 0.001); err != nil || !ok {
		t.Fatalf("key B: ok=%v err=%v, want allowed", ok, err)
	}
}
