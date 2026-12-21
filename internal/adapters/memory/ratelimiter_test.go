package memory

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/resilience"
)

func TestRateLimiterBurstThenRefill(t *testing.T) {
	now := time.Unix(1000, 0)
	l := NewRateLimiter(func() time.Time { return now })
	rate := resilience.Rate{Burst: 2, PerSecond: 1}
	ctx := context.Background()

	for i := range 2 {
		if ok, _, _ := l.Allow(ctx, "client#a", rate); !ok {
			t.Fatalf("call %d of the burst refused", i+1)
		}
	}
	ok, retryAfter, err := l.Allow(ctx, "client#a", rate)
	if ok || err != nil || retryAfter != time.Second {
		t.Fatalf("ok=%v retryAfter=%v err=%v, want refused for 1s", ok, retryAfter, err)
	}
	// Another key has its own bucket.
	if ok, _, _ := l.Allow(ctx, "client#b", rate); !ok {
		t.Error("keys must be independent")
	}
	now = now.Add(time.Second)
	if ok, _, _ := l.Allow(ctx, "client#a", rate); !ok {
		t.Error("a token must be back after one second")
	}
}

func TestRateLimiterConcurrentCallsNeverExceedTheBurst(t *testing.T) {
	now := time.Unix(1000, 0)
	l := NewRateLimiter(func() time.Time { return now })
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if ok, _, _ := l.Allow(context.Background(), "k", resilience.Rate{Burst: 7, PerSecond: 0.001}); ok {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	if allowed.Load() != 7 {
		t.Errorf("allowed = %d, want 7", allowed.Load())
	}
}
