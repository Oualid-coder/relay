// Package memory holds in-process implementations of app ports, for tests
// and single-instance runs.
package memory

import (
	"context"
	"sync"
	"time"

	"relay/internal/resilience"
)

// RateLimiter is an in-memory app.RateLimiter. Its state is not shared
// between instances: use the DynamoDB limiter when several run.
type RateLimiter struct {
	now func() time.Time

	mu      sync.Mutex
	buckets map[string]resilience.Bucket
}

// NewRateLimiter returns an empty limiter reading time from now.
func NewRateLimiter(now func() time.Time) *RateLimiter {
	return &RateLimiter{now: now, buckets: map[string]resilience.Bucket{}}
}

// Allow implements app.RateLimiter.
func (l *RateLimiter) Allow(_ context.Context, key string, rate resilience.Rate) (bool, time.Duration, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	next, allowed, retryAfter := resilience.Take(l.buckets[key], rate, l.now())
	l.buckets[key] = next
	return allowed, retryAfter, nil
}
