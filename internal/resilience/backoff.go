// Package resilience holds the fault-tolerance primitives of relay: backoff,
// circuit breaker and token bucket. They are pure (standard library only, no
// I/O, time injected) so they can be tested exhaustively.
package resilience

import (
	"math/rand/v2"
	"time"
)

// Backoff computes capped exponential delays with jitter.
type Backoff struct {
	Base time.Duration // delay ceiling of the first retry
	Max  time.Duration // cap applied to every delay
	// Rand returns a number in [0, 1). Nil uses math/rand.
	Rand func() float64
}

// Delay returns how long to wait before retry number retry (0 for the first
// retry). The ceiling doubles at each retry up to Max, and the delay is drawn
// in [ceiling/2, ceiling) ("equal jitter"): retries from many workers spread
// out instead of hitting a recovering provider at the same instant, while
// still backing off by at least half the ceiling.
func (b Backoff) Delay(retry int) time.Duration {
	ceiling := b.Base
	for range retry {
		ceiling *= 2
		if ceiling >= b.Max || ceiling <= 0 { // <= 0: overflow
			ceiling = b.Max
			break
		}
	}
	if ceiling > b.Max {
		ceiling = b.Max
	}
	random := b.Rand
	if random == nil {
		random = rand.Float64
	}
	half := ceiling / 2
	return half + time.Duration(random()*float64(half))
}
