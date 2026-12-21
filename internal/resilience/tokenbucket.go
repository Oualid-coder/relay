package resilience

import (
	"math"
	"time"
)

// Rate describes a token bucket: it holds at most Burst tokens and refills
// at PerSecond tokens per second.
type Rate struct {
	Burst     int
	PerSecond float64
}

// Bucket is the persisted state of a token bucket. Tokens are counted in
// thousandths so the state fits an integer attribute of any store.
type Bucket struct {
	MilliTokens int64
	UpdatedAt   time.Time
}

const milli = 1000

// Take tries to remove one token from the bucket at now. It returns the new
// state to persist and whether the call is allowed. When it is not,
// retryAfter says when a token will be available. A zero Bucket (never seen)
// starts full.
//
// Take is pure: stores implement atomicity around it (a mutex in memory, a
// conditional write in DynamoDB).
func Take(b Bucket, r Rate, now time.Time) (next Bucket, allowed bool, retryAfter time.Duration) {
	capacity := int64(r.Burst) * milli
	tokens := capacity
	if !b.UpdatedAt.IsZero() {
		elapsed := now.Sub(b.UpdatedAt).Seconds()
		if elapsed < 0 { // clock skew between instances: never refill backwards
			elapsed = 0
		}
		tokens = min(capacity, b.MilliTokens+int64(elapsed*r.PerSecond*milli))
	}

	if tokens < milli {
		// Denied calls leave the state untouched: rewriting it would round
		// the partial refill down and could starve a busy bucket.
		wait := time.Duration(math.MaxInt64)
		if r.PerSecond > 0 {
			wait = time.Duration(float64(milli-tokens) / milli / r.PerSecond * float64(time.Second))
		}
		return b, false, wait
	}
	return Bucket{MilliTokens: tokens - milli, UpdatedAt: now}, true, 0
}
