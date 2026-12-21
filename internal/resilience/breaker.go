package resilience

import (
	"sync"
	"time"
)

// State is the state of a circuit breaker.
type State int

// Breaker states.
const (
	// Closed lets every call through.
	Closed State = iota
	// Open rejects every call until the cooldown has elapsed.
	Open
	// HalfOpen lets a single probe through to test the dependency.
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	}
	return "unknown"
}

// BreakerConfig tunes a Breaker.
type BreakerConfig struct {
	// FailureThreshold is the number of consecutive failures that opens the
	// breaker.
	FailureThreshold int
	// Cooldown is how long the breaker stays open before allowing a probe.
	Cooldown time.Duration
	// Now is the time source. Nil uses time.Now.
	Now func() time.Time
	// OnStateChange, when set, is called after every transition, outside
	// of the breaker lock.
	OnStateChange func(from, to State)
}

// Breaker is a circuit breaker for one dependency.
//
//	closed    --FailureThreshold consecutive failures--> open
//	open      --Cooldown elapsed, next Allow-----------> half-open (one probe)
//	half-open --probe succeeds-------------------------> closed
//	half-open --probe fails----------------------------> open
//
// Callers ask Allow before a call and must report its outcome with Record
// whenever Allow returned true.
type Breaker struct {
	cfg BreakerConfig

	mu        sync.Mutex
	state     State
	failures  int
	openedAt  time.Time
	probeSent bool
}

// NewBreaker returns a closed breaker.
func NewBreaker(cfg BreakerConfig) *Breaker {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.FailureThreshold < 1 {
		cfg.FailureThreshold = 1
	}
	return &Breaker{cfg: cfg}
}

// State returns the current state. An open breaker whose cooldown has
// elapsed is still reported open until a call asks to go through.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Allow reports whether a call may go through.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	from := b.state
	allowed := false
	switch b.state {
	case Closed:
		allowed = true
	case Open:
		if b.cfg.Now().Sub(b.openedAt) >= b.cfg.Cooldown {
			b.state = HalfOpen
			b.probeSent = true
			allowed = true
		}
	case HalfOpen:
		// Only one probe at a time.
		if !b.probeSent {
			b.probeSent = true
			allowed = true
		}
	}
	to := b.state
	b.mu.Unlock()
	b.notify(from, to)
	return allowed
}

// Record reports the outcome of a call that Allow let through.
func (b *Breaker) Record(success bool) {
	b.mu.Lock()
	from := b.state
	switch {
	case b.state == Open:
		// Late result of a call allowed before the breaker opened: the
		// cooldown decides, not this call.
	case success:
		b.state = Closed
		b.failures = 0
		b.probeSent = false
	case b.state == HalfOpen:
		b.open()
	default:
		b.failures++
		if b.state == Closed && b.failures >= b.cfg.FailureThreshold {
			b.open()
		}
	}
	to := b.state
	b.mu.Unlock()
	b.notify(from, to)
}

// Cancel gives back a permission obtained from Allow when the call ended
// without telling anything about the dependency's health (for instance the
// caller was shut down). It frees the half-open probe slot.
func (b *Breaker) Cancel() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == HalfOpen {
		b.probeSent = false
	}
}

func (b *Breaker) open() {
	b.state = Open
	b.openedAt = b.cfg.Now()
	b.failures = 0
	b.probeSent = false
}

func (b *Breaker) notify(from, to State) {
	if from != to && b.cfg.OnStateChange != nil {
		b.cfg.OnStateChange(from, to)
	}
}
