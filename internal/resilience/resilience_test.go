package resilience

import (
	"sync"
	"testing"
	"time"
)

func TestBackoffDoublesUpToTheCap(t *testing.T) {
	// Rand = 0 gives the lower bound (half the ceiling).
	low := Backoff{Base: 100 * time.Millisecond, Max: time.Second, Rand: func() float64 { return 0 }}
	wantLow := []time.Duration{50, 100, 200, 400, 500, 500, 500}
	for retry, want := range wantLow {
		if got := low.Delay(retry); got != want*time.Millisecond {
			t.Errorf("lower bound of retry %d = %v, want %v", retry, got, want*time.Millisecond)
		}
	}
	// Rand close to 1 gives the upper bound (the ceiling itself).
	high := Backoff{Base: 100 * time.Millisecond, Max: time.Second, Rand: func() float64 { return 0.999999 }}
	for retry, ceiling := range []time.Duration{100, 200, 400, 800, 1000, 1000} {
		got := high.Delay(retry)
		if got > ceiling*time.Millisecond || got < ceiling*time.Millisecond*99/100 {
			t.Errorf("upper bound of retry %d = %v, want just under %v", retry, got, ceiling*time.Millisecond)
		}
	}
}

func TestBackoffJitterStaysInRangeAndVaries(t *testing.T) {
	b := Backoff{Base: 100 * time.Millisecond, Max: 10 * time.Second}
	seen := map[time.Duration]bool{}
	for range 200 {
		d := b.Delay(2) // ceiling 400ms
		if d < 200*time.Millisecond || d >= 400*time.Millisecond {
			t.Fatalf("delay %v outside [200ms, 400ms)", d)
		}
		seen[d] = true
	}
	if len(seen) < 100 {
		t.Errorf("only %d distinct delays out of 200: no jitter?", len(seen))
	}
}

func TestBackoffSurvivesHugeRetryCounts(t *testing.T) {
	b := Backoff{Base: time.Second, Max: time.Minute, Rand: func() float64 { return 0 }}
	if got := b.Delay(500); got != 30*time.Second {
		t.Errorf("Delay(500) = %v, want 30s", got)
	}
}

type fakeTime struct{ t time.Time }

func (f *fakeTime) now() time.Time          { return f.t }
func (f *fakeTime) advance(d time.Duration) { f.t = f.t.Add(d) }

func newTestBreaker(clock *fakeTime, transitions *[]string) *Breaker {
	return NewBreaker(BreakerConfig{
		FailureThreshold: 3,
		Cooldown:         10 * time.Second,
		Now:              clock.now,
		OnStateChange: func(from, to State) {
			*transitions = append(*transitions, from.String()+">"+to.String())
		},
	})
}

func TestBreakerOpensAfterConsecutiveFailures(t *testing.T) {
	clock := &fakeTime{t: time.Unix(1000, 0)}
	var transitions []string
	b := newTestBreaker(clock, &transitions)

	// A success in between resets the count.
	for _, ok := range []bool{false, false, true, false, false} {
		if !b.Allow() {
			t.Fatal("closed breaker must allow")
		}
		b.Record(ok)
	}
	if b.State() != Closed {
		t.Fatalf("state = %s, want closed (failures were not consecutive)", b.State())
	}
	b.Allow()
	b.Record(false) // third consecutive failure
	if b.State() != Open {
		t.Fatalf("state = %s, want open", b.State())
	}
	if b.Allow() {
		t.Error("open breaker must reject")
	}
	if len(transitions) != 1 || transitions[0] != "closed>open" {
		t.Errorf("transitions = %v", transitions)
	}
}

func openBreaker(b *Breaker) {
	for range 3 {
		b.Allow()
		b.Record(false)
	}
}

func TestBreakerHalfOpenProbeSuccessCloses(t *testing.T) {
	clock := &fakeTime{t: time.Unix(1000, 0)}
	var transitions []string
	b := newTestBreaker(clock, &transitions)
	openBreaker(b)

	clock.advance(9 * time.Second)
	if b.Allow() {
		t.Fatal("must stay open during the cooldown")
	}
	clock.advance(time.Second)
	if !b.Allow() {
		t.Fatal("cooldown elapsed: one probe must go through")
	}
	if b.State() != HalfOpen {
		t.Fatalf("state = %s, want half-open", b.State())
	}
	if b.Allow() {
		t.Error("only one probe at a time in half-open")
	}
	b.Record(true)
	if b.State() != Closed || !b.Allow() {
		t.Fatalf("state = %s, want closed and allowing", b.State())
	}
	want := []string{"closed>open", "open>half-open", "half-open>closed"}
	if len(transitions) != 3 || transitions[0] != want[0] || transitions[1] != want[1] || transitions[2] != want[2] {
		t.Errorf("transitions = %v, want %v", transitions, want)
	}
}

func TestBreakerHalfOpenProbeFailureReopens(t *testing.T) {
	clock := &fakeTime{t: time.Unix(1000, 0)}
	var transitions []string
	b := newTestBreaker(clock, &transitions)
	openBreaker(b)

	clock.advance(10 * time.Second)
	b.Allow()
	b.Record(false)
	if b.State() != Open {
		t.Fatalf("state = %s, want open again", b.State())
	}
	// The cooldown restarts from the failed probe.
	clock.advance(9 * time.Second)
	if b.Allow() {
		t.Error("cooldown must restart after a failed probe")
	}
	clock.advance(time.Second)
	if !b.Allow() {
		t.Error("a new probe must be allowed after the second cooldown")
	}
}

func TestBreakerIgnoresLateResultsWhileOpen(t *testing.T) {
	clock := &fakeTime{t: time.Unix(1000, 0)}
	var transitions []string
	b := newTestBreaker(clock, &transitions)
	b.Allow() // a slow call starts while closed
	openBreaker(b)
	b.Record(true) // ...and succeeds after the breaker opened
	if b.State() != Open {
		t.Fatalf("state = %s: a late success must not close an open breaker", b.State())
	}
}

func TestBreakerCancelFreesTheProbe(t *testing.T) {
	clock := &fakeTime{t: time.Unix(1000, 0)}
	var transitions []string
	b := newTestBreaker(clock, &transitions)
	openBreaker(b)
	clock.advance(10 * time.Second)
	if !b.Allow() {
		t.Fatal("probe expected")
	}
	b.Cancel()
	if !b.Allow() {
		t.Error("a cancelled probe must free the slot")
	}
}

func TestBreakerIsSafeForConcurrentUse(_ *testing.T) {
	// Meaningful under the race detector.
	b := NewBreaker(BreakerConfig{FailureThreshold: 5, Cooldown: time.Millisecond})
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			for j := range 200 {
				if b.Allow() {
					b.Record((i+j)%3 == 0)
				}
				_ = b.State()
			}
		})
	}
	wg.Wait()
}

func TestTakeStartsFullAndRefills(t *testing.T) {
	rate := Rate{Burst: 3, PerSecond: 2}
	now := time.Unix(1000, 0)
	var b Bucket
	var ok bool

	for i := range 3 {
		if b, ok, _ = Take(b, rate, now); !ok {
			t.Fatalf("take %d of the initial burst refused", i+1)
		}
	}
	var wait time.Duration
	if _, ok, wait = Take(b, rate, now); ok {
		t.Fatal("fourth take must be refused")
	}
	if wait != 500*time.Millisecond {
		t.Errorf("retryAfter = %v, want 500ms (one token at 2/s)", wait)
	}

	// 250 ms later half a token is back: still refused, 250 ms to go.
	if _, ok, wait = Take(b, rate, now.Add(250*time.Millisecond)); ok || wait != 250*time.Millisecond {
		t.Errorf("after 250ms: ok=%v wait=%v, want refused and 250ms", ok, wait)
	}
	// 500 ms later one token is back.
	if b, ok, _ = Take(b, rate, now.Add(500*time.Millisecond)); !ok {
		t.Fatal("token must be back after 500ms")
	}
	if _, ok, _ = Take(b, rate, now.Add(500*time.Millisecond)); ok {
		t.Fatal("only one token was refilled")
	}
}

func TestTakeNeverExceedsBurst(t *testing.T) {
	rate := Rate{Burst: 2, PerSecond: 100}
	now := time.Unix(1000, 0)
	b, _, _ := Take(Bucket{}, rate, now)
	later := now.Add(time.Hour) // would refill 360 000 tokens
	allowed := 0
	for range 10 {
		var ok bool
		if b, ok, _ = Take(b, rate, later); ok {
			allowed++
		}
	}
	if allowed != 2 {
		t.Errorf("allowed = %d after a long idle period, want the burst (2)", allowed)
	}
}

func TestTakeDeniedCallsDoNotStarveTheRefill(t *testing.T) {
	rate := Rate{Burst: 1, PerSecond: 1}
	now := time.Unix(1000, 0)
	b, _, _ := Take(Bucket{}, rate, now)
	// Hammer the empty bucket every 0.1 ms for one second.
	for i := 1; i < 10000; i++ {
		var ok bool
		if b, ok, _ = Take(b, rate, now.Add(time.Duration(i)*100*time.Microsecond)); ok {
			t.Fatalf("allowed after %d denied calls, before the second elapsed", i)
		}
	}
	if _, ok, _ := Take(b, rate, now.Add(time.Second)); !ok {
		t.Fatal("the token must be back after one second despite the denied calls")
	}
}

func TestTakeToleratesClockSkew(t *testing.T) {
	rate := Rate{Burst: 1, PerSecond: 1}
	now := time.Unix(1000, 0)
	b, _, _ := Take(Bucket{}, rate, now)
	if _, ok, _ := Take(b, rate, now.Add(-time.Minute)); ok {
		t.Error("a clock going backwards must not refill the bucket")
	}
}

func TestTakeWithoutRefillNeverComesBack(t *testing.T) {
	b, _, _ := Take(Bucket{}, Rate{Burst: 1}, time.Unix(1000, 0))
	_, ok, wait := Take(b, Rate{Burst: 1}, time.Unix(999999, 0))
	if ok || wait < 24*time.Hour {
		t.Errorf("ok=%v wait=%v", ok, wait)
	}
}
