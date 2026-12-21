// Package fakesender provides app.ChannelSender implementations that deliver
// nothing: they log the message instead. They can be told to misbehave
// (errors, latency, timeouts, outage) to exercise the resilience code. Real
// providers will live in sibling packages (see internal/adapters/doc.go).
package fakesender

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"relay/internal/app"
	"relay/internal/domain"
)

// Faults describes how a fake provider misbehaves. The zero value is a
// healthy provider.
type Faults struct {
	// Down makes every call fail with a transient error (total outage).
	Down bool `json:"down"`
	// ErrorRate is the probability of a transient error (think HTTP 503).
	ErrorRate float64 `json:"error_rate"`
	// PermanentErrorRate is the probability of a permanent error (think
	// HTTP 400: retrying cannot help).
	PermanentErrorRate float64 `json:"permanent_error_rate"`
	// TimeoutRate is the probability that the call hangs until the caller
	// gives up.
	TimeoutRate float64 `json:"timeout_rate"`
	// Latency is added to every call.
	Latency time.Duration `json:"latency"`
}

// Validate checks that the rates are probabilities.
func (f Faults) Validate() error {
	for name, rate := range map[string]float64{
		"error_rate": f.ErrorRate, "permanent_error_rate": f.PermanentErrorRate, "timeout_rate": f.TimeoutRate,
	} {
		if rate < 0 || rate > 1 {
			return fmt.Errorf("%s must be between 0 and 1", name)
		}
	}
	if f.Latency < 0 {
		return fmt.Errorf("latency must not be negative")
	}
	return nil
}

// Sender logs the code it is asked to deliver. Logging a code would be a
// vulnerability in a real provider; here it is the delivery itself.
type Sender struct {
	channel domain.Channel
	log     *slog.Logger
	// Rand returns a number in [0, 1). Tests replace it.
	Rand func() float64

	mu     sync.RWMutex
	faults Faults
}

// New returns a healthy fake sender for channel.
func New(channel domain.Channel, log *slog.Logger) *Sender {
	return &Sender{channel: channel, log: log, Rand: rand.Float64}
}

// Channel implements app.ChannelSender.
func (s *Sender) Channel() domain.Channel { return s.channel }

// Provider implements app.ChannelSender.
func (s *Sender) Provider() string { return "fake-" + string(s.channel) }

// Faults returns the current fault configuration.
func (s *Sender) Faults() Faults {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.faults
}

// SetFaults replaces the fault configuration. It is safe to call while the
// sender is in use.
func (s *Sender) SetFaults(f Faults) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = f
}

// Send implements app.ChannelSender.
func (s *Sender) Send(ctx context.Context, msg app.OutboundMessage) error {
	f := s.Faults()

	if f.Latency > 0 {
		if err := sleep(ctx, f.Latency); err != nil {
			return fmt.Errorf("%s: %w", s.Provider(), err)
		}
	}
	if f.Down {
		return fmt.Errorf("%s: service unavailable (simulated outage)", s.Provider())
	}
	// One draw decides between the three failure modes so their rates add
	// up instead of compounding.
	switch draw := s.Rand(); {
	case draw < f.TimeoutRate:
		<-ctx.Done()
		return fmt.Errorf("%s: no response (simulated timeout): %w", s.Provider(), ctx.Err())
	case draw < f.TimeoutRate+f.ErrorRate:
		return fmt.Errorf("%s: service unavailable (simulated transient error)", s.Provider())
	case draw < f.TimeoutRate+f.ErrorRate+f.PermanentErrorRate:
		return fmt.Errorf("%s: request rejected (simulated): %w", s.Provider(), app.ErrPermanent)
	}

	s.log.InfoContext(ctx, "fake message sent",
		"provider", s.Provider(),
		"channel", string(s.channel),
		"request_id", msg.IdempotencyKey,
		"to", msg.To,
		"code", msg.Code)
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
