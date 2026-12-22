// Package apptest provides in-memory fakes of the app ports for tests.
package apptest

import (
	"context"
	"strconv"
	"sync"
	"time"

	"relay/internal/app"
	"relay/internal/domain"
	"relay/internal/resilience"
)

// Store is an in-memory app.OTPStore.
type Store struct {
	mu       sync.Mutex
	otps     map[string]*domain.OTP
	leases   map[string]time.Time
	Attempts []domain.DeliveryAttempt
	// Err, when set, is returned by every method.
	Err error
	// MarkDeliveredErr, when set, is returned by MarkDelivered only.
	MarkDeliveredErr error
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{otps: map[string]*domain.OTP{}, leases: map[string]time.Time{}}
}

// Create implements app.OTPStore.
func (s *Store) Create(_ context.Context, otp *domain.OTP) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return s.Err
	}
	c := *otp
	s.otps[otp.RequestID] = &c
	return nil
}

// Get implements app.OTPStore.
func (s *Store) Get(_ context.Context, id string) (*domain.OTP, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return nil, s.Err
	}
	o, ok := s.otps[id]
	if !ok {
		return nil, domain.ErrOTPNotFound
	}
	c := *o
	return &c, nil
}

// IncrementAttempts implements app.OTPStore.
func (s *Store) IncrementAttempts(_ context.Context, id string, limit int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return s.Err
	}
	o, ok := s.otps[id]
	if !ok {
		return domain.ErrOTPNotFound
	}
	if o.Attempts >= limit {
		return domain.ErrTooManyAttempts
	}
	o.Attempts++
	return nil
}

// MarkUsed implements app.OTPStore.
func (s *Store) MarkUsed(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return s.Err
	}
	o, ok := s.otps[id]
	if !ok {
		return domain.ErrOTPNotFound
	}
	if o.Used {
		return domain.ErrAlreadyUsed
	}
	o.Used = true
	return nil
}

// ClaimDelivery implements app.OTPStore.
func (s *Store) ClaimDelivery(_ context.Context, id string, now, leaseUntil time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return s.Err
	}
	o, ok := s.otps[id]
	if !ok {
		return domain.ErrOTPNotFound
	}
	claimable := o.DeliveryStatus == domain.DeliveryQueued ||
		(o.DeliveryStatus == domain.DeliverySending && s.leases[id].Before(now))
	if !claimable {
		return domain.ErrDeliveryNotClaimable
	}
	o.DeliveryStatus = domain.DeliverySending
	s.leases[id] = leaseUntil
	return nil
}

// MarkDelivered implements app.OTPStore.
func (s *Store) MarkDelivered(_ context.Context, id string, via domain.Channel, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return s.Err
	}
	if s.MarkDeliveredErr != nil {
		return s.MarkDeliveredErr
	}
	o, ok := s.otps[id]
	if !ok {
		return domain.ErrOTPNotFound
	}
	o.DeliveryStatus, o.DeliveredVia, o.DeliveredAt = domain.DeliverySent, via, at
	return nil
}

// ReleaseDelivery implements app.OTPStore.
func (s *Store) ReleaseDelivery(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return s.Err
	}
	if o, ok := s.otps[id]; ok && o.DeliveryStatus == domain.DeliverySending {
		o.DeliveryStatus = domain.DeliveryQueued
	}
	return nil
}

// RecordAttempt implements app.OTPStore.
func (s *Store) RecordAttempt(_ context.Context, a domain.DeliveryAttempt, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return s.Err
	}
	s.Attempts = append(s.Attempts, a)
	return nil
}

// Queue is an in-memory app.MessageQueue that records published messages.
type Queue struct {
	mu        sync.Mutex
	Published []app.DeliveryMessage
	Err       error
}

// Publish implements app.MessageQueue.
func (q *Queue) Publish(_ context.Context, msg app.DeliveryMessage) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.Err != nil {
		return q.Err
	}
	q.Published = append(q.Published, msg)
	return nil
}

// Consume implements app.MessageQueue by replaying the published messages
// once; messages whose handler fails stay in the queue.
func (q *Queue) Consume(ctx context.Context, handler app.MessageHandler) error {
	q.mu.Lock()
	msgs := q.Published
	q.Published = nil
	q.mu.Unlock()
	for _, m := range msgs {
		if err := handler(ctx, m); err != nil {
			q.mu.Lock()
			q.Published = append(q.Published, m)
			q.mu.Unlock()
		}
	}
	return nil
}

// Sender is a fake app.ChannelSender that records what it sends.
type Sender struct {
	mu   sync.Mutex
	Ch   domain.Channel
	Sent []app.OutboundMessage
	// Calls counts every call, failed or not.
	Calls int
	// Script, when not empty, gives the result of the next calls in order
	// (nil = success). Once exhausted, Err applies.
	Script []error
	// Err, when set, is returned by every unscripted call.
	Err error
}

// Channel implements app.ChannelSender.
func (s *Sender) Channel() domain.Channel { return s.Ch }

// Provider implements app.ChannelSender.
func (s *Sender) Provider() string { return "fake-" + string(s.Ch) }

// Send implements app.ChannelSender.
func (s *Sender) Send(_ context.Context, msg app.OutboundMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Calls++
	err := s.Err
	if len(s.Script) > 0 {
		err, s.Script = s.Script[0], s.Script[1:]
	}
	if err != nil {
		return err
	}
	s.Sent = append(s.Sent, msg)
	return nil
}

// SentCount returns how many messages were delivered.
func (s *Sender) SentCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.Sent)
}

// Metrics is an app.Metrics that counts events by name, e.g.
// "retry:fake-sms" or "fallback:sms>whatsapp".
type Metrics struct {
	mu     sync.Mutex
	counts map[string]int
}

func (m *Metrics) inc(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts == nil {
		m.counts = map[string]int{}
	}
	m.counts[key]++
}

// Count returns how many times the event key was reported.
func (m *Metrics) Count(key string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counts[key]
}

// OTPRequested implements app.Metrics.
func (m *Metrics) OTPRequested(c domain.Channel) { m.inc("requested:" + string(c)) }

// RateLimited implements app.Metrics.
func (m *Metrics) RateLimited(scope string) { m.inc("rate_limited:" + scope) }

// FraudDecision implements app.Metrics.
func (m *Metrics) FraudDecision(d app.FraudDecision, scorer string) {
	m.inc("fraud:" + string(d) + ":" + scorer)
}

// Verified implements app.Metrics.
func (m *Metrics) Verified(r app.VerifyResult) { m.inc("verified:" + string(r)) }

// SendAttempt implements app.Metrics.
func (m *Metrics) SendAttempt(provider, outcome string, _ time.Duration) {
	m.inc("attempt:" + provider + ":" + outcome)
}

// Retry implements app.Metrics.
func (m *Metrics) Retry(provider string) { m.inc("retry:" + provider) }

// Fallback implements app.Metrics.
func (m *Metrics) Fallback(from, to domain.Channel) {
	m.inc("fallback:" + string(from) + ">" + string(to))
}

// BreakerRejected implements app.Metrics.
func (m *Metrics) BreakerRejected(provider string) { m.inc("breaker_rejected:" + provider) }

// BreakerState implements app.Metrics.
func (m *Metrics) BreakerState(provider string, state resilience.State) {
	m.inc("breaker:" + provider + ":" + state.String())
}

// Delivered implements app.Metrics.
func (m *Metrics) Delivered(c domain.Channel, _ time.Duration) { m.inc("delivered:" + string(c)) }

// DeliveryFailed implements app.Metrics.
func (m *Metrics) DeliveryFailed() { m.inc("delivery_failed") }

// Clock is a manually advanced app.Clock.
type Clock struct {
	mu sync.Mutex
	T  time.Time
}

// Now implements app.Clock.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.T
}

// Advance moves the clock forward by d.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.T = c.T.Add(d)
}

// Codes is an app.CodeGenerator returning a fixed code.
type Codes struct{ Code string }

// Generate implements app.CodeGenerator.
func (c Codes) Generate() (string, error) { return c.Code, nil }

// IDs is an app.IDGenerator returning sequential ids.
type IDs struct {
	mu sync.Mutex
	n  int
}

// NewID implements app.IDGenerator.
func (g *IDs) NewID() (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.n++
	return "req-" + strconv.Itoa(g.n), nil
}
