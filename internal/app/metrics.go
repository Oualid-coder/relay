package app

import (
	"errors"
	"time"

	"relay/internal/domain"
	"relay/internal/resilience"
)

// ErrPermanent marks a provider error that retrying cannot fix (the
// equivalent of an HTTP 4xx). Senders wrap it; everything else is treated as
// transient.
var ErrPermanent = errors.New("permanent provider error")

// ErrAllChannelsFailed means no channel could deliver the message this time.
var ErrAllChannelsFailed = errors.New("all channels failed")

// Outcome of one call to a provider.
const (
	OutcomeSuccess        = "success"
	OutcomeTransientError = "transient_error"
	OutcomePermanentError = "permanent_error"
)

// Rate-limit scopes.
const (
	ScopeClient = "client"
	ScopePhone  = "phone"
)

// Metrics is the port through which the use cases report what happens. It is
// deliberately a list of business events, not a metrics library API.
type Metrics interface {
	// OTPRequested counts an accepted SendOTP.
	OTPRequested(channel domain.Channel)
	// RateLimited counts a SendOTP rejected by the rate limiter.
	RateLimited(scope string)
	// FraudDecision counts the outcome of the fraud check, by scorer.
	FraudDecision(decision FraudDecision, scorer string)
	// Verified counts a verification by outcome.
	Verified(result VerifyResult)
	// SendAttempt records one call to a provider.
	SendAttempt(provider, outcome string, duration time.Duration)
	// Retry counts a retry against the same provider.
	Retry(provider string)
	// Fallback counts a switch from one channel to the next.
	Fallback(from, to domain.Channel)
	// BreakerRejected counts a call short-circuited by an open breaker.
	BreakerRejected(provider string)
	// BreakerState reports the new state of a provider's breaker.
	BreakerState(provider string, state resilience.State)
	// Delivered counts an OTP delivered, by the channel that worked, and
	// how long after the request it happened.
	Delivered(channel domain.Channel, sinceRequest time.Duration)
	// DeliveryFailed counts a message for which every channel failed.
	DeliveryFailed()
}

// NopMetrics discards every event.
type NopMetrics struct{}

// OTPRequested implements Metrics.
func (NopMetrics) OTPRequested(domain.Channel) {}

// RateLimited implements Metrics.
func (NopMetrics) RateLimited(string) {}

// FraudDecision implements Metrics.
func (NopMetrics) FraudDecision(FraudDecision, string) {}

// Verified implements Metrics.
func (NopMetrics) Verified(VerifyResult) {}

// SendAttempt implements Metrics.
func (NopMetrics) SendAttempt(string, string, time.Duration) {}

// Retry implements Metrics.
func (NopMetrics) Retry(string) {}

// Fallback implements Metrics.
func (NopMetrics) Fallback(domain.Channel, domain.Channel) {}

// BreakerRejected implements Metrics.
func (NopMetrics) BreakerRejected(string) {}

// BreakerState implements Metrics.
func (NopMetrics) BreakerState(string, resilience.State) {}

// Delivered implements Metrics.
func (NopMetrics) Delivered(domain.Channel, time.Duration) {}

// DeliveryFailed implements Metrics.
func (NopMetrics) DeliveryFailed() {}
