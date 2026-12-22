package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"relay/internal/domain"
	"relay/internal/resilience"
)

// SendOTPInput is the input of the SendOTP use case.
type SendOTPInput struct {
	Phone    string
	Channel  domain.Channel
	ClientID string
}

// SendOTP creates an OTP, stores its hash and queues its delivery. It returns
// as soon as the message is queued, without waiting for the delivery.
type SendOTP struct {
	Store   OTPStore
	Queue   MessageQueue
	Limiter RateLimiter
	// Fraud scores the request before anything is stored or sent. Nil
	// disables the check.
	Fraud FraudScorer
	// ClientRate and PhoneRate bound the requests of one client id and the
	// codes sent to one phone number.
	ClientRate resilience.Rate
	PhoneRate  resilience.Rate
	Clock      Clock
	Codes      CodeGenerator
	IDs        IDGenerator
	HashKey    []byte
	Metrics    Metrics
	Log        *slog.Logger
}

// Execute runs the use case and returns the request id.
func (uc *SendOTP) Execute(ctx context.Context, in SendOTPInput) (string, error) {
	// Validate first so malformed requests do not consume tokens.
	if err := domain.ValidateRequest(in.ClientID, in.Phone, in.Channel); err != nil {
		return "", err
	}
	if err := uc.checkRate(ctx, ScopeClient, in.ClientID, uc.ClientRate); err != nil {
		return "", err
	}
	if err := uc.checkRate(ctx, ScopePhone, in.Phone, uc.PhoneRate); err != nil {
		return "", err
	}

	if err := uc.checkFraud(ctx, in); err != nil {
		return "", err
	}

	requestID, err := uc.IDs.NewID()
	if err != nil {
		return "", fmt.Errorf("generate request id: %w", err)
	}
	code, err := uc.Codes.Generate()
	if err != nil {
		return "", fmt.Errorf("generate code: %w", err)
	}

	otp, err := domain.NewOTP(requestID, in.ClientID, in.Phone, in.Channel,
		domain.HashCode(uc.HashKey, requestID, code), uc.Clock.Now())
	if err != nil {
		return "", err
	}
	if err := uc.Store.Create(ctx, otp); err != nil {
		return "", fmt.Errorf("store otp: %w", err)
	}

	// If publishing fails the caller gets an error and retries with a new
	// request; the orphan item is removed by the table TTL.
	err = uc.Queue.Publish(ctx, DeliveryMessage{
		RequestID: requestID,
		ClientID:  in.ClientID,
		Phone:     in.Phone,
		Channel:   in.Channel,
		Code:      code,
	})
	if err != nil {
		return "", fmt.Errorf("queue delivery: %w", err)
	}

	uc.Metrics.OTPRequested(in.Channel)
	uc.Log.InfoContext(ctx, "otp queued",
		"request_id", requestID,
		"client_id", in.ClientID,
		"channel", string(in.Channel),
		"phone", domain.MaskPhone(in.Phone))
	return requestID, nil
}

// RateLimitedError is returned when a rate limit is hit. It matches
// domain.ErrRateLimited with errors.Is.
type RateLimitedError struct {
	Scope      string
	RetryAfter time.Duration
}

func (e *RateLimitedError) Error() string {
	return fmt.Sprintf("%s for this %s, retry in %s", domain.ErrRateLimited, e.Scope, e.RetryAfter.Round(time.Millisecond))
}

// Is implements errors.Is support.
func (e *RateLimitedError) Is(target error) bool { return target == domain.ErrRateLimited }

// checkFraud asks the scorer and refuses the request unless it is allowed.
// Every decision is logged and counted.
func (uc *SendOTP) checkFraud(ctx context.Context, in SendOTPInput) error {
	if uc.Fraud == nil {
		return nil
	}
	assessment, err := uc.Fraud.Score(ctx, FraudInput{ClientID: in.ClientID, Phone: in.Phone, Channel: in.Channel, At: uc.Clock.Now()})
	if err != nil {
		return fmt.Errorf("fraud scorer: %w", err)
	}
	uc.Metrics.FraudDecision(assessment.Decision, assessment.Scorer)
	attrs := []any{
		"decision", string(assessment.Decision),
		"score", assessment.Score,
		"reasons", assessment.Reasons,
		"scorer", assessment.Scorer,
		"client_id", in.ClientID,
		"phone", domain.MaskPhone(in.Phone),
	}
	switch assessment.Decision {
	case FraudAllow:
		uc.Log.DebugContext(ctx, "fraud check", attrs...)
		return nil
	case FraudChallenge:
		uc.Log.WarnContext(ctx, "fraud check", attrs...)
		return domain.ErrChallengeRequired
	default:
		// Block, and anything a scorer should never return.
		uc.Log.WarnContext(ctx, "fraud check", attrs...)
		return domain.ErrFraudBlocked
	}
}

// checkRate takes a token from the scope's bucket. A limiter failure rejects
// the request: failing open would turn a store incident into an open bar.
func (uc *SendOTP) checkRate(ctx context.Context, scope, id string, rate resilience.Rate) error {
	allowed, retryAfter, err := uc.Limiter.Allow(ctx, scope+"#"+id, rate)
	if err != nil {
		return fmt.Errorf("rate limiter: %w", err)
	}
	if !allowed {
		uc.Metrics.RateLimited(scope)
		uc.Log.WarnContext(ctx, "rate limited", "scope", scope, "retry_after", retryAfter.String())
		return &RateLimitedError{Scope: scope, RetryAfter: retryAfter}
	}
	return nil
}
