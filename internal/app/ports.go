// Package app holds the use cases of relay. It depends only on the domain and
// on the ports declared in this file; adapters implement the ports.
package app

import (
	"context"
	"time"

	"relay/internal/domain"
	"relay/internal/resilience"
)

// OTPStore persists OTP requests. Every mutation is atomic and conditional so
// that several API or worker instances can run concurrently.
type OTPStore interface {
	// Create stores a new OTP. It fails if the request id already exists.
	Create(ctx context.Context, otp *domain.OTP) error
	// Get returns the OTP or domain.ErrOTPNotFound.
	Get(ctx context.Context, requestID string) (*domain.OTP, error)
	// IncrementAttempts atomically consumes one verification attempt. It
	// returns domain.ErrTooManyAttempts when limit attempts are already used.
	IncrementAttempts(ctx context.Context, requestID string, limit int) error
	// MarkUsed atomically flags the OTP as used. It returns
	// domain.ErrAlreadyUsed if it was used before.
	MarkUsed(ctx context.Context, requestID string) error
	// ClaimDelivery atomically takes the right to deliver the OTP until
	// leaseUntil. It returns domain.ErrDeliveryNotClaimable when the OTP is
	// already delivered or claimed by a worker whose lease is still valid.
	ClaimDelivery(ctx context.Context, requestID string, now, leaseUntil time.Time) error
	// MarkDelivered records a successful delivery.
	MarkDelivered(ctx context.Context, requestID string, via domain.Channel, at time.Time) error
	// ReleaseDelivery gives a claim back after a failed delivery so the
	// message can be retried.
	ReleaseDelivery(ctx context.Context, requestID string) error
	// RecordAttempt appends a delivery attempt to the OTP history.
	RecordAttempt(ctx context.Context, attempt domain.DeliveryAttempt, expiresAt time.Time) error
}

// DeliveryMessage asks a worker to deliver a code. It is the only place where
// the code exists in clear, in transit between the API and the worker.
type DeliveryMessage struct {
	RequestID string         `json:"request_id"`
	ClientID  string         `json:"client_id"`
	Phone     string         `json:"phone"`
	Channel   domain.Channel `json:"channel"`
	Code      string         `json:"code"`
}

// MessageHandler processes one message. Returning nil acknowledges it; an
// error leaves it in the queue for redelivery.
type MessageHandler func(ctx context.Context, msg DeliveryMessage) error

// MessageQueue carries delivery messages from the API to the workers with
// at-least-once semantics.
type MessageQueue interface {
	Publish(ctx context.Context, msg DeliveryMessage) error
	// Consume blocks, calling handler for each message, until ctx is done.
	Consume(ctx context.Context, handler MessageHandler) error
}

// OutboundMessage is what a ChannelSender delivers to a recipient.
type OutboundMessage struct {
	// IdempotencyKey lets a provider deduplicate a message sent twice.
	IdempotencyKey string
	To             string
	Code           string
}

// ChannelSender delivers a code through one channel of one provider.
type ChannelSender interface {
	Channel() domain.Channel
	Provider() string
	Send(ctx context.Context, msg OutboundMessage) error
}

// RateLimiter enforces token-bucket limits shared by every API instance.
type RateLimiter interface {
	// Allow takes one token from the bucket called key, creating it full
	// when it does not exist. When the bucket is empty it returns false and
	// how long to wait for the next token.
	Allow(ctx context.Context, key string, rate resilience.Rate) (allowed bool, retryAfter time.Duration, err error)
}

// Clock abstracts time so use cases are deterministic under test.
type Clock interface {
	Now() time.Time
}

// CodeGenerator produces OTP codes.
type CodeGenerator interface {
	Generate() (string, error)
}

// IDGenerator produces unique request ids.
type IDGenerator interface {
	NewID() (string, error)
}
