package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"relay/internal/domain"
)

// DefaultDeliveryLease is how long a worker owns a delivery before another
// worker may take it over.
const DefaultDeliveryLease = 30 * time.Second

// cleanupTimeout bounds the store writes that must happen even when the
// worker is shutting down.
const cleanupTimeout = 5 * time.Second

// MessageDispatcher delivers a message through the best available channel.
// *Dispatcher implements it.
type MessageDispatcher interface {
	Dispatch(ctx context.Context, preferred domain.Channel, msg OutboundMessage) (domain.Channel, []domain.DeliveryAttempt, error)
}

// DeliverOTP is the worker use case: it delivers a queued code exactly once
// from the recipient's point of view, even though the queue is at-least-once.
type DeliverOTP struct {
	Store      OTPStore
	Dispatcher MessageDispatcher
	Clock      Clock
	Lease      time.Duration
	Metrics    Metrics
	Log        *slog.Logger
}

// Handle processes one delivery message. A nil return acknowledges the
// message; an error leaves it in the queue for a later retry.
func (uc *DeliverOTP) Handle(ctx context.Context, msg DeliveryMessage) error {
	log := uc.Log.With("request_id", msg.RequestID)
	now := uc.Clock.Now()

	otp, err := uc.Store.Get(ctx, msg.RequestID)
	if errors.Is(err, domain.ErrOTPNotFound) {
		log.WarnContext(ctx, "delivery dropped: otp not found")
		return nil
	}
	if err != nil {
		return fmt.Errorf("load otp: %w", err)
	}
	if otp.DeliveryStatus == domain.DeliverySent {
		log.InfoContext(ctx, "delivery skipped: already sent")
		return nil
	}
	if otp.Expired(now) {
		log.WarnContext(ctx, "delivery dropped: otp expired")
		return nil
	}

	lease := uc.Lease
	if lease == 0 {
		lease = DefaultDeliveryLease
	}
	if err := uc.Store.ClaimDelivery(ctx, msg.RequestID, now, now.Add(lease)); err != nil {
		// Either a duplicate being processed elsewhere or a store failure:
		// in both cases the message must come back later.
		return fmt.Errorf("claim delivery: %w", err)
	}

	via, attempts, sendErr := uc.Dispatcher.Dispatch(ctx, msg.Channel,
		OutboundMessage{IdempotencyKey: msg.RequestID, To: msg.Phone, Code: msg.Code})

	// From here on the writes must complete even if ctx is cancelled by a
	// shutdown, or the claim would stay held until its lease expires.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()

	for _, attempt := range attempts {
		if err := uc.Store.RecordAttempt(cleanupCtx, attempt, otp.ExpiresAt); err != nil {
			// The history is best effort and must not change the outcome.
			log.WarnContext(ctx, "record attempt failed", "error", err)
		}
	}

	if sendErr != nil {
		if err := uc.Store.ReleaseDelivery(cleanupCtx, msg.RequestID); err != nil {
			log.WarnContext(ctx, "release delivery failed", "error", err)
		}
		if ctx.Err() == nil {
			uc.Metrics.DeliveryFailed()
		}
		return fmt.Errorf("deliver: %w", sendErr)
	}

	deliveredAt := uc.Clock.Now()
	if err := uc.Store.MarkDelivered(cleanupCtx, msg.RequestID, via, deliveredAt); err != nil {
		// The code was sent but not recorded. The message stays queued and
		// is retried once the lease expires; the provider deduplicates on
		// the idempotency key.
		return fmt.Errorf("mark delivered: %w", err)
	}
	uc.Metrics.Delivered(via, deliveredAt.Sub(otp.CreatedAt))
	log.InfoContext(ctx, "otp delivered", "channel", string(via), "preferred", string(msg.Channel))
	return nil
}
