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

// DeliverOTP is the worker use case: it delivers a queued code exactly once
// from the recipient's point of view, even though the queue is at-least-once.
type DeliverOTP struct {
	Store   OTPStore
	Senders map[domain.Channel]ChannelSender
	Clock   Clock
	Lease   time.Duration
	Log     *slog.Logger
}

// Handle processes one delivery message. A nil return acknowledges the
// message; an error leaves it in the queue for a later retry.
func (uc *DeliverOTP) Handle(ctx context.Context, msg DeliveryMessage) error {
	log := uc.Log.With("request_id", msg.RequestID, "channel", string(msg.Channel))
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

	sender, ok := uc.Senders[msg.Channel]
	if !ok {
		log.ErrorContext(ctx, "delivery dropped: no sender for channel")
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

	sendErr := sender.Send(ctx, OutboundMessage{IdempotencyKey: msg.RequestID, To: msg.Phone, Code: msg.Code})

	attempt := domain.DeliveryAttempt{
		RequestID: msg.RequestID,
		Channel:   sender.Channel(),
		Provider:  sender.Provider(),
		Success:   sendErr == nil,
		At:        uc.Clock.Now(),
	}
	if sendErr != nil {
		attempt.Error = sendErr.Error()
	}
	if err := uc.Store.RecordAttempt(ctx, attempt, otp.ExpiresAt); err != nil {
		// The history is best effort and must not change the outcome.
		log.WarnContext(ctx, "record attempt failed", "error", err)
	}

	if sendErr != nil {
		if err := uc.Store.ReleaseDelivery(ctx, msg.RequestID); err != nil {
			log.WarnContext(ctx, "release delivery failed", "error", err)
		}
		return fmt.Errorf("send via %s: %w", sender.Provider(), sendErr)
	}

	if err := uc.Store.MarkDelivered(ctx, msg.RequestID, sender.Channel(), attempt.At); err != nil {
		// The code was sent but not recorded. The message stays queued and
		// is retried once the lease expires; the provider deduplicates on
		// the idempotency key.
		return fmt.Errorf("mark delivered: %w", err)
	}
	log.InfoContext(ctx, "otp delivered", "provider", sender.Provider())
	return nil
}
