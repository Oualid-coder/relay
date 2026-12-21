package app

import (
	"context"
	"fmt"
	"log/slog"

	"relay/internal/domain"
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
	Clock   Clock
	Codes   CodeGenerator
	IDs     IDGenerator
	HashKey []byte
	Metrics Metrics
	Log     *slog.Logger
}

// Execute runs the use case and returns the request id.
func (uc *SendOTP) Execute(ctx context.Context, in SendOTPInput) (string, error) {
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
