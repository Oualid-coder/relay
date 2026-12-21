package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"relay/internal/domain"
)

// VerifyResult is the business outcome of a verification.
type VerifyResult string

// Verification outcomes.
const (
	VerifyOK              VerifyResult = "ok"
	VerifyExpired         VerifyResult = "expired"
	VerifyInvalid         VerifyResult = "invalid"
	VerifyTooManyAttempts VerifyResult = "too_many_attempts"
)

// VerifyOTP checks a code against a stored OTP.
type VerifyOTP struct {
	Store   OTPStore
	Clock   Clock
	HashKey []byte
	Metrics Metrics
	Log     *slog.Logger
}

// Execute runs the use case. The error is non-nil only for technical
// failures; business outcomes are carried by the VerifyResult.
func (uc *VerifyOTP) Execute(ctx context.Context, requestID, code string) (VerifyResult, error) {
	result, err := uc.verify(ctx, requestID, code)
	if err != nil {
		return "", err
	}
	uc.Metrics.Verified(result)
	uc.Log.InfoContext(ctx, "otp verification", "request_id", requestID, "result", string(result))
	return result, nil
}

func (uc *VerifyOTP) verify(ctx context.Context, requestID, code string) (VerifyResult, error) {
	otp, err := uc.Store.Get(ctx, requestID)
	if errors.Is(err, domain.ErrOTPNotFound) {
		// Unknown and malformed requests look the same to the caller.
		return VerifyInvalid, nil
	}
	if err != nil {
		return "", fmt.Errorf("load otp: %w", err)
	}

	// An authenticated client only sees its own requests: someone else's
	// request id looks unknown, and does not burn the owner's attempts.
	if clientID, ok := ClientIDFrom(ctx); ok && clientID != otp.ClientID {
		return VerifyInvalid, nil
	}

	if result, done := resultFor(otp.CheckVerifiable(uc.Clock.Now())); done {
		return result, nil
	}

	// Consume an attempt before comparing: concurrent guesses cannot exceed
	// the limit because the increment is conditional in the store.
	err = uc.Store.IncrementAttempts(ctx, requestID, domain.MaxVerifyAttempts)
	if result, done := resultFor(err); done {
		return result, nil
	}
	if err != nil {
		return "", fmt.Errorf("count attempt: %w", err)
	}

	if domain.ValidateCode(code) != nil || !domain.CodeMatches(uc.HashKey, requestID, code, otp.CodeHash) {
		return VerifyInvalid, nil
	}

	// Single use: only one of several concurrent correct submissions wins.
	err = uc.Store.MarkUsed(ctx, requestID)
	if result, done := resultFor(err); done {
		return result, nil
	}
	if err != nil {
		return "", fmt.Errorf("mark used: %w", err)
	}
	return VerifyOK, nil
}

// resultFor maps a business error to its outcome. done is false when err is
// nil or a technical error.
func resultFor(err error) (result VerifyResult, done bool) {
	switch {
	case errors.Is(err, domain.ErrExpired):
		return VerifyExpired, true
	case errors.Is(err, domain.ErrAlreadyUsed), errors.Is(err, domain.ErrOTPNotFound):
		return VerifyInvalid, true
	case errors.Is(err, domain.ErrTooManyAttempts):
		return VerifyTooManyAttempts, true
	}
	return "", false
}
