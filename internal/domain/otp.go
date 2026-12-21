// Package domain holds the business entities and rules of relay. It depends
// only on the standard library.
package domain

import "time"

// Business limits.
const (
	OTPTTL            = 10 * time.Minute
	MaxVerifyAttempts = 5
)

// DeliveryStatus tracks the delivery of an OTP through the worker.
type DeliveryStatus string

// Delivery states.
const (
	DeliveryQueued  DeliveryStatus = "queued"
	DeliverySending DeliveryStatus = "sending"
	DeliverySent    DeliveryStatus = "sent"
	DeliveryFailed  DeliveryStatus = "failed"
)

// OTP is a one-time password request. The code itself is never stored: only
// its keyed hash is.
type OTP struct {
	RequestID string
	ClientID  string
	Phone     string
	Channel   Channel // preferred channel
	CodeHash  []byte
	Attempts  int
	Used      bool
	CreatedAt time.Time
	ExpiresAt time.Time

	DeliveryStatus DeliveryStatus
	DeliveredVia   Channel
	DeliveredAt    time.Time
}

// ValidateRequest checks the caller-supplied fields of an OTP request.
func ValidateRequest(clientID, phone string, channel Channel) error {
	if clientID == "" {
		return ErrInvalidClientID
	}
	if err := ValidatePhone(phone); err != nil {
		return err
	}
	if !channel.Valid() {
		return ErrInvalidChannel
	}
	return nil
}

// NewOTP validates the inputs and builds an OTP that expires OTPTTL after now.
func NewOTP(requestID, clientID, phone string, channel Channel, codeHash []byte, now time.Time) (*OTP, error) {
	if err := ValidateRequest(clientID, phone, channel); err != nil {
		return nil, err
	}
	return &OTP{
		RequestID:      requestID,
		ClientID:       clientID,
		Phone:          phone,
		Channel:        channel,
		CodeHash:       codeHash,
		CreatedAt:      now,
		ExpiresAt:      now.Add(OTPTTL),
		DeliveryStatus: DeliveryQueued,
	}, nil
}

// Expired reports whether the OTP can no longer be verified at now.
func (o *OTP) Expired(now time.Time) bool {
	return !now.Before(o.ExpiresAt)
}

// CheckVerifiable returns nil when a verification attempt is allowed at now,
// or the business error explaining why it is not.
func (o *OTP) CheckVerifiable(now time.Time) error {
	switch {
	case o.Expired(now):
		return ErrExpired
	case o.Used:
		return ErrAlreadyUsed
	case o.Attempts >= MaxVerifyAttempts:
		return ErrTooManyAttempts
	}
	return nil
}

// DeliveryAttempt records one attempt to deliver an OTP through a provider.
type DeliveryAttempt struct {
	RequestID string
	Channel   Channel
	Provider  string
	Success   bool
	Error     string
	At        time.Time
}
