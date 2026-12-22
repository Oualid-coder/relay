package domain

import "errors"

// Business errors. Adapters and use cases match on them with errors.Is.
var (
	ErrInvalidPhone    = errors.New("phone number is not valid E.164")
	ErrInvalidChannel  = errors.New("unsupported channel")
	ErrInvalidClientID = errors.New("client id is required")
	ErrInvalidCode     = errors.New("code must be 6 digits")
	ErrOTPNotFound     = errors.New("otp not found")
	ErrExpired         = errors.New("otp expired")
	ErrAlreadyUsed     = errors.New("otp already used")
	ErrTooManyAttempts = errors.New("too many verification attempts")
	ErrRateLimited     = errors.New("rate limit exceeded")
	// ErrFraudBlocked and ErrChallengeRequired are the two ways the fraud
	// check refuses a send request.
	ErrFraudBlocked      = errors.New("request blocked")
	ErrChallengeRequired = errors.New("additional verification required")
	// ErrDeliveryNotClaimable means another worker is delivering the OTP or
	// it has already been delivered.
	ErrDeliveryNotClaimable = errors.New("delivery not claimable")
)
