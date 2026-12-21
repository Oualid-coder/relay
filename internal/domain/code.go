package domain

import (
	"crypto/hmac"
	"crypto/sha256"
)

// CodeLength is the number of digits in an OTP code.
const CodeLength = 6

// ValidateCode checks that code is exactly CodeLength decimal digits.
func ValidateCode(code string) error {
	if len(code) != CodeLength {
		return ErrInvalidCode
	}
	for _, r := range code {
		if r < '0' || r > '9' {
			return ErrInvalidCode
		}
	}
	return nil
}

// HashCode returns HMAC-SHA256(key, requestID || 0x00 || code).
//
// A 6-digit code has only 10^6 values, so a plain hash could be reversed by
// brute force. Keying the hash with a server-side secret makes a leaked table
// useless without that secret, and binding it to the request id prevents
// reusing a hash across requests.
func HashCode(key []byte, requestID, code string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(requestID))
	mac.Write([]byte{0})
	mac.Write([]byte(code))
	return mac.Sum(nil)
}

// CodeMatches compares code against hash in constant time.
func CodeMatches(key []byte, requestID, code string, hash []byte) bool {
	return hmac.Equal(HashCode(key, requestID, code), hash)
}
