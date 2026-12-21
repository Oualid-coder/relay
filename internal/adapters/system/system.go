// Package system implements the small app ports backed by the standard
// library: Clock, CodeGenerator and IDGenerator.
package system

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"time"

	"relay/internal/domain"
)

// Clock is the wall clock.
type Clock struct{}

// Now implements app.Clock.
func (Clock) Now() time.Time { return time.Now().UTC() }

// CodeGenerator draws uniformly distributed codes from crypto/rand.
type CodeGenerator struct{}

var codeSpace = big.NewInt(1_000_000) // 10^domain.CodeLength

// Generate implements app.CodeGenerator.
func (CodeGenerator) Generate() (string, error) {
	n, err := rand.Int(rand.Reader, codeSpace)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%0*d", domain.CodeLength, n), nil
}

// IDGenerator produces random UUIDv4 strings.
type IDGenerator struct{}

// NewID implements app.IDGenerator.
func (IDGenerator) NewID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}
