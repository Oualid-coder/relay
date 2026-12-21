package domain

import "fmt"

// Channel is a delivery channel for an OTP.
type Channel string

// Supported channels.
const (
	ChannelSMS      Channel = "sms"
	ChannelWhatsApp Channel = "whatsapp"
	ChannelEmail    Channel = "email"
)

// Valid reports whether c is a supported channel.
func (c Channel) Valid() bool {
	switch c {
	case ChannelSMS, ChannelWhatsApp, ChannelEmail:
		return true
	}
	return false
}

// ParseChannel converts s into a Channel. An empty string defaults to SMS.
func ParseChannel(s string) (Channel, error) {
	if s == "" {
		return ChannelSMS, nil
	}
	c := Channel(s)
	if !c.Valid() {
		return "", fmt.Errorf("%w: %q", ErrInvalidChannel, s)
	}
	return c, nil
}
