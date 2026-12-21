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

// fallbackChain is the order in which channels are tried.
var fallbackChain = []Channel{ChannelSMS, ChannelWhatsApp, ChannelEmail}

// FallbackOrder returns the channels to try for an OTP whose preferred
// channel is preferred: the preferred one first, then the next ones in the
// chain sms -> whatsapp -> email, wrapping around so each is tried once.
func FallbackOrder(preferred Channel) []Channel {
	start := 0
	for i, c := range fallbackChain {
		if c == preferred {
			start = i
		}
	}
	order := make([]Channel, 0, len(fallbackChain))
	for i := range fallbackChain {
		order = append(order, fallbackChain[(start+i)%len(fallbackChain)])
	}
	return order
}
