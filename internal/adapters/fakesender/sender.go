// Package fakesender provides app.ChannelSender implementations that deliver
// nothing: they log the message instead. Real providers will live in sibling
// packages (see internal/adapters/doc.go).
package fakesender

import (
	"context"
	"log/slog"

	"relay/internal/app"
	"relay/internal/domain"
)

// Sender logs the code it is asked to deliver. Logging a code would be a
// vulnerability in a real provider; here it is the delivery itself.
type Sender struct {
	channel domain.Channel
	log     *slog.Logger
}

// New returns a fake sender for channel.
func New(channel domain.Channel, log *slog.Logger) *Sender {
	return &Sender{channel: channel, log: log}
}

// All returns one fake sender per supported channel.
func All(log *slog.Logger) map[domain.Channel]app.ChannelSender {
	senders := map[domain.Channel]app.ChannelSender{}
	for _, c := range []domain.Channel{domain.ChannelSMS, domain.ChannelWhatsApp, domain.ChannelEmail} {
		senders[c] = New(c, log)
	}
	return senders
}

// Channel implements app.ChannelSender.
func (s *Sender) Channel() domain.Channel { return s.channel }

// Provider implements app.ChannelSender.
func (s *Sender) Provider() string { return "fake-" + string(s.channel) }

// Send implements app.ChannelSender.
func (s *Sender) Send(ctx context.Context, msg app.OutboundMessage) error {
	s.log.InfoContext(ctx, "fake message sent",
		"provider", s.Provider(),
		"channel", string(s.channel),
		"request_id", msg.IdempotencyKey,
		"to", msg.To,
		"code", msg.Code)
	return nil
}
