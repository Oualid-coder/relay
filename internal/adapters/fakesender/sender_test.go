package fakesender

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"relay/internal/app"
	"relay/internal/domain"
)

func TestSendLogsTheCode(t *testing.T) {
	var buf bytes.Buffer
	s := New(domain.ChannelWhatsApp, slog.New(slog.NewJSONHandler(&buf, nil)))

	err := s.Send(context.Background(), app.OutboundMessage{IdempotencyKey: "req-1", To: "+33612345678", Code: "123456"})
	if err != nil {
		t.Fatal(err)
	}
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry["code"] != "123456" || entry["request_id"] != "req-1" || entry["channel"] != "whatsapp" || entry["provider"] != "fake-whatsapp" {
		t.Errorf("unexpected log entry: %v", entry)
	}
}

func TestAllCoversEveryChannel(t *testing.T) {
	senders := All(slog.New(slog.DiscardHandler))
	for _, c := range []domain.Channel{domain.ChannelSMS, domain.ChannelWhatsApp, domain.ChannelEmail} {
		if s, ok := senders[c]; !ok || s.Channel() != c {
			t.Errorf("missing sender for %s", c)
		}
	}
}
