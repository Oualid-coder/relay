package domain

import (
	"errors"
	"testing"
	"time"
)

func TestValidatePhone(t *testing.T) {
	valid := []string{"+33612345678", "+14155552671", "+1234567", "+123456789012345"}
	for _, p := range valid {
		if err := ValidatePhone(p); err != nil {
			t.Errorf("ValidatePhone(%q) = %v, want nil", p, err)
		}
	}
	invalid := []string{"", "+", "33612345678", "+0612345678", "+33 6 12 34 56 78", "+123456", "+1234567890123456", "+33612a45678", "0033612345678"}
	for _, p := range invalid {
		if err := ValidatePhone(p); !errors.Is(err, ErrInvalidPhone) {
			t.Errorf("ValidatePhone(%q) = %v, want ErrInvalidPhone", p, err)
		}
	}
}

func TestMaskPhone(t *testing.T) {
	if got := MaskPhone("+33612345678"); got != "+336******78" {
		t.Errorf("MaskPhone = %q", got)
	}
	if got := MaskPhone("+123"); got != "****" {
		t.Errorf("MaskPhone short = %q", got)
	}
}

func TestParseChannel(t *testing.T) {
	cases := map[string]Channel{"": ChannelSMS, "sms": ChannelSMS, "whatsapp": ChannelWhatsApp, "email": ChannelEmail}
	for in, want := range cases {
		got, err := ParseChannel(in)
		if err != nil || got != want {
			t.Errorf("ParseChannel(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ParseChannel("pigeon"); !errors.Is(err, ErrInvalidChannel) {
		t.Errorf("ParseChannel(pigeon) = %v, want ErrInvalidChannel", err)
	}
}

func TestValidateCode(t *testing.T) {
	if err := ValidateCode("012345"); err != nil {
		t.Errorf("ValidateCode valid: %v", err)
	}
	for _, c := range []string{"", "12345", "1234567", "12a456", "12 456"} {
		if err := ValidateCode(c); !errors.Is(err, ErrInvalidCode) {
			t.Errorf("ValidateCode(%q) = %v, want ErrInvalidCode", c, err)
		}
	}
}

func TestHashCode(t *testing.T) {
	key := []byte("test-key")
	h := HashCode(key, "req-1", "123456")
	if len(h) != 32 {
		t.Fatalf("hash length = %d, want 32", len(h))
	}
	if !CodeMatches(key, "req-1", "123456", h) {
		t.Error("matching code rejected")
	}
	if CodeMatches(key, "req-1", "123457", h) {
		t.Error("wrong code accepted")
	}
	if CodeMatches(key, "req-2", "123456", h) {
		t.Error("hash must be bound to the request id")
	}
	if CodeMatches([]byte("other-key"), "req-1", "123456", h) {
		t.Error("hash must depend on the key")
	}
}

func TestNewOTP(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	o, err := NewOTP("req-1", "client-a", "+33612345678", ChannelSMS, []byte("h"), now)
	if err != nil {
		t.Fatal(err)
	}
	if !o.ExpiresAt.Equal(now.Add(10 * time.Minute)) {
		t.Errorf("ExpiresAt = %v", o.ExpiresAt)
	}
	if o.DeliveryStatus != DeliveryQueued || o.Attempts != 0 || o.Used {
		t.Errorf("unexpected initial state: %+v", o)
	}

	if _, err := NewOTP("r", "", "+33612345678", ChannelSMS, nil, now); !errors.Is(err, ErrInvalidClientID) {
		t.Errorf("empty client: %v", err)
	}
	if _, err := NewOTP("r", "c", "0612345678", ChannelSMS, nil, now); !errors.Is(err, ErrInvalidPhone) {
		t.Errorf("bad phone: %v", err)
	}
	if _, err := NewOTP("r", "c", "+33612345678", Channel("fax"), nil, now); !errors.Is(err, ErrInvalidChannel) {
		t.Errorf("bad channel: %v", err)
	}
}

func TestCheckVerifiable(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	fresh := func() *OTP {
		o, err := NewOTP("req-1", "c", "+33612345678", ChannelSMS, nil, now)
		if err != nil {
			t.Fatal(err)
		}
		return o
	}

	if err := fresh().CheckVerifiable(now.Add(9*time.Minute + 59*time.Second)); err != nil {
		t.Errorf("just before expiry: %v", err)
	}
	if err := fresh().CheckVerifiable(now.Add(10 * time.Minute)); !errors.Is(err, ErrExpired) {
		t.Errorf("at expiry: %v, want ErrExpired", err)
	}

	used := fresh()
	used.Used = true
	if err := used.CheckVerifiable(now); !errors.Is(err, ErrAlreadyUsed) {
		t.Errorf("used: %v", err)
	}

	blocked := fresh()
	blocked.Attempts = MaxVerifyAttempts
	if err := blocked.CheckVerifiable(now); !errors.Is(err, ErrTooManyAttempts) {
		t.Errorf("blocked: %v", err)
	}
	blocked.Attempts = MaxVerifyAttempts - 1
	if err := blocked.CheckVerifiable(now); err != nil {
		t.Errorf("last attempt must be allowed: %v", err)
	}
}

func TestFallbackOrder(t *testing.T) {
	cases := map[Channel][]Channel{
		ChannelSMS:      {ChannelSMS, ChannelWhatsApp, ChannelEmail},
		ChannelWhatsApp: {ChannelWhatsApp, ChannelEmail, ChannelSMS},
		ChannelEmail:    {ChannelEmail, ChannelSMS, ChannelWhatsApp},
	}
	for preferred, want := range cases {
		got := FallbackOrder(preferred)
		if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
			t.Errorf("FallbackOrder(%s) = %v, want %v", preferred, got, want)
		}
	}
}
