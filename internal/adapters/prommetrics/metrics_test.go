package prommetrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/domain"
	"relay/internal/resilience"
)

func TestEveryEventIsExposed(t *testing.T) {
	m := New()
	m.OTPRequested(domain.ChannelSMS)
	m.OTPRequested(domain.ChannelSMS)
	m.RateLimited(app.ScopePhone)
	m.Verified(app.VerifyOK)
	m.SendAttempt("fake-sms", app.OutcomeTransientError, 120*time.Millisecond)
	m.Retry("fake-sms")
	m.Fallback(domain.ChannelSMS, domain.ChannelWhatsApp)
	m.BreakerRejected("fake-sms")
	m.BreakerState("fake-sms", resilience.Open)
	m.Delivered(domain.ChannelWhatsApp, 800*time.Millisecond)
	m.DeliveryFailed()

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	raw, _ := io.ReadAll(rec.Body)
	body := string(raw)

	for _, line := range []string{
		`relay_otp_requests_total{channel="sms"} 2`,
		`relay_rate_limited_total{scope="phone"} 1`,
		`relay_otp_verifications_total{result="ok"} 1`,
		`relay_send_attempts_total{outcome="transient_error",provider="fake-sms"} 1`,
		`relay_send_duration_seconds_count{outcome="transient_error",provider="fake-sms"} 1`,
		`relay_send_retries_total{provider="fake-sms"} 1`,
		`relay_channel_fallbacks_total{from="sms",to="whatsapp"} 1`,
		`relay_breaker_rejections_total{provider="fake-sms"} 1`,
		`relay_breaker_state{provider="fake-sms"} 1`,
		`relay_breaker_transitions_total{provider="fake-sms",to="open"} 1`,
		`relay_otp_delivered_total{channel="whatsapp"} 1`,
		`relay_delivery_latency_seconds_count 1`,
		`relay_delivery_failures_total 1`,
		`go_goroutines`,
	} {
		if !strings.Contains(body, line) {
			t.Errorf("metrics output is missing %q", line)
		}
	}
}

func TestBreakerStateGaugeFollowsTheLastState(t *testing.T) {
	m := New()
	for _, s := range []resilience.State{resilience.Closed, resilience.Open, resilience.HalfOpen, resilience.Closed} {
		m.BreakerState("fake-sms", s)
	}
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, `relay_breaker_state{provider="fake-sms"} 0`) ||
		!strings.Contains(body, `relay_breaker_transitions_total{provider="fake-sms",to="closed"} 2`) {
		t.Errorf("unexpected breaker metrics:\n%s", body)
	}
}
