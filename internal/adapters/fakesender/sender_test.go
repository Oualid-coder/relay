package fakesender

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/domain"
)

var msg = app.OutboundMessage{IdempotencyKey: "req-1", To: "+33612345678", Code: "123456"}

func quiet() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestSendLogsTheCode(t *testing.T) {
	var buf bytes.Buffer
	s := New(domain.ChannelWhatsApp, slog.New(slog.NewJSONHandler(&buf, nil)))

	if err := s.Send(context.Background(), msg); err != nil {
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

func TestOutageFailsEveryCallWithATransientError(t *testing.T) {
	s := New(domain.ChannelSMS, quiet())
	s.SetFaults(Faults{Down: true})
	for range 20 {
		err := s.Send(context.Background(), msg)
		if err == nil || errors.Is(err, app.ErrPermanent) {
			t.Fatalf("err = %v, want a transient error", err)
		}
	}
	s.SetFaults(Faults{})
	if err := s.Send(context.Background(), msg); err != nil {
		t.Fatalf("after repair: %v", err)
	}
}

func TestFailureModesFollowTheDraw(t *testing.T) {
	s := New(domain.ChannelSMS, quiet())
	s.SetFaults(Faults{TimeoutRate: 0.1, ErrorRate: 0.2, PermanentErrorRate: 0.3})

	draw := 0.0
	s.Rand = func() float64 { return draw }

	// [0, 0.1): timeout, the call hangs until the caller's deadline.
	draw = 0.05
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := s.Send(ctx, msg)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) < 30*time.Millisecond {
		t.Errorf("timeout draw: err = %v after %v", err, time.Since(start))
	}

	// [0.1, 0.3): transient error.
	draw = 0.25
	if err := s.Send(context.Background(), msg); err == nil || errors.Is(err, app.ErrPermanent) {
		t.Errorf("transient draw: err = %v", err)
	}
	// [0.3, 0.6): permanent error.
	draw = 0.55
	if err := s.Send(context.Background(), msg); !errors.Is(err, app.ErrPermanent) {
		t.Errorf("permanent draw: err = %v, want ErrPermanent", err)
	}
	// [0.6, 1): success.
	draw = 0.7
	if err := s.Send(context.Background(), msg); err != nil {
		t.Errorf("success draw: %v", err)
	}
}

func TestErrorRateIsRoughlyRespected(t *testing.T) {
	s := New(domain.ChannelSMS, quiet())
	s.SetFaults(Faults{ErrorRate: 0.3})
	failures := 0
	for range 2000 {
		if s.Send(context.Background(), msg) != nil {
			failures++
		}
	}
	if failures < 500 || failures > 700 {
		t.Errorf("failures = %d out of 2000, want about 600", failures)
	}
}

func TestLatencyIsAddedAndHonoursCancellation(t *testing.T) {
	s := New(domain.ChannelSMS, quiet())
	s.SetFaults(Faults{Latency: 40 * time.Millisecond})
	start := time.Now()
	if err := s.Send(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 40*time.Millisecond {
		t.Errorf("returned after %v, want at least 40ms", time.Since(start))
	}

	s.SetFaults(Faults{Latency: time.Minute})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := s.Send(ctx, msg); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want deadline exceeded", err)
	}
}

func TestNewSetReadsTheEnvironment(t *testing.T) {
	env := map[string]string{
		"FAKE_SMS_DOWN":                      "true",
		"FAKE_WHATSAPP_ERROR_RATE":           "0.25",
		"FAKE_WHATSAPP_LATENCY":              "150ms",
		"FAKE_EMAIL_TIMEOUT_RATE":            "0.1",
		"FAKE_EMAIL_PERMANENT_ERROR_RATE":    "0.05",
		"FAKE_UNKNOWN_CHANNEL_IS_IGNORED_OK": "1",
	}
	set, err := NewSet(func(k string) string { return env[k] }, quiet())
	if err != nil {
		t.Fatal(err)
	}
	if got := set[domain.ChannelSMS].Faults(); got != (Faults{Down: true}) {
		t.Errorf("sms = %+v", got)
	}
	if got := set[domain.ChannelWhatsApp].Faults(); got != (Faults{ErrorRate: 0.25, Latency: 150 * time.Millisecond}) {
		t.Errorf("whatsapp = %+v", got)
	}
	if got := set[domain.ChannelEmail].Faults(); got != (Faults{TimeoutRate: 0.1, PermanentErrorRate: 0.05}) {
		t.Errorf("email = %+v", got)
	}

	for _, bad := range []map[string]string{
		{"FAKE_SMS_DOWN": "maybe"},
		{"FAKE_SMS_ERROR_RATE": "1.5"},
		{"FAKE_SMS_TIMEOUT_RATE": "x"},
		{"FAKE_SMS_LATENCY": "fast"},
		{"FAKE_SMS_LATENCY": "-1s"},
	} {
		if _, err := NewSet(func(k string) string { return bad[k] }, quiet()); err == nil {
			t.Errorf("NewSet(%v) must fail", bad)
		}
	}
}

func TestAdminHandler(t *testing.T) {
	set, err := NewSet(func(string) string { return "" }, quiet())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(set.AdminHandler())
	defer srv.Close()

	put := func(path, body string) int {
		req, _ := http.NewRequest(http.MethodPut, srv.URL+path, strings.NewReader(body))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = res.Body.Close() }()
		return res.StatusCode
	}

	if code := put("/faults/sms", `{"down":true,"error_rate":0.5}`); code != http.StatusOK {
		t.Fatalf("PUT = %d", code)
	}
	if got := set[domain.ChannelSMS].Faults(); !got.Down || got.ErrorRate != 0.5 {
		t.Errorf("faults not applied: %+v", got)
	}
	if code := put("/faults/fax", `{}`); code != http.StatusNotFound {
		t.Errorf("unknown channel = %d", code)
	}
	if code := put("/faults/sms", `{"error_rate":2}`); code != http.StatusBadRequest {
		t.Errorf("invalid rate = %d", code)
	}
	if code := put("/faults/sms", `{"typo":true}`); code != http.StatusBadRequest {
		t.Errorf("unknown field = %d", code)
	}

	res, err := http.Get(srv.URL + "/faults")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	var all map[string]Faults
	if err := json.NewDecoder(res.Body).Decode(&all); err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || !all["sms"].Down || all["email"].Down {
		t.Errorf("GET /faults = %+v", all)
	}
}
