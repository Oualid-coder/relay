package grpc

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	relayv1 "relay/api/gen/relay/v1"
	"relay/internal/adapters/memory"
	"relay/internal/app"
	"relay/internal/app/apptest"
	"relay/internal/domain"
	"relay/internal/resilience"
)

func newTestServer() (*Server, *apptest.Store, *apptest.Queue, *apptest.Clock) {
	log := slog.New(slog.DiscardHandler)
	store, queue := apptest.NewStore(), &apptest.Queue{}
	clock := &apptest.Clock{T: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	key := []byte("unit-test-key")
	send := &app.SendOTP{Store: store, Queue: queue, Limiter: memory.NewRateLimiter(clock.Now), ClientRate: resilience.Rate{Burst: 100, PerSecond: 100}, PhoneRate: resilience.Rate{Burst: 3, PerSecond: 0.05}, Clock: clock, Codes: apptest.Codes{Code: "123456"}, IDs: &apptest.IDs{}, HashKey: key, Metrics: app.NopMetrics{}, Log: log}
	verify := &app.VerifyOTP{Store: store, Clock: clock, HashKey: key, Metrics: app.NopMetrics{}, Log: log}
	return NewServer(send, verify, log), store, queue, clock
}

func TestSendThenVerify(t *testing.T) {
	srv, _, queue, _ := newTestServer()
	ctx := context.Background()

	sent, err := srv.SendOTP(ctx, &relayv1.SendOTPRequest{Phone: "+33612345678", ChannelPreference: relayv1.Channel_CHANNEL_WHATSAPP, ClientId: "client-a"})
	if err != nil {
		t.Fatal(err)
	}
	if sent.GetRequestId() == "" {
		t.Fatal("empty request id")
	}
	if got := queue.Published[0].Channel; got != domain.ChannelWhatsApp {
		t.Errorf("queued channel = %s", got)
	}

	steps := []struct {
		code string
		want relayv1.VerifyResult
	}{
		{"000000", relayv1.VerifyResult_VERIFY_RESULT_INVALID},
		{"123456", relayv1.VerifyResult_VERIFY_RESULT_OK},
		{"123456", relayv1.VerifyResult_VERIFY_RESULT_INVALID}, // single use
	}
	for _, s := range steps {
		res, err := srv.VerifyOTP(ctx, &relayv1.VerifyOTPRequest{RequestId: sent.GetRequestId(), Code: s.code})
		if err != nil {
			t.Fatal(err)
		}
		if res.GetResult() != s.want {
			t.Errorf("verify(%s) = %s, want %s", s.code, res.GetResult(), s.want)
		}
	}
}

func TestVerifyExpiredAndBlocked(t *testing.T) {
	srv, _, _, clock := newTestServer()
	ctx := context.Background()
	send := func() string {
		res, err := srv.SendOTP(ctx, &relayv1.SendOTPRequest{Phone: "+33612345678", ClientId: "client-a"})
		if err != nil {
			t.Fatal(err)
		}
		return res.GetRequestId()
	}

	blocked := send()
	for range 5 {
		_, _ = srv.VerifyOTP(ctx, &relayv1.VerifyOTPRequest{RequestId: blocked, Code: "000000"})
	}
	res, _ := srv.VerifyOTP(ctx, &relayv1.VerifyOTPRequest{RequestId: blocked, Code: "123456"})
	if res.GetResult() != relayv1.VerifyResult_VERIFY_RESULT_TOO_MANY_ATTEMPTS {
		t.Errorf("blocked = %s", res.GetResult())
	}

	expired := send()
	clock.Advance(10 * time.Minute)
	res, _ = srv.VerifyOTP(ctx, &relayv1.VerifyOTPRequest{RequestId: expired, Code: "123456"})
	if res.GetResult() != relayv1.VerifyResult_VERIFY_RESULT_EXPIRED {
		t.Errorf("expired = %s", res.GetResult())
	}
}

func TestInvalidArguments(t *testing.T) {
	srv, _, _, _ := newTestServer()
	ctx := context.Background()
	cases := []*relayv1.SendOTPRequest{
		{Phone: "0612345678", ClientId: "c"},
		{Phone: "+33612345678"},
		{Phone: "+33612345678", ClientId: "c", ChannelPreference: relayv1.Channel(42)},
	}
	for _, req := range cases {
		if _, err := srv.SendOTP(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("SendOTP(%v) = %v, want InvalidArgument", req, err)
		}
	}
	if _, err := srv.VerifyOTP(ctx, &relayv1.VerifyOTPRequest{Code: "123456"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("VerifyOTP without request id = %v", err)
	}
}

func TestInternalErrorsDoNotLeakDetails(t *testing.T) {
	srv, store, _, _ := newTestServer()
	store.Err = errors.New("dynamodb: secret-table unreachable")
	_, err := srv.SendOTP(context.Background(), &relayv1.SendOTPRequest{Phone: "+33612345678", ClientId: "c"})
	if status.Code(err) != codes.Internal || strings.Contains(err.Error(), "secret-table") {
		t.Errorf("err = %v, want opaque Internal", err)
	}
}

func TestRateLimitIsResourceExhaustedAndHTTP429(t *testing.T) {
	srv, _, _, _ := newTestServer()
	ctx := context.Background()
	req := &relayv1.SendOTPRequest{Phone: "+33612345678", ClientId: "client-a"}
	for range 3 { // phone burst
		if _, err := srv.SendOTP(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srv.SendOTP(ctx, req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("gRPC: err = %v, want ResourceExhausted", err)
	}

	// Same call through the REST gateway.
	gateway := runtime.NewServeMux()
	if err := relayv1.RegisterOTPServiceHandlerServer(ctx, gateway, srv); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	body := strings.NewReader(`{"phone":"+33612345678","client_id":"client-a"}`)
	gateway.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/otp/send", body))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("REST: status = %d, want 429; body = %s", rec.Code, rec.Body)
	}
}

func TestAuthenticatedClientOverridesTheRequestField(t *testing.T) {
	srv, store, _, _ := newTestServer()
	ctx := app.WithClientID(context.Background(), "tenant-alpha")

	sent, err := srv.SendOTP(ctx, &relayv1.SendOTPRequest{Phone: "+33612345678", ClientId: "someone-else"})
	if err != nil {
		t.Fatal(err)
	}
	otp, err := store.Get(ctx, sent.GetRequestId())
	if err != nil {
		t.Fatal(err)
	}
	if otp.ClientID != "tenant-alpha" {
		t.Errorf("client id = %q, want the authenticated one", otp.ClientID)
	}
}

type fixedScorer app.FraudDecision

func (s fixedScorer) Score(context.Context, app.FraudInput) (app.FraudAssessment, error) {
	return app.FraudAssessment{Decision: app.FraudDecision(s), Score: 0.9, Scorer: "test"}, nil
}

func TestFraudDecisionsMapToStatusCodes(t *testing.T) {
	for decision, want := range map[app.FraudDecision]codes.Code{
		app.FraudBlock:     codes.PermissionDenied,
		app.FraudChallenge: codes.FailedPrecondition,
	} {
		srv, _, _, _ := newTestServer()
		srv.send.(*app.SendOTP).Fraud = fixedScorer(decision)
		_, err := srv.SendOTP(context.Background(), &relayv1.SendOTPRequest{Phone: "+33612345678", ClientId: "client-a"})
		if status.Code(err) != want {
			t.Errorf("%s: code = %s, want %s", decision, status.Code(err), want)
		}
		if strings.Contains(status.Convert(err).Message(), "0.9") || strings.Contains(status.Convert(err).Message(), "test") {
			t.Errorf("%s: the message leaks scoring details: %q", decision, status.Convert(err).Message())
		}
	}
}
