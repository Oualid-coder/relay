package app_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"relay/internal/adapters/memory"
	"relay/internal/app"
	"relay/internal/app/apptest"
	"relay/internal/domain"
	"relay/internal/resilience"
)

const (
	phone = "+33612345678"
	code  = "042137"
)

var hashKey = []byte("unit-test-key")

type fixture struct {
	store    *apptest.Store
	queue    *apptest.Queue
	clock    *apptest.Clock
	metrics  *apptest.Metrics
	limiter  *memory.RateLimiter
	sms      *apptest.Sender
	whatsapp *apptest.Sender
	email    *apptest.Sender
	dispatch *app.Dispatcher
	send     *app.SendOTP
	verify   *app.VerifyOTP
	worker   *app.DeliverOTP
}

// generous is a rate no test hits by accident.
var generous = resilience.Rate{Burst: 1000, PerSecond: 1000}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func newFixture() *fixture {
	f := &fixture{
		store:    apptest.NewStore(),
		queue:    &apptest.Queue{},
		clock:    &apptest.Clock{T: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)},
		metrics:  &apptest.Metrics{},
		sms:      &apptest.Sender{Ch: domain.ChannelSMS},
		whatsapp: &apptest.Sender{Ch: domain.ChannelWhatsApp},
		email:    &apptest.Sender{Ch: domain.ChannelEmail},
	}
	f.dispatch = &app.Dispatcher{
		Routes: app.NewRoutes(
			[]app.ChannelSender{f.sms, f.whatsapp, f.email},
			resilience.BreakerConfig{FailureThreshold: 5, Cooldown: 10 * time.Second, Now: f.clock.Now},
			f.metrics, quiet),
		MaxAttempts: 3,
		Backoff:     resilience.Backoff{Base: 100 * time.Millisecond, Max: time.Second},
		SendTimeout: time.Second,
		Sleep:       func(context.Context, time.Duration) error { return nil },
		Clock:       f.clock,
		Metrics:     f.metrics,
		Log:         quiet,
	}
	f.limiter = memory.NewRateLimiter(f.clock.Now)
	f.send = &app.SendOTP{Store: f.store, Queue: f.queue, Limiter: f.limiter, ClientRate: generous, PhoneRate: generous, Clock: f.clock, Codes: apptest.Codes{Code: code}, IDs: &apptest.IDs{}, HashKey: hashKey, Metrics: f.metrics, Log: quiet}
	f.verify = &app.VerifyOTP{Store: f.store, Clock: f.clock, HashKey: hashKey, Metrics: f.metrics, Log: quiet}
	f.worker = &app.DeliverOTP{Store: f.store, Dispatcher: f.dispatch, Clock: f.clock, Metrics: f.metrics, Log: quiet}
	return f
}

func (f *fixture) mustSend(t *testing.T) string {
	t.Helper()
	id, err := f.send.Execute(context.Background(), app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS, ClientID: "client-a"})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *fixture) verifyResult(t *testing.T, id, c string) app.VerifyResult {
	t.Helper()
	r, err := f.verify.Execute(context.Background(), id, c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestSendOTPStoresHashAndQueuesCode(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)

	otp, err := f.store.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if string(otp.CodeHash) == code || len(otp.CodeHash) != 32 {
		t.Errorf("store must hold a hash, got %q", otp.CodeHash)
	}
	if !otp.ExpiresAt.Equal(f.clock.Now().Add(10 * time.Minute)) {
		t.Errorf("ExpiresAt = %v", otp.ExpiresAt)
	}
	if len(f.queue.Published) != 1 {
		t.Fatalf("published = %d, want 1", len(f.queue.Published))
	}
	msg := f.queue.Published[0]
	if msg.RequestID != id || msg.Code != code || msg.Phone != phone || msg.Channel != domain.ChannelSMS {
		t.Errorf("unexpected message: %+v", msg)
	}
}

func TestSendOTPRejectsInvalidInput(t *testing.T) {
	f := newFixture()
	cases := []struct {
		in   app.SendOTPInput
		want error
	}{
		{app.SendOTPInput{Phone: "0612345678", Channel: domain.ChannelSMS, ClientID: "c"}, domain.ErrInvalidPhone},
		{app.SendOTPInput{Phone: phone, Channel: "fax", ClientID: "c"}, domain.ErrInvalidChannel},
		{app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS}, domain.ErrInvalidClientID},
	}
	for _, c := range cases {
		if _, err := f.send.Execute(context.Background(), c.in); !errors.Is(err, c.want) {
			t.Errorf("Execute(%+v) = %v, want %v", c.in, err, c.want)
		}
	}
	if len(f.queue.Published) != 0 {
		t.Error("nothing must be queued for invalid input")
	}
}

func TestSendOTPFailsWhenQueueFails(t *testing.T) {
	f := newFixture()
	f.queue.Err = errors.New("queue down")
	if _, err := f.send.Execute(context.Background(), app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS, ClientID: "c"}); err == nil {
		t.Fatal("want error when the queue is down")
	}
}

func TestVerifyOK(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	if r := f.verifyResult(t, id, code); r != app.VerifyOK {
		t.Fatalf("result = %s, want ok", r)
	}
}

func TestVerifyCodeIsSingleUse(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	f.verifyResult(t, id, code)
	if r := f.verifyResult(t, id, code); r != app.VerifyInvalid {
		t.Fatalf("second use = %s, want invalid", r)
	}
}

func TestVerifyInvalid(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	for _, c := range []string{"000000", "", "abc", "0421370"} {
		if r := f.verifyResult(t, id, c); r != app.VerifyInvalid {
			t.Errorf("verify(%q) = %s, want invalid", c, r)
		}
	}
	if r := f.verifyResult(t, "unknown-request", code); r != app.VerifyInvalid {
		t.Errorf("unknown request = %s, want invalid", r)
	}
}

func TestVerifyExpired(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	f.clock.Advance(10 * time.Minute)
	if r := f.verifyResult(t, id, code); r != app.VerifyExpired {
		t.Fatalf("result = %s, want expired", r)
	}
}

func TestVerifyBlocksAfterFiveAttempts(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	for i := range 5 {
		if r := f.verifyResult(t, id, "000000"); r != app.VerifyInvalid {
			t.Fatalf("attempt %d = %s, want invalid", i+1, r)
		}
	}
	// Even the right code is refused once blocked.
	if r := f.verifyResult(t, id, code); r != app.VerifyTooManyAttempts {
		t.Fatalf("after 5 failures = %s, want too_many_attempts", r)
	}
}

func TestVerifyFifthAttemptCanSucceed(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	for range 4 {
		f.verifyResult(t, id, "000000")
	}
	if r := f.verifyResult(t, id, code); r != app.VerifyOK {
		t.Fatalf("fifth attempt = %s, want ok", r)
	}
}

func TestVerifyConcurrentGuessesNeverExceedLimit(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	var wg sync.WaitGroup
	results := make(chan app.VerifyResult, 50)
	for range 50 {
		wg.Go(func() {
			r, err := f.verify.Execute(context.Background(), id, "000000")
			if err == nil {
				results <- r
			}
		})
	}
	wg.Wait()
	close(results)
	invalid := 0
	for r := range results {
		if r == app.VerifyInvalid {
			invalid++
		}
	}
	if invalid != 5 {
		t.Fatalf("compared guesses = %d, want exactly 5", invalid)
	}
}

func TestVerifyConcurrentCorrectCodeWinsOnce(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok := 0
	for range 5 {
		wg.Go(func() {
			if r, _ := f.verify.Execute(context.Background(), id, code); r == app.VerifyOK {
				mu.Lock()
				ok++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if ok != 1 {
		t.Fatalf("ok results = %d, want exactly 1", ok)
	}
}

func TestVerifyStoreFailureIsAnError(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	f.store.Err = errors.New("store down")
	if _, err := f.verify.Execute(context.Background(), id, code); err == nil {
		t.Fatal("want technical error")
	}
}

func TestDeliverSendsAndMarksSent(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	if err := f.worker.Handle(context.Background(), f.queue.Published[0]); err != nil {
		t.Fatal(err)
	}
	if len(f.sms.Sent) != 1 || f.sms.Sent[0].Code != code || f.sms.Sent[0].To != phone || f.sms.Sent[0].IdempotencyKey != id {
		t.Fatalf("sent = %+v", f.sms.Sent)
	}
	otp, _ := f.store.Get(context.Background(), id)
	if otp.DeliveryStatus != domain.DeliverySent || otp.DeliveredVia != domain.ChannelSMS {
		t.Errorf("delivery state = %+v", otp)
	}
	if len(f.store.Attempts) != 1 || !f.store.Attempts[0].Success {
		t.Errorf("attempts = %+v", f.store.Attempts)
	}
}

func TestDeliverIsIdempotent(t *testing.T) {
	f := newFixture()
	f.mustSend(t)
	msg := f.queue.Published[0]
	for range 3 {
		if err := f.worker.Handle(context.Background(), msg); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.sms.Sent) != 1 {
		t.Fatalf("codes sent = %d, want 1", len(f.sms.Sent))
	}
}

func TestDeliverConcurrentDuplicatesSendOnce(t *testing.T) {
	f := newFixture()
	f.mustSend(t)
	msg := f.queue.Published[0]
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { _ = f.worker.Handle(context.Background(), msg) })
	}
	wg.Wait()
	if len(f.sms.Sent) != 1 {
		t.Fatalf("codes sent = %d, want 1", len(f.sms.Sent))
	}
}

func TestDeliverFailureKeepsMessageAndAllowsRetry(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	msg := f.queue.Published[0]

	down := errors.New("provider down")
	f.sms.Err, f.whatsapp.Err, f.email.Err = down, down, down
	if err := f.worker.Handle(context.Background(), msg); !errors.Is(err, app.ErrAllChannelsFailed) {
		t.Fatalf("err = %v, want ErrAllChannelsFailed so the message is not acknowledged", err)
	}
	otp, _ := f.store.Get(context.Background(), id)
	if otp.DeliveryStatus != domain.DeliveryQueued {
		t.Errorf("status after failure = %s, want queued", otp.DeliveryStatus)
	}

	// 3 tries on each of the 3 providers, all recorded.
	if len(f.store.Attempts) != 9 || f.metrics.Count("delivery_failed") != 1 {
		t.Errorf("attempts = %d, delivery_failed = %d", len(f.store.Attempts), f.metrics.Count("delivery_failed"))
	}

	f.sms.Err, f.whatsapp.Err, f.email.Err = nil, nil, nil
	if err := f.worker.Handle(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(f.sms.Sent) != 1 {
		t.Fatalf("codes sent = %d, want 1", len(f.sms.Sent))
	}
	if last := f.store.Attempts[len(f.store.Attempts)-1]; !last.Success {
		t.Errorf("last attempt = %+v, want a success", last)
	}
}

func TestDeliverHeldByLeaseWhenRecordingFails(t *testing.T) {
	f := newFixture()
	f.mustSend(t)
	msg := f.queue.Published[0]

	// Sent, but the status update fails: the claim stays held.
	f.store.MarkDeliveredErr = errors.New("store hiccup")
	if err := f.worker.Handle(context.Background(), msg); err == nil {
		t.Fatal("want error")
	}
	f.store.MarkDeliveredErr = nil

	// A redelivery within the lease must not send a second code.
	if err := f.worker.Handle(context.Background(), msg); !errors.Is(err, domain.ErrDeliveryNotClaimable) {
		t.Fatalf("redelivery within lease = %v, want ErrDeliveryNotClaimable", err)
	}
	if len(f.sms.Sent) != 1 {
		t.Fatalf("codes sent = %d, want 1", len(f.sms.Sent))
	}

	// After the lease the delivery is taken over (the provider deduplicates
	// on the idempotency key).
	f.clock.Advance(app.DefaultDeliveryLease + time.Second)
	if err := f.worker.Handle(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if f.sms.Sent[0].IdempotencyKey != f.sms.Sent[1].IdempotencyKey {
		t.Error("retries must reuse the idempotency key")
	}
}

func TestDeliverDropsExpiredAndUnknown(t *testing.T) {
	f := newFixture()
	f.mustSend(t)
	msg := f.queue.Published[0]
	f.clock.Advance(11 * time.Minute)
	if err := f.worker.Handle(context.Background(), msg); err != nil {
		t.Fatalf("expired otp must be acknowledged, got %v", err)
	}
	msg.RequestID = "unknown"
	if err := f.worker.Handle(context.Background(), msg); err != nil {
		t.Fatalf("unknown otp must be acknowledged, got %v", err)
	}
	if len(f.sms.Sent) != 0 {
		t.Fatal("nothing must be sent")
	}
}

func TestSendOTPRateLimitedPerClient(t *testing.T) {
	f := newFixture()
	f.send.ClientRate = resilience.Rate{Burst: 2, PerSecond: 1}
	ctx := context.Background()
	send := func(client, to string) error {
		_, err := f.send.Execute(ctx, app.SendOTPInput{Phone: to, Channel: domain.ChannelSMS, ClientID: client})
		return err
	}

	// Different phone numbers, same client.
	for _, to := range []string{"+33600000001", "+33600000002"} {
		if err := send("client-a", to); err != nil {
			t.Fatal(err)
		}
	}
	err := send("client-a", "+33600000003")
	var limited *app.RateLimitedError
	if !errors.Is(err, domain.ErrRateLimited) || !errors.As(err, &limited) {
		t.Fatalf("err = %v, want ErrRateLimited", err)
	}
	if limited.Scope != app.ScopeClient || limited.RetryAfter != time.Second {
		t.Errorf("limited = %+v", limited)
	}
	if len(f.queue.Published) != 2 || f.metrics.Count("rate_limited:client") != 1 {
		t.Errorf("published = %d, rejections = %d", len(f.queue.Published), f.metrics.Count("rate_limited:client"))
	}
	// Another client is not affected, and the first one recovers with time.
	if err := send("client-b", "+33600000003"); err != nil {
		t.Errorf("other client: %v", err)
	}
	f.clock.Advance(time.Second)
	if err := send("client-a", "+33600000003"); err != nil {
		t.Errorf("after refill: %v", err)
	}
}

func TestSendOTPRateLimitedPerPhone(t *testing.T) {
	f := newFixture()
	f.send.PhoneRate = resilience.Rate{Burst: 1, PerSecond: 0.1}
	ctx := context.Background()

	// The same number targeted through two different clients.
	if _, err := f.send.Execute(ctx, app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS, ClientID: "client-a"}); err != nil {
		t.Fatal(err)
	}
	_, err := f.send.Execute(ctx, app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS, ClientID: "client-b"})
	var limited *app.RateLimitedError
	if !errors.As(err, &limited) || limited.Scope != app.ScopePhone {
		t.Fatalf("err = %v, want a phone rate limit", err)
	}
	if f.metrics.Count("rate_limited:phone") != 1 {
		t.Error("rejection must be counted")
	}
}

func TestSendOTPInvalidRequestsDoNotConsumeTokens(t *testing.T) {
	f := newFixture()
	f.send.ClientRate = resilience.Rate{Burst: 1, PerSecond: 0.001}
	ctx := context.Background()
	for range 5 {
		_, _ = f.send.Execute(ctx, app.SendOTPInput{Phone: "not-a-number", Channel: domain.ChannelSMS, ClientID: "client-a"})
	}
	if _, err := f.send.Execute(ctx, app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS, ClientID: "client-a"}); err != nil {
		t.Fatalf("the single token must still be there: %v", err)
	}
}

type brokenLimiter struct{}

func (brokenLimiter) Allow(context.Context, string, resilience.Rate) (bool, time.Duration, error) {
	return false, 0, errors.New("limiter store down")
}

func TestSendOTPFailsClosedWhenTheLimiterIsDown(t *testing.T) {
	f := newFixture()
	f.send.Limiter = brokenLimiter{}
	_, err := f.send.Execute(context.Background(), app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS, ClientID: "client-a"})
	if err == nil || errors.Is(err, domain.ErrRateLimited) {
		t.Fatalf("err = %v, want a technical error", err)
	}
	if len(f.queue.Published) != 0 {
		t.Error("nothing must be sent when the limiter cannot answer")
	}
}

func TestVerifyByAnotherClientLooksUnknownAndBurnsNoAttempt(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	owner, _ := f.store.Get(context.Background(), id)

	intruder := app.WithClientID(context.Background(), owner.ClientID+"-other")
	for range domain.MaxVerifyAttempts + 1 {
		r, err := f.verify.Execute(intruder, id, code)
		if err != nil || r != app.VerifyInvalid {
			t.Fatalf("result = %s, err = %v; want invalid even with the right code", r, err)
		}
	}

	// The owner is not locked out by the intruder's attempts.
	r, err := f.verify.Execute(app.WithClientID(context.Background(), owner.ClientID), id, code)
	if err != nil || r != app.VerifyOK {
		t.Fatalf("owner: result = %s, err = %v; want ok", r, err)
	}
}

// scripted is a FraudScorer returning a fixed assessment.
type scripted struct {
	assessment app.FraudAssessment
	err        error
	seen       []app.FraudInput
}

func (s *scripted) Score(_ context.Context, in app.FraudInput) (app.FraudAssessment, error) {
	s.seen = append(s.seen, in)
	return s.assessment, s.err
}

func TestSendFraudDecisions(t *testing.T) {
	cases := []struct {
		decision app.FraudDecision
		wantErr  error
	}{
		{app.FraudAllow, nil},
		{app.FraudChallenge, domain.ErrChallengeRequired},
		{app.FraudBlock, domain.ErrFraudBlocked},
		{app.FraudDecision("???"), domain.ErrFraudBlocked}, // unknown: refuse
	}
	for _, tc := range cases {
		t.Run(string(tc.decision), func(t *testing.T) {
			f := newFixture()
			scorer := &scripted{assessment: app.FraudAssessment{Decision: tc.decision, Score: 0.7, Scorer: "test"}}
			f.send.Fraud = scorer

			id, err := f.send.Execute(context.Background(), app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS, ClientID: "client-a"})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if len(scorer.seen) != 1 || scorer.seen[0].ClientID != "client-a" || scorer.seen[0].Phone != phone {
				t.Fatalf("scorer input = %+v", scorer.seen)
			}
			if f.metrics.Count("fraud:"+string(tc.decision)+":test") != 1 {
				t.Error("the decision was not counted")
			}
			// A refused request stores nothing and sends nothing.
			if tc.wantErr != nil && (id != "" || len(f.queue.Published) != 0) {
				t.Errorf("refused request left traces: id = %q, queued = %d", id, len(f.queue.Published))
			}
			if tc.wantErr == nil && len(f.queue.Published) != 1 {
				t.Errorf("allowed request was not queued")
			}
		})
	}
}

func TestSendFraudScorerFailureIsAnError(t *testing.T) {
	f := newFixture()
	f.send.Fraud = &scripted{err: errors.New("boom")}
	if _, err := f.send.Execute(context.Background(), app.SendOTPInput{Phone: phone, Channel: domain.ChannelSMS, ClientID: "client-a"}); err == nil {
		t.Fatal("a failing scorer must not let the request through")
	}
	if len(f.queue.Published) != 0 {
		t.Error("nothing must be queued")
	}
}

func TestInvalidRequestsAreNotScored(t *testing.T) {
	f := newFixture()
	scorer := &scripted{assessment: app.FraudAssessment{Decision: app.FraudAllow}}
	f.send.Fraud = scorer
	_, _ = f.send.Execute(context.Background(), app.SendOTPInput{Phone: "0612345678", Channel: domain.ChannelSMS, ClientID: "client-a"})
	if len(scorer.seen) != 0 {
		t.Error("a malformed number must be rejected before the fraud check")
	}
}
