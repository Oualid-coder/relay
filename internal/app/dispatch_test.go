package app_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/domain"
)

var (
	errTransient = errors.New("503 service unavailable")
	errPermanent = fmt.Errorf("400 invalid recipient: %w", app.ErrPermanent)
	outbound     = app.OutboundMessage{IdempotencyKey: "req-1", To: phone, Code: code}
)

func TestDispatchUsesThePreferredChannelWhenHealthy(t *testing.T) {
	f := newFixture()
	via, attempts, err := f.dispatch.Dispatch(context.Background(), domain.ChannelWhatsApp, outbound)
	if err != nil || via != domain.ChannelWhatsApp {
		t.Fatalf("via = %s, err = %v", via, err)
	}
	if len(attempts) != 1 || !attempts[0].Success || attempts[0].Provider != "fake-whatsapp" {
		t.Errorf("attempts = %+v", attempts)
	}
	if f.sms.Calls != 0 || f.email.Calls != 0 {
		t.Error("other channels must not be called")
	}
	if f.metrics.Count("attempt:fake-whatsapp:success") != 1 {
		t.Error("attempt metric missing")
	}
}

func TestDispatchRetriesTransientErrorsWithBackoff(t *testing.T) {
	f := newFixture()
	f.sms.Script = []error{errTransient, errTransient, nil}
	var delays []time.Duration
	f.dispatch.Backoff.Rand = func() float64 { return 0 }
	f.dispatch.Sleep = func(_ context.Context, d time.Duration) error {
		delays = append(delays, d)
		return nil
	}

	via, attempts, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
	if err != nil || via != domain.ChannelSMS {
		t.Fatalf("via = %s, err = %v", via, err)
	}
	if f.sms.Calls != 3 || len(attempts) != 3 || attempts[0].Success || !attempts[2].Success {
		t.Errorf("calls = %d, attempts = %+v", f.sms.Calls, attempts)
	}
	// Exponential: 100ms then 200ms ceilings, lower bound with Rand = 0.
	if len(delays) != 2 || delays[0] != 50*time.Millisecond || delays[1] != 100*time.Millisecond {
		t.Errorf("backoff delays = %v", delays)
	}
	if f.metrics.Count("retry:fake-sms") != 2 || f.metrics.Count("attempt:fake-sms:transient_error") != 2 {
		t.Error("retry metrics wrong")
	}
	if f.whatsapp.Calls != 0 {
		t.Error("no fallback expected when a retry succeeds")
	}
}

func TestDispatchRetriesAreCapped(t *testing.T) {
	f := newFixture()
	f.sms.Err = errTransient
	via, _, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
	if err != nil || via != domain.ChannelWhatsApp {
		t.Fatalf("via = %s, err = %v; want fallback to whatsapp", via, err)
	}
	if f.sms.Calls != 3 {
		t.Errorf("sms calls = %d, want MaxAttempts (3)", f.sms.Calls)
	}
}

func TestDispatchDoesNotRetryPermanentErrors(t *testing.T) {
	f := newFixture()
	f.sms.Err = errPermanent
	via, attempts, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
	if err != nil || via != domain.ChannelWhatsApp {
		t.Fatalf("via = %s, err = %v", via, err)
	}
	if f.sms.Calls != 1 {
		t.Errorf("sms calls = %d, want 1 (a 4xx is never retried)", f.sms.Calls)
	}
	if f.metrics.Count("retry:fake-sms") != 0 || f.metrics.Count("attempt:fake-sms:permanent_error") != 1 {
		t.Error("permanent error metrics wrong")
	}
	if len(attempts) != 2 || attempts[0].Error == "" || !attempts[1].Success {
		t.Errorf("attempts = %+v", attempts)
	}
}

func TestDispatchPermanentErrorsDoNotOpenTheBreaker(t *testing.T) {
	f := newFixture()
	f.sms.Err = errPermanent
	for range 20 {
		if _, _, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound); err != nil {
			t.Fatal(err)
		}
	}
	if f.sms.Calls != 20 {
		t.Errorf("sms calls = %d, want 20: a provider answering 4xx is healthy", f.sms.Calls)
	}
	if f.metrics.Count("breaker:fake-sms:open") != 0 {
		t.Error("breaker must stay closed")
	}
}

func TestDispatchFallsBackThroughTheWholeChain(t *testing.T) {
	f := newFixture()
	f.sms.Err, f.whatsapp.Err = errTransient, errTransient

	via, attempts, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
	if err != nil || via != domain.ChannelEmail {
		t.Fatalf("via = %s, err = %v; want email", via, err)
	}
	if len(attempts) != 7 { // 3 sms + 3 whatsapp + 1 email
		t.Errorf("attempts = %d, want 7", len(attempts))
	}
	if f.metrics.Count("fallback:sms>whatsapp") != 1 || f.metrics.Count("fallback:whatsapp>email") != 1 {
		t.Error("each switch must be counted")
	}
}

func TestDispatchFailsWhenEveryChannelFails(t *testing.T) {
	f := newFixture()
	f.sms.Err, f.whatsapp.Err, f.email.Err = errTransient, errTransient, errPermanent
	_, attempts, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
	if !errors.Is(err, app.ErrAllChannelsFailed) {
		t.Fatalf("err = %v, want ErrAllChannelsFailed", err)
	}
	if len(attempts) != 7 { // 3 + 3 + 1 (permanent, not retried)
		t.Errorf("attempts = %d, want 7", len(attempts))
	}
}

func TestBreakerOpensThenSkipsTheProvider(t *testing.T) {
	f := newFixture()
	f.sms.Err = errTransient

	// Threshold is 5 consecutive failures: 3 tries, then 2 more.
	for range 2 {
		if via, _, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound); err != nil || via != domain.ChannelWhatsApp {
			t.Fatalf("via = %s, err = %v", via, err)
		}
	}
	if f.sms.Calls != 5 {
		t.Fatalf("sms calls = %d, want 5 (the breaker opens during the second message's retries)", f.sms.Calls)
	}
	if f.metrics.Count("breaker:fake-sms:open") != 1 {
		t.Fatal("breaker must be open")
	}

	// While open, the provider is not called at all.
	for range 10 {
		via, attempts, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
		if err != nil || via != domain.ChannelWhatsApp || len(attempts) != 1 {
			t.Fatalf("via = %s, attempts = %d, err = %v", via, len(attempts), err)
		}
	}
	if f.sms.Calls != 5 {
		t.Errorf("sms calls = %d, want still 5 while the breaker is open", f.sms.Calls)
	}
	if f.metrics.Count("breaker_rejected:fake-sms") < 10 {
		t.Errorf("breaker rejections = %d", f.metrics.Count("breaker_rejected:fake-sms"))
	}
	if f.metrics.Count("fallback:sms>whatsapp") != 12 {
		t.Errorf("fallbacks = %d, want 12", f.metrics.Count("fallback:sms>whatsapp"))
	}
}

func TestBreakerRecoversThroughHalfOpen(t *testing.T) {
	f := newFixture()
	f.sms.Err = errTransient
	for range 2 {
		_, _, _ = f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
	}

	// Still down after the cooldown: one probe, then open again.
	f.clock.Advance(10 * time.Second)
	if via, _, _ := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound); via != domain.ChannelWhatsApp {
		t.Fatalf("via = %s", via)
	}
	if f.sms.Calls != 6 {
		t.Fatalf("sms calls = %d, want 6 (a single probe, not retried)", f.sms.Calls)
	}
	if f.metrics.Count("breaker:fake-sms:open") != 2 {
		t.Fatal("a failed probe must reopen the breaker")
	}

	// Repaired: after the next cooldown the probe succeeds and SMS is back.
	f.sms.Err = nil
	f.clock.Advance(10 * time.Second)
	for range 3 {
		if via, _, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound); err != nil || via != domain.ChannelSMS {
			t.Fatalf("via = %s, err = %v; want sms again", via, err)
		}
	}
	if f.metrics.Count("breaker:fake-sms:half-open") != 2 || f.metrics.Count("breaker:fake-sms:closed") != 2 {
		// closed is reported once at creation and once at recovery
		t.Errorf("half-open = %d, closed = %d", f.metrics.Count("breaker:fake-sms:half-open"), f.metrics.Count("breaker:fake-sms:closed"))
	}
}

func TestBreakersAreIndependentPerProvider(t *testing.T) {
	f := newFixture()
	f.sms.Err = errTransient
	for range 2 {
		_, _, _ = f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
	}
	// SMS is open; a WhatsApp-first message is unaffected.
	via, attempts, err := f.dispatch.Dispatch(context.Background(), domain.ChannelWhatsApp, outbound)
	if err != nil || via != domain.ChannelWhatsApp || len(attempts) != 1 {
		t.Fatalf("via = %s, attempts = %d, err = %v", via, len(attempts), err)
	}
}

func TestDispatchStopsOnShutdownWithoutBlamingTheProvider(t *testing.T) {
	f := newFixture()
	ctx, cancel := context.WithCancel(context.Background())
	f.sms.Err = errTransient
	f.dispatch.Sleep = func(ctx context.Context, _ time.Duration) error {
		cancel() // shutdown arrives during the first backoff
		return ctx.Err()
	}

	_, attempts, err := f.dispatch.Dispatch(ctx, domain.ChannelSMS, outbound)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if len(attempts) != 1 || f.whatsapp.Calls != 0 || f.email.Calls != 0 {
		t.Errorf("attempts = %d, whatsapp = %d, email = %d: a shutdown must not trigger fallbacks", len(attempts), f.whatsapp.Calls, f.email.Calls)
	}
	if f.metrics.Count("fallback:sms>whatsapp") != 0 {
		t.Error("no fallback must be counted on shutdown")
	}
}

type slowSender struct{}

func (slowSender) Channel() domain.Channel { return domain.ChannelSMS }
func (slowSender) Provider() string        { return "slow-sms" }
func (slowSender) Send(ctx context.Context, _ app.OutboundMessage) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestDispatchTimesOutSlowProviders(t *testing.T) {
	f := newFixture()
	f.dispatch.Routes[domain.ChannelSMS] = app.Route{Sender: slowSender{}, Breaker: f.dispatch.Routes[domain.ChannelSMS].Breaker}
	f.dispatch.SendTimeout = 20 * time.Millisecond

	start := time.Now()
	via, attempts, err := f.dispatch.Dispatch(context.Background(), domain.ChannelSMS, outbound)
	if err != nil || via != domain.ChannelWhatsApp {
		t.Fatalf("via = %s, err = %v", via, err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("took %v: the timeout was not applied", elapsed)
	}
	// A timeout is transient: 3 tries on SMS, then WhatsApp.
	if len(attempts) != 4 || f.metrics.Count("attempt:slow-sms:transient_error") != 3 {
		t.Errorf("attempts = %d, timeouts = %d", len(attempts), f.metrics.Count("attempt:slow-sms:transient_error"))
	}
}

func TestDeliverFallsBackAndRecordsTheChannelUsed(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	f.sms.Err = errTransient

	if err := f.worker.Handle(context.Background(), f.queue.Published[0]); err != nil {
		t.Fatal(err)
	}
	otp, _ := f.store.Get(context.Background(), id)
	if otp.DeliveryStatus != domain.DeliverySent || otp.DeliveredVia != domain.ChannelWhatsApp {
		t.Errorf("status = %s via %s, want sent via whatsapp", otp.DeliveryStatus, otp.DeliveredVia)
	}
	if len(f.store.Attempts) != 4 || f.metrics.Count("delivered:whatsapp") != 1 {
		t.Errorf("attempts = %d, delivered:whatsapp = %d", len(f.store.Attempts), f.metrics.Count("delivered:whatsapp"))
	}
	if f.whatsapp.Sent[0].Code != code {
		t.Error("the fallback channel must deliver the same code")
	}
}

func TestDeliverReleasesTheClaimOnShutdown(t *testing.T) {
	f := newFixture()
	id := f.mustSend(t)
	ctx, cancel := context.WithCancel(context.Background())
	f.sms.Err = errTransient
	f.dispatch.Sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}

	if err := f.worker.Handle(ctx, f.queue.Published[0]); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled so the message goes back to the queue", err)
	}
	otp, _ := f.store.Get(context.Background(), id)
	if otp.DeliveryStatus != domain.DeliveryQueued {
		t.Errorf("status = %s: the claim must be released even though ctx is cancelled", otp.DeliveryStatus)
	}
	if f.metrics.Count("delivery_failed") != 0 {
		t.Error("an interrupted delivery is not a failed delivery")
	}
	// Another worker can take it right away.
	if err := f.worker.Handle(context.Background(), f.queue.Published[0]); err != nil {
		t.Fatal(err)
	}
}
