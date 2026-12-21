package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"

	"relay/internal/app"
	"relay/internal/app/apptest"
	"relay/internal/domain"
	"relay/internal/resilience"
)

// loadBatch reads a batch shaped like the events Lambda really sends: four
// records, the third one with a malformed body.
func loadBatch(t *testing.T) events.SQSEvent {
	t.Helper()
	raw, err := os.ReadFile("testdata/sqs-batch.json")
	if err != nil {
		t.Fatal(err)
	}
	var event events.SQSEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	if len(event.Records) != 4 || event.Records[0].EventSource != "aws:sqs" {
		t.Fatalf("unexpected fixture: %+v", event)
	}
	return event
}

func quiet() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestAllRecordsSucceed(t *testing.T) {
	var handled []app.DeliveryMessage
	h := NewHandler(func(_ context.Context, msg app.DeliveryMessage) error {
		handled = append(handled, msg)
		return nil
	}, quiet())

	res, err := h.Handle(context.Background(), loadBatch(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.BatchItemFailures) != 0 {
		t.Errorf("failures = %+v, want none", res.BatchItemFailures)
	}
	if len(handled) != 3 {
		t.Fatalf("handled = %d, want 3 (the malformed record is skipped)", len(handled))
	}
	want := app.DeliveryMessage{RequestID: "req-2", ClientID: "client-a", Phone: "+14155550102", Channel: domain.ChannelWhatsApp, Code: "222222"}
	if handled[1] != want {
		t.Errorf("decoded %+v, want %+v", handled[1], want)
	}
}

func TestPartialBatchFailureReportsOnlyTheFailedRecords(t *testing.T) {
	h := NewHandler(func(_ context.Context, msg app.DeliveryMessage) error {
		if msg.RequestID == "req-2" {
			return errors.New("all channels failed")
		}
		return nil
	}, quiet())

	res, err := h.Handle(context.Background(), loadBatch(t))
	if err != nil {
		t.Fatalf("the invocation itself must succeed, got %v", err)
	}
	if len(res.BatchItemFailures) != 1 || res.BatchItemFailures[0].ItemIdentifier != "2e1424d4-f796-459a-8184-9c92662be6da" {
		t.Fatalf("failures = %+v, want only the message id of req-2", res.BatchItemFailures)
	}

	// The response must serialise to the exact shape Lambda expects.
	raw, _ := json.Marshal(res)
	if string(raw) != `{"batchItemFailures":[{"itemIdentifier":"2e1424d4-f796-459a-8184-9c92662be6da"}]}` {
		t.Errorf("response JSON = %s", raw)
	}
}

func TestMalformedRecordIsNotRetried(t *testing.T) {
	h := NewHandler(func(context.Context, app.DeliveryMessage) error { return nil }, quiet())
	res, _ := h.Handle(context.Background(), loadBatch(t))
	for _, f := range res.BatchItemFailures {
		if f.ItemIdentifier == "9b1f7c3e-1c7a-4f3d-9a57-0d7f6c2e4b11" {
			t.Fatal("a malformed record must not be reported as a failure: it would be retried forever")
		}
	}
}

func TestEveryRecordFails(t *testing.T) {
	h := NewHandler(func(context.Context, app.DeliveryMessage) error { return errors.New("down") }, quiet())
	res, err := h.Handle(context.Background(), loadBatch(t))
	if err != nil || len(res.BatchItemFailures) != 3 {
		t.Fatalf("failures = %d, err = %v; want the 3 well-formed records", len(res.BatchItemFailures), err)
	}
}

func TestEmptyBatch(t *testing.T) {
	h := NewHandler(func(context.Context, app.DeliveryMessage) error { return nil }, quiet())
	res, err := h.Handle(context.Background(), events.SQSEvent{})
	if err != nil || len(res.BatchItemFailures) != 0 {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
}

// The function runs the very same use case as the worker binary: wire the
// real DeliverOTP behind the handler and check a duplicated batch sends each
// code once.
func TestHandlerDrivesTheRealUseCaseIdempotently(t *testing.T) {
	store := apptest.NewStore()
	clock := &apptest.Clock{T: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	metrics := &apptest.Metrics{}
	senders := map[domain.Channel]*apptest.Sender{}
	var list []app.ChannelSender
	for _, c := range []domain.Channel{domain.ChannelSMS, domain.ChannelWhatsApp, domain.ChannelEmail} {
		senders[c] = &apptest.Sender{Ch: c}
		list = append(list, senders[c])
	}
	// Email is down: req-3 (email first) falls back to SMS.
	senders[domain.ChannelEmail].Err = errors.New("503")

	deliver := &app.DeliverOTP{
		Store: store,
		Dispatcher: &app.Dispatcher{
			Routes:      app.NewRoutes(list, resilience.BreakerConfig{FailureThreshold: 5, Cooldown: time.Second, Now: clock.Now}, metrics, quiet()),
			MaxAttempts: 2,
			SendTimeout: time.Second,
			Sleep:       func(context.Context, time.Duration) error { return nil },
			Clock:       clock,
			Metrics:     metrics,
			Log:         quiet(),
		},
		Clock:   clock,
		Metrics: metrics,
		Log:     quiet(),
	}

	event := loadBatch(t)
	ctx := context.Background()
	for _, id := range []string{"req-1", "req-3"} { // req-2 is unknown to the store
		otp, err := domain.NewOTP(id, "client-a", "+14155550101", domain.ChannelSMS, []byte("hash"), clock.Now())
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Create(ctx, otp); err != nil {
			t.Fatal(err)
		}
	}

	h := NewHandler(deliver.Handle, quiet())
	for range 2 { // the same batch delivered twice
		res, err := h.Handle(ctx, event)
		if err != nil || len(res.BatchItemFailures) != 0 {
			t.Fatalf("res = %+v, err = %v", res, err)
		}
	}
	if got := senders[domain.ChannelSMS].SentCount(); got != 2 {
		t.Errorf("sms sent = %d, want 2 (req-1, and req-3 after its fallback)", got)
	}
	if senders[domain.ChannelWhatsApp].SentCount() != 0 {
		t.Error("req-2 does not exist: nothing must be sent for it")
	}
	if metrics.Count("fallback:email>sms") != 1 {
		t.Errorf("fallbacks email>sms = %d, want 1", metrics.Count("fallback:email>sms"))
	}
}
