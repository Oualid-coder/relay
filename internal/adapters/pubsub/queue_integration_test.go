//go:build integration

package pubsub

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"

	"relay/internal/app"
	"relay/internal/domain"
)

// newTestQueue returns a Queue on a fresh topic and subscription of the
// local Pub/Sub emulator.
func newTestQueue(t *testing.T) (*Queue, *pubsub.Client) {
	t.Helper()
	if os.Getenv("PUBSUB_EMULATOR_HOST") == "" {
		t.Setenv("PUBSUB_EMULATOR_HOST", "localhost:8785")
	}
	ctx := context.Background()
	client, err := pubsub.NewClient(ctx, "relay-local")
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("relay-test-%d", time.Now().UnixNano())
	setupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := Ensure(setupCtx, client, name, name); err != nil {
		t.Fatalf("emulator not reachable? run `make up` first: %v", err)
	}
	q := NewQueue(client, name, name, 300*time.Millisecond, slog.New(slog.DiscardHandler))
	t.Cleanup(func() {
		q.Close()
		_ = client.Close()
	})
	return q, client
}

func TestEnsureIsIdempotent(t *testing.T) {
	q, client := newTestQueue(t)
	if err := Ensure(context.Background(), client, q.publisher.ID(), q.subscriber.ID()); err != nil {
		t.Fatalf("second Ensure: %v", err)
	}
}

func TestPublishThenConsumeAcksOnSuccess(t *testing.T) {
	q, _ := newTestQueue(t)
	want := app.DeliveryMessage{RequestID: "req-1", ClientID: "client-a", Phone: "+33612345678", Channel: domain.ChannelSMS, Code: "123456"}
	if err := q.Publish(context.Background(), want); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var mu sync.Mutex
	var got []app.DeliveryMessage
	err := q.Consume(ctx, func(_ context.Context, msg app.DeliveryMessage) error {
		mu.Lock()
		got = append(got, msg)
		mu.Unlock()
		cancel()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("got %+v, want exactly %+v", got, want)
	}

	// Acknowledged: a second consumer sees nothing.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	_ = q.Consume(ctx2, func(_ context.Context, msg app.DeliveryMessage) error {
		t.Errorf("message %s delivered again after a successful handler", msg.RequestID)
		return nil
	})
}

func TestFailedHandlerGetsRedelivery(t *testing.T) {
	q, _ := newTestQueue(t)
	if err := q.Publish(context.Background(), app.DeliveryMessage{RequestID: "req-1", Channel: domain.ChannelSMS, Code: "123456"}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	var mu sync.Mutex
	calls := 0
	_ = q.Consume(ctx, func(_ context.Context, _ app.DeliveryMessage) error {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			return errors.New("transient failure")
		}
		cancel()
		return nil
	})
	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2 (failure then redelivery)", calls)
	}
}

func TestMalformedMessageIsDropped(t *testing.T) {
	q, _ := newTestQueue(t)
	ctx := context.Background()
	if _, err := q.publisher.Publish(ctx, &pubsub.Message{Data: []byte("not json")}).Get(ctx); err != nil {
		t.Fatal(err)
	}
	if err := q.Publish(ctx, app.DeliveryMessage{RequestID: "req-ok"}); err != nil {
		t.Fatal(err)
	}

	cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var mu sync.Mutex
	var seen []string
	_ = q.Consume(cctx, func(_ context.Context, msg app.DeliveryMessage) error {
		mu.Lock()
		seen = append(seen, msg.RequestID)
		mu.Unlock()
		cancel()
		return nil
	})
	if len(seen) != 1 || seen[0] != "req-ok" {
		t.Fatalf("handled = %v, want only req-ok", seen)
	}
}

// Same contract as the SQS adapter: a handler still running when the grace
// period ends is cancelled, Consume returns, and the message is redelivered.
func TestShutdownCancelsStragglersAndRedelivers(t *testing.T) {
	q, _ := newTestQueue(t)
	ctx := context.Background()
	if err := q.Publish(ctx, app.DeliveryMessage{RequestID: "req-slow"}); err != nil {
		t.Fatal(err)
	}

	consumeCtx, stop := context.WithCancel(ctx)
	started := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = q.Consume(consumeCtx, func(hctx context.Context, _ app.DeliveryMessage) error {
			close(started)
			<-hctx.Done() // a delivery that never finishes on its own
			return hctx.Err()
		})
	}()
	select {
	case <-started:
	case <-time.After(15 * time.Second):
		t.Fatal("handler never started")
	}
	stopAt := time.Now()
	stop()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("Consume did not return after the grace period")
	}
	if waited := time.Since(stopAt); waited < 300*time.Millisecond {
		t.Errorf("Consume returned after %v: the grace period (300ms) was not honoured", waited)
	}

	// The unfinished message comes back to another consumer.
	ctx2, cancel2 := context.WithTimeout(ctx, 150*time.Second)
	defer cancel2()
	redelivered := false
	_ = q.Consume(ctx2, func(_ context.Context, msg app.DeliveryMessage) error {
		redelivered = msg.RequestID == "req-slow"
		cancel2()
		return nil
	})
	if !redelivered {
		t.Fatal("the unfinished message was lost")
	}
}
