//go:build integration

package sqs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"relay/internal/app"
	"relay/internal/domain"
)

// newTestQueue returns a Queue on a fresh queue of the local emulator, with a
// short visibility timeout so redelivery can be observed quickly.
func newTestQueue(t *testing.T) (*Queue, *sqs.Client, string) {
	t.Helper()
	if os.Getenv("AWS_ENDPOINT_URL_SQS") == "" {
		t.Setenv("AWS_ENDPOINT_URL_SQS", "http://localhost:8724")
	}
	// Dummy credentials: the emulator accepts anything.
	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")
	t.Setenv("AWS_REGION", "eu-west-1")

	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client := sqs.NewFromConfig(cfg)
	name := fmt.Sprintf("relay-test-%d", time.Now().UnixNano())
	url, err := EnsureQueue(ctx, client, name)
	if err != nil {
		t.Fatalf("emulator not reachable? run `make up` first: %v", err)
	}
	_, err = client.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
		QueueUrl:   &url,
		Attributes: map[string]string{string(types.QueueAttributeNameVisibilityTimeout): "1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = client.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: &url})
	})
	return NewQueue(client, url, slog.New(slog.DiscardHandler)), client, name
}

func visibleMessages(t *testing.T, client *sqs.Client, url string) int {
	t.Helper()
	out, err := client.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{QueueUrl: &url, MaxNumberOfMessages: 10, WaitTimeSeconds: 2})
	if err != nil {
		t.Fatal(err)
	}
	return len(out.Messages)
}

func TestEnsureQueueIsIdempotentAndResolvable(t *testing.T) {
	q, client, name := newTestQueue(t)
	ctx := context.Background()
	url, err := ResolveURL(ctx, client, name)
	if err != nil {
		t.Fatal(err)
	}
	if url != q.url {
		t.Errorf("resolved %q, created %q", url, q.url)
	}
}

func TestPublishThenConsumeDeletesOnSuccess(t *testing.T) {
	q, client, _ := newTestQueue(t)
	want := app.DeliveryMessage{RequestID: "req-1", ClientID: "client-a", Phone: "+33612345678", Channel: domain.ChannelSMS, Code: "123456"}
	if err := q.Publish(context.Background(), want); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var got app.DeliveryMessage
	err := q.Consume(ctx, func(_ context.Context, msg app.DeliveryMessage) error {
		got = msg
		cancel()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	time.Sleep(1500 * time.Millisecond) // past the visibility timeout
	if n := visibleMessages(t, client, q.url); n != 0 {
		t.Errorf("%d message(s) left after a successful handler, want 0", n)
	}
}

func TestFailedHandlerGetsRedelivery(t *testing.T) {
	q, _, _ := newTestQueue(t)
	if err := q.Publish(context.Background(), app.DeliveryMessage{RequestID: "req-1", Channel: domain.ChannelSMS, Code: "123456"}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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
	q, client, _ := newTestQueue(t)
	ctx := context.Background()
	if _, err := client.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: &q.url, MessageBody: aws.String("not json")}); err != nil {
		t.Fatal(err)
	}
	if err := q.Publish(ctx, app.DeliveryMessage{RequestID: "req-ok"}); err != nil {
		t.Fatal(err)
	}

	cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var seen []string
	_ = q.Consume(cctx, func(_ context.Context, msg app.DeliveryMessage) error {
		seen = append(seen, msg.RequestID)
		cancel()
		return nil
	})
	if len(seen) != 1 || seen[0] != "req-ok" {
		t.Fatalf("handled = %v, want only req-ok", seen)
	}
	time.Sleep(1500 * time.Millisecond)
	if n := visibleMessages(t, client, q.url); n != 0 {
		t.Errorf("%d message(s) left, the malformed one must be dropped", n)
	}
}
