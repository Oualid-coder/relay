// Package pubsub implements app.MessageQueue on Google Cloud Pub/Sub. It is
// the GCP counterpart of the sqs adapter: the use cases cannot tell them
// apart.
package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"relay/internal/app"
)

const (
	// AckDeadline plays the role of the SQS visibility timeout.
	AckDeadline = 30 * time.Second
	// maxOutstanding bounds the messages processed concurrently, like the
	// SQS batch size.
	maxOutstanding = 10
	// A nacked message is redelivered after a backoff in this range instead
	// of immediately, so a failing delivery does not spin.
	minRetryBackoff = 5 * time.Second
	maxRetryBackoff = 60 * time.Second
	// flushDelay is how long the stream stays open after the last handler
	// returned on shutdown, so its ack or nack is actually sent (the client
	// batches them).
	flushDelay = time.Second
)

// Queue is a Pub/Sub-backed app.MessageQueue.
type Queue struct {
	publisher  *pubsub.Publisher
	subscriber *pubsub.Subscriber
	grace      time.Duration
	log        *slog.Logger
}

// NewQueue returns a Queue publishing to topic and consuming subscription.
// grace is how long in-flight messages may keep running once Consume is
// asked to stop.
func NewQueue(client *pubsub.Client, topic, subscription string, grace time.Duration, log *slog.Logger) *Queue {
	subscriber := client.Subscriber(subscription)
	subscriber.ReceiveSettings.MaxOutstandingMessages = maxOutstanding
	return &Queue{publisher: client.Publisher(topic), subscriber: subscriber, grace: grace, log: log}
}

// Ensure creates the topic and the subscription when they do not exist. It
// is meant for the local emulator and tests; real environments provision
// them with infrastructure as code.
func Ensure(ctx context.Context, client *pubsub.Client, topic, subscription string) error {
	topicName := fmt.Sprintf("projects/%s/topics/%s", client.Project(), topic)
	_, err := client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	_, err = client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:               fmt.Sprintf("projects/%s/subscriptions/%s", client.Project(), subscription),
		Topic:              topicName,
		AckDeadlineSeconds: int32(AckDeadline.Seconds()),
		RetryPolicy: &pubsubpb.RetryPolicy{
			MinimumBackoff: durationpb.New(minRetryBackoff),
			MaximumBackoff: durationpb.New(maxRetryBackoff),
		},
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("create subscription %s: %w", subscription, err)
	}
	return nil
}

// Publish implements app.MessageQueue.
func (q *Queue) Publish(ctx context.Context, msg app.DeliveryMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("encode message: %w", err)
	}
	if _, err := q.publisher.Publish(ctx, &pubsub.Message{Data: body}).Get(ctx); err != nil {
		return fmt.Errorf("pubsub publish: %w", err)
	}
	return nil
}

// Consume implements app.MessageQueue. A message is acknowledged only after
// its handler succeeds; otherwise it is nacked and Pub/Sub redelivers it.
//
// Graceful shutdown mirrors the SQS adapter. When ctx is cancelled:
//
//  1. messages arriving from then on are nacked untouched;
//  2. in-flight handlers get the grace period, then are cancelled;
//  3. only once they have all returned (and their acks/nacks are flushed) is
//     the stream closed.
//
// Closing the stream first would drop the pending nacks, and the unfinished
// messages would only come back after their ack deadline.
func (q *Queue) Consume(ctx context.Context, handler app.MessageHandler) error {
	// handlerCtx outlives ctx by the grace period.
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()
	// receiveCtx keeps the stream open until the drain is complete.
	receiveCtx, stopReceiving := context.WithCancel(context.WithoutCancel(ctx))
	defer stopReceiving()

	var (
		mu       sync.Mutex
		draining bool
		inFlight int
		idle     = make(chan struct{}, 1)
	)
	go func() {
		select {
		case <-ctx.Done():
		case <-receiveCtx.Done():
			return
		}
		timer := time.AfterFunc(q.grace, cancelHandlers)
		defer timer.Stop()

		mu.Lock()
		draining = true
		busy := inFlight > 0
		mu.Unlock()
		if busy {
			<-idle
		}
		time.Sleep(flushDelay)
		stopReceiving()
	}()

	err := q.subscriber.Receive(receiveCtx, func(_ context.Context, m *pubsub.Message) {
		mu.Lock()
		if draining {
			mu.Unlock()
			m.Nack()
			return
		}
		inFlight++
		mu.Unlock()
		defer func() {
			mu.Lock()
			inFlight--
			if draining && inFlight == 0 {
				select {
				case idle <- struct{}{}:
				default:
				}
			}
			mu.Unlock()
		}()

		log := q.log.With("message_id", m.ID)
		var msg app.DeliveryMessage
		if err := json.Unmarshal(m.Data, &msg); err != nil {
			// A malformed message can never succeed: drop it.
			log.ErrorContext(ctx, "dropping malformed message", "error", err)
			m.Ack()
			return
		}

		hctx, cancel := context.WithTimeout(handlerCtx, AckDeadline)
		defer cancel()
		if err := handler(hctx, msg); err != nil {
			log.WarnContext(ctx, "message left for redelivery", "request_id", msg.RequestID, "error", err)
			m.Nack()
			return
		}
		m.Ack()
	})
	if err != nil && receiveCtx.Err() == nil {
		return fmt.Errorf("pubsub receive: %w", err)
	}
	return nil
}

// Close flushes pending publishes.
func (q *Queue) Close() {
	q.publisher.Stop()
}
