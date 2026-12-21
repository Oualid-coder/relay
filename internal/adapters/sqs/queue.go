// Package sqs implements app.MessageQueue on Amazon SQS.
package sqs

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"relay/internal/app"
)

const (
	// VisibilityTimeout is how long a received message stays hidden. A
	// message whose handler fails or whose worker dies reappears after it.
	VisibilityTimeout = 30 * time.Second
	waitTimeSeconds   = 5 // long polling
	maxMessages       = 10
	receiveErrorPause = time.Second
)

// Queue is an SQS-backed app.MessageQueue.
type Queue struct {
	client *sqs.Client
	url    string
	grace  time.Duration
	log    *slog.Logger
}

// NewQueue returns a Queue bound to the queue at url. grace is how long
// in-flight messages may keep running once Consume is asked to stop.
func NewQueue(client *sqs.Client, url string, grace time.Duration, log *slog.Logger) *Queue {
	return &Queue{client: client, url: url, grace: grace, log: log}
}

// ResolveURL returns the URL of the queue called name.
func ResolveURL(ctx context.Context, client *sqs.Client, name string) (string, error) {
	out, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: &name})
	if err != nil {
		return "", fmt.Errorf("resolve queue %s: %w", name, err)
	}
	return aws.ToString(out.QueueUrl), nil
}

// EnsureQueue creates the queue when missing and returns its URL. It is meant
// for local emulators and tests.
func EnsureQueue(ctx context.Context, client *sqs.Client, name string) (string, error) {
	out, err := client.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName: &name,
		Attributes: map[string]string{
			string(types.QueueAttributeNameVisibilityTimeout): fmt.Sprint(int(VisibilityTimeout.Seconds())),
		},
	})
	if err != nil {
		return "", fmt.Errorf("create queue %s: %w", name, err)
	}
	return aws.ToString(out.QueueUrl), nil
}

// Publish implements app.MessageQueue.
func (q *Queue) Publish(ctx context.Context, msg app.DeliveryMessage) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("encode message: %w", err)
	}
	_, err = q.client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    &q.url,
		MessageBody: aws.String(string(body)),
	})
	if err != nil {
		return fmt.Errorf("sqs send: %w", err)
	}
	return nil
}

// Consume implements app.MessageQueue. A message is deleted only after its
// handler succeeds; otherwise SQS redelivers it after the visibility timeout.
//
// Graceful shutdown: when ctx is cancelled Consume stops receiving, lets the
// messages already received run for up to the grace period, then cancels
// their handlers. A message whose handler did not finish is made visible
// again immediately, so another worker picks it up without waiting for the
// visibility timeout. Consume returns once every handler has returned: no
// message is lost and none is left half-processed.
func (q *Queue) Consume(ctx context.Context, handler app.MessageHandler) error {
	// handlerCtx outlives ctx by the grace period.
	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelHandlers()
	stopTimer := context.AfterFunc(ctx, func() {
		timer := time.AfterFunc(q.grace, cancelHandlers)
		context.AfterFunc(handlerCtx, func() { timer.Stop() })
	})
	defer stopTimer()

	for ctx.Err() == nil {
		out, err := q.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            &q.url,
			MaxNumberOfMessages: maxMessages,
			WaitTimeSeconds:     waitTimeSeconds,
		})
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			q.log.ErrorContext(ctx, "sqs receive failed", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(receiveErrorPause):
			}
			continue
		}

		var wg sync.WaitGroup
		for _, m := range out.Messages {
			wg.Go(func() { q.process(ctx, handlerCtx, m, handler) })
		}
		wg.Wait()
	}
	return nil
}

// process handles one message. consumeCtx tells whether a shutdown is in
// progress; handlerCtx is what the handler runs under.
func (q *Queue) process(consumeCtx, handlerCtx context.Context, m types.Message, handler app.MessageHandler) {
	log := q.log.With("message_id", aws.ToString(m.MessageId))
	// SQS calls made after the handler must work even during a shutdown.
	sqsCtx, cancel := context.WithTimeout(context.WithoutCancel(consumeCtx), 5*time.Second)
	defer cancel()

	var msg app.DeliveryMessage
	if err := json.Unmarshal([]byte(aws.ToString(m.Body)), &msg); err != nil {
		// A malformed message can never succeed: drop it.
		log.ErrorContext(consumeCtx, "dropping malformed message", "error", err)
	} else if err := q.handle(handlerCtx, handler, msg); err != nil {
		if consumeCtx.Err() == nil {
			log.WarnContext(consumeCtx, "message left for redelivery", "request_id", msg.RequestID, "error", err)
			return
		}
		// Shutting down: hand the message back right now.
		_, err := q.client.ChangeMessageVisibility(sqsCtx, &sqs.ChangeMessageVisibilityInput{
			QueueUrl: &q.url, ReceiptHandle: m.ReceiptHandle, VisibilityTimeout: 0,
		})
		log.InfoContext(consumeCtx, "message returned to the queue on shutdown", "request_id", msg.RequestID, "error", err)
		return
	}

	_, err := q.client.DeleteMessage(sqsCtx, &sqs.DeleteMessageInput{QueueUrl: &q.url, ReceiptHandle: m.ReceiptHandle})
	if err != nil {
		// The handler is idempotent, so a redelivery is harmless.
		log.WarnContext(consumeCtx, "sqs delete failed", "error", err)
	}
}

// handle runs the handler bounded by the visibility timeout: past it SQS has
// already handed the message to someone else.
func (q *Queue) handle(ctx context.Context, handler app.MessageHandler, msg app.DeliveryMessage) error {
	ctx, cancel := context.WithTimeout(ctx, VisibilityTimeout)
	defer cancel()
	return handler(ctx, msg)
}
