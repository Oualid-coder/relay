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
	log    *slog.Logger
}

// NewQueue returns a Queue bound to the queue at url.
func NewQueue(client *sqs.Client, url string, log *slog.Logger) *Queue {
	return &Queue{client: client, url: url, log: log}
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
// When ctx is cancelled Consume stops receiving, but messages already
// received are processed to completion (bounded by the visibility timeout) so
// a shutdown never abandons a delivery halfway.
func (q *Queue) Consume(ctx context.Context, handler app.MessageHandler) error {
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
			wg.Go(func() { q.process(ctx, m, handler) })
		}
		wg.Wait()
	}
	return nil
}

func (q *Queue) process(ctx context.Context, m types.Message, handler app.MessageHandler) {
	log := q.log.With("message_id", aws.ToString(m.MessageId))
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), VisibilityTimeout)
	defer cancel()

	var msg app.DeliveryMessage
	if err := json.Unmarshal([]byte(aws.ToString(m.Body)), &msg); err != nil {
		// A malformed message can never succeed: drop it.
		log.ErrorContext(ctx, "dropping malformed message", "error", err)
	} else if err := handler(ctx, msg); err != nil {
		log.WarnContext(ctx, "message left for redelivery", "request_id", msg.RequestID, "error", err)
		return
	}

	_, err := q.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: &q.url, ReceiptHandle: m.ReceiptHandle})
	if err != nil {
		// The handler is idempotent, so a redelivery is harmless.
		log.WarnContext(ctx, "sqs delete failed", "error", err)
	}
}
