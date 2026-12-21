// Package lambda is the inbound adapter for running the worker as an AWS
// Lambda function triggered by SQS. It replaces the polling loop of the sqs
// adapter (Lambda polls the queue itself) and calls the same DeliverOTP use
// case as the worker binary.
package lambda

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/aws/aws-lambda-go/events"

	"relay/internal/app"
)

// Handler turns SQS batches into calls to a message handler.
type Handler struct {
	handle app.MessageHandler
	log    *slog.Logger
}

// NewHandler returns a Handler delivering each record through handle
// (app.DeliverOTP.Handle in production).
func NewHandler(handle app.MessageHandler, log *slog.Logger) *Handler {
	return &Handler{handle: handle, log: log}
}

// Handle processes one SQS batch and reports partial failures: only the
// records listed in BatchItemFailures go back to the queue, the others are
// deleted by Lambda. This requires ReportBatchItemFailures on the event
// source mapping (see infra/terraform/modules/lambda_worker); without it a
// single failure would make the whole batch, successes included, be
// redelivered.
//
// The returned error is always nil: failing the invocation would retry
// every record.
func (h *Handler) Handle(ctx context.Context, event events.SQSEvent) (events.SQSEventResponse, error) {
	var response events.SQSEventResponse
	for _, record := range event.Records {
		log := h.log.With("message_id", record.MessageId)

		var msg app.DeliveryMessage
		if err := json.Unmarshal([]byte(record.Body), &msg); err != nil {
			// A malformed message can never succeed: reporting it as a
			// success lets Lambda delete it.
			log.ErrorContext(ctx, "dropping malformed message", "error", err)
			continue
		}
		if err := h.handle(ctx, msg); err != nil {
			log.WarnContext(ctx, "message left for redelivery", "request_id", msg.RequestID, "error", err)
			response.BatchItemFailures = append(response.BatchItemFailures,
				events.SQSBatchItemFailure{ItemIdentifier: record.MessageId})
		}
	}
	return response, nil
}
