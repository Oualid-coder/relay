//go:build integration

package lambda

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"relay/internal/adapters/dynamodb"
	"relay/internal/app"
	"relay/internal/domain"
)

// TestInvokeThroughTheRuntimeInterfaceEmulator invokes the real function
// image (docker compose service "lambda") through the AWS Lambda Runtime
// Interface Emulator with an SQS batch, and checks both the effect in
// DynamoDB and the partial batch response.
func TestInvokeThroughTheRuntimeInterfaceEmulator(t *testing.T) {
	if os.Getenv("AWS_ENDPOINT_URL_DYNAMODB") == "" {
		t.Setenv("AWS_ENDPOINT_URL_DYNAMODB", "http://localhost:8700")
	}
	// Dummy credentials: the emulator accepts anything.
	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")
	t.Setenv("AWS_REGION", "eu-west-1")
	invokeURL := os.Getenv("LAMBDA_INVOKE_URL")
	if invokeURL == "" {
		invokeURL = "http://localhost:8786/2015-03-31/functions/function/invocations"
	}

	if invokeURL == "disabled" {
		t.Skip("LAMBDA_INVOKE_URL=disabled: no function container in this environment")
	}

	ctx := context.Background()
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Same table as the function (docker compose default).
	client := awsdynamodb.NewFromConfig(awsCfg)
	if err := dynamodb.EnsureTable(ctx, client, "relay"); err != nil {
		t.Fatalf("emulator not reachable? run `make up` first: %v", err)
	}
	store := dynamodb.NewStore(client, "relay")

	now := time.Now().UTC()
	suffix := fmt.Sprint(now.UnixNano())
	okID, busyID := "lambda-ok-"+suffix, "lambda-busy-"+suffix
	for _, id := range []string{okID, busyID} {
		otp, err := domain.NewOTP(id, "client-a", "+14155550100", domain.ChannelSMS, []byte("hash"), now)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Create(ctx, otp); err != nil {
			t.Fatal(err)
		}
	}
	// Another worker holds the delivery of the second OTP: the function
	// must fail that record only.
	if err := store.ClaimDelivery(ctx, busyID, now, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	record := func(messageID, requestID string) events.SQSMessage {
		body, _ := json.Marshal(app.DeliveryMessage{RequestID: requestID, ClientID: "client-a", Phone: "+14155550100", Channel: domain.ChannelSMS, Code: "123456"})
		return events.SQSMessage{MessageId: messageID, Body: string(body), EventSource: "aws:sqs", AWSRegion: "eu-west-1"}
	}
	event, _ := json.Marshal(events.SQSEvent{Records: []events.SQSMessage{
		record("msg-ok", okID),
		record("msg-busy", busyID),
		{MessageId: "msg-malformed", Body: "not json", EventSource: "aws:sqs"},
	}})

	httpClient := &http.Client{Timeout: 30 * time.Second}
	res, err := httpClient.Post(invokeURL, "application/json", bytes.NewReader(event)) //nolint:gosec // test-only URL of the local emulator
	if err != nil {
		t.Fatalf("function not reachable? run `make up` first: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	var response events.SQSEventResponse
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		t.Fatalf("HTTP %d, undecodable response: %v", res.StatusCode, err)
	}

	if len(response.BatchItemFailures) != 1 || response.BatchItemFailures[0].ItemIdentifier != "msg-busy" {
		t.Fatalf("batchItemFailures = %+v, want only msg-busy", response.BatchItemFailures)
	}
	delivered, err := store.Get(ctx, okID)
	if err != nil {
		t.Fatal(err)
	}
	if delivered.DeliveryStatus != domain.DeliverySent || delivered.DeliveredVia != domain.ChannelSMS {
		t.Errorf("otp handled by the function: status = %s via %q, want sent via sms", delivered.DeliveryStatus, delivered.DeliveredVia)
	}
	busy, _ := store.Get(ctx, busyID)
	if busy.DeliveryStatus != domain.DeliverySending {
		t.Errorf("claimed otp: status = %s, must be left untouched", busy.DeliveryStatus)
	}
}
