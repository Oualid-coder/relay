//go:build integration

package app_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	"relay/internal/adapters/dynamodb"
	"relay/internal/adapters/sqs"
	"relay/internal/adapters/system"
	"relay/internal/app"
	"relay/internal/app/apptest"
	"relay/internal/domain"
)

// TestFullFlowAgainstEmulators wires the use cases to the real DynamoDB and
// SQS adapters: send, deliver (with a duplicated message), then verify.
func TestFullFlowAgainstEmulators(t *testing.T) {
	setDefault := func(name, value string) {
		if os.Getenv(name) == "" {
			t.Setenv(name, value)
		}
	}
	setDefault("AWS_ENDPOINT_URL_DYNAMODB", "http://localhost:8700")
	setDefault("AWS_ENDPOINT_URL_SQS", "http://localhost:8724")
	// Dummy credentials: the emulators accept anything.
	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")
	t.Setenv("AWS_REGION", "eu-west-1")

	ctx := context.Background()
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ddb, sqsClient := awsdynamodb.NewFromConfig(awsCfg), awssqs.NewFromConfig(awsCfg)
	name := fmt.Sprintf("relay-flow-%d", time.Now().UnixNano())
	if err := dynamodb.EnsureTable(ctx, ddb, name); err != nil {
		t.Fatalf("emulators not reachable? run `make up` first: %v", err)
	}
	queueURL, err := sqs.EnsureQueue(ctx, sqsClient, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = ddb.DeleteTable(context.Background(), &awsdynamodb.DeleteTableInput{TableName: &name})
		_, _ = sqsClient.DeleteQueue(context.Background(), &awssqs.DeleteQueueInput{QueueUrl: &queueURL})
	})

	log := slog.New(slog.DiscardHandler)
	store := dynamodb.NewStore(ddb, name)
	queue := sqs.NewQueue(sqsClient, queueURL, log)
	key := []byte("integration-test-key")
	sender := &apptest.Sender{Ch: domain.ChannelSMS}

	send := &app.SendOTP{Store: store, Queue: queue, Clock: system.Clock{}, Codes: system.CodeGenerator{}, IDs: system.IDGenerator{}, HashKey: key, Log: log}
	verify := &app.VerifyOTP{Store: store, Clock: system.Clock{}, HashKey: key, Log: log}
	deliver := &app.DeliverOTP{Store: store, Senders: map[domain.Channel]app.ChannelSender{domain.ChannelSMS: sender}, Clock: system.Clock{}, Log: log}

	requestID, err := send.Execute(ctx, app.SendOTPInput{Phone: "+14155550100", Channel: domain.ChannelSMS, ClientID: "client-a"})
	if err != nil {
		t.Fatal(err)
	}

	// The worker handles the message, and handles it a second time as a
	// duplicate delivery would.
	consumeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	err = queue.Consume(consumeCtx, func(ctx context.Context, msg app.DeliveryMessage) error {
		defer cancel()
		if err := deliver.Handle(ctx, msg); err != nil {
			return err
		}
		return deliver.Handle(ctx, msg)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(sender.Sent) != 1 {
		t.Fatalf("codes sent = %d, want exactly 1", len(sender.Sent))
	}
	code := sender.Sent[0].Code

	otp, err := store.Get(ctx, requestID)
	if err != nil {
		t.Fatal(err)
	}
	if otp.DeliveryStatus != domain.DeliverySent || string(otp.CodeHash) == code {
		t.Errorf("stored otp: status=%s", otp.DeliveryStatus)
	}
	attempts, err := store.ListAttempts(ctx, requestID)
	if err != nil || len(attempts) != 1 || !attempts[0].Success {
		t.Errorf("attempts = %+v, err = %v", attempts, err)
	}

	for _, step := range []struct {
		code string
		want app.VerifyResult
	}{
		{"abcdef", app.VerifyInvalid},
		{code, app.VerifyOK},
		{code, app.VerifyInvalid},
	} {
		got, err := verify.Execute(ctx, requestID, step.code)
		if err != nil {
			t.Fatal(err)
		}
		if got != step.want {
			t.Errorf("verify = %s, want %s", got, step.want)
		}
	}
}
