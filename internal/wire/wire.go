// Package wire assembles adapters from the configuration. It is shared by
// the composition roots (cmd/api, cmd/worker, cmd/lambda) so they all build
// the same objects, and it is the only place that knows which cloud is in
// use.
package wire

import (
	"context"
	"fmt"
	"log/slog"

	gcppubsub "cloud.google.com/go/pubsub/v2"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	"relay/internal/adapters/dynamodb"
	"relay/internal/adapters/pubsub"
	"relay/internal/adapters/sqs"
	"relay/internal/adapters/system"
	"relay/internal/app"
	"relay/internal/config"
	"relay/internal/resilience"
)

// Store opens the DynamoDB table, creating it first when BOOTSTRAP_LOCAL is
// set. The AWS SDK reads region, credentials and the optional
// AWS_ENDPOINT_URL_* overrides from the environment, so the same binary
// targets the local emulators or real AWS.
func Store(ctx context.Context, cfg config.Config) (*dynamodb.Store, *awsdynamodb.Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("load aws config: %w", err)
	}
	client := awsdynamodb.NewFromConfig(awsCfg)
	if cfg.BootstrapLocal {
		if err := dynamodb.EnsureTable(ctx, client, cfg.Table); err != nil {
			return nil, nil, err
		}
	}
	return dynamodb.NewStore(client, cfg.Table), client, nil
}

// Queue builds the MessageQueue selected by QUEUE_BACKEND. This switch is
// the whole cost of moving the messaging between clouds: the use cases only
// see the app.MessageQueue port. The returned function releases the client.
func Queue(ctx context.Context, cfg config.Config, log *slog.Logger) (app.MessageQueue, func(), error) {
	switch cfg.QueueBackend {
	case config.BackendSQS:
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("load aws config: %w", err)
		}
		client := awssqs.NewFromConfig(awsCfg)
		var url string
		if cfg.BootstrapLocal {
			url, err = sqs.EnsureQueue(ctx, client, cfg.QueueName)
		} else {
			url, err = sqs.ResolveURL(ctx, client, cfg.QueueName)
		}
		if err != nil {
			return nil, nil, err
		}
		return sqs.NewQueue(client, url, cfg.ShutdownGrace, log), func() {}, nil

	case config.BackendPubSub:
		// The client honours PUBSUB_EMULATOR_HOST; without it, it uses
		// Application Default Credentials against real GCP.
		client, err := gcppubsub.NewClient(ctx, cfg.PubSubProject)
		if err != nil {
			return nil, nil, fmt.Errorf("pubsub client: %w", err)
		}
		if cfg.BootstrapLocal {
			if err := pubsub.Ensure(ctx, client, cfg.PubSubTopic, cfg.PubSubSubscription); err != nil {
				_ = client.Close()
				return nil, nil, err
			}
		}
		queue := pubsub.NewQueue(client, cfg.PubSubTopic, cfg.PubSubSubscription, cfg.ShutdownGrace, log)
		return queue, func() {
			queue.Close()
			_ = client.Close()
		}, nil
	}
	return nil, nil, fmt.Errorf("unknown queue backend %q", cfg.QueueBackend)
}

// Deliverer builds the DeliverOTP use case with its retry, circuit breaker
// and fallback policy. The worker binary and the Lambda function both call
// it, so they run exactly the same delivery logic.
func Deliverer(cfg config.Config, store app.OTPStore, senders []app.ChannelSender, metrics app.Metrics, log *slog.Logger) *app.DeliverOTP {
	clock := system.Clock{}
	return &app.DeliverOTP{
		Store: store,
		Dispatcher: &app.Dispatcher{
			Routes: app.NewRoutes(senders, resilience.BreakerConfig{
				FailureThreshold: cfg.BreakerFailureThreshold,
				Cooldown:         cfg.BreakerCooldown,
			}, metrics, log),
			MaxAttempts: cfg.SendMaxAttempts,
			Backoff:     resilience.Backoff{Base: cfg.SendBackoffBase, Max: cfg.SendBackoffMax},
			SendTimeout: cfg.SendTimeout,
			Clock:       clock,
			Metrics:     metrics,
			Log:         log,
		},
		Clock:   clock,
		Metrics: metrics,
		Log:     log,
	}
}
