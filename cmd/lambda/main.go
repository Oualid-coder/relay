// Command lambda is the worker packaged as an AWS Lambda function triggered
// by SQS. It reuses the DeliverOTP use case of cmd/worker unchanged: only
// the inbound adapter differs (Lambda delivers the batches instead of a
// polling loop).
package main

import (
	"context"
	"log/slog"
	"os"

	awslambda "github.com/aws/aws-lambda-go/lambda"

	"relay/internal/adapters/fakesender"
	"relay/internal/adapters/lambda"
	"relay/internal/app"
	"relay/internal/config"
	"relay/internal/wire"
)

func main() {
	if err := run(); err != nil {
		slog.Error("lambda stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	log := config.NewLogger("lambda", cfg.LogLevel)
	slog.SetDefault(log)

	// Everything below is built once per execution environment and reused
	// across invocations, circuit breakers included.
	store, _, err := wire.Store(context.Background(), cfg)
	if err != nil {
		return err
	}
	fakes, err := fakesender.NewSet(os.Getenv, log)
	if err != nil {
		return err
	}
	senders := make([]app.ChannelSender, 0, len(fakes))
	for _, sender := range fakes {
		senders = append(senders, sender)
	}
	// No scrape endpoint in Lambda: the events are in the structured logs.
	deliver := wire.Deliverer(cfg, store, senders, app.NopMetrics{}, log)

	awslambda.Start(lambda.NewHandler(deliver.Handle, log).Handle)
	return nil
}
