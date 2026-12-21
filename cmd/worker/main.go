// Command worker consumes delivery messages and sends the codes.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	"relay/internal/adapters/dynamodb"
	"relay/internal/adapters/fakesender"
	"relay/internal/adapters/sqs"
	"relay/internal/adapters/system"
	"relay/internal/app"
	"relay/internal/config"
)

const shutdownTimeout = 10 * time.Second

func main() {
	if err := run(); err != nil {
		slog.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	log := config.NewLogger("worker", cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return fmt.Errorf("load aws config: %w", err)
	}
	ddb := awsdynamodb.NewFromConfig(awsCfg)
	sqsClient := awssqs.NewFromConfig(awsCfg)

	var queueURL string
	if cfg.BootstrapLocal {
		if err := dynamodb.EnsureTable(ctx, ddb, cfg.Table); err != nil {
			return err
		}
		queueURL, err = sqs.EnsureQueue(ctx, sqsClient, cfg.QueueName)
	} else {
		queueURL, err = sqs.ResolveURL(ctx, sqsClient, cfg.QueueName)
	}
	if err != nil {
		return err
	}

	deliver := &app.DeliverOTP{
		Store:   dynamodb.NewStore(ddb, cfg.Table),
		Senders: fakesender.All(log),
		Clock:   system.Clock{},
		Log:     log,
	}
	queue := sqs.NewQueue(sqsClient, queueURL, log)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	httpServer := &http.Server{Addr: cfg.WorkerHTTPAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	errc := make(chan error, 2)
	go func() { errc <- httpServer.ListenAndServe() }()
	go func() { errc <- queue.Consume(ctx, deliver.Handle) }()
	log.Info("worker started", "queue", cfg.QueueName, "http_addr", cfg.WorkerHTTPAddr)

	// Consume returns nil once ctx is cancelled and in-flight messages are
	// done; an HTTP server error ends the worker too.
	err = <-errc
	stop()
	log.Info("worker shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if shutdownErr := httpServer.Shutdown(shutdownCtx); shutdownErr != nil && !errors.Is(shutdownErr, http.ErrServerClosed) {
		log.Warn("http shutdown", "error", shutdownErr)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
