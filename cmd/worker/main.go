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
	"relay/internal/adapters/prommetrics"
	"relay/internal/adapters/sqs"
	"relay/internal/adapters/system"
	"relay/internal/app"
	"relay/internal/config"
	"relay/internal/resilience"
)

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

	fakes, err := fakesender.NewSet(os.Getenv, log)
	if err != nil {
		return err
	}
	senders := make([]app.ChannelSender, 0, len(fakes))
	for _, sender := range fakes {
		senders = append(senders, sender)
	}

	metrics := prommetrics.New()
	clock := system.Clock{}
	deliver := &app.DeliverOTP{
		Store: dynamodb.NewStore(ddb, cfg.Table),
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
	queue := sqs.NewQueue(sqsClient, queueURL, cfg.ShutdownGrace, log)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", metrics.Handler())
	// Fault injection for the fake providers (see fakesender.AdminHandler).
	mux.Handle("/admin/", http.StripPrefix("/admin", fakes.AdminHandler()))
	httpServer := &http.Server{Addr: cfg.WorkerHTTPAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	errc := make(chan error, 2)
	go func() { errc <- httpServer.ListenAndServe() }()
	go func() { errc <- queue.Consume(ctx, deliver.Handle) }()
	log.Info("worker started", "queue", cfg.QueueName, "http_addr", cfg.WorkerHTTPAddr)

	// Consume returns once ctx is cancelled and the in-flight messages are
	// finished or handed back to the queue; an HTTP server error ends the
	// worker too.
	err = <-errc
	stop()
	log.Info("worker shutting down", "grace", cfg.ShutdownGrace.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
	defer cancel()
	if shutdownErr := httpServer.Shutdown(shutdownCtx); shutdownErr != nil && !errors.Is(shutdownErr, http.ErrServerClosed) {
		log.Warn("http shutdown", "error", shutdownErr)
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	log.Info("worker stopped cleanly")
	return nil
}
