// Command api serves the OTP API over gRPC and REST.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awsdynamodb "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	relayv1 "relay/api/gen/relay/v1"
	"relay/internal/adapters/dynamodb"
	grpcadapter "relay/internal/adapters/grpc"
	"relay/internal/adapters/prommetrics"
	"relay/internal/adapters/sqs"
	"relay/internal/adapters/system"
	"relay/internal/app"
	"relay/internal/config"
	"relay/internal/resilience"
)

func main() {
	if err := run(); err != nil {
		slog.Error("api stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		return err
	}
	if err := cfg.RequireHashKey(); err != nil {
		return err
	}
	log := config.NewLogger("api", cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// The AWS SDK reads region, credentials and the optional
	// AWS_ENDPOINT_URL_* overrides from the environment, so the same binary
	// targets the local emulators or real AWS.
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

	store := dynamodb.NewStore(ddb, cfg.Table)
	clock := system.Clock{}
	metrics := prommetrics.New()
	server := grpcadapter.NewServer(
		&app.SendOTP{
			Store:      store,
			Queue:      sqs.NewQueue(sqsClient, queueURL, cfg.ShutdownGrace, log),
			Limiter:    dynamodb.NewRateLimiter(ddb, cfg.Table, clock.Now),
			ClientRate: resilience.Rate{Burst: cfg.ClientRateBurst, PerSecond: cfg.ClientRatePerSecond},
			PhoneRate:  resilience.Rate{Burst: cfg.PhoneRateBurst, PerSecond: cfg.PhoneRatePerSecond},
			Clock:      clock,
			Codes:      system.CodeGenerator{},
			IDs:        system.IDGenerator{},
			HashKey:    cfg.HashKey,
			Metrics:    metrics,
			Log:        log,
		},
		&app.VerifyOTP{Store: store, Clock: clock, HashKey: cfg.HashKey, Metrics: metrics, Log: log},
		log,
	)

	grpcServer := grpc.NewServer()
	relayv1.RegisterOTPServiceServer(grpcServer, server)
	healthpb.RegisterHealthServer(grpcServer, health.NewServer())

	gateway := runtime.NewServeMux()
	if err := relayv1.RegisterOTPServiceHandlerServer(ctx, gateway, server); err != nil {
		return fmt.Errorf("register gateway: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("GET /metrics", metrics.Handler())
	mux.Handle("/", gateway)
	httpServer := &http.Server{Addr: cfg.HTTPAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}

	errc := make(chan error, 2)
	go func() { errc <- grpcServer.Serve(lis) }()
	go func() { errc <- httpServer.ListenAndServe() }()
	log.Info("api started", "grpc_addr", cfg.GRPCAddr, "http_addr", cfg.HTTPAddr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	// Stop accepting, let in-flight requests finish, and force the stop if
	// they outlast the grace period.
	log.Info("api shutting down", "grace", cfg.ShutdownGrace.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()
	httpErr := httpServer.Shutdown(shutdownCtx)
	select {
	case <-stopped:
	case <-shutdownCtx.Done():
		log.Warn("grace period over: closing remaining gRPC connections")
		grpcServer.Stop()
	}
	if httpErr != nil && !errors.Is(httpErr, http.ErrServerClosed) {
		return fmt.Errorf("http shutdown: %w", httpErr)
	}
	log.Info("api stopped cleanly")
	return nil
}
