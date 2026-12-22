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

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	relayv1 "relay/api/gen/relay/v1"
	"relay/internal/adapters/dynamodb"
	"relay/internal/adapters/fraud"
	grpcadapter "relay/internal/adapters/grpc"
	"relay/internal/adapters/oidc"
	"relay/internal/adapters/prommetrics"
	"relay/internal/adapters/system"
	"relay/internal/app"
	"relay/internal/config"
	"relay/internal/probe"
	"relay/internal/resilience"
	"relay/internal/wire"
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
	if probe.Requested(os.Args) {
		return probe.Run(context.Background(), cfg.HTTPAddr)
	}
	if err := cfg.RequireHashKey(); err != nil {
		return err
	}
	if err := cfg.RequireAuth(); err != nil {
		return err
	}
	log := config.NewLogger("api", cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, ddb, err := wire.Store(ctx, cfg)
	if err != nil {
		return err
	}
	queue, closeQueue, err := wire.Queue(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer closeQueue()

	clock := system.Clock{}
	metrics := prommetrics.New()

	// Fraud scoring: heuristics by default; a Claude model gives a second
	// opinion on suspicious requests only when an API key is configured.
	heuristic := fraud.NewHeuristic(fraud.Config{
		RiskyPrefixes:      cfg.FraudRiskyPrefixes,
		Window:             cfg.FraudWindow,
		SequentialDistance: int64(cfg.FraudSequentialDistance),
		SequentialMin:      cfg.FraudSequentialMin,
		VolumeMax:          cfg.FraudVolumeMax,
		ChallengeAt:        cfg.FraudChallengeScore,
		BlockAt:            cfg.FraudBlockScore,
	})
	var scorer app.FraudScorer = heuristic
	fraudScorer := fraud.ScorerHeuristic
	if cfg.AnthropicKeySet {
		scorer = fraud.NewLLM(heuristic, cfg.FraudLLMModel, cfg.FraudLLMTimeout, log)
		fraudScorer = fraud.ScorerLLM + " (" + cfg.FraudLLMModel + ") with heuristic fallback"
	}
	server := grpcadapter.NewServer(
		&app.SendOTP{
			Store:      store,
			Queue:      queue,
			Limiter:    dynamodb.NewRateLimiter(ddb, cfg.Table, clock.Now),
			Fraud:      scorer,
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

	// Both entry points authenticate: gRPC through an interceptor, REST
	// through a middleware (the gateway calls the service in process).
	var grpcOptions []grpc.ServerOption
	authenticate := func(next http.Handler) http.Handler { return next }
	if cfg.AuthDisabled {
		log.Warn("authentication is DISABLED: client ids are taken from the request body")
	} else {
		verifier := oidc.NewVerifier(context.WithoutCancel(ctx), cfg.OIDCIssuer, cfg.OIDCJWKSURL, cfg.OIDCAudience, log)
		grpcOptions = append(grpcOptions, grpc.UnaryInterceptor(verifier.UnaryInterceptor()))
		authenticate = verifier.Middleware
	}

	grpcServer := grpc.NewServer(grpcOptions...)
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
	mux.Handle("/", authenticate(gateway))
	httpServer := &http.Server{Addr: cfg.HTTPAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}

	errc := make(chan error, 2)
	go func() { errc <- grpcServer.Serve(lis) }()
	go func() { errc <- httpServer.ListenAndServe() }()
	log.Info("api started", "grpc_addr", cfg.GRPCAddr, "http_addr", cfg.HTTPAddr, "queue_backend", cfg.QueueBackend,
		"auth", !cfg.AuthDisabled, "oidc_issuer", cfg.OIDCIssuer, "fraud_scorer", fraudScorer)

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
