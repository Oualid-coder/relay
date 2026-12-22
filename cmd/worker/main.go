// Command worker consumes delivery messages and sends the codes.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"relay/internal/adapters/fakesender"
	"relay/internal/adapters/prommetrics"
	"relay/internal/app"
	"relay/internal/config"
	"relay/internal/probe"
	"relay/internal/wire"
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
	if probe.Requested(os.Args) {
		return probe.Run(context.Background(), cfg.WorkerHTTPAddr)
	}
	log := config.NewLogger("worker", cfg.LogLevel)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, _, err := wire.Store(ctx, cfg)
	if err != nil {
		return err
	}
	queue, closeQueue, err := wire.Queue(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer closeQueue()

	fakes, err := fakesender.NewSet(os.Getenv, log)
	if err != nil {
		return err
	}
	senders := make([]app.ChannelSender, 0, len(fakes))
	for _, sender := range fakes {
		senders = append(senders, sender)
	}
	metrics := prommetrics.New()
	deliver := wire.Deliverer(cfg, store, senders, metrics, log)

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
	log.Info("worker started", "queue_backend", cfg.QueueBackend, "http_addr", cfg.WorkerHTTPAddr)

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
