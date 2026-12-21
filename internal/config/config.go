// Package config loads the runtime configuration from environment variables.
package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
)

// Config is the configuration shared by the binaries.
type Config struct {
	// HashKey is the secret used to HMAC codes. Only the API needs it.
	HashKey        []byte
	Table          string
	QueueName      string
	BootstrapLocal bool
	GRPCAddr       string
	HTTPAddr       string
	WorkerHTTPAddr string
	LogLevel       slog.Level
}

const minHashKeyBytes = 32

// Load reads the configuration using getenv (os.Getenv in production).
func Load(getenv func(string) string) (Config, error) {
	get := func(name, fallback string) string {
		if v := getenv(name); v != "" {
			return v
		}
		return fallback
	}
	cfg := Config{
		Table:          get("DYNAMODB_TABLE", "relay"),
		QueueName:      get("SQS_QUEUE_NAME", "relay-deliveries"),
		GRPCAddr:       get("GRPC_ADDR", ":9090"),
		HTTPAddr:       get("HTTP_ADDR", ":8080"),
		WorkerHTTPAddr: get("WORKER_HTTP_ADDR", ":8081"),
	}

	var err error
	if cfg.BootstrapLocal, err = strconv.ParseBool(get("BOOTSTRAP_LOCAL", "false")); err != nil {
		return Config{}, fmt.Errorf("BOOTSTRAP_LOCAL: %w", err)
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(get("LOG_LEVEL", "info"))); err != nil {
		return Config{}, fmt.Errorf("LOG_LEVEL: %w", err)
	}
	if raw := getenv("OTP_HASH_KEY"); raw != "" {
		if cfg.HashKey, err = hex.DecodeString(raw); err != nil {
			return Config{}, errors.New("OTP_HASH_KEY must be hex encoded")
		}
		if len(cfg.HashKey) < minHashKeyBytes {
			return Config{}, fmt.Errorf("OTP_HASH_KEY must be at least %d bytes", minHashKeyBytes)
		}
	}
	return cfg, nil
}

// RequireHashKey fails when the hash key is not configured.
func (c Config) RequireHashKey() error {
	if len(c.HashKey) == 0 {
		return errors.New("OTP_HASH_KEY is required")
	}
	return nil
}

// NewLogger returns the structured JSON logger of a service.
func NewLogger(service string, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})).With("service", service)
}
