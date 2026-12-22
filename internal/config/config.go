// Package config loads the runtime configuration from environment variables.
package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the configuration shared by the binaries.
type Config struct {
	// HashKey is the secret used to HMAC codes. Only the API needs it.
	HashKey   []byte
	Table     string
	QueueName string
	// QueueBackend selects the MessageQueue adapter: BackendSQS or
	// BackendPubSub.
	QueueBackend       string
	PubSubProject      string
	PubSubTopic        string
	PubSubSubscription string
	BootstrapLocal     bool
	GRPCAddr           string
	HTTPAddr           string
	WorkerHTTPAddr     string
	LogLevel           slog.Level
	// ShutdownGrace is how long in-flight work may take after a stop signal.
	ShutdownGrace time.Duration

	// Delivery resilience (worker).
	SendMaxAttempts         int
	SendBackoffBase         time.Duration
	SendBackoffMax          time.Duration
	SendTimeout             time.Duration
	BreakerFailureThreshold int
	BreakerCooldown         time.Duration

	// Authentication (API): JWT access tokens from an OIDC provider.
	AuthDisabled bool
	OIDCIssuer   string
	OIDCJWKSURL  string
	OIDCAudience string

	// Fraud detection (API). The model-backed scorer is used only when
	// AnthropicKeySet is true.
	FraudRiskyPrefixes      []string
	FraudWindow             time.Duration
	FraudSequentialDistance int
	FraudSequentialMin      int
	FraudVolumeMax          int
	FraudChallengeScore     float64
	FraudBlockScore         float64
	FraudLLMModel           string
	FraudLLMTimeout         time.Duration
	AnthropicKeySet         bool

	// Rate limits (API): token buckets per client id and per phone number.
	ClientRateBurst     int
	ClientRatePerSecond float64
	PhoneRateBurst      int
	PhoneRatePerSecond  float64
}

// Queue backends.
const (
	BackendSQS    = "sqs"
	BackendPubSub = "pubsub"
)

const minHashKeyBytes = 32

// Load reads the configuration using getenv (os.Getenv in production).
func Load(getenv func(string) string) (Config, error) {
	l := loader{getenv: getenv}
	cfg := Config{
		Table:        l.str("DYNAMODB_TABLE", "relay"),
		QueueName:    l.str("SQS_QUEUE_NAME", "relay-deliveries"),
		QueueBackend: l.str("QUEUE_BACKEND", BackendSQS),

		PubSubProject:      l.str("PUBSUB_PROJECT", "relay-local"),
		PubSubTopic:        l.str("PUBSUB_TOPIC", "relay-deliveries"),
		PubSubSubscription: l.str("PUBSUB_SUBSCRIPTION", "relay-deliveries-worker"),

		BootstrapLocal: l.boolean("BOOTSTRAP_LOCAL", false),
		GRPCAddr:       l.str("GRPC_ADDR", ":9090"),
		HTTPAddr:       l.str("HTTP_ADDR", ":8080"),
		WorkerHTTPAddr: l.str("WORKER_HTTP_ADDR", ":8081"),
		ShutdownGrace:  l.duration("SHUTDOWN_GRACE", 10*time.Second),

		SendMaxAttempts:         l.integer("SEND_MAX_ATTEMPTS", 3),
		SendBackoffBase:         l.duration("SEND_BACKOFF_BASE", 100*time.Millisecond),
		SendBackoffMax:          l.duration("SEND_BACKOFF_MAX", 2*time.Second),
		SendTimeout:             l.duration("SEND_TIMEOUT", 2*time.Second),
		BreakerFailureThreshold: l.integer("BREAKER_FAILURE_THRESHOLD", 5),
		BreakerCooldown:         l.duration("BREAKER_COOLDOWN", 10*time.Second),

		AuthDisabled: l.boolean("AUTH_DISABLED", false),
		OIDCIssuer:   l.str("OIDC_ISSUER", ""),
		OIDCJWKSURL:  l.str("OIDC_JWKS_URL", ""),
		OIDCAudience: l.str("OIDC_AUDIENCE", "relay-api"),

		FraudRiskyPrefixes:      l.list("FRAUD_RISKY_PREFIXES", []string{"+881", "+882", "+883", "+979"}),
		FraudWindow:             l.duration("FRAUD_WINDOW", 10*time.Minute),
		FraudSequentialDistance: l.integer("FRAUD_SEQUENTIAL_DISTANCE", 100),
		FraudSequentialMin:      l.integer("FRAUD_SEQUENTIAL_MIN", 3),
		FraudVolumeMax:          l.integer("FRAUD_VOLUME_MAX", 1000),
		FraudChallengeScore:     l.float("FRAUD_CHALLENGE_SCORE", 0.5),
		FraudBlockScore:         l.float("FRAUD_BLOCK_SCORE", 0.8),
		FraudLLMModel:           l.str("FRAUD_LLM_MODEL", "claude-opus-5-6"),
		FraudLLMTimeout:         l.duration("FRAUD_LLM_TIMEOUT", 3*time.Second),
		AnthropicKeySet:         getenv("ANTHROPIC_API_KEY") != "",

		ClientRateBurst:     l.integer("RATE_LIMIT_CLIENT_BURST", 60),
		ClientRatePerSecond: l.float("RATE_LIMIT_CLIENT_PER_SECOND", 5),
		PhoneRateBurst:      l.integer("RATE_LIMIT_PHONE_BURST", 3),
		PhoneRatePerSecond:  l.float("RATE_LIMIT_PHONE_PER_SECOND", 0.05),
	}
	if cfg.OIDCJWKSURL == "" && cfg.OIDCIssuer != "" {
		// Keycloak's layout, which is also where discovery would point.
		cfg.OIDCJWKSURL = strings.TrimSuffix(cfg.OIDCIssuer, "/") + "/protocol/openid-connect/certs"
	}
	if cfg.QueueBackend != BackendSQS && cfg.QueueBackend != BackendPubSub {
		l.fail("QUEUE_BACKEND", fmt.Errorf("must be %q or %q", BackendSQS, BackendPubSub))
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(l.str("LOG_LEVEL", "info"))); err != nil {
		l.fail("LOG_LEVEL", err)
	}
	if raw := getenv("OTP_HASH_KEY"); raw != "" {
		key, err := hex.DecodeString(raw)
		switch {
		case err != nil:
			l.fail("OTP_HASH_KEY", errors.New("must be hex encoded"))
		case len(key) < minHashKeyBytes:
			l.fail("OTP_HASH_KEY", fmt.Errorf("must be at least %d bytes", minHashKeyBytes))
		}
		cfg.HashKey = key
	}

	for name, positive := range map[string]bool{
		"SEND_MAX_ATTEMPTS":            cfg.SendMaxAttempts >= 1,
		"SEND_BACKOFF_BASE":            cfg.SendBackoffBase > 0,
		"SEND_BACKOFF_MAX":             cfg.SendBackoffMax >= cfg.SendBackoffBase,
		"SEND_TIMEOUT":                 cfg.SendTimeout > 0,
		"BREAKER_FAILURE_THRESHOLD":    cfg.BreakerFailureThreshold >= 1,
		"BREAKER_COOLDOWN":             cfg.BreakerCooldown > 0,
		"SHUTDOWN_GRACE":               cfg.ShutdownGrace > 0,
		"FRAUD_WINDOW":                 cfg.FraudWindow > 0,
		"FRAUD_SEQUENTIAL_DISTANCE":    cfg.FraudSequentialDistance >= 1,
		"FRAUD_SEQUENTIAL_MIN":         cfg.FraudSequentialMin >= 1,
		"FRAUD_VOLUME_MAX":             cfg.FraudVolumeMax >= 1,
		"FRAUD_CHALLENGE_SCORE":        cfg.FraudChallengeScore > 0 && cfg.FraudChallengeScore <= 1,
		"FRAUD_BLOCK_SCORE":            cfg.FraudBlockScore >= cfg.FraudChallengeScore && cfg.FraudBlockScore <= 1,
		"FRAUD_LLM_TIMEOUT":            cfg.FraudLLMTimeout > 0,
		"RATE_LIMIT_CLIENT_BURST":      cfg.ClientRateBurst >= 1,
		"RATE_LIMIT_CLIENT_PER_SECOND": cfg.ClientRatePerSecond > 0,
		"RATE_LIMIT_PHONE_BURST":       cfg.PhoneRateBurst >= 1,
		"RATE_LIMIT_PHONE_PER_SECOND":  cfg.PhoneRatePerSecond > 0,
	} {
		if !positive {
			l.fail(name, errors.New("out of range"))
		}
	}
	if l.err != nil {
		return Config{}, l.err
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

// RequireAuth fails when authentication is neither configured nor
// explicitly disabled: the API never runs open by accident.
func (c Config) RequireAuth() error {
	if !c.AuthDisabled && c.OIDCIssuer == "" {
		return errors.New("OIDC_ISSUER is required (or set AUTH_DISABLED=true for local development)")
	}
	return nil
}

// NewLogger returns the structured JSON logger of a service.
func NewLogger(service string, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})).With("service", service)
}

// loader reads typed variables and remembers the first error.
type loader struct {
	getenv func(string) string
	err    error
}

func (l *loader) fail(name string, err error) {
	if l.err == nil {
		l.err = fmt.Errorf("%s: %w", name, err)
	}
}

func (l *loader) str(name, fallback string) string {
	if v := l.getenv(name); v != "" {
		return v
	}
	return fallback
}

// list reads a comma-separated list. "none" means an empty list.
func (l *loader) list(name string, fallback []string) []string {
	v := l.getenv(name)
	if v == "" {
		return fallback
	}
	if v == "none" {
		return nil
	}
	var out []string
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

func (l *loader) boolean(name string, fallback bool) bool {
	v := l.getenv(name)
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		l.fail(name, err)
	}
	return b
}

func (l *loader) integer(name string, fallback int) int {
	v := l.getenv(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		l.fail(name, err)
	}
	return n
}

func (l *loader) float(name string, fallback float64) float64 {
	v := l.getenv(name)
	if v == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		l.fail(name, err)
	}
	return f
}

func (l *loader) duration(name string, fallback time.Duration) time.Duration {
	v := l.getenv(name)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		l.fail(name, err)
	}
	return d
}
