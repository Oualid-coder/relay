package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Table != "relay" || cfg.QueueName != "relay-deliveries" || cfg.GRPCAddr != ":9090" ||
		cfg.HTTPAddr != ":8080" || cfg.WorkerHTTPAddr != ":8081" || cfg.BootstrapLocal || cfg.LogLevel != slog.LevelInfo {
		t.Errorf("defaults = %+v", cfg)
	}
	if err := cfg.RequireHashKey(); err == nil {
		t.Error("missing hash key must be reported")
	}
	if cfg.SendMaxAttempts != 3 || cfg.SendBackoffBase != 100*time.Millisecond || cfg.SendBackoffMax != 2*time.Second ||
		cfg.SendTimeout != 2*time.Second || cfg.BreakerFailureThreshold != 5 || cfg.BreakerCooldown != 10*time.Second ||
		cfg.ShutdownGrace != 10*time.Second {
		t.Errorf("resilience defaults = %+v", cfg)
	}
	if cfg.QueueBackend != BackendSQS || cfg.PubSubProject != "relay-local" || cfg.PubSubTopic != "relay-deliveries" || cfg.PubSubSubscription != "relay-deliveries-worker" {
		t.Errorf("queue defaults = %+v", cfg)
	}
	if cfg.ClientRateBurst != 60 || cfg.ClientRatePerSecond != 5 || cfg.PhoneRateBurst != 3 || cfg.PhoneRatePerSecond != 0.05 {
		t.Errorf("rate limit defaults = %+v", cfg)
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"DYNAMODB_TABLE":  "t",
		"SQS_QUEUE_NAME":  "q",
		"BOOTSTRAP_LOCAL": "true",
		"LOG_LEVEL":       "debug",
		"OTP_HASH_KEY":    strings.Repeat("ab", 32),

		"QUEUE_BACKEND":               "pubsub",
		"SEND_MAX_ATTEMPTS":           "5",
		"SEND_BACKOFF_BASE":           "10ms",
		"BREAKER_COOLDOWN":            "3s",
		"RATE_LIMIT_PHONE_PER_SECOND": "0.5",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Table != "t" || cfg.QueueName != "q" || !cfg.BootstrapLocal || cfg.LogLevel != slog.LevelDebug || len(cfg.HashKey) != 32 {
		t.Errorf("cfg = %+v", cfg)
	}
	if err := cfg.RequireHashKey(); err != nil {
		t.Error(err)
	}
	if cfg.QueueBackend != BackendPubSub {
		t.Errorf("backend = %q", cfg.QueueBackend)
	}
	if cfg.SendMaxAttempts != 5 || cfg.SendBackoffBase != 10*time.Millisecond || cfg.BreakerCooldown != 3*time.Second || cfg.PhoneRatePerSecond != 0.5 {
		t.Errorf("cfg = %+v", cfg)
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	bad := []map[string]string{
		{"OTP_HASH_KEY": "not-hex"},
		{"OTP_HASH_KEY": "abcd"}, // too short
		{"BOOTSTRAP_LOCAL": "maybe"},
		{"LOG_LEVEL": "loud"},
		{"QUEUE_BACKEND": "kafka"},
		{"SEND_MAX_ATTEMPTS": "0"},
		{"SEND_MAX_ATTEMPTS": "three"},
		{"SEND_BACKOFF_BASE": "5s", "SEND_BACKOFF_MAX": "1s"},
		{"SEND_TIMEOUT": "soon"},
		{"BREAKER_COOLDOWN": "0s"},
		{"RATE_LIMIT_CLIENT_BURST": "0"},
		{"RATE_LIMIT_PHONE_PER_SECOND": "-1"},
		{"SHUTDOWN_GRACE": "0s"},
	}
	for _, m := range bad {
		if _, err := Load(env(m)); err == nil {
			t.Errorf("Load(%v) must fail", m)
		}
	}
}

func TestAuthConfiguration(t *testing.T) {
	env := func(values map[string]string) func(string) string {
		return func(name string) string { return values[name] }
	}

	// Neither configured nor disabled: the API must refuse to start.
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RequireAuth() == nil {
		t.Error("an API without OIDC_ISSUER and without AUTH_DISABLED must not start")
	}

	cfg, _ = Load(env(map[string]string{"AUTH_DISABLED": "true"}))
	if err := cfg.RequireAuth(); err != nil {
		t.Errorf("explicitly disabled: %v", err)
	}

	cfg, _ = Load(env(map[string]string{"OIDC_ISSUER": "https://idp.test/realms/relay/"}))
	if err := cfg.RequireAuth(); err != nil {
		t.Errorf("configured: %v", err)
	}
	if cfg.OIDCJWKSURL != "https://idp.test/realms/relay/protocol/openid-connect/certs" || cfg.OIDCAudience != "relay-api" {
		t.Errorf("defaults: jwks = %q, audience = %q", cfg.OIDCJWKSURL, cfg.OIDCAudience)
	}

	cfg, _ = Load(env(map[string]string{"OIDC_ISSUER": "https://idp.test/realms/relay", "OIDC_JWKS_URL": "http://keycloak:8080/certs"}))
	if cfg.OIDCJWKSURL != "http://keycloak:8080/certs" {
		t.Errorf("explicit jwks url ignored: %q", cfg.OIDCJWKSURL)
	}
}

func TestFraudConfiguration(t *testing.T) {
	env := func(values map[string]string) func(string) string {
		return func(name string) string { return values[name] }
	}
	cfg, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.FraudRiskyPrefixes) != 4 || cfg.FraudChallengeScore != 0.5 || cfg.FraudBlockScore != 0.8 || cfg.AnthropicKeySet {
		t.Errorf("defaults: %+v", cfg)
	}

	cfg, err = Load(env(map[string]string{"FRAUD_RISKY_PREFIXES": " +4470, +3389 ,", "FRAUD_BLOCK_SCORE": "0.6", "ANTHROPIC_API_KEY": "placeholder"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.FraudRiskyPrefixes) != 2 || cfg.FraudRiskyPrefixes[1] != "+3389" || cfg.FraudBlockScore != 0.6 || !cfg.AnthropicKeySet {
		t.Errorf("overrides: %+v", cfg)
	}

	cfg, _ = Load(env(map[string]string{"FRAUD_RISKY_PREFIXES": "none"}))
	if len(cfg.FraudRiskyPrefixes) != 0 {
		t.Errorf("none: %v", cfg.FraudRiskyPrefixes)
	}

	// A block threshold below the challenge threshold makes no sense.
	if _, err := Load(env(map[string]string{"FRAUD_CHALLENGE_SCORE": "0.9", "FRAUD_BLOCK_SCORE": "0.5"})); err == nil {
		t.Error("inconsistent thresholds must be rejected")
	}
}
