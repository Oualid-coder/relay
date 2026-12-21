package config

import (
	"log/slog"
	"strings"
	"testing"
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
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := Load(env(map[string]string{
		"DYNAMODB_TABLE":  "t",
		"SQS_QUEUE_NAME":  "q",
		"BOOTSTRAP_LOCAL": "true",
		"LOG_LEVEL":       "debug",
		"OTP_HASH_KEY":    strings.Repeat("ab", 32),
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
}

func TestLoadRejectsBadValues(t *testing.T) {
	bad := []map[string]string{
		{"OTP_HASH_KEY": "not-hex"},
		{"OTP_HASH_KEY": "abcd"}, // too short
		{"BOOTSTRAP_LOCAL": "maybe"},
		{"LOG_LEVEL": "loud"},
	}
	for _, m := range bad {
		if _, err := Load(env(m)); err == nil {
			t.Errorf("Load(%v) must fail", m)
		}
	}
}
