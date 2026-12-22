// Package probe implements the `healthcheck` sub-command of the binaries.
// The runtime image has no shell and no HTTP client, so the container
// health check runs the binary itself.
package probe

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"
)

// Requested reports whether the process was started as `<binary> healthcheck`.
func Requested(args []string) bool {
	return len(args) > 1 && args[1] == "healthcheck"
}

// Run calls GET /healthz on the local listener at addr (":8080" or
// "host:8080") and fails unless it answers 200.
func Run(ctx context.Context, addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("health probe: %w", err)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "localhost"
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/healthz", nil)
	if err != nil {
		return fmt.Errorf("health probe: %w", err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("health probe: %w", err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("health probe: HTTP %d", res.StatusCode)
	}
	return nil
}
