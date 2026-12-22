package probe

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequested(t *testing.T) {
	if !Requested([]string{"api", "healthcheck"}) || Requested([]string{"api"}) || Requested([]string{"api", "serve"}) {
		t.Fatal("only `<binary> healthcheck` is a probe")
	}
}

func TestRun(t *testing.T) {
	status := http.StatusOK
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		w.WriteHeader(status)
	}))
	addr := strings.TrimPrefix(srv.URL, "http://")
	port := addr[strings.LastIndex(addr, ":"):] // ":12345", as in HTTP_ADDR

	if err := Run(context.Background(), port); err != nil || path != "/healthz" {
		t.Fatalf("healthy server: err = %v, path = %q", err, path)
	}
	if err := Run(context.Background(), addr); err != nil {
		t.Fatalf("host:port form: %v", err)
	}
	status = http.StatusServiceUnavailable
	if err := Run(context.Background(), port); err == nil {
		t.Fatal("a 503 must fail the probe")
	}
	srv.Close()
	if err := Run(context.Background(), port); err == nil {
		t.Fatal("a closed port must fail the probe")
	}
	if err := Run(context.Background(), "not-an-address"); err == nil {
		t.Fatal("a malformed address must fail the probe")
	}
}
