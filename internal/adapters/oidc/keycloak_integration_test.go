//go:build integration

package oidc

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
)

// TestRealKeycloakToken gets a client_credentials token from the local
// Keycloak (docker compose) and validates it with the production verifier.
func TestRealKeycloakToken(t *testing.T) {
	secret := os.Getenv("TEST_SECRET_TENANT_ALPHA")
	if secret == "" {
		t.Skip("TEST_SECRET_TENANT_ALPHA is not set: run through `make test-integration`")
	}
	issuer := os.Getenv("OIDC_ISSUER")
	if issuer == "" {
		issuer = "http://localhost:8740/realms/relay"
	}

	form := url.Values{"grant_type": {"client_credentials"}, "client_id": {"tenant-alpha"}, "client_secret": {secret}}
	res, err := http.Post(issuer+"/protocol/openid-connect/token", "application/x-www-form-urlencoded", strings.NewReader(form.Encode())) //nolint:gosec,noctx // test-only URL of the local Keycloak
	if err != nil {
		t.Fatalf("keycloak not reachable? run `make up` first: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	var out struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil || out.AccessToken == "" {
		t.Fatalf("no token: HTTP %d, %v", res.StatusCode, err)
	}

	ctx := context.Background()
	log := slog.New(slog.DiscardHandler)
	jwks := issuer + "/protocol/openid-connect/certs"

	clientID, err := NewVerifier(ctx, issuer, jwks, "relay-api", log).ClientID(ctx, out.AccessToken)
	if err != nil || clientID != "tenant-alpha" {
		t.Fatalf("client = %q, err = %v; want tenant-alpha", clientID, err)
	}
	if _, err := NewVerifier(ctx, issuer, jwks, "another-api", log).ClientID(ctx, out.AccessToken); err == nil {
		t.Error("a token for relay-api must be rejected by a verifier expecting another audience")
	}
	// A wrong client secret gets no token at all.
	form.Set("client_secret", "wrong")
	bad, err := http.Post(issuer+"/protocol/openid-connect/token", "application/x-www-form-urlencoded", strings.NewReader(form.Encode())) //nolint:gosec,noctx // test-only URL of the local Keycloak
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bad.Body.Close() }()
	if bad.StatusCode != http.StatusUnauthorized {
		t.Errorf("wrong secret: HTTP %d, want 401", bad.StatusCode)
	}
}
