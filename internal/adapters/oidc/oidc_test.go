package oidc

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"relay/internal/app"
)

const (
	issuer   = "https://idp.test/realms/relay"
	audience = "relay-api"
)

// provider is a local identity provider: an RSA key and the JWKS document
// that publishes it. No network beyond the loopback test server.
type provider struct {
	key  *rsa.PrivateKey
	jwks *httptest.Server
}

func newProvider(t *testing.T) *provider {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	set := jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test-key", Algorithm: "RS256", Use: "sig"}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(set)
	}))
	t.Cleanup(server.Close)
	return &provider{key: key, jwks: server}
}

type tokenOptions struct {
	key      *rsa.PrivateKey
	issuer   string
	audience string
	expiry   time.Time
	azp      string
	clientID string
}

func (p *provider) token(t *testing.T, mutate func(*tokenOptions)) string {
	t.Helper()
	o := tokenOptions{key: p.key, issuer: issuer, audience: audience, expiry: time.Now().Add(5 * time.Minute), azp: "tenant-alpha"}
	if mutate != nil {
		mutate(&o)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: o.key},
		(&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", "test-key"))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := jwt.Signed(signer).
		Claims(jwt.Claims{
			Issuer:   o.issuer,
			Subject:  "service-account",
			Audience: jwt.Audience{o.audience, "account"},
			Expiry:   jwt.NewNumericDate(o.expiry),
			IssuedAt: jwt.NewNumericDate(time.Now().Add(-time.Minute)),
		}).
		Claims(map[string]any{"azp": o.azp, "client_id": o.clientID}).
		Serialize()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func (p *provider) verifier(t *testing.T) *Verifier {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return NewVerifier(ctx, issuer, p.jwks.URL, audience, slog.New(slog.DiscardHandler))
}

func otherKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// cases lists the tokens the API must accept or reject.
func cases(t *testing.T, p *provider) []struct {
	name       string
	header     string
	wantClient string // empty: rejected
} {
	forged := otherKey(t)
	return []struct {
		name       string
		header     string
		wantClient string
	}{
		{"valid token", "Bearer " + p.token(t, nil), "tenant-alpha"},
		{"valid token, lowercase scheme", "bearer " + p.token(t, nil), "tenant-alpha"},
		{"client_id claim only", "Bearer " + p.token(t, func(o *tokenOptions) { o.azp, o.clientID = "", "tenant-bravo" }), "tenant-bravo"},
		{"expired", "Bearer " + p.token(t, func(o *tokenOptions) { o.expiry = time.Now().Add(-time.Minute) }), ""},
		{"wrong audience", "Bearer " + p.token(t, func(o *tokenOptions) { o.audience = "another-api" }), ""},
		{"wrong issuer", "Bearer " + p.token(t, func(o *tokenOptions) { o.issuer = "https://evil.test/realms/relay" }), ""},
		{"invalid signature", "Bearer " + p.token(t, func(o *tokenOptions) { o.key = forged }), ""},
		{"no client claim", "Bearer " + p.token(t, func(o *tokenOptions) { o.azp = "" }), ""},
		{"not a jwt", "Bearer not.a.jwt", ""},
		{"basic auth", "Basic dGVzdDp0ZXN0", ""},
		{"no header", "", ""},
	}
}

func TestUnaryInterceptor(t *testing.T) {
	p := newProvider(t)
	interceptor := p.verifier(t).UnaryInterceptor()
	info := &grpc.UnaryServerInfo{FullMethod: "/relay.v1.OTPService/SendOTP"}

	for _, tc := range cases(t, p) {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.header != "" {
				ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", tc.header))
			}
			var gotClient string
			called := false
			_, err := interceptor(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
				called = true
				gotClient, _ = app.ClientIDFrom(ctx)
				return nil, nil
			})
			if tc.wantClient == "" {
				if status.Code(err) != codes.Unauthenticated || called {
					t.Fatalf("err = %v, handler called = %v; want Unauthenticated and no call", err, called)
				}
				return
			}
			if err != nil || gotClient != tc.wantClient {
				t.Fatalf("client = %q, err = %v; want %q", gotClient, err, tc.wantClient)
			}
		})
	}
}

func TestUnaryInterceptorLetsHealthChecksThrough(t *testing.T) {
	p := newProvider(t)
	called := false
	_, err := p.verifier(t).UnaryInterceptor()(context.Background(), nil,
		&grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"},
		func(context.Context, any) (any, error) { called = true; return nil, nil })
	if err != nil || !called {
		t.Fatalf("health check blocked: err = %v", err)
	}
}

func TestMiddleware(t *testing.T) {
	p := newProvider(t)
	var gotClient string
	handler := p.verifier(t).Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotClient, _ = app.ClientIDFrom(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))

	for _, tc := range cases(t, p) {
		t.Run(tc.name, func(t *testing.T) {
			gotClient = ""
			req := httptest.NewRequest(http.MethodPost, "/v1/otp/send", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if tc.wantClient == "" {
				if rec.Code != http.StatusUnauthorized || gotClient != "" || rec.Header().Get("WWW-Authenticate") == "" {
					t.Fatalf("status = %d, client = %q; want 401 with WWW-Authenticate", rec.Code, gotClient)
				}
				return
			}
			if rec.Code != http.StatusNoContent || gotClient != tc.wantClient {
				t.Fatalf("status = %d, client = %q; want 204 and %q", rec.Code, gotClient, tc.wantClient)
			}
		})
	}
}

func TestUnreachableJWKSRejectsInsteadOfAccepting(t *testing.T) {
	p := newProvider(t)
	raw := p.token(t, nil)
	p.jwks.Close()
	if _, err := p.verifier(t).ClientID(context.Background(), raw); err == nil {
		t.Fatal("a token must be rejected when its signature cannot be checked")
	}
}
