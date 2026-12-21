// Package oidc authenticates API callers with OAuth 2.0 access tokens (JWT)
// issued by an OpenID Connect provider such as Keycloak. It offers the same
// check as a gRPC interceptor and as an HTTP middleware, because the REST
// gateway calls the service in process, without going through gRPC.
package oidc

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	gooidc "github.com/coreos/go-oidc/v3/oidc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"relay/internal/app"
)

// Verifier validates bearer tokens and extracts the client they were issued
// to.
type Verifier struct {
	verifier *gooidc.IDTokenVerifier
	log      *slog.Logger
}

// NewVerifier returns a Verifier that accepts tokens signed by a key of the
// JWKS document at jwksURL, issued by issuer for audience, and not expired.
// Keys are fetched lazily, cached, and refreshed when an unknown key id
// shows up (key rotation). ctx bounds the lifetime of those fetches.
func NewVerifier(ctx context.Context, issuer, jwksURL, audience string, log *slog.Logger) *Verifier {
	keys := gooidc.NewRemoteKeySet(ctx, jwksURL)
	return &Verifier{
		verifier: gooidc.NewVerifier(issuer, keys, &gooidc.Config{
			ClientID:             audience,
			SupportedSigningAlgs: []string{gooidc.RS256, gooidc.ES256},
		}),
		log: log,
	}
}

var errNoClient = errors.New("token carries no client id")

// ClientID validates a raw token (signature, issuer, audience, expiry) and
// returns the client it was issued to.
func (v *Verifier) ClientID(ctx context.Context, rawToken string) (string, error) {
	token, err := v.verifier.Verify(ctx, rawToken)
	if err != nil {
		return "", err
	}
	// "azp" (authorized party) is the standard OIDC claim; "client_id" is
	// the one RFC 9068 defines for access tokens. Keycloak sets both.
	var claims struct {
		AuthorizedParty string `json:"azp"`
		ClientID        string `json:"client_id"`
	}
	if err := token.Claims(&claims); err != nil {
		return "", err
	}
	switch {
	case claims.AuthorizedParty != "":
		return claims.AuthorizedParty, nil
	case claims.ClientID != "":
		return claims.ClientID, nil
	}
	return "", errNoClient
}

func bearer(header string) (string, bool) {
	scheme, token, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return "", false
	}
	return token, true
}

// authenticate returns ctx enriched with the client id, or false. The reason
// of a rejection is logged, never returned to the caller.
func (v *Verifier) authenticate(ctx context.Context, header string) (context.Context, bool) {
	raw, ok := bearer(header)
	if !ok {
		v.log.WarnContext(ctx, "unauthenticated request", "reason", "missing bearer token")
		return ctx, false
	}
	clientID, err := v.ClientID(ctx, raw)
	if err != nil {
		v.log.WarnContext(ctx, "unauthenticated request", "reason", err.Error())
		return ctx, false
	}
	return app.WithClientID(ctx, clientID), true
}

// UnaryInterceptor rejects gRPC calls without a valid token, except the
// health service.
func (v *Verifier) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}
		var header string
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if values := md.Get("authorization"); len(values) > 0 {
				header = values[0]
			}
		}
		authed, ok := v.authenticate(ctx, header)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing or invalid access token")
		}
		return handler(authed, req)
	}
}

// Middleware rejects HTTP requests without a valid token with 401.
func (v *Verifier) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authed, ok := v.authenticate(r.Context(), r.Header.Get("Authorization"))
		if !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="relay"`)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":16,"message":"missing or invalid access token"}` + "\n"))
			return
		}
		next.ServeHTTP(w, r.WithContext(authed))
	})
}
