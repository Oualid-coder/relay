package app

import "context"

type clientIDKey struct{}

// WithClientID returns a context carrying the authenticated client id. The
// inbound adapters set it after validating the caller's token.
func WithClientID(ctx context.Context, clientID string) context.Context {
	return context.WithValue(ctx, clientIDKey{}, clientID)
}

// ClientIDFrom returns the authenticated client id, if any.
func ClientIDFrom(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(clientIDKey{}).(string)
	return id, ok && id != ""
}
