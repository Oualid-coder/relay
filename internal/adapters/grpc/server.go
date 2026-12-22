// Package grpc is the inbound adapter exposing the use cases as the
// relay.v1.OTPService gRPC service (also served over REST by the gateway).
package grpc

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	relayv1 "relay/api/gen/relay/v1"
	"relay/internal/app"
	"relay/internal/domain"
)

// SendUseCase is the part of app.SendOTP the server needs.
type SendUseCase interface {
	Execute(ctx context.Context, in app.SendOTPInput) (string, error)
}

// VerifyUseCase is the part of app.VerifyOTP the server needs.
type VerifyUseCase interface {
	Execute(ctx context.Context, requestID, code string) (app.VerifyResult, error)
}

// Server implements relayv1.OTPServiceServer.
type Server struct {
	relayv1.UnimplementedOTPServiceServer
	send   SendUseCase
	verify VerifyUseCase
	log    *slog.Logger
}

// NewServer wires the use cases into a gRPC server implementation.
func NewServer(send SendUseCase, verify VerifyUseCase, log *slog.Logger) *Server {
	return &Server{send: send, verify: verify, log: log}
}

var channels = map[relayv1.Channel]domain.Channel{
	relayv1.Channel_CHANNEL_UNSPECIFIED: domain.ChannelSMS,
	relayv1.Channel_CHANNEL_SMS:         domain.ChannelSMS,
	relayv1.Channel_CHANNEL_WHATSAPP:    domain.ChannelWhatsApp,
	relayv1.Channel_CHANNEL_EMAIL:       domain.ChannelEmail,
}

var verifyResults = map[app.VerifyResult]relayv1.VerifyResult{
	app.VerifyOK:              relayv1.VerifyResult_VERIFY_RESULT_OK,
	app.VerifyExpired:         relayv1.VerifyResult_VERIFY_RESULT_EXPIRED,
	app.VerifyInvalid:         relayv1.VerifyResult_VERIFY_RESULT_INVALID,
	app.VerifyTooManyAttempts: relayv1.VerifyResult_VERIFY_RESULT_TOO_MANY_ATTEMPTS,
}

// SendOTP implements relayv1.OTPServiceServer.
func (s *Server) SendOTP(ctx context.Context, req *relayv1.SendOTPRequest) (*relayv1.SendOTPResponse, error) {
	channel, ok := channels[req.GetChannelPreference()]
	if !ok {
		return nil, status.Error(codes.InvalidArgument, domain.ErrInvalidChannel.Error())
	}
	// With authentication on, the client is the one the token was issued
	// to: a caller cannot spend the rate limit of another client by naming
	// it in the request body.
	clientID := req.GetClientId()
	if authenticated, ok := app.ClientIDFrom(ctx); ok {
		clientID = authenticated
	}
	requestID, err := s.send.Execute(ctx, app.SendOTPInput{
		Phone:    req.GetPhone(),
		Channel:  channel,
		ClientID: clientID,
	})
	if err != nil {
		return nil, s.toStatus(ctx, "SendOTP", err)
	}
	return &relayv1.SendOTPResponse{RequestId: requestID}, nil
}

// VerifyOTP implements relayv1.OTPServiceServer.
func (s *Server) VerifyOTP(ctx context.Context, req *relayv1.VerifyOTPRequest) (*relayv1.VerifyOTPResponse, error) {
	if req.GetRequestId() == "" {
		return nil, status.Error(codes.InvalidArgument, "request_id is required")
	}
	result, err := s.verify.Execute(ctx, req.GetRequestId(), req.GetCode())
	if err != nil {
		return nil, s.toStatus(ctx, "VerifyOTP", err)
	}
	return &relayv1.VerifyOTPResponse{Result: verifyResults[result]}, nil
}

// toStatus maps validation errors to InvalidArgument and hides the details
// of everything else behind Internal.
func (s *Server) toStatus(ctx context.Context, method string, err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalidPhone),
		errors.Is(err, domain.ErrInvalidChannel),
		errors.Is(err, domain.ErrInvalidClientID):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrFraudBlocked):
		// HTTP 403. The reasons stay in the logs: they would help an
		// attacker tune his traffic.
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, domain.ErrChallengeRequired):
		// HTTP 400 FAILED_PRECONDITION: the client must prove a human is
		// there (CAPTCHA or similar) before asking again.
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, domain.ErrRateLimited):
		// The gateway translates ResourceExhausted to HTTP 429.
		return status.Error(codes.ResourceExhausted, err.Error())
	}
	s.log.ErrorContext(ctx, "request failed", "method", method, "error", err)
	return status.Error(codes.Internal, "internal error")
}
