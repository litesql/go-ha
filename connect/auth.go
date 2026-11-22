package grpc

import (
	"context"
	"crypto/subtle"
	"errors"
	"strings"

	"connectrpc.com/connect/v2"
)

const tokenHeader = "authorization"

var errInvalidToken = errors.New("invalid authorization token")

// NewAuthInterceptor returns a server-side Connect v2 interceptor that validates
// the Authorization token on incoming unary and streaming RPCs.
func NewAuthInterceptor(token string) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			callInfo, ok := connect.CallInfoForServerContext(ctx)
			if !ok || !validAuthHeader(callInfo.RequestHeader().Get(tokenHeader), token) {
				return connect.NewError(connect.CodeUnauthenticated, errInvalidToken.Error()).WithCause(errInvalidToken)
			}
			return next(ctx, spec, stream)
		}
	}
}

// NewClientAuthInterceptor returns a client-side Connect v2 interceptor that attaches
// the Authorization Bearer token to outgoing unary and streaming RPCs.
func NewClientAuthInterceptor(token string) connect.ClientInterceptor {
	formatted := formatBearerToken(token)
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			callInfo, ok := connect.CallInfoForClientContext(ctx)
			if !ok {
				ctx, callInfo = connect.NewClientContext(ctx)
			}
			callInfo.RequestHeader().Set(tokenHeader, formatted)
			return next(ctx, spec)
		}
	}
}

func formatBearerToken(token string) string {
	if len(token) >= 7 && strings.EqualFold(token[:7], "Bearer ") {
		return token
	}
	return "Bearer " + token
}

func validAuthHeader(headerVal, expectedToken string) bool {
	if equalTokens(headerVal, expectedToken) {
		return true
	}
	if len(headerVal) >= 7 && strings.EqualFold(headerVal[:7], "Bearer ") {
		return equalTokens(headerVal[7:], expectedToken)
	}
	return false
}

func equalTokens(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
