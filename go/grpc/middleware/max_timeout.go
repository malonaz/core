package middleware

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
)

var errMaxTimeout = errors.New("server max timeout exceeded")

// UnaryServerMaxTimeout cancels a call that has run for maxTimeout, whatever its caller's deadline. It sets no
// deadline of its own: the handler's outgoing calls would take it for the caller's and lose their default timeout.
func UnaryServerMaxTimeout(maxTimeout time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		timer := time.AfterFunc(maxTimeout, func() { cancel(errMaxTimeout) })
		defer timer.Stop()
		response, err := handler(ctx, req)
		if err != nil && errors.Is(context.Cause(ctx), errMaxTimeout) {
			return nil, status.Errorf(codes.DeadlineExceeded, "%s ran for the server's max timeout of %s: %v", info.FullMethod, maxTimeout, err).Err()
		}
		return response, err
	}
}
