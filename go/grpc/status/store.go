package status

import (
	"context"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// StoreError maps an unexpected store failure to a client-safe operation message.
// Pass the request context, not a child that errgroup.Wait has already canceled.
func StoreError(ctx context.Context, err error, operation string) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	// A canceled query can surface as a driver connection failure.
	if contextErr := ctx.Err(); contextErr != nil {
		return FromError(contextErr, operation).Err()
	}
	if code := status.FromContextError(err).Code(); code != codes.Unknown {
		return Errorf(code, "%s", operation).Err()
	}
	slog.DebugContext(ctx, operation, "error", err)
	return Errorf(codes.Internal, "%s", operation).Err()
}
