package ai_service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
)

func TestComputeStatsError(t *testing.T) {
	ctx := t.Context()
	canceledContext, cancel := context.WithCancel(ctx)
	cancel()
	expiredContext, cancelDeadline := context.WithDeadline(ctx, time.Time{})
	defer cancelDeadline()
	driverError := errors.New("connection closed")

	for _, test := range []struct {
		name         string
		ctx          context.Context
		err          error
		expectedCode codes.Code
	}{
		{"canceled request with driver error", canceledContext, driverError, codes.Canceled},
		{"expired request with driver error", expiredContext, driverError, codes.DeadlineExceeded},
		{"expired request with canceled query", expiredContext, context.Canceled, codes.DeadlineExceeded},
		{"wrapped cancellation", ctx, fmt.Errorf("computing message price stats: %w", context.Canceled), codes.Canceled},
		{"wrapped deadline", ctx, fmt.Errorf("computing chat stats: %w", context.DeadlineExceeded), codes.DeadlineExceeded},
		{"status error", ctx, status.Errorf(codes.Canceled, "query canceled").Err(), codes.Canceled},
		{"driver failure", ctx, driverError, codes.Internal},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := computeStatsError(test.ctx, test.err)
			require.True(t, status.HasCode(err, test.expectedCode), "expected %s, got %v", test.expectedCode, err)
			if test.expectedCode == codes.Internal {
				require.ErrorContains(t, err, "computing stats: connection closed")
			}
		})
	}
}
