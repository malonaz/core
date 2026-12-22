package middleware

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
)

func TestUnaryClientTimeout(t *testing.T) {
	for name, test := range map[string]struct {
		method string
		// Zero: the caller's context has no deadline.
		callerTimeout time.Duration
		want          time.Duration
	}{
		"undeclared":                       {libraryservicepb.LibraryService_ListBooks_FullMethodName, 0, defaultTimeout},
		"declared":                         {libraryservicepb.LibraryService_SearchBooks_FullMethodName, 0, 30 * time.Second},
		"longer caller deadline wins":      {libraryservicepb.LibraryService_SearchBooks_FullMethodName, time.Hour, time.Hour},
		"shorter caller deadline wins":     {libraryservicepb.LibraryService_SearchBooks_FullMethodName, time.Second, time.Second},
		"method without a descriptor here": {"/unknown.v1.Service/Method", 0, defaultTimeout},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				if test.callerTimeout > 0 {
					var cancel func()
					ctx, cancel = context.WithTimeout(ctx, test.callerTimeout)
					defer cancel()
				}
				var got time.Duration
				invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
					deadline, _ := ctx.Deadline()
					got = time.Until(deadline)
					return nil
				}
				require.NoError(t, UnaryClientTimeout()(ctx, test.method, nil, nil, nil, invoker))
				require.Equal(t, test.want, got)
			})
		})
	}
}
