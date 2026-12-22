package middleware

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
)

func TestUnaryServerMaxTimeout(t *testing.T) {
	const maxTimeout = 12 * time.Hour
	type outcome struct {
		Response any
		Code     codes.Code
		Elapsed  time.Duration
		// Whether the handler sees a deadline.
		Deadline bool
	}
	for name, test := range map[string]struct {
		// Zero: the caller sets no deadline.
		callerTimeout time.Duration
		work          time.Duration
		want          outcome
	}{
		"finishes in time":                  {0, time.Hour, outcome{"done", codes.OK, time.Hour, false}},
		"cancelled without a deadline":      {0, 24 * time.Hour, outcome{nil, codes.DeadlineExceeded, maxTimeout, false}},
		"cancelled under a longer deadline": {24 * time.Hour, 24 * time.Hour, outcome{nil, codes.DeadlineExceeded, maxTimeout, true}},
		"shorter caller deadline wins":      {time.Minute, time.Hour, outcome{nil, codes.DeadlineExceeded, time.Minute, true}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				if test.callerTimeout > 0 {
					var cancel func()
					ctx, cancel = context.WithTimeout(ctx, test.callerTimeout)
					defer cancel()
				}
				var got outcome
				handler := func(ctx context.Context, _ any) (any, error) {
					_, got.Deadline = ctx.Deadline()
					select {
					case <-time.After(test.work):
						return "done", nil
					case <-ctx.Done():
						return nil, status.FromError(ctx.Err(), "working").Err()
					}
				}
				start := time.Now()
				var err error
				got.Response, err = UnaryServerMaxTimeout(maxTimeout)(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/svc.v1.Svc/Method"}, handler)
				got.Elapsed = time.Since(start)
				if err != nil {
					require.True(t, status.HasCode(err, codes.DeadlineExceeded), "%v", err)
					got.Code = codes.DeadlineExceeded
				}
				require.Equal(t, test.want, got)
			})
		})
	}
}
