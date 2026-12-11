package middleware

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestInjectErrorInfoContextErrors(t *testing.T) {
	ctx := t.Context()
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		err := fmt.Errorf("query: %w", cause)
		got := injectErrorInfo(ctx, "/test/Query", err)
		want := status.FromContextError(err)
		grpcrequire.Error(t, want.Code(), got)
		grpcrequire.Equal(t, want.Proto(), status.Convert(got).Proto())
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, err := range []error{errors.New("unrelated failure"), status.Error(codes.NotFound, "missing")} {
		require.Same(t, err, injectErrorInfo(canceled, "/test/Query", err))
	}
}
