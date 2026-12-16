package middleware

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	//lint:ignore corelibs verifies raw gRPC status.Status proto equality with no DebugInfo details
	"google.golang.org/grpc/status"

	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestInjectErrorInfoContextErrors(t *testing.T) {
	ctx := t.Context()
	method, err := resolveMethodDescriptor(listBooksFullMethod)
	require.NoError(t, err)
	methodContext := context.WithValue(ctx, methodDescriptorKey, method)
	for _, test := range []struct {
		cause error
		code  codes.Code
	}{
		{context.Canceled, codes.Canceled},
		{context.DeadlineExceeded, codes.DeadlineExceeded},
	} {
		err := fmt.Errorf("query: %w", test.cause)
		got := injectErrorInfo(methodContext, listBooksFullMethod, err)
		want := status.New(test.code, err.Error())
		grpcrequire.Error(t, want.Code(), got)
		grpcrequire.Equal(t, want.Proto(), status.Convert(got).Proto())
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, err := range []error{errors.New("unrelated failure"), status.Error(codes.NotFound, "missing")} {
		require.Same(t, err, injectErrorInfo(canceled, "/test/Query", err))
	}
}
