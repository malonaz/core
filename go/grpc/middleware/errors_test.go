package middleware

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"

	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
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
		want := status.FromProto(&spb.Status{Code: int32(test.code), Message: err.Error()})
		grpcrequire.Error(t, want.Code(), got)
		grpcrequire.Equal(t, want.Proto(), status.Convert(got).Proto())
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, err := range []error{errors.New("unrelated failure"), status.FromProto(&spb.Status{Code: int32(codes.NotFound), Message: "missing"}).Err()} {
		require.Same(t, err, injectErrorInfo(canceled, "/test/Query", err))
	}
}
