package openai

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"testing"

	openai2 "github.com/openai/openai-go/v3"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestAPIError(t *testing.T) {
	sdkError := &openai2.Error{StatusCode: 429}
	require.NoError(t, sdkError.UnmarshalJSON([]byte(`{"message": "Rate limit reached.", "type": "requests", "param": null, "code": "rate_limit_exceeded"}`)))

	// The provider's answer is in the message, and its status in the code.
	err := apiError(context.Background(), fmt.Errorf("wrapped: %w", sdkError), "reading stream")
	grpcrequire.Error(t, codes.ResourceExhausted, err)
	require.ErrorContains(t, err, "reading stream: HTTP status 429")
	require.ErrorContains(t, err, "Rate limit reached.")

	// Any other error keeps its text.
	err = apiError(context.Background(), errors.New("malformed event"), "reading stream")
	grpcrequire.Error(t, codes.Unknown, err)
	require.ErrorContains(t, err, "reading stream: malformed event")

	// A dropped connection is the provider being unavailable.
	err = apiError(context.Background(), &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, "reading stream")
	grpcrequire.Error(t, codes.Unavailable, err)
	require.ErrorContains(t, err, "reading stream: read tcp: connection reset by peer")
}
