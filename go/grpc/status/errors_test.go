package status

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
)

const testPresignedURL = "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc" +
	"?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
	"&X-Amz-Credential=TEST_CREDENTIAL%2F20261214%2Fus-east-1%2Fs3%2Faws4_request" +
	"&X-Amz-Expires=86400" +
	"&X-Amz-Security-Token=TEST_STS_TOKEN" +
	"&X-Amz-Signature=TEST_SIGNATURE"

type uncomparableError struct {
	tags []string
}

func (e uncomparableError) Error() string { return "uncomparable" }

func TestErrorfSanitizesURLCredentials(t *testing.T) {
	t.Run("direct url.Error strips query params", func(t *testing.T) {
		urlErr := &url.Error{Op: "Get", URL: testPresignedURL, Err: context.Canceled}
		err := Errorf(codes.Internal, "downloading file: %v", urlErr).Err()
		st, ok := grpcstatus.FromError(err)
		require.True(t, ok)
		require.Equal(t, codes.Internal, st.Code())
		require.Equal(t, `downloading file: Get "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc": context canceled`, st.Message())
	})

	t.Run("wrapped url.Error strips query params", func(t *testing.T) {
		wrapped := fmt.Errorf("fetching attachment: %w", &url.Error{Op: "Put", URL: "https://user:pass@s3.example.com/key?token=SECRET", Err: errors.New("reset")})
		err := Errorf(codes.Unavailable, "uploading: %v", wrapped).Err()
		st, ok := grpcstatus.FromError(err)
		require.True(t, ok)
		require.Equal(t, codes.Unavailable, st.Code())
		require.Equal(t, `uploading: fetching attachment: Put "https://s3.example.com/key": reset`, st.Message())
	})

	t.Run("raw presigned url string param is redacted", func(t *testing.T) {
		err := Errorf(codes.Internal, "failed downloading %s", testPresignedURL).Err()
		st, ok := grpcstatus.FromError(err)
		require.True(t, ok)
		require.NotContains(t, st.Message(), "TEST_STS_TOKEN")
		require.NotContains(t, st.Message(), "TEST_SIGNATURE")
		require.NotContains(t, st.Message(), "TEST_CREDENTIAL")
		require.Contains(t, st.Message(), "X-Amz-Security-Token=[redacted]")
	})

	t.Run("uncomparable error type does not panic", func(t *testing.T) {
		err := Errorf(codes.Internal, "failed: %v", uncomparableError{tags: []string{"a"}}).Err()
		st, ok := grpcstatus.FromError(err)
		require.True(t, ok)
		require.Equal(t, "failed: uncomparable", st.Message())
	})

	t.Run("dsn password, bearer token, and provider key in message are redacted", func(t *testing.T) {
		err := Errorf(
			codes.Internal,
			"dsn=postgres://app:secretpass@db:5432/prod auth=%s stripe=%s",
			"Bearer abcdef0123456789ABCDEF",
			"sk_live_0123456789abcdef",
		).Err()
		st, ok := grpcstatus.FromError(err)
		require.True(t, ok)
		require.Equal(t, "dsn=postgres://app:[redacted]@db:5432/prod auth=Bearer [redacted] stripe=[redacted]", st.Message())
	})
}

func TestFromErrorSanitizesURLCredentialsAndPreservesCode(t *testing.T) {
	urlErr := &url.Error{Op: "Get", URL: testPresignedURL, Err: context.Canceled}
	err := FromError(urlErr, "downloading %s", "file-1").Err()
	st, ok := grpcstatus.FromError(err)
	require.True(t, ok)
	require.Equal(t, codes.Canceled, st.Code())
	require.Equal(t, `downloading file-1: Get "https://bucket.s3.us-east-1.amazonaws.com/organizations/1/files/abc": context canceled`, st.Message())
}

func TestFromErrorPostgres(t *testing.T) {
	statementTimeout := &pgconn.PgError{Severity: "ERROR", Code: "57014", Message: "canceling statement due to statement timeout"}
	cancelRequest := &pgconn.PgError{Severity: "ERROR", Code: "57014", Message: "canceling statement due to user request"}
	uniqueViolation := &pgconn.PgError{Severity: "ERROR", Code: "23505", Message: "duplicate key"}

	tests := []struct {
		name         string
		err          error
		expectedCode codes.Code
	}{
		{name: "statement timeout", err: statementTimeout, expectedCode: codes.DeadlineExceeded},
		{name: "wrapped statement timeout", err: fmt.Errorf("listing calls: %w", statementTimeout), expectedCode: codes.DeadlineExceeded},
		{name: "cancel request", err: cancelRequest, expectedCode: codes.Canceled},
		{name: "caller's cancellation wins", err: errors.Join(context.Canceled, statementTimeout), expectedCode: codes.Canceled},
		{name: "caller's deadline wins", err: errors.Join(context.DeadlineExceeded, cancelRequest), expectedCode: codes.DeadlineExceeded},
		{name: "other sql error", err: uniqueViolation, expectedCode: codes.Unknown},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := FromError(test.err, "querying").Err()
			require.Equal(t, grpcstatus.New(test.expectedCode, "querying: "+test.err.Error()).String(), withoutDetails(err).String())
		})
	}
}

func withoutDetails(err error) *grpcstatus.Status {
	st := grpcstatus.Convert(err)
	return grpcstatus.New(st.Code(), st.Message())
}
