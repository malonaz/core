package sat

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	mockpb "github.com/malonaz/core/genproto/test/mock/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/ratelimit"
)

var addressCount atomic.Uint32

// newAddress returns a client address no other test calls from.
func newAddress() string {
	return fmt.Sprintf("2001:db8::%x", addressCount.Add(1))
}

// from returns a context whose calls reach the servers through a proxy that saw them come from the
// address: the sat itself is a peer on loopback, a trusted proxy.
func from(ctx context.Context, address string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "x-forwarded-for", address)
}

// echo calls the mock service's Echo.
func echo(ctx context.Context, message string, options ...grpc.CallOption) error {
	echoRequest := &mockpb.EchoRequest{Message: message}
	_, err := mockServiceClient.Echo(ctx, echoRequest, options...)
	return err
}

// requireRefused requires the error of a call a rule refused, and returns the delay it names.
func requireRefused(t *testing.T, err error, rule string) time.Duration {
	t.Helper()
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "%v", err)
	var rules []string
	for errorInfo := range status.ErrorDetails[*errdetails.ErrorInfo](err) {
		require.Equal(t, ratelimit.ErrorInfoReason, errorInfo.GetReason())
		rules = append(rules, errorInfo.GetMetadata()["rule"])
	}
	require.Equal(t, []string{rule}, rules)
	var retryDelays []time.Duration
	for retryInfo := range status.ErrorDetails[*errdetails.RetryInfo](err) {
		retryDelays = append(retryDelays, retryInfo.GetRetryDelay().AsDuration())
	}
	require.Len(t, retryDelays, 1)
	return retryDelays[0]
}

func TestInterceptor_HoldsAnAddressToEveryLimit(t *testing.T) {
	t.Parallel()
	// by-address: 3 per 3 seconds and 4 per hour.
	ctx := from(ctx, newAddress())
	for range 3 {
		require.NoError(t, echo(ctx, ""))
	}
	var header metadata.MD
	err := echo(ctx, "", grpc.Header(&header))
	retryDelay := requireRefused(t, err, "by-address")
	require.LessOrEqual(t, retryDelay, time.Second)
	require.Equal(t, []string{"1"}, header.Get("retry-after"))
	var messages []string
	for localizedMessage := range status.ErrorDetails[*errdetails.LocalizedMessage](err) {
		messages = append(messages, localizedMessage.GetMessage())
	}
	require.Equal(t, []string{"Too many requests. Try again in 1 second."}, messages)

	// The refused call spent nothing of the hour: its fourth permit is there once the seconds allow.
	time.Sleep(retryDelay)
	require.NoError(t, echo(ctx, ""))
	time.Sleep(time.Second)
	retryDelay = requireRefused(t, echo(ctx, ""), "by-address")
	require.Greater(t, retryDelay, 14*time.Minute)
}

func TestInterceptor_AForgedAddressIsNoFreshBucket(t *testing.T) {
	t.Parallel()
	address := newAddress()
	for range 3 {
		require.NoError(t, echo(from(ctx, address), ""))
	}
	// What a client writes into the header stands left of the address the proxy saw.
	requireRefused(t, echo(from(ctx, newAddress()+", "+address), ""), "by-address")
}

func TestInterceptor_HoldsAPrincipal(t *testing.T) {
	t.Parallel()
	// by-principal: 2 per hour, whatever the address.
	alice, bob := withAPIKey("alice-key"), withAPIKey("bob-key")
	require.NoError(t, echo(from(alice, newAddress()), ""))
	require.NoError(t, echo(from(alice, newAddress()), ""))
	requireRefused(t, echo(from(alice, newAddress()), ""), "by-principal")
	require.NoError(t, echo(from(bob, newAddress()), ""))
	// An anonymous caller has no principal to count by.
	for range 3 {
		require.NoError(t, echo(from(ctx, newAddress()), ""))
	}
}

func TestInterceptor_HoldsARequestField(t *testing.T) {
	t.Parallel()
	// by-message: 2 per hour. The trial rule, a dry run, would refuse the second call: it refuses none.
	message := newKey()
	require.NoError(t, echo(from(ctx, newAddress()), message))
	require.NoError(t, echo(from(ctx, newAddress()), message))
	requireRefused(t, echo(from(ctx, newAddress()), message), "by-message")

	response, err := http.Get(fmt.Sprintf("http://localhost:%d/metrics", prometheusPort))
	require.NoError(t, err)
	defer response.Body.Close()
	metrics, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Regexp(t, `ratelimit_refused_total\{dry_run="true",grpc_method="Echo",grpc_service="malonaz.test.mock.v1.MockService",rule="trial"\} [1-9]`, string(metrics))
	require.Regexp(t, `ratelimit_refused_total\{dry_run="false",grpc_method="Echo",grpc_service="malonaz.test.mock.v1.MockService",rule="by-message"\} [1-9]`, string(metrics))
}

func TestInterceptor_CountsAStreamAsItOpens(t *testing.T) {
	t.Parallel()
	// streams: 1 per hour.
	ctx := from(ctx, newAddress())
	echoRequest := &mockpb.EchoRequest{Message: "stream"}
	stream, err := mockServiceClient.EchoStream(ctx, echoRequest)
	require.NoError(t, err)
	_, err = stream.Recv()
	require.NoError(t, err)

	stream, err = mockServiceClient.EchoStream(ctx, echoRequest)
	require.NoError(t, err)
	_, err = stream.Recv()
	requireRefused(t, err, "streams")
}
