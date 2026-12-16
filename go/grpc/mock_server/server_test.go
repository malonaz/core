package mockserver_test

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	mockserver "github.com/malonaz/core/go/grpc/mock_server"
	"github.com/malonaz/core/go/grpc/status"

	testmock "github.com/malonaz/core/gengo/test/mock"
	mockpb "github.com/malonaz/core/genproto/test/mock/v1"
)

// The untyped recorder is given a method name rather than deriving one, but the name itself
// still comes from the gRPC stub rather than being spelled out here.
const echoMethodName = mockpb.MockService_Echo_FullMethodName

// recorder collects the failures a mock reports, standing in for *testing.T so that the
// unhappy paths can be asserted on rather than failing the test that exercises them.
type recorder struct {
	failures []string
	cleanups []func()
}

func (r *recorder) Errorf(format string, arguments ...any) {
	r.failures = append(r.failures, format)
}

func (r *recorder) Helper() {}

// Cleanup runs at once: a recorder stands in for a test that has already ended.
func (r *recorder) Cleanup(cleanup func()) { r.cleanups = append(r.cleanups, cleanup) }

func (r *recorder) end() {
	for _, cleanup := range r.cleanups {
		cleanup()
	}
}

func newTestServer(t *testing.T) (*mockserver.Server, mockpb.MockServiceClient) {
	t.Helper()
	server := mockserver.New()
	require.NoError(t, server.Start())
	t.Cleanup(server.Close)

	connection, err := grpc.NewClient(server.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { connection.Close() })
	return server, mockpb.NewMockServiceClient(connection)
}

func TestReturn(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	echoResponse := &mockpb.EchoResponse{Message: "next"}
	server.Expect().Unary(echoMethodName).Return(echoResponse)

	echoRequest := &mockpb.EchoRequest{Count: 10}
	response, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.Equal(t, "next", response.Message)

	require.True(t, server.AssertExpectations(t))
	requests := server.Requests()
	require.Len(t, requests, 1)
	require.Equal(t, echoMethodName, requests[0].FullMethodName)
	require.Equal(t, int32(10), requests[0].Message.(*mockpb.EchoRequest).Count)
}

// A leading slash is how gRPC and the generated stub's constant spell a full method name, but an
// expectation declared without one resolves to the same endpoint.
func TestLeadingSlash(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	server.Expect().Unary(strings.TrimPrefix(echoMethodName, "/"))

	echoRequest := &mockpb.EchoRequest{}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.True(t, server.AssertExpectations(t))
}

// Without Return, the endpoint's zero-value response is served.
func TestDefaultResponse(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	server.Expect().Unary(echoMethodName)

	echoRequest := &mockpb.EchoRequest{}
	response, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.Empty(t, response.Message)
}

func TestWithPayload(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	echoRequest := &mockpb.EchoRequest{Count: 1}
	server.Expect().
		Unary(echoMethodName).
		WithPayload(echoRequest).
		Return(&mockpb.EchoResponse{Message: "matched"})

	matching := &mockpb.EchoRequest{Count: 1}
	response, err := mockServiceClient.Echo(context.Background(), matching)
	require.NoError(t, err)
	require.Equal(t, "matched", response.Message)

	// A request the expectation does not describe falls through to no expectation at all.
	nonMatching := &mockpb.EchoRequest{Count: 2}
	_, err = mockServiceClient.Echo(context.Background(), nonMatching)
	require.True(t, status.HasCode(err, codes.Unimplemented), "%v", err)
}

// Expectations are consumed in order, so the same endpoint can reply differently per call.
func TestTimesOrdersResponses(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	server.Expect().
		Unary(echoMethodName).
		Return(&mockpb.EchoResponse{Message: "first"}).
		Times(1)
	server.Expect().
		Unary(echoMethodName).
		Return(&mockpb.EchoResponse{Message: "second"}).
		Times(1)

	echoRequest := &mockpb.EchoRequest{}
	first, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.Equal(t, "first", first.Message)

	second, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.Equal(t, "second", second.Message)

	require.True(t, server.AssertExpectations(t))
}

// Status errors reach the caller with their code intact.
func TestReturnError(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	server.Expect().
		Unary(echoMethodName).
		ReturnError(status.Errorf(codes.ResourceExhausted, "slow down").Err())

	echoRequest := &mockpb.EchoRequest{}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.True(t, status.HasCode(err, codes.ResourceExhausted), "%v", err)
	require.True(t, server.AssertExpectations(t))
}

// Handle computes the reply from the request, for an endpoint whose response depends on what it
// was called with.
func TestHandle(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	mockserver.Handle(
		server.Expect().Unary(echoMethodName),
		func(_ context.Context, echoRequest *mockpb.EchoRequest) (*mockpb.EchoResponse, error) {
			return &mockpb.EchoResponse{Message: echoRequest.Message, Count: echoRequest.Count * 2}, nil
		},
	)

	echoRequest := &mockpb.EchoRequest{Message: "hello", Count: 21}
	response, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.Equal(t, "hello", response.Message)
	require.Equal(t, int32(42), response.Count)
	require.True(t, server.AssertExpectations(t))
}

// An error from the handler reaches the caller with its code intact, as ReturnError's does.
func TestHandleReturnsError(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	mockserver.Handle(
		server.Expect().Unary(echoMethodName),
		func(context.Context, *mockpb.EchoRequest) (*mockpb.EchoResponse, error) {
			return nil, status.Errorf(codes.FailedPrecondition, "not today").Err()
		},
	)

	echoRequest := &mockpb.EchoRequest{}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "%v", err)
	require.True(t, server.AssertExpectations(t))
}

// A handler that returns neither a response nor an error is a bug in the test, and reads at the
// caller as an empty response unless the mock says so.
func TestHandleRejectsEmptyReply(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	mockserver.Handle(
		server.Expect().Unary(echoMethodName),
		func(context.Context, *mockpb.EchoRequest) (*mockpb.EchoResponse, error) { return nil, nil },
	)

	echoRequest := &mockpb.EchoRequest{}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.True(t, status.HasCode(err, codes.Internal), "%v", err)
}

// The generated recorders pair an endpoint with the types it was declared with, but a
// hand-written expectation can still point a handler at the wrong endpoint, which fails the call
// rather than panicking mid-RPC.
func TestHandleRejectsWrongRequestType(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	mockserver.Handle(
		server.Expect().Unary(echoMethodName),
		func(context.Context, *mockpb.EchoResponse) (*mockpb.EchoResponse, error) {
			return &mockpb.EchoResponse{}, nil
		},
	)

	echoRequest := &mockpb.EchoRequest{}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.True(t, status.HasCode(err, codes.Internal), "%v", err)
}

func TestAssertExpectationsReportsUnmetExpectation(t *testing.T) {
	server, _ := newTestServer(t)
	server.Expect().Unary(echoMethodName)

	recorder := &recorder{}
	require.False(t, server.AssertExpectations(recorder))
	require.Len(t, recorder.failures, 1)
}

func TestAssertExpectationsReportsUnexpectedCall(t *testing.T) {
	server, mockServiceClient := newTestServer(t)

	echoRequest := &mockpb.EchoRequest{}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.True(t, status.HasCode(err, codes.Unimplemented), "%v", err)

	recorder := &recorder{}
	require.False(t, server.AssertExpectations(recorder))
	require.Len(t, recorder.failures, 1)
}

func TestAnyTimesIsOptional(t *testing.T) {
	server, _ := newTestServer(t)
	server.Expect().Unary(echoMethodName).AnyTimes()
	require.True(t, server.AssertExpectations(t))
}

func TestReset(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	server.Expect().Unary(echoMethodName)

	echoRequest := &mockpb.EchoRequest{}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)

	server.Reset()
	require.Empty(t, server.Requests())
	require.True(t, server.AssertExpectations(t))
}

// Core's gRPC clients health check the dependencies they are pointed at, so the mock has to
// answer health probes as well as the endpoints it was given expectations for.
func TestServesHealthChecks(t *testing.T) {
	server, _ := newTestServer(t)
	connection, err := grpc.NewClient(server.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer connection.Close()

	healthCheckRequest := &grpc_health_v1.HealthCheckRequest{Service: mockpb.MockService_ServiceDesc.ServiceName}
	healthCheckResponse, err := grpc_health_v1.NewHealthClient(connection).Check(context.Background(), healthCheckRequest)
	require.NoError(t, err)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, healthCheckResponse.Status)

	// Health traffic is not RPC traffic: it must not show up as an unexpected call.
	require.True(t, server.AssertExpectations(t))
}

// The generated recorder names the endpoint from the gRPC stub and types the request and
// response, so a test declaring its expectations through it never spells a method name.
func TestGeneratedRecorder(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	mockService := testmock.NewMockServiceMock(server)
	echoRequest2 := &mockpb.EchoRequest{Count: 1}
	mockService.Expect().
		Echo().
		WithPayload(echoRequest2).
		Return(&mockpb.EchoResponse{Message: "generated"}).
		Times(1)

	echoRequest := &mockpb.EchoRequest{Count: 1}
	response, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.Equal(t, "generated", response.Message)
	require.True(t, server.AssertExpectations(t))
}

// The generated Handle takes a function typed to the endpoint, so the signature the untyped
// recorder could only check at runtime is checked by the compiler.
func TestGeneratedRecorderHandle(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	mockService := testmock.NewMockServiceMock(server)
	mockService.Expect().
		Echo().
		Handle(func(_ context.Context, echoRequest *mockpb.EchoRequest) (*mockpb.EchoResponse, error) {
			return &mockpb.EchoResponse{Count: echoRequest.Count * 2}, nil
		})

	echoRequest := &mockpb.EchoRequest{Count: 21}
	response, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.Equal(t, int32(42), response.Count)
	require.True(t, server.AssertExpectations(t))
}

// Expectations declared through the generated recorder are the same ones the server verifies,
// so an unmet one is reported the same way.
func TestGeneratedRecorderReportsUnmetExpectation(t *testing.T) {
	server, _ := newTestServer(t)
	testmock.NewMockServiceMock(server).Expect().Echo()

	recorder := &recorder{}
	require.False(t, server.AssertExpectations(recorder))
	require.Len(t, recorder.failures, 1)
}

// A handler that means to work in terms of proto.Message rather than the endpoint's own types
// instantiates Handle at that type, so the untyped path needs no entry point of its own.
func TestHandleWithUntypedMessages(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	mockserver.Handle(
		server.Expect().Unary(echoMethodName),
		func(_ context.Context, request proto.Message) (proto.Message, error) {
			return &mockpb.EchoResponse{Message: string(request.ProtoReflect().Descriptor().Name())}, nil
		},
	)

	echoRequest := &mockpb.EchoRequest{}
	response, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	require.Equal(t, "EchoRequest", response.Message)
	require.True(t, server.AssertExpectations(t))
}

// A scope takes the requests its matcher picks out: its expectations answer them first, and
// what it took is its own.
func TestScope(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	testmock.NewMockServiceMock(server).Expect().Echo().Return(&mockpb.EchoResponse{Message: "default"}).AnyTimes()
	scope := server.Scope(t, mockserver.Prefix("organizations/1"))
	testmock.NewMockServiceMock(scope).Expect().Echo().Return(&mockpb.EchoResponse{Message: "scoped"}).Times(1)

	scoped := &mockpb.EchoRequest{Message: "organizations/1/users/2"}
	response, err := mockServiceClient.Echo(context.Background(), scoped)
	require.NoError(t, err)
	require.Equal(t, "scoped", response.Message)

	// Once the scope's expectation is exhausted, the server-wide default answers.
	response, err = mockServiceClient.Echo(context.Background(), scoped)
	require.NoError(t, err)
	require.Equal(t, "default", response.Message)

	unscoped := &mockpb.EchoRequest{Message: "organizations/3"}
	response, err = mockServiceClient.Echo(context.Background(), unscoped)
	require.NoError(t, err)
	require.Equal(t, "default", response.Message)

	require.Len(t, scope.Requests(), 2)
	require.Len(t, server.Requests(), 3)
}

// A scope's expectations are asserted when its test ends, and the scope stops taking requests.
func TestScopeAssertsAtCleanup(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	test := &recorder{}
	scope := server.Scope(test, mockserver.Prefix("organizations/1"))
	testmock.NewMockServiceMock(scope).Expect().Echo().Times(2)

	echoRequest := &mockpb.EchoRequest{Message: "organizations/1"}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)

	test.end()
	require.Len(t, test.failures, 1)
	_, err = mockServiceClient.Echo(context.Background(), echoRequest)
	require.True(t, status.HasCode(err, codes.Unimplemented), "%v", err)
	// The unmatched call lands server-wide now that the scope is gone.
	require.False(t, server.AssertExpectations(&recorder{}))
}

// A call the scope took but nothing matched is the scope's failure, not the server's.
func TestScopeReportsUnexpectedCall(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	test := &recorder{}
	server.Scope(test, nil)

	echoRequest := &mockpb.EchoRequest{}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.True(t, status.HasCode(err, codes.Unimplemented), "%v", err)

	require.True(t, server.AssertExpectations(t))
	test.end()
	require.Len(t, test.failures, 1)
}

// A matcher may read the request's metadata, as a tenant header carries it.
func TestScopeMatchesMetadata(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	scope := server.Scope(t, func(request *mockserver.Request) bool {
		return len(request.Metadata.Get("x-tenant")) > 0
	})
	testmock.NewMockServiceMock(scope).Expect().Echo().Return(&mockpb.EchoResponse{Message: "tenant"})

	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-tenant", "a")
	echoRequest := &mockpb.EchoRequest{}
	response, err := mockServiceClient.Echo(ctx, echoRequest)
	require.NoError(t, err)
	require.Equal(t, "tenant", response.Message)
}

// Server streams are served from the messages Return lists, then the error ending them.
func TestServerStream(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	testmock.NewMockServiceMock(server).Expect().EchoStream().
		Return(&mockpb.EchoResponse{Count: 1}, &mockpb.EchoResponse{Count: 2}).
		ReturnError(status.Errorf(codes.Aborted, "cut").Err())

	echoRequest := &mockpb.EchoRequest{}
	stream, err := mockServiceClient.EchoStream(context.Background(), echoRequest)
	require.NoError(t, err)
	counts, err := receiveAll(stream)
	require.True(t, status.HasCode(err, codes.Aborted), "%v", err)
	require.Equal(t, []int32{1, 2}, counts)
	require.True(t, server.AssertExpectations(t))
}

// A stream handler sends what it computes from the request.
func TestServerStreamHandle(t *testing.T) {
	server, mockServiceClient := newTestServer(t)
	testmock.NewMockServiceMock(server).Expect().EchoStream().Handle(
		func(_ context.Context, echoRequest *mockpb.EchoRequest, send func(*mockpb.EchoResponse) error) error {
			for count := range echoRequest.Count {
				if err := send(&mockpb.EchoResponse{Count: count}); err != nil {
					return err
				}
			}
			return nil
		},
	)

	echoRequest := &mockpb.EchoRequest{Count: 3}
	stream, err := mockServiceClient.EchoStream(context.Background(), echoRequest)
	require.NoError(t, err)
	counts, err := receiveAll(stream)
	require.NoError(t, err)
	require.Equal(t, []int32{0, 1, 2}, counts)
}

// Conn serves the same expectations in process, for unit tests: no listener at all.
func TestConn(t *testing.T) {
	server := mockserver.New()
	scope := server.Scope(t, nil)
	mockService := testmock.NewMockServiceMock(scope)
	mockService.Expect().Echo().
		Handle(func(ctx context.Context, echoRequest *mockpb.EchoRequest) (*mockpb.EchoResponse, error) {
			incomingMetadata, _ := metadata.FromIncomingContext(ctx)
			return &mockpb.EchoResponse{Message: incomingMetadata.Get("x-caller")[0], Count: echoRequest.Count}, nil
		}).
		Times(1)
	mockService.Expect().EchoStream().Return(&mockpb.EchoResponse{Count: 7}).Times(1)
	echoRequest2 := &mockpb.EchoRequest{Count: 9}
	mockService.Expect().Echo().WithPayload(echoRequest2).
		ReturnError(status.Errorf(codes.NotFound, "gone").Err())
	mockServiceClient := mockpb.NewMockServiceClient(server.Conn())

	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-caller", "unit")
	echoRequest := &mockpb.EchoRequest{Count: 4}
	response, err := mockServiceClient.Echo(ctx, echoRequest)
	require.NoError(t, err)
	require.Equal(t, "unit", response.Message)
	require.Equal(t, int32(4), response.Count)

	stream, err := mockServiceClient.EchoStream(ctx, echoRequest)
	require.NoError(t, err)
	counts, err := receiveAll(stream)
	require.NoError(t, err)
	require.Equal(t, []int32{7}, counts)

	missingRequest := &mockpb.EchoRequest{Count: 9}
	_, err = mockServiceClient.Echo(ctx, missingRequest)
	require.True(t, status.HasCode(err, codes.NotFound), "%v", err)
}

// A request is copied on its way in: the caller reusing its message does not rewrite history.
func TestConnCopiesRequests(t *testing.T) {
	server := mockserver.New()
	server.Expect().Unary(echoMethodName).AnyTimes()
	mockServiceClient := mockpb.NewMockServiceClient(server.Conn())

	echoRequest := &mockpb.EchoRequest{Count: 1}
	_, err := mockServiceClient.Echo(context.Background(), echoRequest)
	require.NoError(t, err)
	echoRequest.Count = 2
	require.Equal(t, int32(1), server.Requests()[0].Message.(*mockpb.EchoRequest).Count)
}

func receiveAll(stream grpc.ServerStreamingClient[mockpb.EchoResponse]) ([]int32, error) {
	var counts []int32
	for {
		response, err := stream.Recv()
		if err == io.EOF {
			return counts, nil
		}
		if err != nil {
			return counts, err
		}
		counts = append(counts, response.Count)
	}
}
