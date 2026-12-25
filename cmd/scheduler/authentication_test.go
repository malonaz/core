package main_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	authentication "github.com/malonaz/core/go/authentication/v2"
	coregrpc "github.com/malonaz/core/go/grpc"
)

var schedulerService = schedulerservicepb.SchedulerService_ServiceDesc.ServiceName

func methodSet(names ...string) map[string]bool {
	set := map[string]bool{authenticationpb.AuthorizationService_TestMethods_FullMethodName: true}
	for _, name := range names {
		set["/"+schedulerService+"/"+name] = true
	}
	return set
}

// What each caller may call: the dispatcher the queues, the AgentService its agents' schedules and jobs, and anyone
// what they could call.
var callerToMethodSet = map[string]map[string]bool{
	"scheduler-dispatcher": methodSet("CreateQueue", "UpdateQueue", "ListQueues"),
	"agent-service":        methodSet("CreateSchedule", "GetSchedule", "ListSchedules", "DeleteSchedule", "CreateJob", "GetJob", "ListJobs", "CancelJob"),
	"scheduler-service":    methodSet(),
	"anonymous":            methodSet(),
}

// Every caller against every SchedulerService method.
func TestAuthentication(t *testing.T) {
	opts := &authentication.Opts{
		Config:       "cmd/scheduler/authentication/authentication.jsonnet",
		APIKeyHeader: "x-api-key",
		ServerSecret: "server-secret",
	}
	interceptor, err := authentication.NewInterceptor(context.Background(), opts)
	require.NoError(t, err)
	require.NoError(t, interceptor.Serve("scheduler-service", schedulerService))

	callerToMetadata := func(fullMethod string) map[string]metadata.MD {
		callerToMetadata := map[string]metadata.MD{"anonymous": {}}
		for _, account := range []string{"scheduler-dispatcher", "agent-service", "scheduler-service"} {
			as, err := interceptor.As(account)
			require.NoError(t, err)
			ctx := credentials.NewContextWithRequestInfo(as(context.Background()), credentials.RequestInfo{Method: fullMethod})
			serverToken, err := coregrpc.CallMetadata(ctx)
			require.NoError(t, err)
			callerToMetadata[account] = metadata.New(serverToken)
		}
		return callerToMetadata
	}
	fullMethods := []string{authenticationpb.AuthorizationService_TestMethods_FullMethodName}
	for _, method := range schedulerservicepb.SchedulerService_ServiceDesc.Methods {
		fullMethods = append(fullMethods, "/"+schedulerService+"/"+method.MethodName)
	}
	for _, stream := range schedulerservicepb.SchedulerService_ServiceDesc.Streams {
		fullMethods = append(fullMethods, "/"+schedulerService+"/"+stream.StreamName)
	}
	for _, fullMethod := range fullMethods {
		for caller, md := range callerToMetadata(fullMethod) {
			ctx := metadata.NewIncomingContext(context.Background(), md)
			handler := func(context.Context, any) (any, error) { return nil, nil }
			_, err := interceptor.Unary()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, handler)
			want := codes.PermissionDenied
			if caller == "anonymous" {
				want = codes.Unauthenticated
			}
			if callerToMethodSet[caller][fullMethod] {
				want = codes.OK
			}
			require.Equal(t, want, grpcstatus.Code(err), "%s calling %s: %v", caller, fullMethod, err)
		}
	}
}
