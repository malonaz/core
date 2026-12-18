package longrunning

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/scheduler"
)

func TestJobParentOf(t *testing.T) {
	for resource, expected := range map[string]string{
		"organizations/o/users/u/things/t": "organizations/o/users/u",
		"organizations/o/contacts/c":       "organizations/o",
		"organizations/o/users/-/things/t": "organizations/o",
		"organizations/-/contacts/-":       "",
		"organizations/-/users/u/things/t": "",
		"lenders/-":                        "",
	} {
		require.Equal(t, expected, jobParentOf(resource), resource)
	}
}

// createJobClient records the CreateJobRequest Start sends.
type createJobClient struct {
	pb.SchedulerServiceClient
	request *pb.CreateJobRequest
}

func (c *createJobClient) CreateJob(_ context.Context, request *pb.CreateJobRequest, _ ...grpc.CallOption) (*schedulerpb.Job, error) {
	c.request = request
	jobRn, err := schedulerpb.NewJobRn(request.GetParent(), "j")
	if err != nil {
		return nil, err
	}
	return &schedulerpb.Job{Name: jobRn.String()}, nil
}

func TestStartOptions(t *testing.T) {
	client := &createJobClient{}
	startRequest := &StartRequest{Resource: "organizations/o/contacts/c", Request: &emptypb.Empty{}, RequestID: "request"}
	operation, err := Start(context.Background(), client, startRequest, scheduler.WithPriority(-10), scheduler.WithRequestID("other"))
	require.NoError(t, err)
	require.Equal(t, "organizations/o/operations/j", operation.GetName())
	require.Equal(t, "organizations/o", client.request.GetParent())
	require.Equal(t, int32(-10), client.request.GetJob().GetPriority())
	require.Equal(t, "request", client.request.GetRequestId(), "the operation's request id wins")
}
