package agent_service

import (
	"context"
	"testing"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func basicAgent(agent *agentpb.Agent) *agentpb.Agent {
	copy := proto.CloneOf(agent)
	if copy.Spec != nil {
		copy.Spec.Instructions = ""
	}
	return copy
}

func TestAgent_BatchGetAcrossUsersInRequestOrder(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	deletedAgent := createTestAgent(t, service)
	deleteAgentRequest := &agentservicepb.DeleteAgentRequest{Name: deletedAgent.Name}
	_, err := service.DeleteAgent(ownerContext(t, deleteAgentRequest.Name), deleteAgentRequest)
	require.NoError(t, err)

	batchGetAgentsRequest := &agentservicepb.BatchGetAgentsRequest{
		// Each test user has an organization of its own.
		Parent: "organizations/-/users/-",
		Names:  []string{deletedAgent.Name, agent.Name},
	}
	batchGetAgentsResponse, err := service.BatchGetAgents(context.Background(), batchGetAgentsRequest)

	require.NoError(t, err)
	// A deleted agent comes back as GetAgent returns it, trimmed to the default BASIC view.
	grpcrequire.Equal(t, &agentservicepb.BatchGetAgentsResponse{
		Agents: []*agentpb.Agent{
			basicAgent(getAgent(t, service, deletedAgent.Name)),
			basicAgent(getAgent(t, service, agent.Name)),
		},
	}, batchGetAgentsResponse)
}

func TestAgent_BatchGetIsAllOrNone(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)

	batchGetAgentsRequest := &agentservicepb.BatchGetAgentsRequest{Names: []string{agent.Name, agent.Name + "x"}}
	_, err := service.BatchGetAgents(context.Background(), batchGetAgentsRequest)

	require.True(t, status.HasCode(err, codes.NotFound), err)
}
