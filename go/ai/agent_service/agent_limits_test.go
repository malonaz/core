package agent_service

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/uuid"
)

// writeOwnerAgentLimits writes a configuration where --owner-agent-limits loads it: JSON is jsonnet.
func writeOwnerAgentLimits(t *testing.T, ownerToLimits map[string]*agentpb.AgentLimits) string {
	t.Helper()
	configuration := &agentpb.OwnerAgentLimitsConfiguration{OwnerToLimits: ownerToLimits}
	bytes, err := pbutil.JSONMarshal(configuration)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "owner_agent_limits.jsonnet")
	require.NoError(t, os.WriteFile(path, bytes, 0o600))
	return path
}

// createSubAgentRequest launches an ad-hoc sub-agent of parent, replayable by its request id.
func createSubAgentRequest(t *testing.T, parent *agentpb.Agent, requestID string) *agentservicepb.CreateAgentRequest {
	t.Helper()
	agentRn, err := agentpb.ParseAgentRn(parent.Name)
	require.NoError(t, err)
	return &agentservicepb.CreateAgentRequest{
		Parent:    agentRn.Parent(),
		RequestId: requestID,
		Agent: &agentpb.Agent{
			Title:       "sub-agent",
			ParentAgent: parent.Name,
			Spec:        &agentpb.AgentSpec{Model: testModel},
		},
	}
}

func TestAgentLimits_CapsTheSubAgentsOfAnOwnersSession(t *testing.T) {
	cappedUser, otherUser := newTestUser(t), newTestUser(t)
	cappedUserRn, err := agentpb.ParseUserRn(cappedUser)
	require.NoError(t, err)
	// The user's own entry leaves the session cap to its organization's.
	path := writeOwnerAgentLimits(t, map[string]*agentpb.AgentLimits{
		cappedUserRn.OrganizationRn().String(): {MaxSessionSubAgents: new(int32(2))},
		cappedUser:                             {MaxSubAgentDepth: new(int32(2))},
	})
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) { opts.OwnerAgentLimits = path })
	ctx := context.Background()
	replayedRequestID := uuid.MustNewV7().String()

	rootAgent := createTestAgentWithSpec(t, service, cappedUser, &agentpb.AgentSpec{Model: testModel, MaxSubAgentDepth: 2})
	subAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)
	// In another subtree, the session's second.
	grandchildAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, subAgent, replayedRequestID))
	require.NoError(t, err)

	_, err = service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	grpcrequire.Error(t, codes.ResourceExhausted, err)
	require.Equal(t, "session "+rootAgent.Name+" already has the 2 live sub-agents it may have: give the task to one of them with message_agent", grpcstatus.Convert(err).Message())

	// A replay at the cap returns the agent it created.
	replayedAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, subAgent, replayedRequestID))
	require.NoError(t, err)
	grpcrequire.Equal(t, grandchildAgent, replayedAgent)

	// A deleted sub-agent frees its place.
	deleteAgentRequest := &agentservicepb.DeleteAgentRequest{Name: grandchildAgent.Name}
	_, err = service.DeleteAgent(ownerContext(t, grandchildAgent.Name), deleteAgentRequest)
	require.NoError(t, err)
	_, err = service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)

	// An unlisted owner keeps the service's caps.
	otherRootAgent := createTestAgentWithSpec(t, service, otherUser, &agentpb.AgentSpec{Model: testModel, MaxSubAgentDepth: 2})
	for range 3 {
		_, err := service.CreateAgent(ctx, createSubAgentRequest(t, otherRootAgent, uuid.MustNewV7().String()))
		require.NoError(t, err)
	}
	require.Len(t, listChildAgents(t, service, otherRootAgent), 3)
}

func TestAgentLimits_ClampsTheSubAgentDepthPerOwner(t *testing.T) {
	organizationRn := &agentpb.OrganizationRn{Organization: aip.NewSystemGeneratedBase32ResourceID()}
	organizationUser, cappedUser, uncappedUser := organizationRn.UserRn("one").String(), organizationRn.UserRn("two").String(), organizationRn.UserRn("three").String()
	otherUser := newTestUser(t)
	path := writeOwnerAgentLimits(t, map[string]*agentpb.AgentLimits{
		organizationRn.String(): {MaxSubAgentDepth: new(int32(2))},
		cappedUser:              {MaxSubAgentDepth: new(int32(1))},
		uncappedUser:            {MaxSubAgentDepth: new(int32(5))},
		otherUser:               {MaxSessionSubAgents: new(int32(10))},
	})
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) { opts.OwnerAgentLimits = path })
	spec := &agentpb.AgentSpec{Model: testModel, MaxSubAgentDepth: 4}

	userToSpec := map[string]*agentpb.AgentSpec{}
	for _, user := range []string{organizationUser, cappedUser, uncappedUser, otherUser} {
		userToSpec[user] = createTestAgentWithSpec(t, service, user, spec).GetSpec()
	}

	// The service's own --max-sub-agent-depth (3) stays the ceiling.
	expectedUserToSpec := map[string]*agentpb.AgentSpec{
		organizationUser: {Model: testModel, MaxSubAgentDepth: 2},
		cappedUser:       {Model: testModel, MaxSubAgentDepth: 1},
		uncappedUser:     {Model: testModel, MaxSubAgentDepth: 3},
		otherUser:        {Model: testModel, MaxSubAgentDepth: 3},
	}
	require.Empty(t, cmp.Diff(expectedUserToSpec, userToSpec, protocmp.Transform()))
}

func TestAgentLimits_RefusesAFaultyConfiguration(t *testing.T) {
	directory := t.TempDir()
	writeFile := func(name, content string) string {
		path := filepath.Join(directory, name)
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		return path
	}
	pathToError := map[string]string{
		filepath.Join(directory, "missing.jsonnet"):                                                                "evaluating configuration",
		writeFile("unknown.jsonnet", `{unknown: 1}`):                                                               "parsing configuration",
		writeFile("owner.jsonnet", `{owner_to_limits: {"organizations/o/agents/a": {max_sub_agent_depth: 1}}}`):    "validating configuration",
		writeFile("negative.jsonnet", `{owner_to_limits: {"organizations/o/users/u": {max_sub_agent_depth: -1}}}`): "validating configuration",
	}
	for path, expectedError := range pathToError {
		opts := newTestOpts("unix:/unused")
		opts.OwnerAgentLimits = path
		_, err := New(opts, newTestStore(), newFakeAiService(), newFakeSchedulerService(), testTokenService)
		require.ErrorContains(t, err, "loading owner agent limits: "+expectedError, path)
	}
}
