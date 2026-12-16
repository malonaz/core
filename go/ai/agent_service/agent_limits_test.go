package agent_service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	rpcstatuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	//lint:ignore corelibs reads raw status.Message() which core/go/grpc/status does not expose
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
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

// setAgentState moves an agent to a state as its turns would.
func setAgentState(t *testing.T, service *testReplica, agent string, state agentpb.Agent_State) {
	t.Helper()
	require.NoError(t, service.transact(context.Background(), func(ctx context.Context, tx *txn) error {
		lockedAgent, err := tx.getAgent(ctx, agent)
		if err != nil {
			return err
		}
		lockedAgent.State = state
		return tx.saveAgent(ctx, lockedAgent)
	}))
}

func TestAgentLimits_CapsTheSubAgentsASessionRunsAtOnce(t *testing.T) {
	cappedUser, otherUser := newTestUser(t), newTestUser(t)
	cappedUserRn, err := agentpb.ParseUserRn(cappedUser)
	require.NoError(t, err)
	// The user's own entry leaves the running cap to its organization's.
	path := writeOwnerAgentLimits(t, map[string]*agentpb.AgentLimits{
		cappedUserRn.OrganizationRn().String(): {MaxRunningSubAgents: new(int32(2))},
		cappedUser:                             {MaxSubAgentDepth: new(int32(2))},
	})
	// Claims no turn, so states stay as set.
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.OwnerAgentLimits = path
		opts.MaxConcurrentTurns = 0
	})
	ctx := context.Background()
	replayedRequestID := uuid.MustNewV7().String()

	rootAgent := createTestAgentWithSpec(t, service, cappedUser, &agentpb.AgentSpec{Model: testModel, MaxSubAgentDepth: 2})
	subAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)
	setAgentState(t, service, subAgent.Name, agentpb.Agent_STATE_RUNNING)
	// In another subtree.
	grandchildAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, subAgent, replayedRequestID))
	require.NoError(t, err)
	setAgentState(t, service, grandchildAgent.Name, agentpb.Agent_STATE_AWAITING)

	_, err = service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	grpcrequire.Error(t, codes.ResourceExhausted, err)
	require.Equal(t, "session "+rootAgent.Name+" already has the 2 sub-agents it may run at once: wait for their reports, or give the task to an idle one with message_agent", grpcstatus.Convert(err).Message())

	// A replay at the cap returns the agent it created.
	replayedAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, subAgent, replayedRequestID))
	require.NoError(t, err)
	grpcrequire.Equal(t, getAgent(t, service, grandchildAgent.Name), replayedAgent)

	// A finished sub-agent frees its place; idle ones never take one.
	setAgentState(t, service, grandchildAgent.Name, agentpb.Agent_STATE_IDLE)
	for range 2 {
		_, err = service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
		require.NoError(t, err)
	}

	// An unlisted owner keeps the service's caps.
	otherRootAgent := createTestAgentWithSpec(t, service, otherUser, &agentpb.AgentSpec{Model: testModel, MaxSubAgentDepth: 2})
	for range 3 {
		otherSubAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, otherRootAgent, uuid.MustNewV7().String()))
		require.NoError(t, err)
		setAgentState(t, service, otherSubAgent.Name, agentpb.Agent_STATE_RUNNING)
	}
	_, err = service.CreateAgent(ctx, createSubAgentRequest(t, otherRootAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)
}

// newRunningCapReplica serves a replica capping the user's sessions at one running sub-agent, through its organization.
// configure, if set, adjusts its opts.
func newRunningCapReplica(t *testing.T, configure func(*Opts)) (*testReplica, string) {
	t.Helper()
	user := newTestUser(t)
	userRn, err := agentpb.ParseUserRn(user)
	require.NoError(t, err)
	path := writeOwnerAgentLimits(t, map[string]*agentpb.AgentLimits{userRn.OrganizationRn().String(): {MaxRunningSubAgents: new(int32(1))}})
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.OwnerAgentLimits = path
		if configure != nil {
			configure(opts)
		}
	})
	service.aiService.setDefaultGeneration(textGeneration("done"))
	return service, user
}

func TestAgentLimits_MessageAgentWakesNoIdleSubAgentPastTheRunningCap(t *testing.T) {
	service, user := newRunningCapReplica(t, nil)
	ctx := context.Background()
	rootAgent := createTestAgentWithSpec(t, service, user, &agentpb.AgentSpec{Model: testModel, MaxSubAgentDepth: 2})
	idleSubAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)
	awaitingSubAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)
	// Awaiting a user, so no replica runs it.
	setAgentState(t, service, awaitingSubAgent.Name, agentpb.Agent_STATE_AWAITING)
	messageAgentCall := func(id, recipient string) *aipb.ToolCall {
		return newToolCall(id, messageAgentToolName, map[string]any{"tool_call_title": "Follow up", "agent": recipient, "message": "more"})
	}

	toolResult := callBuiltinTool(t, service, rootAgent, messageAgentCall("call-1", idleSubAgent.Name))
	expectedError := &rpcstatuspb.Status{
		Code:    int32(codes.ResourceExhausted),
		Message: "session " + rootAgent.Name + " already has the 1 sub-agents it may run at once: wait for their reports, or give the task to an idle one with message_agent",
	}
	grpcrequire.Equal(t, expectedError, toolResult.GetError(), protocmp.IgnoreFields(&rpcstatuspb.Status{}, "details"))
	grpcrequire.Equal(t, getAgent(t, service, idleSubAgent.Name), idleSubAgent)

	// A running or awaiting recipient takes the message as before.
	toolResult = callBuiltinTool(t, service, rootAgent, messageAgentCall("call-2", awaitingSubAgent.Name))
	require.Nil(t, toolResult.GetError())

	// Under the cap, the idle sub-agent wakes.
	setAgentState(t, service, awaitingSubAgent.Name, agentpb.Agent_STATE_IDLE)
	toolResult = callBuiltinTool(t, service, rootAgent, messageAgentCall("call-3", idleSubAgent.Name))
	require.Nil(t, toolResult.GetError())

	// Back at the cap, a replay is not refused, nor queued again.
	setAgentState(t, service, awaitingSubAgent.Name, agentpb.Agent_STATE_AWAITING)
	toolResult = callBuiltinTool(t, service, rootAgent, messageAgentCall("call-3", idleSubAgent.Name))
	require.Nil(t, toolResult.GetError())
	require.Len(t, sentMessages(t, service, idleSubAgent.Name), 1)
}

func TestAgentLimits_CreateAgentsStartsNoTaskPastTheRunningCap(t *testing.T) {
	// Claims no turn, so a launched sub-agent stays RUNNING.
	service, user := newRunningCapReplica(t, func(opts *Opts) { opts.MaxConcurrentTurns = 0 })
	rootAgent := createTestAgentWithSpec(t, service, user, &agentpb.AgentSpec{Model: testModel, MaxSubAgentDepth: 2})
	createAgentsCall := newToolCall("call-1", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch three",
		"agents": []any{
			map[string]any{"title": "one", "task": "task one", "instructions": "One."},
			map[string]any{"title": "two", "task": "task two", "instructions": "Two."},
			map[string]any{"title": "three", "task": "task three", "instructions": "Three."},
		},
	})

	toolResult := callBuiltinTool(t, service, rootAgent, createAgentsCall)

	require.Nil(t, toolResult.GetError())
	stateToCount := map[agentpb.Agent_State]int{}
	for _, subAgent := range listChildAgents(t, service, rootAgent) {
		stateToCount[subAgent.State]++
	}
	require.Equal(t, map[agentpb.Agent_State]int{agentpb.Agent_STATE_RUNNING: 1, agentpb.Agent_STATE_IDLE: 2}, stateToCount)
	require.Equal(t, 1, strings.Count(toolResult.GetContent(), ": launched"), toolResult.GetContent())
	idleLine := "created but idle, without its task (session " + rootAgent.Name + " already has the 1 sub-agents it may run at once: wait for their reports, or give the task to an idle one with message_agent): give it the task with message_agent once a running sub-agent reports"
	require.Equal(t, 2, strings.Count(toolResult.GetContent(), idleLine), toolResult.GetContent())
}

func TestAgentLimits_ReportsAndPeopleWakeSubAgentsPastTheRunningCap(t *testing.T) {
	service, user := newRunningCapReplica(t, nil)
	ctx := context.Background()
	rootAgent := createTestAgentWithSpec(t, service, user, &agentpb.AgentSpec{Model: testModel, MaxSubAgentDepth: 2})
	parentSubAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)
	grandchildAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, parentSubAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)
	awaitingSubAgent, err := service.CreateAgent(ctx, createSubAgentRequest(t, rootAgent, uuid.MustNewV7().String()))
	require.NoError(t, err)
	setAgentState(t, service, awaitingSubAgent.Name, agentpb.Agent_STATE_AWAITING)

	// A person wakes the grandchild, whose report wakes its idle parent: both past the cap.
	sendText(t, service, grandchildAgent.Name, "go")
	waitForIdle(t, service, grandchildAgent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	waitForIdle(t, service, parentSubAgent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	reportMessages := deliveredMessages(t, service, parentSubAgent.Name)
	require.Len(t, reportMessages, 1)
	sender, _ := agentpb.Annotations.Sender.Get(reportMessages[0])
	require.Equal(t, grandchildAgent.Name, sender)
}

func TestAgentLimits_ClampsTheSubAgentDepthPerOwner(t *testing.T) {
	organizationRn := &agentpb.OrganizationRn{Organization: aip.NewSystemGeneratedBase32ResourceID()}
	organizationUser, cappedUser, uncappedUser := organizationRn.UserRn("one").String(), organizationRn.UserRn("two").String(), organizationRn.UserRn("three").String()
	otherUser := newTestUser(t)
	path := writeOwnerAgentLimits(t, map[string]*agentpb.AgentLimits{
		organizationRn.String(): {MaxSubAgentDepth: new(int32(2))},
		cappedUser:              {MaxSubAgentDepth: new(int32(1))},
		uncappedUser:            {MaxSubAgentDepth: new(int32(5))},
		otherUser:               {MaxRunningSubAgents: new(int32(10))},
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
