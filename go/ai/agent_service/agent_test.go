package agent_service

import (
	"context"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

func TestAgent_TheServiceBoundsTheSubAgentDepth(t *testing.T) {
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) { opts.MaxSubAgentDepth = 1 })

	agent := createTestAgent(t, service)

	require.Equal(t, int32(1), agent.GetSpec().GetMaxSubAgentDepth())
	require.Zero(t, createTestSubAgent(t, service, agent).GetSpec().GetMaxSubAgentDepth())
}

func TestAgent_CreateFromADefinitionSnapshotsItsSpec(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)
	userRn, err := agentpb.ParseUserRn(user)
	require.NoError(t, err)
	createDefinitionRequest := &agentservicepb.CreateDefinitionRequest{
		Parent:     userRn.OrganizationRn().String(),
		Definition: &agentpb.Definition{Title: "writer", Spec: &agentpb.AgentSpec{Instructions: "You write.", Model: testModel}},
	}
	definition, err := service.CreateDefinition(context.Background(), createDefinitionRequest)
	require.NoError(t, err)
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent:    user,
		Agent:     &agentpb.Agent{Title: "writer", Definition: definition.Name},
		RequestId: uuid.MustNewV7().String(),
	}

	agent, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)
	replayedAgent, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)

	require.Equal(t, agent.Name, replayedAgent.Name)
	require.Equal(t, "You write.", agent.Spec.Instructions)
	require.Equal(t, agent.Name, agent.RootAgent)
	require.Equal(t, agentpb.Agent_STATE_IDLE, agent.State)
	require.NotEmpty(t, agent.Chat)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	chat := service.aiService.chat(agent.Chat)
	require.Equal(t, map[string]string{agentpb.Labels.Agent.GetKey(): agentRn.Agent}, chat.Labels)
	require.NoError(t, protovalidate.Validate(chat))

	// Editing the definition never changes the agent.
	updateDefinitionRequest := &agentservicepb.UpdateDefinitionRequest{
		Definition: &agentpb.Definition{Name: definition.Name, Title: "editor", Spec: &agentpb.AgentSpec{Instructions: "You edit.", Model: testModel}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title", "spec"}},
	}
	_, err = service.UpdateDefinition(context.Background(), updateDefinitionRequest)
	require.NoError(t, err)
	require.Equal(t, "You write.", getAgent(t, service, agent.Name).Spec.Instructions)
}

func TestAgent_MessageAgentReplaysItsRequestID(t *testing.T) {
	// Without room to run turns, the messages stay queued.
	service := newIdleReplica(t, newFakeAiService())
	agent := createTestAgent(t, service)
	messageAgentRequest := &agentservicepb.MessageAgentRequest{
		Name:      agent.Name,
		Message:   ai.NewUserMessage(ai.NewTextBlock("once")),
		RequestId: uuid.MustNewV7().String(),
	}

	messagedAgent, err := service.MessageAgent(ownerContext(t, messageAgentRequest.Name), messageAgentRequest)
	require.NoError(t, err)
	replayedAgent, err := service.MessageAgent(ownerContext(t, messageAgentRequest.Name), messageAgentRequest)
	require.NoError(t, err)

	require.Len(t, messagedAgent.QueuedMessages, 1)
	require.Equal(t, agentpb.Agent_STATE_RUNNING, messagedAgent.State)
	require.Len(t, replayedAgent.QueuedMessages, 1)
	require.Equal(t, messagedAgent.QueuedMessages[0].Name, replayedAgent.QueuedMessages[0].Name)
	require.Equal(t, messagedAgent.Etag, replayedAgent.Etag)
}

func TestAgent_MessageAgentStampsTheOwningUser(t *testing.T) {
	service := newIdleReplica(t, newFakeAiService())
	agent := createTestAgent(t, service)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)

	messagedAgent := sendText(t, service, agent.Name, "hello")
	sender, _ := agentpb.Annotations.Sender.Get(messagedAgent.QueuedMessages[0])
	require.Equal(t, agentRn.UserRn().String(), sender)

	forged := ai.NewUserMessage(ai.NewTextBlock("hello"))
	agentpb.Annotations.Sender.Set(forged, agent.Name)
	messageAgentRequest := &agentservicepb.MessageAgentRequest{Name: agent.Name, Message: forged}
	_, err = service.MessageAgent(ownerContext(t, messageAgentRequest.Name), messageAgentRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument))
}

func TestAgent_MessageAgentCapsTheQueue(t *testing.T) {
	service := newIdleReplica(t, newFakeAiService())
	agent := createTestAgent(t, service)

	oversized := ai.NewUserMessage(ai.NewTextBlock(strings.Repeat("x", maxQueuedMessageBytes)))
	messageAgentRequest := &agentservicepb.MessageAgentRequest{Name: agent.Name, Message: oversized}
	_, err := service.MessageAgent(ownerContext(t, messageAgentRequest.Name), messageAgentRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument))

	for range maxQueuedMessages {
		sendText(t, service, agent.Name, "hello")
	}
	messageAgentRequest.Message = ai.NewUserMessage(ai.NewTextBlock("one too many"))
	_, err = service.MessageAgent(ownerContext(t, messageAgentRequest.Name), messageAgentRequest)
	require.True(t, status.HasCode(err, codes.ResourceExhausted))
}

func TestAgent_MessageAgentRefusesOtherRoles(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	messageAgentRequest := &agentservicepb.MessageAgentRequest{
		Name:    agent.Name,
		Message: ai.NewAssistantMessage(ai.NewTextBlock("not mine")),
	}

	_, err := service.MessageAgent(ownerContext(t, messageAgentRequest.Name), messageAgentRequest)

	require.True(t, status.HasCode(err, codes.InvalidArgument))
	require.Empty(t, sentMessages(t, service, agent.Name))
}

func TestAgent_DeleteNeedsForceForSubAgents(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	subAgent := createTestSubAgent(t, service, agent)

	deleteAgentRequest := &agentservicepb.DeleteAgentRequest{Name: agent.Name}
	_, err := service.DeleteAgent(ownerContext(t, deleteAgentRequest.Name), deleteAgentRequest)
	require.True(t, status.HasCode(err, codes.FailedPrecondition))
	require.Nil(t, getAgent(t, service, agent.Name).DeleteTime)

	deleteAgentRequest.Force = true
	_, err = service.DeleteAgent(ownerContext(t, deleteAgentRequest.Name), deleteAgentRequest)
	require.NoError(t, err)
	require.NotNil(t, getAgent(t, service, subAgent.Name).DeleteTime)

	// A sub-agent comes back only after its parent.
	undeleteAgentRequest := &agentservicepb.UndeleteAgentRequest{Name: subAgent.Name}
	_, err = service.UndeleteAgent(context.Background(), undeleteAgentRequest)
	require.True(t, status.HasCode(err, codes.FailedPrecondition))
}

func TestAgent_UndeleteRestoresTheForcedDelete(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	subAgent := createTestSubAgent(t, service, agent)
	subSubAgent := createTestSubAgent(t, service, subAgent)
	// Deleted on its own beforehand, with its own sub-agent.
	deletedAgent := createTestSubAgent(t, service, agent)
	deletedSubAgent := createTestSubAgent(t, service, deletedAgent)
	deleteAgentRequest := &agentservicepb.DeleteAgentRequest{Name: deletedAgent.Name, Force: true}
	_, err := service.DeleteAgent(ownerContext(t, deleteAgentRequest.Name), deleteAgentRequest)
	require.NoError(t, err)
	deleteAgentRequest = &agentservicepb.DeleteAgentRequest{Name: agent.Name, Force: true}
	_, err = service.DeleteAgent(ownerContext(t, deleteAgentRequest.Name), deleteAgentRequest)
	require.NoError(t, err)

	undeleteAgentRequest := &agentservicepb.UndeleteAgentRequest{Name: agent.Name}
	undeletedAgent, err := service.UndeleteAgent(context.Background(), undeleteAgentRequest)

	require.NoError(t, err)
	require.Nil(t, undeletedAgent.DeleteTime)
	for _, restoredAgent := range []*agentpb.Agent{subAgent, subSubAgent} {
		require.Nil(t, getAgent(t, service, restoredAgent.Name).DeleteTime, restoredAgent.Name)
	}
	for _, keptAgent := range []*agentpb.Agent{deletedAgent, deletedSubAgent} {
		require.NotNil(t, getAgent(t, service, keptAgent.Name).DeleteTime, keptAgent.Name)
	}
	_, err = service.UndeleteAgent(context.Background(), undeleteAgentRequest)
	require.True(t, status.HasCode(err, codes.AlreadyExists), err)

	// The earlier delete comes back as its own unit.
	undeleteAgentRequest.Name = deletedAgent.Name
	_, err = service.UndeleteAgent(context.Background(), undeleteAgentRequest)
	require.NoError(t, err)
	require.Nil(t, getAgent(t, service, deletedSubAgent.Name).DeleteTime)
}

func TestAgent_UpdateTitleAndLabels(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	updateAgentRequest := &agentservicepb.UpdateAgentRequest{
		Agent:      &agentpb.Agent{Name: agent.Name, Title: "renamed", Labels: map[string]string{"team": "core"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title", "labels"}},
	}

	updatedAgent, err := service.UpdateAgent(context.Background(), updateAgentRequest)

	require.NoError(t, err)
	require.Equal(t, "renamed", updatedAgent.Title)
	require.Equal(t, map[string]string{"team": "core"}, updatedAgent.Labels)
	require.NotEqual(t, agent.Etag, updatedAgent.Etag)
}

func TestAgent_CreateAgentRequestNamesDefinitionOrSpec(t *testing.T) {
	user := "organizations/o/users/u"
	both := &agentservicepb.CreateAgentRequest{Parent: user, Agent: &agentpb.Agent{Definition: "organizations/o/definitions/d", Spec: &agentpb.AgentSpec{Model: testModel}}}
	require.NoError(t, protovalidate.Validate(both))
	definitionOnly := &agentservicepb.CreateAgentRequest{Parent: user, Agent: &agentpb.Agent{Definition: "organizations/o/definitions/d"}}
	require.NoError(t, protovalidate.Validate(definitionOnly))
	neither := &agentservicepb.CreateAgentRequest{Parent: user, Agent: &agentpb.Agent{}}
	require.ErrorContains(t, protovalidate.Validate(neither), "definition or spec must be set")
	spec := &agentservicepb.CreateAgentRequest{Parent: user, Agent: &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}}}
	require.NoError(t, protovalidate.Validate(spec))
	// An ad-hoc agent names its model: only a definition may leave it to the launch.
	noModel := &agentservicepb.CreateAgentRequest{Parent: user, Agent: &agentpb.Agent{Spec: &agentpb.AgentSpec{Instructions: "You write."}}}
	require.ErrorContains(t, protovalidate.Validate(noModel), "an agent without a definition must set spec.model")
	openDefinition := &agentservicepb.CreateDefinitionRequest{Parent: "organizations/o", Definition: &agentpb.Definition{Title: "open", Spec: &agentpb.AgentSpec{Instructions: "You write."}}}
	require.NoError(t, protovalidate.Validate(openDefinition))
}

const otherModel = "providers/p/models/other"

// createTestDefinition creates a definition with a spec in a user's organization.
func createTestDefinition(t *testing.T, service *testReplica, user string, spec *agentpb.AgentSpec) *agentpb.Definition {
	t.Helper()
	userRn, err := agentpb.ParseUserRn(user)
	require.NoError(t, err)
	createDefinitionRequest := &agentservicepb.CreateDefinitionRequest{
		Parent:     userRn.OrganizationRn().String(),
		Definition: &agentpb.Definition{Title: "definition", Spec: spec},
	}
	definition, err := service.CreateDefinition(context.Background(), createDefinitionRequest)
	require.NoError(t, err)
	return definition
}

// createFromDefinition creates an agent from a definition, with a launch spec.
func createFromDefinition(service *testReplica, user, definition string, spec *agentpb.AgentSpec) (*agentpb.Agent, error) {
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Title: "launched", Definition: definition, Spec: spec},
	}
	return service.CreateAgent(context.Background(), createAgentRequest)
}

// A definition leaving the model and reasoning effort open takes them from the launch, keeping everything else.
func TestAgent_CreateFromAnOpenDefinitionTakesTheLaunchModel(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)
	definition := createTestDefinition(t, service, user, &agentpb.AgentSpec{Instructions: "You write.", MaxSubAgentDepth: 1})

	agent, err := createFromDefinition(service, user, definition.Name, &agentpb.AgentSpec{Model: otherModel, ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH})

	require.NoError(t, err)
	require.Equal(t, definition.Name, agent.Definition)
	require.Equal(t, "You write.", agent.Spec.Instructions)
	require.Equal(t, otherModel, agent.Spec.Model)
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, agent.Spec.ReasoningEffort)
	require.Equal(t, int32(1), agent.Spec.MaxSubAgentDepth)

	// The reasoning effort may stay unset, the model may not.
	agent, err = createFromDefinition(service, user, definition.Name, &agentpb.AgentSpec{Model: otherModel})
	require.NoError(t, err)
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED, agent.Spec.ReasoningEffort)
	for _, spec := range []*agentpb.AgentSpec{nil, {ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW}} {
		_, err = createFromDefinition(service, user, definition.Name, spec)
		require.True(t, status.HasCode(err, codes.FailedPrecondition), err)
		require.ErrorContains(t, err, "definition "+definition.Name+" leaves the model open: set spec.model")
	}
}

// A definition fixes the model and reasoning effort it sets: a launch may repeat them, never change them.
func TestAgent_CreateFromADefinitionKeepsWhatItFixes(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)
	definition := createTestDefinition(t, service, user, &agentpb.AgentSpec{
		Instructions:    "You write.",
		Model:           testModel,
		ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
	})

	for _, spec := range []*agentpb.AgentSpec{nil, {Model: testModel}, {Model: testModel, ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW}} {
		agent, err := createFromDefinition(service, user, definition.Name, spec)
		require.NoError(t, err)
		require.Equal(t, testModel, agent.Spec.Model)
		require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_LOW, agent.Spec.ReasoningEffort)
	}

	_, err := createFromDefinition(service, user, definition.Name, &agentpb.AgentSpec{Model: otherModel})
	require.True(t, status.HasCode(err, codes.FailedPrecondition), err)
	require.ErrorContains(t, err, "definition "+definition.Name+" fixes spec.model to "+testModel+": omit it")
	_, err = createFromDefinition(service, user, definition.Name, &agentpb.AgentSpec{ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH})
	require.True(t, status.HasCode(err, codes.FailedPrecondition), err)
	require.ErrorContains(t, err, "definition "+definition.Name+" fixes spec.reasoning_effort to REASONING_EFFORT_LOW: omit it")
}

// Beside a definition, a spec sets only the model, reasoning effort and instructions: the rest is always the definition's.
func TestAgent_CreateFromADefinitionRefusesItsOtherFields(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)
	definition := createTestDefinition(t, service, user, &agentpb.AgentSpec{Instructions: "You write."})

	_, err := createFromDefinition(service, user, definition.Name, &agentpb.AgentSpec{
		Model:            otherModel,
		Instructions:     "You edit.",
		Tools:            []*agentpb.AgentSpec_ToolGrant{toolGrant("toolSets/genui")},
		MaxSubAgentDepth: 1,
	})

	require.True(t, status.HasCode(err, codes.InvalidArgument), err)
	require.ErrorContains(t, err, "beside a definition, spec may set only model, reasoning_effort and instructions: spec.max_sub_agent_depth, spec.tools are always the definition's")
}

// Launch instructions beside a definition are appended to the definition's instructions.
func TestAgent_CreateFromADefinitionAppendsInstructions(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)

	withInstructions := createTestDefinition(t, service, user, &agentpb.AgentSpec{
		Instructions: "You write.",
		Model:        testModel,
	})
	withoutInstructions := createTestDefinition(t, service, user, &agentpb.AgentSpec{
		Model: testModel,
	})

	agent, err := createFromDefinition(service, user, withInstructions.Name, &agentpb.AgentSpec{
		Instructions: "Be concise.",
	})
	require.NoError(t, err)
	require.Equal(t, "You write.\n\nBe concise.", agent.Spec.Instructions)

	agent, err = createFromDefinition(service, user, withoutInstructions.Name, &agentpb.AgentSpec{
		Instructions: "  Be concise.  ",
	})
	require.NoError(t, err)
	require.Equal(t, "Be concise.", agent.Spec.Instructions)

	agent, err = createFromDefinition(service, user, withInstructions.Name, &agentpb.AgentSpec{
		Instructions: "   \n\t  ",
	})
	require.NoError(t, err)
	require.Equal(t, "You write.", agent.Spec.Instructions)
}

// A replayed request id returns the agent it created, whatever the request or the definition now says.
func TestAgent_CreateAgentReplaysItsRequestIDWhateverThePayload(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)
	definition := createTestDefinition(t, service, user, &agentpb.AgentSpec{Instructions: "You write."})
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent:    user,
		Agent:     &agentpb.Agent{Definition: definition.Name, Spec: &agentpb.AgentSpec{Model: otherModel}},
		RequestId: uuid.MustNewV7().String(),
	}
	agent, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)

	deleteDefinitionRequest := &agentservicepb.DeleteDefinitionRequest{Name: definition.Name}
	_, err = service.DeleteDefinition(context.Background(), deleteDefinitionRequest)
	require.NoError(t, err)
	for _, spec := range []*agentpb.AgentSpec{{Model: otherModel}, nil, {Model: testModel, Instructions: "You edit."}} {
		createAgentRequest.Agent.Spec = spec
		replayedAgent, err := service.CreateAgent(context.Background(), createAgentRequest)
		require.NoError(t, err)
		require.Equal(t, agent.Name, replayedAgent.Name)
		require.Equal(t, otherModel, replayedAgent.Spec.Model)
	}
}

func TestAgent_ViewAgentStampsLastViewTimeWithoutAdvancingUpdateTime(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	require.Nil(t, agent.LastViewTime)

	viewRequest := &agentservicepb.ViewAgentRequest{Name: agent.Name}
	viewed, err := service.ViewAgent(context.Background(), viewRequest)
	require.NoError(t, err)
	require.NotNil(t, viewed.LastViewTime)
	require.Equal(t, agent.UpdateTime.AsTime(), viewed.UpdateTime.AsTime())
	require.Equal(t, viewed.LastViewTime.AsTime(), getAgent(t, service, agent.Name).LastViewTime.AsTime())

	// Viewing again advances last_view_time and still leaves update_time alone.
	time.Sleep(time.Millisecond)
	viewedAgain, err := service.ViewAgent(context.Background(), viewRequest)
	require.NoError(t, err)
	require.True(t, viewedAgain.LastViewTime.AsTime().After(viewed.LastViewTime.AsTime()))
	require.Equal(t, agent.UpdateTime.AsTime(), viewedAgain.UpdateTime.AsTime())

	// Deleted and missing agents return NotFound.
	deleteAgentRequest := &agentservicepb.DeleteAgentRequest{Name: agent.Name}
	_, err = service.DeleteAgent(ownerContext(t, agent.Name), deleteAgentRequest)
	require.NoError(t, err)
	_, err = service.ViewAgent(context.Background(), viewRequest)
	require.True(t, status.HasCode(err, codes.NotFound), err)

	missingUserRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	viewAgentRequest := &agentservicepb.ViewAgentRequest{Name: missingUserRn.AgentRn("missing").String()}
	_, err = service.ViewAgent(context.Background(), viewAgentRequest)
	require.True(t, status.HasCode(err, codes.NotFound), err)
}

func TestAgent_View(t *testing.T) {
	service := newTestService(t)
	full := createTestAgent(t, service)
	require.NotEmpty(t, full.GetSpec().GetInstructions())
	basic := basicAgent(full)

	agentRn, err := agentpb.ParseAgentRn(full.Name)
	require.NoError(t, err)
	user := agentRn.UserRn().String()

	t.Run("GetAgent", func(t *testing.T) {
		getAgentRequest := &agentservicepb.GetAgentRequest{Name: full.Name}
		got, err := service.GetAgent(context.Background(), getAgentRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, full, got)

		getAgentRequest2 := &agentservicepb.GetAgentRequest{Name: full.Name, View: agentpb.AgentView_AGENT_VIEW_BASIC}
		gotBasic, err := service.GetAgent(context.Background(), getAgentRequest2)
		require.NoError(t, err)
		grpcrequire.Equal(t, basic, gotBasic)

		getAgentRequest3 := &agentservicepb.GetAgentRequest{Name: full.Name, View: agentpb.AgentView_AGENT_VIEW_FULL}
		gotFull, err := service.GetAgent(context.Background(), getAgentRequest3)
		require.NoError(t, err)
		grpcrequire.Equal(t, full, gotFull)
	})

	t.Run("BatchGetAgents", func(t *testing.T) {
		batchGetAgentsRequest := &agentservicepb.BatchGetAgentsRequest{Parent: user, Names: []string{full.Name}}
		got, err := service.BatchGetAgents(context.Background(), batchGetAgentsRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &agentservicepb.BatchGetAgentsResponse{Agents: []*agentpb.Agent{basic}}, got)

		batchGetAgentsRequest2 := &agentservicepb.BatchGetAgentsRequest{Parent: user, Names: []string{full.Name}, View: agentpb.AgentView_AGENT_VIEW_FULL}
		gotFull, err := service.BatchGetAgents(context.Background(), batchGetAgentsRequest2)
		require.NoError(t, err)
		grpcrequire.Equal(t, &agentservicepb.BatchGetAgentsResponse{Agents: []*agentpb.Agent{full}}, gotFull)
	})

	t.Run("ListAgents", func(t *testing.T) {
		listAgentsRequest := &agentservicepb.ListAgentsRequest{Parent: user}
		got, err := service.ListAgents(context.Background(), listAgentsRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &agentservicepb.ListAgentsResponse{Agents: []*agentpb.Agent{basic}}, got)

		listAgentsRequest2 := &agentservicepb.ListAgentsRequest{Parent: user, View: agentpb.AgentView_AGENT_VIEW_FULL}
		gotFull, err := service.ListAgents(context.Background(), listAgentsRequest2)
		require.NoError(t, err)
		grpcrequire.Equal(t, &agentservicepb.ListAgentsResponse{Agents: []*agentpb.Agent{full}}, gotFull)
	})

	t.Run("SearchAgents", func(t *testing.T) {
		searchAgentsRequest := &agentservicepb.SearchAgentsRequest{Parent: user, Query: "helpful"}
		got, err := service.SearchAgents(context.Background(), searchAgentsRequest)
		require.NoError(t, err)
		grpcrequire.Equal(t, &agentservicepb.SearchAgentsResponse{Agents: []*agentpb.Agent{basic}}, got)

		searchAgentsRequest2 := &agentservicepb.SearchAgentsRequest{Parent: user, Query: "helpful", View: agentpb.AgentView_AGENT_VIEW_FULL}
		gotFull, err := service.SearchAgents(context.Background(), searchAgentsRequest2)
		require.NoError(t, err)
		grpcrequire.Equal(t, &agentservicepb.SearchAgentsResponse{Agents: []*agentpb.Agent{full}}, gotFull)
	})
}
