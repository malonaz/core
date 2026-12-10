package agent_service

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
)

// callBuiltinTool runs a built-in tool call of an agent as its turn would.
func callBuiltinTool(t *testing.T, service *testReplica, agent *agentpb.Agent, toolCall *aipb.ToolCall) *aipb.ToolResult {
	t.Helper()
	toolbox, err := service.newToolbox(context.Background(), agent)
	require.NoError(t, err)
	return toolbox.call(context.Background(), toolCall)
}

// deliveredTexts returns the texts of a chat message.
func deliveredTexts(t *testing.T, service *testReplica, chat, message string) []string {
	t.Helper()
	for _, chatMessage := range service.aiService.messages(chat) {
		if chatMessage.GetName() != message {
			continue
		}
		var texts []string
		for _, block := range chatMessage.GetBlocks() {
			texts = append(texts, block.GetText())
		}
		return texts
	}
	require.FailNow(t, "message never delivered", message)
	return nil
}

// listChildAgents lists the sub-agents of an agent.
func listChildAgents(t *testing.T, service *testReplica, agent *agentpb.Agent) []*agentpb.Agent {
	t.Helper()
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	listAgentsRequest := &agentservicepb.ListAgentsRequest{
		Parent: agentRn.UserRn().String(),
		Filter: `parent_agent = "` + agent.Name + `"`,
		View:   agentpb.AgentView_AGENT_VIEW_FULL,
	}
	listAgentsResponse, err := service.ListAgents(context.Background(), listAgentsRequest)
	require.NoError(t, err)
	return listAgentsResponse.Agents
}

// createTestSubAgent creates an ad-hoc sub-agent of a parent directly.
func createTestSubAgent(t *testing.T, service *testReplica, parent *agentpb.Agent) *agentpb.Agent {
	t.Helper()
	agentRn, err := agentpb.ParseAgentRn(parent.Name)
	require.NoError(t, err)
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: agentRn.UserRn().String(),
		Agent: &agentpb.Agent{
			Title:       "sub-agent",
			ParentAgent: parent.Name,
			Spec:        &agentpb.AgentSpec{Model: testModel},
		},
	}
	subAgent, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)
	return subAgent
}

func TestBuiltinTools_CreateAgentsLaunchesAndReports(t *testing.T) {
	service := newTestService(t)
	service.aiService.setDefaultGeneration(textGeneration("sub-agent report"))
	agent := createTestAgent(t, service)
	createAgentsCall := newToolCall("call-1", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch a researcher",
		"agents": []any{map[string]any{
			"title":        "researcher",
			"task":         "research things",
			"instructions": "You research.",
		}},
	})
	service.aiService.script(agent.Chat, toolCallGeneration(createAgentsCall), textGeneration("waiting for the researcher"))

	sendText(t, service, agent.Name, "launch")

	// The parent's first turn ends on its own; the report wakes it for a second, played by the default generation.
	require.Eventually(t, func() bool {
		subAgents := listChildAgents(t, service, agent)
		if len(subAgents) != 1 || subAgents[0].GetLatestTurn().GetOutcome() != agentpb.Turn_OUTCOME_SUCCEEDED {
			return false
		}
		return len(deliveredMessages(t, service, agent.Name)) == 2
	}, waitTimeout, waitTick)
	subAgent := listChildAgents(t, service, agent)[0]
	require.Equal(t, "researcher", subAgent.Title)
	require.Equal(t, agent.RootAgent, subAgent.RootAgent)
	require.Equal(t, "You research.", subAgent.Spec.Instructions)
	require.Equal(t, testModel, subAgent.Spec.Model)

	// The sub-agent got its task from its parent.
	taskMessage := deliveredMessages(t, service, subAgent.Name)[0]
	sender, _ := agentpb.Annotations.Sender.Get(taskMessage)
	require.Equal(t, agent.Name, sender)

	// The parent got the sub-agent's report.
	reportMessage := deliveredMessages(t, service, agent.Name)[1]
	sender, _ = agentpb.Annotations.Sender.Get(reportMessage)
	require.Equal(t, subAgent.Name, sender)
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	// The delivered messages name the sender agents: the parent to its sub-agent, the sub-agent to its parent.
	require.Equal(t, []string{fmt.Sprintf("[Message from agent %s (%q)]", agent.Name, agent.Title), "research things"}, deliveredTexts(t, service, subAgent.Chat, taskMessage.Name))
	require.Equal(t, []string{fmt.Sprintf("[Report from sub-agent %s (%q)]", subAgent.Name, subAgent.Title), "sub-agent report"}, deliveredTexts(t, service, agent.Chat, reportMessage.Name))
}

// An ad-hoc sub-agent needs instructions: the refusal names the sub-agent and the field to add, and launches none.
func TestBuiltinTools_CreateAgentsRequiresInstructionsWithoutADefinition(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	createAgentsCall := newToolCall("call-1", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch",
		"agents":          []any{map[string]any{"title": "researcher", "task": "research things"}},
	})

	toolResult := callBuiltinTool(t, service, agent, createAgentsCall)
	require.Equal(t, int32(codes.InvalidArgument), toolResult.GetError().GetCode())
	require.Equal(t, "agent 1 (\"researcher\"): no instructions: add `instructions`, its system prompt, which every sub-agent without a definition needs, and launch again", toolResult.GetError().GetMessage())
	require.Empty(t, listChildAgents(t, service, agent))
}

func TestBuiltinTools_CreateAgentsRefusesSubAgentsPastTheMost(t *testing.T) {
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) { opts.MaxSubAgents = 1 })
	agent := createTestAgent(t, service)
	createTestSubAgent(t, service, agent)
	createAgentsCall := newToolCall("call-1", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch",
		"agents":          []any{map[string]any{"title": "researcher", "task": "research things", "instructions": "You research."}},
	})

	toolResult := callBuiltinTool(t, service, agent, createAgentsCall)

	require.Contains(t, toolResult.GetContent(), "already has the 1 live sub-agents an agent may have: give the task to one of them with message_agent")
	require.Len(t, listChildAgents(t, service, agent), 1)
}

func TestBuiltinTools_CreateAgentsIsIdempotentByToolCallID(t *testing.T) {
	service := newTestService(t)
	service.aiService.setDefaultGeneration(textGeneration("done"))
	agent := createTestAgent(t, service)
	createAgentsCall := newToolCall("call-1", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch two",
		"agents": []any{
			map[string]any{"title": "one", "task": "task one", "instructions": "One."},
			map[string]any{"title": "two", "task": "task two", "instructions": "Two."},
		},
	})

	for range 2 {
		toolResult := callBuiltinTool(t, service, agent, createAgentsCall)
		require.Nil(t, toolResult.GetError())
		require.Equal(t, 2, strings.Count(toolResult.GetContent(), ": launched"), toolResult.GetContent())
	}

	subAgents := listChildAgents(t, service, agent)
	require.Len(t, subAgents, 2)
	for _, subAgent := range subAgents {
		require.Eventually(t, func() bool { return getAgent(t, service, subAgent.Name).State == agentpb.Agent_STATE_IDLE }, waitTimeout, waitTick)
		require.Len(t, sentMessages(t, service, subAgent.Name), 1)
	}
}

func TestBuiltinTools_CreateAgentsGatesDefinitions(t *testing.T) {
	service := newTestService(t)
	service.aiService.setDefaultGeneration(textGeneration("done"))
	agent := createTestAgent(t, service)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	createDefinitionRequest := &agentservicepb.CreateDefinitionRequest{
		Parent: agentRn.OrganizationRn().String(),
		Definition: &agentpb.Definition{
			Title: "reviewer",
			Spec:  &agentpb.AgentSpec{Instructions: "You review.", Model: testModel},
		},
	}
	definition, err := service.CreateDefinition(context.Background(), createDefinitionRequest)
	require.NoError(t, err)
	createAgentsCall := newToolCall("call-1", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch a reviewer",
		"agents":          []any{map[string]any{"title": "reviewer", "task": "review", "definition": definition.Name}},
	})

	toolResult := callBuiltinTool(t, service, agent, createAgentsCall)
	require.Equal(t, int32(codes.InvalidArgument), toolResult.GetError().GetCode())
	require.Contains(t, toolResult.GetError().GetMessage(), "may not launch definition")
	require.Empty(t, listChildAgents(t, service, agent))

	agent = createTestAgentWithSpec(t, service, agentRn.UserRn().String(), &agentpb.AgentSpec{
		Model:               testModel,
		SubAgentDefinitions: []string{definition.Name},
		MaxSubAgentDepth:    1,
	})
	toolResult = callBuiltinTool(t, service, agent, createAgentsCall)
	require.Nil(t, toolResult.GetError())
	subAgents := listChildAgents(t, service, agent)
	require.Len(t, subAgents, 1)
	require.Equal(t, definition.Name, subAgents[0].Definition)
	require.Equal(t, "You review.", subAgents[0].Spec.Instructions)
}

// A definition's open model and reasoning effort default to the caller's, as an ad-hoc sub-agent's do, or take the
// launch's; a model it fixes may not be changed, nor its instructions and tools given.
func TestBuiltinTools_CreateAgentsFillsWhatTheDefinitionLeavesOpen(t *testing.T) {
	service := newTestService(t)
	service.aiService.setDefaultGeneration(textGeneration("done"))
	user := newTestUser(t)
	openDefinition := createTestDefinition(t, service, user, &agentpb.AgentSpec{Instructions: "You review."})
	fixedDefinition := createTestDefinition(t, service, user, &agentpb.AgentSpec{Instructions: "You review.", Model: testModel})
	agent := createTestAgentWithSpec(t, service, user, &agentpb.AgentSpec{
		Model:               otherModel,
		ReasoningEffort:     aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		SubAgentDefinitions: []string{openDefinition.Name, fixedDefinition.Name},
		MaxSubAgentDepth:    1,
	})
	createAgentsCall := func(id string, subAgent map[string]any) *aipb.ToolCall {
		subAgent["title"], subAgent["task"] = "reviewer", "review"
		return newToolCall(id, createAgentsToolName, map[string]any{"tool_call_title": "Launch a reviewer", "agents": []any{subAgent}})
	}

	toolResult := callBuiltinTool(t, service, agent, createAgentsCall("call-1", map[string]any{"definition": openDefinition.Name}))
	require.Nil(t, toolResult.GetError(), toolResult.GetError().GetMessage())
	toolResult = callBuiltinTool(t, service, agent, createAgentsCall("call-2", map[string]any{"definition": openDefinition.Name, "model": testModel}))
	require.Nil(t, toolResult.GetError(), toolResult.GetError().GetMessage())
	toolResult = callBuiltinTool(t, service, agent, createAgentsCall("call-3", map[string]any{"definition": fixedDefinition.Name, "model": testModel}))
	require.Nil(t, toolResult.GetError(), toolResult.GetError().GetMessage())
	subAgents := listChildAgents(t, service, agent)
	require.Len(t, subAgents, 3)
	nameToSubAgent := map[string]*agentpb.Agent{}
	for _, subAgent := range subAgents {
		require.Equal(t, "You review.", subAgent.Spec.Instructions)
		require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, subAgent.Spec.ReasoningEffort)
		nameToSubAgent[subAgent.Definition+"/"+subAgent.Spec.Model] = subAgent
	}
	require.Contains(t, nameToSubAgent, openDefinition.Name+"/"+otherModel)
	require.Contains(t, nameToSubAgent, openDefinition.Name+"/"+testModel)
	require.Contains(t, nameToSubAgent, fixedDefinition.Name+"/"+testModel)

	for _, subAgent := range []map[string]any{
		{"definition": fixedDefinition.Name, "model": otherModel},
		{"definition": openDefinition.Name, "instructions": "You edit."},
	} {
		toolResult = callBuiltinTool(t, service, agent, createAgentsCall("call-4", subAgent))
		require.Equal(t, int32(codes.InvalidArgument), toolResult.GetError().GetCode())
	}
	require.Equal(t, "agent 1 (\"reviewer\"): definition "+fixedDefinition.Name+" fixes model to "+testModel+": omit it",
		callBuiltinTool(t, service, agent, createAgentsCall("call-5", map[string]any{"definition": fixedDefinition.Name, "model": otherModel})).GetError().GetMessage())
	require.Len(t, listChildAgents(t, service, agent), 3)
}

func TestBuiltinTools_CreateAgentsRejectsToolsTheCallerLacks(t *testing.T) {
	service := newTestReplica(t, newFakeAiService(), targetSelf, (&fakeHealthServer{}).register)
	agent := createTestAgent(t, service, healthCheckGrant)
	launchWithTools := func(id string, tools ...any) *aipb.ToolCall {
		return newToolCall(id, createAgentsToolName, map[string]any{
			"tool_call_title": "Launch",
			"agents":          []any{map[string]any{"title": "one", "task": "task", "instructions": "One.", "tools": tools}},
		})
	}

	toolResult := callBuiltinTool(t, service, agent, launchWithTools("call-1", map[string]any{"tool_set": "toolSets/other.Service"}))
	require.Equal(t,
		`agent 1 ("one"): you do not hold tool set toolSets/other.Service (held: `+healthCheckGrant+`)`,
		toolResult.GetError().GetMessage(),
	)

	toolResult = callBuiltinTool(t, service, agent, launchWithTools("call-2", map[string]any{"tool": "toolSets/other.Service/tools/Call"}))
	require.Equal(t,
		`agent 1 ("one"): you do not hold tool toolSets/other.Service/tools/Call (held: `+healthCheckGrant+`)`,
		toolResult.GetError().GetMessage(),
	)

	bareAgent := createTestAgent(t, service)
	toolResult = callBuiltinTool(t, service, bareAgent, launchWithTools("call-3", map[string]any{"tool": "toolSets/other.Service/tools/Call"}))
	require.Equal(t,
		`agent 1 ("one"): you do not hold tool toolSets/other.Service/tools/Call (you hold no tools)`,
		toolResult.GetError().GetMessage(),
	)

	require.Empty(t, listChildAgents(t, service, agent))
	require.Empty(t, listChildAgents(t, service, bareAgent))
}

func TestBuiltinTools_MessageAgentStaysInTheTree(t *testing.T) {
	service := newTestService(t)
	service.aiService.setDefaultGeneration(textGeneration("done"))
	agent := createTestAgent(t, service)
	subAgent := createTestSubAgent(t, service, agent)
	strangerAgent := createTestAgent(t, service)
	messageAgentCall := func(recipient string) *aipb.ToolCall {
		return newToolCall("call-"+recipient, messageAgentToolName, map[string]any{"tool_call_title": "Follow up", "agent": recipient, "message": "carry on"})
	}

	toolResult := callBuiltinTool(t, service, agent, messageAgentCall(strangerAgent.Name))
	require.Equal(t, int32(codes.PermissionDenied), toolResult.GetError().GetCode())
	toolResult = callBuiltinTool(t, service, agent, messageAgentCall(agent.Name))
	require.Equal(t, int32(codes.InvalidArgument), toolResult.GetError().GetCode())

	for range 2 {
		toolResult = callBuiltinTool(t, service, agent, messageAgentCall(subAgent.Name))
		require.Nil(t, toolResult.GetError())
	}
	require.Eventually(t, func() bool { return getAgent(t, service, subAgent.Name).State == agentpb.Agent_STATE_IDLE }, waitTimeout, waitTick)
	messages := sentMessages(t, service, subAgent.Name)
	require.Len(t, messages, 1)
	sender, _ := agentpb.Annotations.Sender.Get(messages[0])
	require.Equal(t, agent.Name, sender)
	require.Equal(t, "carry on", lastText(messages[0]))
}

func TestBuiltinTools_ListAgents(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	subAgent := createTestSubAgent(t, service, agent)
	createTestSubAgent(t, service, subAgent)

	toolResult := callBuiltinTool(t, service, agent, newToolCall("call-1", listAgentsToolName, map[string]any{"tool_call_title": "List"}))

	require.Nil(t, toolResult.GetError())
	agentValues := toolResult.GetStructuredContent().GetStructValue().GetFields()["agents"].GetListValue().GetValues()
	require.Len(t, agentValues, 1)
	agentFields := agentValues[0].GetStructValue().GetFields()
	require.Equal(t, subAgent.Name, agentFields["name"].GetStringValue())
	require.Equal(t, "sub-agent", agentFields["title"].GetStringValue())
	require.NotContains(t, agentFields, "spec")
}

func subAgentLabelsMask() *fieldmaskpb.FieldMask {
	return &fieldmaskpb.FieldMask{Paths: []string{"labels"}}
}

func TestBuiltinTools_UpdateLabels(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	updateAgentRequest := &agentservicepb.UpdateAgentRequest{
		Agent:      &agentpb.Agent{Name: agent.Name, Labels: map[string]string{"keep": "yes", "drop": "yes"}},
		UpdateMask: subAgentLabelsMask(),
	}
	_, err := service.UpdateAgent(context.Background(), updateAgentRequest)
	require.NoError(t, err)

	toolResult := callBuiltinTool(t, service, agent, newToolCall("call-1", updateLabelsToolName, map[string]any{
		"tool_call_title": "Publish progress",
		"set":             map[string]any{"progress": "half"},
		"remove":          []any{"drop"},
	}))

	require.Nil(t, toolResult.GetError())
	require.Equal(t, map[string]string{"keep": "yes", "progress": "half"}, getAgent(t, service, agent.Name).Labels)
	labelFields := toolResult.GetStructuredContent().GetStructValue().GetFields()["labels"].GetStructValue().GetFields()
	require.Equal(t, "half", labelFields["progress"].GetStringValue())

	toolResult = callBuiltinTool(t, service, agent, newToolCall("call-2", updateLabelsToolName, map[string]any{"tool_call_title": "Nothing"}))
	require.Equal(t, int32(codes.InvalidArgument), toolResult.GetError().GetCode())

	// Prefixed keys belong to the services and users defining them, the platform's and a host's alike.
	for _, key := range []string{"agent.ai.malonaz.com/agent", "kantoku.example.com/archived"} {
		toolResult = callBuiltinTool(t, service, agent, newToolCall("call-3", updateLabelsToolName, map[string]any{
			"tool_call_title": "Forge",
			"set":             map[string]any{key: "true"},
		}))
		require.Equal(t, int32(codes.PermissionDenied), toolResult.GetError().GetCode(), key)
		toolResult = callBuiltinTool(t, service, agent, newToolCall("call-4", updateLabelsToolName, map[string]any{
			"tool_call_title": "Clear",
			"remove":          []any{key},
		}))
		require.Equal(t, int32(codes.PermissionDenied), toolResult.GetError().GetCode(), key)
	}
}

func TestBuiltinTools_UpdateLabelsKeepsConcurrentKeys(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)

	var waitGroup sync.WaitGroup
	for i := range 10 {
		waitGroup.Go(func() {
			toolResult := callBuiltinTool(t, service, agent, newToolCall(fmt.Sprintf("call-%d", i), updateLabelsToolName, map[string]any{
				"tool_call_title": "Publish",
				"set":             map[string]any{fmt.Sprintf("key-%d", i): "set"},
			}))
			require.Nil(t, toolResult.GetError())
		})
	}
	waitGroup.Wait()

	require.Len(t, getAgent(t, service, agent.Name).Labels, 10)
}

func TestBuiltinTools_InvalidArgumentsAreErrorResults(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)

	toolResult := callBuiltinTool(t, service, agent, newToolCall("call-1", messageAgentToolName, map[string]any{"tool_call_title": "Send"}))

	require.Equal(t, int32(codes.InvalidArgument), toolResult.GetError().GetCode())
	require.Equal(t, messageAgentToolName, toolResult.GetToolName())
	require.Equal(t, "call-1", toolResult.GetToolCallId())
}
