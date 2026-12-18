package agent_service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/structpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	approvalModel        = "providers/mock/models/mock-1"
	approvalInstructions = "Must this call await the user's approval? Flag checks of the prod service; let any other check run."
)

// autoGrant returns a grant of a tool or tool set whose calls the approval policy classifies.
func autoGrant(name string) *agentpb.AgentSpec_ToolGrant {
	grant := toolGrant(name)
	grant.Approval = agentpb.AgentSpec_ToolGrant_APPROVAL_AUTO
	return grant
}

// createAutoAgent creates an agent whose grants are classified by policy.
func createAutoAgent(t *testing.T, service *testReplica, policy *agentpb.ApprovalPolicy, grants ...*agentpb.AgentSpec_ToolGrant) *agentpb.Agent {
	t.Helper()
	return createTestAgentWithSpec(t, service, newTestUser(t), &agentpb.AgentSpec{Model: testModel, Tools: grants, ApprovalPolicy: policy, MaxSubAgentDepth: 1})
}

// requireApproval answers the approval question with a probability.
func requireApproval(probability float64) *fakeDecision {
	return &fakeDecision{answers: []*aipb.Answer{{
		QuestionId: requireApprovalQuestion,
		Kind:       &aipb.Answer_Boolean{Boolean: &aipb.BooleanAnswer{Probability: probability}},
	}}}
}

// decisionParent returns the parent of an agent's decisions: its user.
func decisionParent(t *testing.T, agent *agentpb.Agent) string {
	t.Helper()
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	require.NoError(t, err)
	return (&aipb.OrganizationRn{Organization: agentRn.Organization}).UserRn(agentRn.User).String()
}

func TestApproval_ClearedCallsRunAndFlaggedCallsAwait(t *testing.T) {
	healthServer := &fakeHealthServer{}
	aiService := newFakeAiService()
	service := newTestReplica(t, aiService, func(opts *Opts) {
		targetSelf(opts)
		opts.DefaultApprovalDecisionModel = approvalModel
	}, healthServer.register)
	aiService.setDecide(func(request *aiservicepb.CreateDecisionRequest) *fakeDecision {
		if strings.Contains(request.GetDecision().GetInput()[0].GetText(), `"service":"prod"`) {
			return requireApproval(0.9)
		}
		return requireApproval(0.1)
	})
	agent := createAutoAgent(t, service, &agentpb.ApprovalPolicy{Instructions: approvalInstructions}, autoGrant(healthToolSet))
	stagingCall, prodCall := healthCheckCall("call-1", "staging"), healthCheckCall("call-2", "prod")
	aiService.script(agent.Chat, toolCallGeneration(stagingCall, prodCall), textGeneration("done"))
	sendText(t, service, agent.Name, "check")

	// Both calls were classified concurrently: the cleared one ran, the flagged one awaits with its decision.
	agent = waitForState(t, service, agent.Name, agentpb.Agent_STATE_AWAITING)
	parent := decisionParent(t, agent)
	stagingDecision := aiService.storedDecision(parent, approvalRequestID(agent.Chat, "call-1"))
	prodDecision := aiService.storedDecision(parent, approvalRequestID(agent.Chat, "call-2"))
	var assistantMessage string
	for _, message := range aiService.messages(agent.Chat) {
		if message.GetRole() == aipb.Role_ROLE_ASSISTANT {
			assistantMessage = message.GetName()
		}
	}
	require.Empty(t, cmp.Diff([]*agentpb.AwaitedToolCall{{
		ToolCallId:       "call-2",
		ToolName:         healthCheckTool,
		Tool:             healthCheckGrant,
		Title:            "Check prod",
		Message:          assistantMessage,
		Reason:           agentpb.AwaitedToolCall_REASON_APPROVAL,
		ApprovalDecision: prodDecision.GetName(),
	}}, agent.GetLatestTurn().GetAwaitedToolCalls(), protocmp.Transform()))
	require.Equal(t, []string{"staging"}, healthServer.checkedServices())
	stagingResult := toolResults(aiService.messages(agent.Chat))["call-1"]
	approvalDecision, _ := agentpb.Annotations.ApprovalDecision.Get(stagingResult)
	require.Equal(t, stagingDecision.GetName(), approvalDecision)

	// The question carries the policy verbatim; the input only the conversation and the call, as the service under the
	// agent's user.
	description := findTool(aiService.generateMessageRequests(agent.Chat)[0].GetToolSets()[0].GetTools(), healthCheckTool).GetDescription()
	arguments, err := ai.JSONMarshal(stagingCall.GetArguments())
	require.NoError(t, err)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	input := fmt.Sprintf("# Conversation\nUser: check\n\nAssistant calls %s\n\nAssistant calls %s\n\n"+
		"# Proposed tool call\nTool: %s (%s)\nDescription: %s\nArguments: %s",
		healthCheckTool, healthCheckTool, healthCheckTool, healthCheckGrant, description, arguments)
	decisionRequests := aiService.decisionRequestsByRequestID()
	require.Len(t, decisionRequests, 2)
	require.Empty(t, cmp.Diff(&aiservicepb.CreateDecisionRequest{
		Parent: parent,
		Decision: &aipb.Decision{
			Model: approvalModel,
			Labels: map[string]string{
				agentpb.Labels.Agent.GetKey():   agentRn.Agent,
				agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Approval,
			},
			Input: []*aipb.Block{ai.NewTextBlock(input)},
			Questions: []*aipb.Question{{
				Id:           requireApprovalQuestion,
				Instructions: approvalInstructions,
				Kind: &aipb.Question_Boolean{Boolean: &aipb.BooleanQuestion{
					TrueDescription:  "The call must await the user's approval.",
					FalseDescription: "The call may run without the user's approval.",
				}},
			}},
		},
		RequestId: approvalRequestID(agent.Chat, "call-1"),
	}, decisionRequests[approvalRequestID(agent.Chat, "call-1")], protocmp.Transform()))

	// Approved by the user, the flagged call runs, its result naming its approver.
	_, err = approve(t, service, agent.Name, "call-2")
	require.NoError(t, err)
	agent = waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, []string{"staging", "prod"}, healthServer.checkedServices())
	prodResult := toolResults(aiService.messages(agent.Chat))["call-2"]
	approvedBy, _ := agentpb.Annotations.ApprovedBy.Get(prodResult)
	require.Equal(t, agentRn.UserRn().String(), approvedBy)
	require.False(t, agentpb.Annotations.ApprovalDecision.Has(prodResult))
	require.Equal(t, 2, aiService.decisionCallCount())
}

func TestApproval_Verdicts(t *testing.T) {
	healthServer := &fakeHealthServer{}
	aiService := newFakeAiService()
	service := newTestReplica(t, aiService, func(opts *Opts) {
		targetSelf(opts)
		opts.DefaultApprovalDecisionModel = approvalModel
	}, healthServer.register)
	testCases := []struct {
		name     string
		decision *fakeDecision
		// Whether the call awaits approval, and whether it names the decision made.
		awaits      bool
		hasDecision bool
	}{
		{
			name:        "flagged at the threshold",
			decision:    requireApproval(0.5),
			awaits:      true,
			hasDecision: true,
		},
		{
			name:        "cleared below the threshold",
			decision:    requireApproval(0.49),
			hasDecision: true,
		},
		{
			name:        "refused",
			decision:    &fakeDecision{answers: []*aipb.Answer{{QuestionId: requireApprovalQuestion, Kind: &aipb.Answer_Refusal{Refusal: &aipb.Refusal{}}}}},
			awaits:      true,
			hasDecision: true,
		},
		{
			name:     "failed",
			decision: &fakeDecision{err: status.Errorf(codes.Unavailable, "provider down").Err()},
			awaits:   true,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			callCount := aiService.decisionCallCount()
			aiService.scriptDecisions(testCase.decision)
			agent := createAutoAgent(t, service, &agentpb.ApprovalPolicy{Instructions: approvalInstructions}, autoGrant(healthCheckGrant))
			aiService.script(agent.Chat, toolCallGeneration(healthCheckCall("call-1", agent.Name)), textGeneration("done"))
			sendText(t, service, agent.Name, "check")

			var recordedDecision string
			if testCase.awaits {
				agent = waitForState(t, service, agent.Name, agentpb.Agent_STATE_AWAITING)
				recordedDecision = agent.GetLatestTurn().GetAwaitedToolCalls()[0].GetApprovalDecision()
				require.NotContains(t, healthServer.checkedServices(), agent.Name)
			} else {
				agent = waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
				recordedDecision, _ = agentpb.Annotations.ApprovalDecision.Get(toolResults(aiService.messages(agent.Chat))["call-1"])
				require.Contains(t, healthServer.checkedServices(), agent.Name)
			}
			var decision string
			if testCase.hasDecision {
				decision = aiService.storedDecision(decisionParent(t, agent), approvalRequestID(agent.Chat, "call-1")).GetName()
				require.NotEmpty(t, decision)
			}
			require.Equal(t, decision, recordedDecision)
			require.Equal(t, callCount+1, aiService.decisionCallCount())
		})
	}
}

func TestApproval_ReadOnlyToolsSkipTheClassifier(t *testing.T) {
	aiService := newFakeAiService()
	service := newTestReplica(t, aiService, func(opts *Opts) {
		opts.ToolTargets = map[string]string{agentServiceName: opts.AdvertisedAddress}
		opts.DefaultApprovalDecisionModel = approvalModel
	})
	agent := createAutoAgent(t, service, &agentpb.ApprovalPolicy{Instructions: approvalInstructions},
		autoGrant("toolSets/"+agentServiceName+"/tools/GetAgent"))
	aiService.script(agent.Chat,
		toolCallGeneration(newToolCall("call-1", "AgentService_GetAgent", map[string]any{"tool_call_title": "Get myself", "name": agent.Name})),
		textGeneration("done"),
	)
	sendText(t, service, agent.Name, "who are you")

	agent = waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	toolResult := toolResults(aiService.messages(agent.Chat))["call-1"]
	require.Nil(t, toolResult.GetError())
	require.Equal(t, agent.Name, toolResult.GetStructuredContent().GetStructValue().GetFields()["name"].GetStringValue())
	require.Zero(t, aiService.decisionCallCount())
}

func TestApproval_TakeoverReusesTheDecisions(t *testing.T) {
	aiService := newFakeAiService()
	healthServer := &fakeHealthServer{}
	idleReplica := newTestReplica(t, aiService, func(opts *Opts) {
		opts.MaxConcurrentTurns = 0
		targetSelf(opts)
	})
	agent := createAutoAgent(t, idleReplica, &agentpb.ApprovalPolicy{Instructions: approvalInstructions}, autoGrant(healthCheckGrant))
	createMessage(t, aiService, agent.Chat, ai.NewUserMessage(ai.NewTextBlock("check")))
	assistantMessage := createMessage(t, aiService, agent.Chat, ai.NewAssistantMessage(
		ai.NewToolCallBlock(healthCheckCall("call-1", "prod")),
		ai.NewToolCallBlock(healthCheckCall("call-2", "staging")),
	))
	// A crash after classifying the calls, before recording the flagged one or answering the cleared one.
	parent := decisionParent(t, agent)
	decisions := map[string]*aipb.Decision{}
	for toolCallID, probability := range map[string]float64{"call-1": 0.9, "call-2": 0.1} {
		aiService.scriptDecisions(requireApproval(probability))
		createDecisionRequest := &aiservicepb.CreateDecisionRequest{
			Parent:    parent,
			Decision:  &aipb.Decision{Model: approvalModel, Input: []*aipb.Block{ai.NewTextBlock("before the crash")}, Questions: []*aipb.Question{{Id: requireApprovalQuestion, Instructions: approvalInstructions, Kind: &aipb.Question_Boolean{Boolean: &aipb.BooleanQuestion{}}}}},
			RequestId: approvalRequestID(agent.Chat, toolCallID),
		}
		decision, err := aiService.CreateDecision(asTestService(t), createDecisionRequest)
		require.NoError(t, err)
		decisions[toolCallID] = decision
	}
	crashTurn(t, idleReplica, agent.Name)

	service := newTestReplica(t, aiService, func(opts *Opts) {
		targetSelf(opts)
		opts.DefaultApprovalDecisionModel = approvalModel
	}, healthServer.register)

	// The takeover pays for no decision: the flagged call awaits, the cleared one may have run, so it is interrupted.
	agent = waitForState(t, service, agent.Name, agentpb.Agent_STATE_AWAITING)
	require.Empty(t, cmp.Diff([]*agentpb.AwaitedToolCall{{
		ToolCallId:       "call-1",
		ToolName:         healthCheckTool,
		Tool:             healthCheckGrant,
		Title:            "Check prod",
		Message:          assistantMessage.GetName(),
		Reason:           agentpb.AwaitedToolCall_REASON_APPROVAL,
		ApprovalDecision: decisions["call-1"].GetName(),
	}}, agent.GetLatestTurn().GetAwaitedToolCalls(), protocmp.Transform()))
	require.Equal(t, 2, aiService.decisionCallCount())
	require.Empty(t, healthServer.checkedServices())
	interruptedResult := toolResults(aiService.messages(agent.Chat))["call-2"]
	require.Contains(t, interruptedResult.GetError().GetMessage(), "interrupted")
	approvalDecision, _ := agentpb.Annotations.ApprovalDecision.Get(interruptedResult)
	require.Equal(t, decisions["call-2"].GetName(), approvalDecision)
}

func TestApproval_SubAgentsInheritThePolicy(t *testing.T) {
	service := newTestService(t)
	policy := &agentpb.ApprovalPolicy{Instructions: approvalInstructions}
	userRn, err := agentpb.ParseUserRn(newTestUser(t))
	require.NoError(t, err)
	parent := &agentpb.Agent{
		Name: userRn.AgentRn("parent").String(),
		Spec: &agentpb.AgentSpec{Model: testModel, Tools: []*agentpb.AgentSpec_ToolGrant{autoGrant("toolSets/pkg.Auto/tools/Call")}, ApprovalPolicy: policy, MaxSubAgentDepth: 1},
	}

	arguments := &agentservicepb.CreateAgentsToolArguments_SubAgent{Title: "child", Instructions: "Child."}
	subAgent, err := service.newSubAgent(context.Background(), parent, arguments)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(&agentpb.AgentSpec{
		Instructions:   "Child.",
		Model:          testModel,
		Tools:          []*agentpb.AgentSpec_ToolGrant{autoGrant("toolSets/pkg.Auto/tools/Call")},
		ApprovalPolicy: policy,
	}, subAgent.GetSpec(), protocmp.Transform()))

	// AUTO sits between NOT_REQUIRED and UNSPECIFIED: a sub-agent may tighten it, never loosen it.
	grant := func(name string, approval agentpb.AgentSpec_ToolGrant_Approval) *agentpb.AgentSpec_ToolGrant {
		grant := toolGrant(name)
		grant.Approval = approval
		return grant
	}
	parentTools := []*agentpb.AgentSpec_ToolGrant{
		grant("toolSets/pkg.Auto/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_AUTO),
		grant("toolSets/pkg.Loose/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_NOT_REQUIRED),
		grant("toolSets/pkg.Policy/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_UNSPECIFIED),
	}
	tools, err := subAgentTools(parentTools, []*agentpb.AgentSpec_ToolGrant{
		grant("toolSets/pkg.Auto/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_REQUIRED),
		grant("toolSets/pkg.Loose/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_AUTO),
	})
	require.NoError(t, err)
	require.Empty(t, cmp.Diff([]*agentpb.AgentSpec_ToolGrant{
		grant("toolSets/pkg.Auto/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_REQUIRED),
		grant("toolSets/pkg.Loose/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_AUTO),
	}, tools, protocmp.Transform()))
	_, err = subAgentTools(parentTools, []*agentpb.AgentSpec_ToolGrant{grant("toolSets/pkg.Auto/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_NOT_REQUIRED)})
	require.ErrorContains(t, err, "may not loosen")
	_, err = subAgentTools(parentTools, []*agentpb.AgentSpec_ToolGrant{grant("toolSets/pkg.Policy/tools/Call", agentpb.AgentSpec_ToolGrant_APPROVAL_AUTO)})
	require.ErrorContains(t, err, "may not loosen")
}

func TestApproval_SpecValidation(t *testing.T) {
	testCases := []struct {
		name            string
		spec            *agentpb.AgentSpec
		expectedRuleIDs []string
	}{
		{
			name: "auto with instructions",
			spec: &agentpb.AgentSpec{
				Tools:          []*agentpb.AgentSpec_ToolGrant{autoGrant(healthCheckGrant)},
				ApprovalPolicy: &agentpb.ApprovalPolicy{Instructions: approvalInstructions},
			},
		},
		{
			name:            "auto without a policy",
			spec:            &agentpb.AgentSpec{Tools: []*agentpb.AgentSpec_ToolGrant{autoGrant(healthCheckGrant)}},
			expectedRuleIDs: []string{"agent_spec.approval_policy_instructions"},
		},
		{
			name: "auto without instructions",
			spec: &agentpb.AgentSpec{
				Tools:          []*agentpb.AgentSpec_ToolGrant{autoGrant(healthCheckGrant)},
				ApprovalPolicy: &agentpb.ApprovalPolicy{},
			},
			expectedRuleIDs: []string{"agent_spec.approval_policy_instructions"},
		},
		{
			name: "oversized instructions",
			spec: &agentpb.AgentSpec{
				ApprovalPolicy: &agentpb.ApprovalPolicy{Instructions: strings.Repeat("x", 16385)},
			},
			expectedRuleIDs: []string{"string.max_len"},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := protovalidate.Validate(proto.CloneOf(testCase.spec))
			var ruleIDs []string
			var validationError *protovalidate.ValidationError
			if errors.As(err, &validationError) {
				for _, violation := range validationError.Violations {
					ruleIDs = append(ruleIDs, violation.Proto.GetRuleId())
				}
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, testCase.expectedRuleIDs, ruleIDs)
		})
	}
}

func TestApproval_FailsClosedWithoutModelOrInstructions(t *testing.T) {
	testCases := []struct {
		name   string
		model  string
		policy *agentpb.ApprovalPolicy
	}{
		{name: "no decision model", policy: &agentpb.ApprovalPolicy{Instructions: approvalInstructions}},
		{name: "no instructions", model: approvalModel, policy: &agentpb.ApprovalPolicy{}},
		{name: "no policy", model: approvalModel},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			service := newTestReplica(t, newFakeAiService(), func(opts *Opts) { opts.DefaultApprovalDecisionModel = testCase.model })
			userRn, err := agentpb.ParseUserRn(newTestUser(t))
			require.NoError(t, err)
			agent := &agentpb.Agent{
				Name: userRn.AgentRn("agent").String(),
				Spec: &agentpb.AgentSpec{Model: testModel, ApprovalPolicy: testCase.policy},
			}
			verdict := service.classifyToolCall(context.Background(), agent, nil, &methodTool{resourceName: healthCheckGrant}, healthCheckCall("call-1", "prod"))
			require.Equal(t, approvalVerdict{flagged: true}, verdict)
			require.Zero(t, service.aiService.decisionCallCount())
		})
	}
}

func TestApproval_DecisionInputIsBounded(t *testing.T) {
	arguments, err := structpb.NewStruct(map[string]any{"service": strings.Repeat("p", approvalArgumentsMaxLength)})
	require.NoError(t, err)
	toolCall := &aipb.ToolCall{Id: "call-1", Name: healthCheckTool, Arguments: arguments}
	agent := &agentpb.Agent{
		Name: "organizations/org/users/user/agents/agent",
		Chat: "organizations/org/users/user/chats/chat",
		Spec: &agentpb.AgentSpec{ApprovalPolicy: &agentpb.ApprovalPolicy{Instructions: approvalInstructions}},
	}
	messages := []*aipb.Message{
		ai.NewUserMessage(ai.NewTextBlock("check prod"), ai.NewImageBlock(ai.NewImageFromURL("https://example.com/a.png"))),
		ai.NewUserMessage(ai.NewTextBlock(strings.Repeat("u", approvalMessageMaxLength+1))),
		ai.NewAssistantMessage(ai.NewTextBlock("Checking."), ai.NewToolCallBlock(toolCall)),
	}
	methodTool := &methodTool{resourceName: healthCheckGrant, description: strings.Repeat("d", approvalMessageMaxLength+1)}

	createDecisionRequest, err := newApprovalDecisionRequest(agent, approvalModel, messages, methodTool, toolCall)
	require.NoError(t, err)
	input := "# Conversation\nUser: check prod\n[1 attached image(s)]\n\nUser: " + strings.Repeat("u", approvalMessageMaxLength) +
		"\n\nAssistant: Checking.\n\nAssistant calls " + healthCheckTool + "\n\n# Proposed tool call\nTool: " + healthCheckTool +
		" (" + healthCheckGrant + ")\nDescription: " + strings.Repeat("d", approvalMessageMaxLength) +
		"\nArguments: " + `{"service":"` + strings.Repeat("p", approvalArgumentsMaxLength-len(`{"service":"`))
	require.Equal(t, []*aipb.Block{ai.NewTextBlock(input)}, createDecisionRequest.GetDecision().GetInput())

	_, err = newApprovalDecisionRequest(&agentpb.Agent{Name: "agents/agent"}, approvalModel, nil, methodTool, toolCall)
	require.ErrorContains(t, err, "parsing agent name")
}

func TestApproval_Flagged(t *testing.T) {
	boolean := func(questionID string, probability float64) *aipb.Answer {
		return &aipb.Answer{QuestionId: questionID, Kind: &aipb.Answer_Boolean{Boolean: &aipb.BooleanAnswer{Probability: probability}}}
	}
	testCases := []struct {
		name            string
		answers         []*aipb.Answer
		expectedFlagged bool
		errorContains   string
	}{
		{name: "below the threshold", answers: []*aipb.Answer{boolean(requireApprovalQuestion, 0.49)}},
		{name: "at the threshold", answers: []*aipb.Answer{boolean(requireApprovalQuestion, 0.5)}, expectedFlagged: true},
		{
			name:            "refused",
			answers:         []*aipb.Answer{{QuestionId: requireApprovalQuestion, Kind: &aipb.Answer_Refusal{Refusal: &aipb.Refusal{}}}},
			expectedFlagged: true,
			errorContains:   "refused",
		},
		{name: "another question only", answers: []*aipb.Answer{boolean("other", 0)}, expectedFlagged: true, errorContains: "answered no"},
		{name: "no answer", expectedFlagged: true, errorContains: "answered no"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			decision := &aipb.Decision{Name: "organizations/org/users/user/decisions/decision", Answers: testCase.answers}
			flagged, err := approvalFlagged(decision)
			require.Equal(t, testCase.expectedFlagged, flagged)
			if testCase.errorContains == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, testCase.errorContains)
		})
	}
}
