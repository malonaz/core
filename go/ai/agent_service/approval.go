package agent_service

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

const (
	approvalDecisionTimeout = 10 * time.Second
	// approvalThreshold is the probability of requiring approval at or above which a call awaits it.
	approvalThreshold       = 0.5
	requireApprovalQuestion = "require_approval"
	// The recent user messages an approval decision reads, and the bounds on each part of its input.
	approvalUserMessageCount   = 3
	approvalMessageMaxLength   = 2000
	approvalArgumentsMaxLength = 8000
)

// recentUserMessagesFilter lists the user messages of a chat's conversation history.
var recentUserMessagesFilter = ai.HistoryFilter + " AND role = ROLE_USER"

// approvalVerdict is the approval policy's verdict on a call to a tool granted with APPROVAL_AUTO.
type approvalVerdict struct {
	// The decision, empty when none could be made.
	decision string
	// Whether the call awaits approval: flagged by the decision, or failed closed.
	flagged bool
}

// approvalRequestID derives the request id of the decision on a call, so a turn replayed after a crash reuses it.
func approvalRequestID(chat, toolCallID string) string {
	return uuid.NewV5(decisionNamespace, "agent-approval/"+chat+"/"+toolCallID).String()
}

// classifyToolCalls asks the approval policy, concurrently, about the calls it classifies, and records its verdicts
// for awaitedToolCall and persistToolResult. A call it cannot classify awaits approval.
func (r *turnRunner) classifyToolCalls(ctx context.Context, calls []*aipb.ToolCall) error {
	r.toolCallIDToVerdict = map[string]approvalVerdict{}
	var classifiedToolCalls []*aipb.ToolCall
	var methodTools []*methodTool
	for _, toolCall := range calls {
		if methodTool, ok := r.toolbox.classified(toolCall); ok && toolCall.GetResult() == nil {
			classifiedToolCalls = append(classifiedToolCalls, toolCall)
			methodTools = append(methodTools, methodTool)
		}
	}
	if len(classifiedToolCalls) == 0 {
		return nil
	}
	if err := r.fence(ctx); err != nil {
		return err
	}
	verdicts := make([]approvalVerdict, len(classifiedToolCalls))
	messages, err := r.approvalContext(ctx)
	if err != nil {
		r.service.log.Warn("reading the context of tool calls to classify: they await approval", "agent", r.agent.GetName(), "error", err)
		for i := range verdicts {
			verdicts[i] = approvalVerdict{flagged: true}
		}
	} else {
		var eg errgroup.Group
		for i, toolCall := range classifiedToolCalls {
			eg.Go(func() error {
				verdicts[i] = r.service.classifyToolCall(ctx, r.agent, messages, methodTools[i], toolCall)
				return nil
			})
		}
		_ = eg.Wait()
	}
	for i, toolCall := range classifiedToolCalls {
		r.toolCallIDToVerdict[toolCall.GetId()] = verdicts[i]
	}
	return nil
}

// approvalContext returns the messages an approval decision reads: the recent user messages, oldest first, then the
// assistant message proposing the calls. Tool results are left out: what a tool returned must not sway the verdict.
func (r *turnRunner) approvalContext(ctx context.Context) ([]*aipb.Message, error) {
	listMessagesRequest := &aiservicepb.ListMessagesRequest{
		Parent:   r.agent.GetChat(),
		Filter:   recentUserMessagesFilter,
		OrderBy:  "create_time desc",
		PageSize: approvalUserMessageCount,
	}
	listMessagesResponse, err := r.service.aiServiceClient.ListMessages(ctx, listMessagesRequest)
	if err != nil {
		return nil, status.FromError(err, "listing recent user messages").Err()
	}
	messages := slices.Clone(listMessagesResponse.GetMessages())
	slices.Reverse(messages)
	r.assistantMessageMutex.Lock()
	defer r.assistantMessageMutex.Unlock()
	return append(messages, r.assistantMessage), nil
}

// classifyToolCall asks the agent's approval policy whether a call awaits approval, as the service under the agent's
// user. It fails closed: without a decision model or instructions, on an error, a timeout or a refusal, the call awaits
// approval.
func (s *Service) classifyToolCall(ctx context.Context, agent *agentpb.Agent, messages []*aipb.Message, methodTool *methodTool, toolCall *aipb.ToolCall) approvalVerdict {
	log := s.log.With("agent", agent.GetName(), "tool_call", toolCall.GetId())
	if s.opts.DefaultApprovalDecisionModel == "" {
		log.Warn("no approval decision model: the tool call awaits approval")
		return approvalVerdict{flagged: true}
	}
	if agent.GetSpec().GetApprovalPolicy().GetInstructions() == "" {
		log.Warn("no approval policy instructions: the tool call awaits approval")
		return approvalVerdict{flagged: true}
	}
	createDecisionRequest, err := newApprovalDecisionRequest(agent, s.opts.DefaultApprovalDecisionModel, messages, methodTool, toolCall)
	if err != nil {
		log.Warn("building the approval decision: the tool call awaits approval", "error", err)
		return approvalVerdict{flagged: true}
	}
	decisionCtx, cancel := context.WithTimeout(ctx, approvalDecisionTimeout)
	defer cancel()
	decision, err := s.aiServiceClient.CreateDecision(s.asService(decisionCtx), createDecisionRequest)
	if err != nil {
		log.Warn("classifying the tool call failed: it awaits approval", "error", err)
		return approvalVerdict{flagged: true}
	}
	if agentRn, err := agentpb.ParseAgentRn(agent.GetName()); err == nil {
		s.recordSpend(agentRn.UserRn(), decision.GetPrice())
	}
	flagged, err := approvalFlagged(decision)
	if err != nil {
		log.Warn("reading the approval decision: the tool call awaits approval", "error", err)
	}
	return approvalVerdict{decision: decision.GetName(), flagged: flagged}
}

// newApprovalDecisionRequest builds the decision on a call, under the agent's user. The question asks the policy's
// instructions verbatim; the input holds only data: the conversation and the call, each part bounded.
func newApprovalDecisionRequest(agent *agentpb.Agent, model string, messages []*aipb.Message, methodTool *methodTool, toolCall *aipb.ToolCall) (*aiservicepb.CreateDecisionRequest, error) {
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, fmt.Errorf("parsing agent name: %w", err)
	}
	arguments, err := ai.JSONMarshal(toolCall.GetArguments())
	if err != nil {
		return nil, fmt.Errorf("marshaling tool call arguments: %w", err)
	}
	input := fmt.Sprintf("# Conversation\n%s\n\n# Proposed tool call\nTool: %s (%s)\nDescription: %s\nArguments: %s",
		approvalConversation(messages), toolCall.GetName(), methodTool.resourceName,
		ai.TruncateRunes(methodTool.description, approvalMessageMaxLength), ai.TruncateRunes(string(arguments), approvalArgumentsMaxLength))
	return &aiservicepb.CreateDecisionRequest{
		Parent: (&aipb.OrganizationRn{Organization: agentRn.Organization}).UserRn(agentRn.User).String(),
		Decision: &aipb.Decision{
			Model: model,
			Labels: map[string]string{
				agentpb.Labels.Agent.GetKey():   agentRn.Agent,
				agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Approval,
			},
			Input: []*aipb.Block{ai.NewTextBlock(input)},
			Questions: []*aipb.Question{{
				Id:           requireApprovalQuestion,
				Instructions: agent.GetSpec().GetApprovalPolicy().GetInstructions(),
				Kind: &aipb.Question_Boolean{
					Boolean: &aipb.BooleanQuestion{
						TrueDescription:  "The call must await the user's approval.",
						FalseDescription: "The call may run without the user's approval.",
					},
				},
			}},
		},
		RequestId: approvalRequestID(agent.GetChat(), toolCall.GetId()),
	}, nil
}

// approvalConversation renders the messages a decision reads: user messages' text, the assistant's text and calls.
func approvalConversation(messages []*aipb.Message) string {
	var parts []string
	for _, message := range messages {
		switch message.GetRole() {
		case aipb.Role_ROLE_USER:
			if text := ai.MessageText(message); text != "" {
				parts = append(parts, "User: "+ai.TruncateRunes(text, approvalMessageMaxLength))
			}
		case aipb.Role_ROLE_ASSISTANT:
			for _, block := range message.GetBlocks() {
				switch {
				case block.GetText() != "":
					parts = append(parts, "Assistant: "+ai.TruncateRunes(block.GetText(), approvalMessageMaxLength))
				case block.GetToolCall() != nil:
					parts = append(parts, "Assistant calls "+block.GetToolCall().GetName())
				}
			}
		}
	}
	return strings.Join(parts, "\n\n")
}

// approvalFlagged reports whether a decision flags its call as awaiting approval. A refusal or a missing answer flags
// it, with an error saying why.
func approvalFlagged(decision *aipb.Decision) (bool, error) {
	for _, answer := range decision.GetAnswers() {
		if answer.GetQuestionId() != requireApprovalQuestion {
			continue
		}
		if answer.GetBoolean() == nil {
			return true, fmt.Errorf("decision %s refused to answer", decision.GetName())
		}
		return answer.GetBoolean().GetProbability() >= approvalThreshold, nil
	}
	return true, fmt.Errorf("decision %s answered no %s question", decision.GetName(), requireApprovalQuestion)
}
