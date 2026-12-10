package agent_service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/malonaz/core/gengo/ai/agent/model"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/uuid"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
)

const (
	// forkContextMessageID is the fixed id of the compacted handoff message seeded into a forked agent's chat.
	forkContextMessageID = "fork-context"
	// forkTranscriptMaxRunes caps the formatted source transcript sent to the compaction model.
	forkTranscriptMaxRunes = 120_000
	// forkToolArgsMaxRunes caps a single tool call's formatted arguments in the compaction transcript.
	forkToolArgsMaxRunes = 300
	// forkToolResultMaxRunes caps a single tool result's formatted output in the compaction transcript.
	forkToolResultMaxRunes = 800

	forkCompactionPrompt = "Summarize the conversation below as a concise handoff so a new agent session can immediately " +
		"answer side questions or continue work with full context. Include: (1) the user's goal, (2) key files, symbols, " +
		"resources, and commands mentioned, (3) decisions made and findings so far, and (4) current state and open " +
		"questions. Be dense and factual; plain markdown, at most 500 words."
)

// ForkAgent creates a new root agent seeded with a compacted summary of the source agent's transcript.
func (s *Service) ForkAgent(ctx context.Context, request *agentservicepb.ForkAgentRequest) (*agentpb.Agent, error) {
	sourceRn, err := agentpb.ParseAgentRn(request.GetName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing source agent name: %v", err).Err()
	}
	userRn := sourceRn.UserRn()

	// Before any check: a replay returns its agent whatever the request or source now says.
	if request.GetRequestId() != "" {
		agentModel, err := s.agentPostgresStore.GetAgentByRequestID(ctx, userRn.Organization, userRn.User, request.GetRequestId())
		if err == nil {
			agent, err := agentModel.ToPb()
			if err != nil {
				return nil, status.Errorf(codes.Internal, "converting agent from model to pb: %v", err).Err()
			}
			return agent, nil
		}
		if !errors.Is(err, model.ErrAgentNotExist) {
			return nil, status.Errorf(codes.Internal, "getting agent by request id: %v", err).Err()
		}
	}

	if err := s.checkSpendLimit(ctx, userRn); err != nil {
		return nil, err
	}

	var sender requester
	if request.GetMessage() != nil {
		if request.GetMessage().GetRole() != aipb.Role_ROLE_USER {
			return nil, status.Errorf(codes.InvalidArgument, "message must be a USER message").Err()
		}
		sender, err = requesterOf(ctx)
		if err != nil {
			return nil, err
		}
		if principal, ok := agentpb.Annotations.Sender.Get(request.GetMessage()); ok && principal != sender.principal {
			return nil, status.Errorf(codes.InvalidArgument, "the message's sender %s is not the caller, %s", principal, sender.principal).Err()
		}
	}

	getAgentRequest := &agentservicepb.GetAgentRequest{Name: request.GetName(), View: agentpb.AgentView_AGENT_VIEW_FULL}
	sourceAgent, err := s.GetAgent(ctx, getAgentRequest)
	if err != nil {
		return nil, err
	}
	if sourceAgent.GetDeleteTime() != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "source agent %s is deleted", sourceAgent.GetName()).Err()
	}

	agentID := request.GetAgentId()
	if agentID == "" {
		agentID = aip.NewSystemGeneratedBase32ResourceID()
	}
	requestID := request.GetRequestId()
	if requestID == "" {
		requestID = uuid.MustNewV7().String()
	}
	forkedRn := userRn.AgentRn(agentID)

	spec, err := s.resolveForkSpec(ctx, forkedRn, sourceAgent, request.GetModel(), request.GetReasoningEffort())
	if err != nil {
		return nil, err
	}

	transcript, err := s.formatForkTranscript(ctx, sourceAgent, request.GetUpToMessage())
	if err != nil {
		return nil, err
	}

	var summary string
	if transcript != "" {
		compactionModel := sourceAgent.GetSpec().GetModel()
		if compactionModel == "" {
			compactionModel = spec.GetModel()
		}
		summary, err = s.compactTranscript(ctx, sourceAgent, sourceRn, compactionModel, transcript, requestID)
		if err != nil {
			return nil, err
		}
	}

	title := request.GetTitle()
	if title == "" && sourceAgent.GetTitle() != "" {
		title = "Fork of " + sourceAgent.GetTitle()
		if runes := []rune(title); len(runes) > titleMaxLength {
			title = strings.TrimSpace(string(runes[:titleMaxLength]))
		}
	}

	forkedAgent := &agentpb.Agent{
		Name:       forkedRn.String(),
		Title:      title,
		Definition: sourceAgent.GetDefinition(),
		Spec:       spec,
		State:      agentpb.Agent_STATE_IDLE,
	}
	agentpb.Annotations.ForkedFrom.Set(forkedAgent, sourceAgent.GetName())

	createChatRequest := &aiservicepb.CreateChatRequest{
		Parent:    (&aipb.OrganizationRn{Organization: userRn.Organization}).UserRn(userRn.User).String(),
		Chat:      &aipb.Chat{Title: title, Labels: map[string]string{agentpb.Labels.Agent.GetKey(): agentID}},
		RequestId: uuid.NewV5(agentNamespace, requestID).String(),
	}
	chat, err := s.aiServiceClient.CreateChat(s.asService(ctx), createChatRequest)
	if err != nil {
		return nil, status.FromError(err, "creating chat").Err()
	}
	forkedAgent.Chat = chat.GetName()

	var createdAgent *agentpb.Agent
	if err := s.transact(ctx, func(ctx context.Context, t *txn) error {
		var err error
		createdAgent, err = t.createAgent(ctx, requestID, proto.CloneOf(forkedAgent))
		return err
	}); err != nil {
		return nil, err
	}

	if err := s.seedForkedChat(ctx, createdAgent, sourceAgent, summary); err != nil {
		return nil, err
	}

	if request.GetMessage() != nil {
		messageRequestID := uuid.NewV5(agentNamespace, "fork-message/"+requestID).String()
		return s.messageAgent(ctx, createdAgent.GetName(), request.GetMessage(), sender, messageRequestID, false)
	}
	return createdAgent, nil
}

// resolveForkSpec derives the forked agent's spec from the source agent, applying any model or reasoning effort
// overrides while respecting a definition's fixed fields.
func (s *Service) resolveForkSpec(
	ctx context.Context,
	forkedRn *agentpb.AgentRn,
	sourceAgent *agentpb.Agent,
	modelOverride string,
	reasoningEffortOverride aipb.ReasoningEffort,
) (*agentpb.AgentSpec, error) {
	spec := proto.CloneOf(sourceAgent.GetSpec())
	if spec == nil {
		spec = &agentpb.AgentSpec{}
	}
	if modelOverride != "" || reasoningEffortOverride != aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED {
		if sourceAgent.GetDefinition() != "" {
			launch := &agentpb.AgentSpec{
				Model:           modelOverride,
				ReasoningEffort: reasoningEffortOverride,
			}
			if launch.Model == "" {
				launch.Model = spec.GetModel()
			}
			if launch.ReasoningEffort == aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED {
				launch.ReasoningEffort = spec.GetReasoningEffort()
			}
			resolved, err := s.definitionSpec(ctx, forkedRn, sourceAgent.GetDefinition(), launch, nil)
			if err != nil {
				return nil, err
			}
			spec.Model = resolved.GetModel()
			spec.ReasoningEffort = resolved.GetReasoningEffort()
		} else {
			if modelOverride != "" {
				spec.Model = modelOverride
			}
			if reasoningEffortOverride != aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED {
				spec.ReasoningEffort = reasoningEffortOverride
			}
		}
	}
	spec.MaxSubAgentDepth = max(0, min(spec.GetMaxSubAgentDepth(), s.maxSubAgentDepth(forkedRn.UserRn())))
	return spec, nil
}

// formatForkTranscript reads the source agent's live chat messages (up to upToMessage when set) and renders them as a
// compact text transcript for the summarizer.
func (s *Service) formatForkTranscript(ctx context.Context, sourceAgent *agentpb.Agent, upToMessage string) (string, error) {
	listMessagesRequest := &aiservicepb.ListMessagesRequest{
		Parent:  sourceAgent.GetChat(),
		Filter:  ai.HistoryFilter,
		OrderBy: "create_time asc",
	}
	messages, err := aip.Paginate[*aipb.Message](s.asService(ctx), listMessagesRequest, s.aiServiceClient.ListMessages)
	if err != nil {
		return "", status.FromError(err, "listing source chat messages").Err()
	}

	if upToMessage != "" {
		cutoff := -1
		for i, message := range messages {
			if message.GetName() == upToMessage {
				cutoff = i
				break
			}
		}
		if cutoff < 0 {
			return "", status.Errorf(codes.NotFound, "message %s not found in agent %s's chat", upToMessage, sourceAgent.GetName()).Err()
		}
		messages = messages[:cutoff+1]
	}

	var parts []string
	for _, message := range messages {
		if message.GetRole() == aipb.Role_ROLE_SYSTEM {
			continue
		}
		if superseded, _ := aip.GetLabel(message, aipb.Labels.Superseded.GetKey()); superseded == aip.LabelValueTrue {
			continue
		}
		if formatted := formatForkMessage(message); formatted != "" {
			parts = append(parts, formatted)
		}
	}
	transcript := strings.Join(parts, "\n\n")
	if runes := []rune(transcript); len(runes) > forkTranscriptMaxRunes {
		transcript = "[...earlier transcript omitted...]\n\n" + string(runes[len(runes)-forkTranscriptMaxRunes:])
	}
	return transcript, nil
}

// formatForkMessage renders one chat message for the compaction prompt, skipping thoughts and bounding tool payloads.
func formatForkMessage(message *aipb.Message) string {
	var lines []string
	for _, block := range message.GetBlocks() {
		switch content := block.GetContent().(type) {
		case *aipb.Block_Text:
			if text := strings.TrimSpace(content.Text); text != "" {
				lines = append(lines, text)
			}
		case *aipb.Block_Image:
			lines = append(lines, "[image attachment]")
		case *aipb.Block_Document:
			lines = append(lines, "[document attachment]")
		case *aipb.Block_ToolCall:
			args := ""
			if content.ToolCall.GetArguments() != nil {
				if raw, err := pbutil.JSONMarshal(content.ToolCall.GetArguments()); err == nil {
					args = truncateRunes(string(raw), forkToolArgsMaxRunes)
				}
			}
			lines = append(lines, fmt.Sprintf("[tool_call %s(%s)]", content.ToolCall.GetName(), args))
		case *aipb.Block_ToolResult:
			resultText := formatToolResultForFork(content.ToolResult)
			if content.ToolResult.GetError() != nil {
				lines = append(lines, fmt.Sprintf("[tool_error %s: %s]", content.ToolResult.GetToolName(), resultText))
			} else {
				lines = append(lines, fmt.Sprintf("[tool_result %s: %s]", content.ToolResult.GetToolName(), resultText))
			}
		}
	}
	if len(lines) == 0 {
		return ""
	}
	role := strings.TrimPrefix(message.GetRole().String(), "ROLE_")
	return role + ":\n" + strings.Join(lines, "\n")
}

func formatToolResultForFork(result *aipb.ToolResult) string {
	switch outcome := result.GetResult().(type) {
	case *aipb.ToolResult_Content:
		return truncateRunes(strings.TrimSpace(outcome.Content), forkToolResultMaxRunes)
	case *aipb.ToolResult_StructuredContent:
		if raw, err := pbutil.JSONMarshal(outcome.StructuredContent); err == nil {
			return truncateRunes(string(raw), forkToolResultMaxRunes)
		}
	case *aipb.ToolResult_Error:
		return truncateRunes(outcome.Error.GetMessage(), forkToolResultMaxRunes)
	case *aipb.ToolResult_ContentBlocks:
		var parts []string
		for _, block := range outcome.ContentBlocks.GetBlocks() {
			if text := strings.TrimSpace(block.GetText()); text != "" {
				parts = append(parts, text)
			}
		}
		return truncateRunes(strings.Join(parts, "\n"), forkToolResultMaxRunes)
	}
	return ""
}

func truncateRunes(text string, limit int) string {
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	return string(runes[:limit]) + "..."
}

// compactTranscript summarizes transcript as the source agent's owner in a scratch chat labelled purpose=fork.
func (s *Service) compactTranscript(
	ctx context.Context,
	sourceAgent *agentpb.Agent,
	sourceRn *agentpb.AgentRn,
	modelName string,
	transcript string,
	requestID string,
) (string, error) {
	createChatRequest := &aiservicepb.CreateChatRequest{
		Parent: (&aipb.OrganizationRn{Organization: sourceRn.Organization}).UserRn(sourceRn.User).String(),
		Chat: &aipb.Chat{Labels: map[string]string{
			agentpb.Labels.Agent.GetKey():   sourceRn.Agent,
			agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Fork,
		}},
		RequestId: uuid.NewV5(agentNamespace, "fork/"+requestID).String(),
	}
	chat, err := s.aiServiceClient.CreateChat(s.asService(ctx), createChatRequest)
	if err != nil {
		return "", status.FromError(err, "creating fork compaction chat").Err()
	}

	sourceToolbox := &toolbox{service: s, agent: sourceAgent}
	ownerCtx, err := sourceToolbox.asOwner(ctx)
	if err != nil {
		return "", err
	}

	generateMessageRequest := &aiservicepb.GenerateMessageRequest{
		Parent:        chat.GetName(),
		Model:         modelName,
		Messages:      []*aipb.Message{ai.NewUserMessage(ai.NewTextBlock(forkCompactionPrompt + "\n\n" + transcript))},
		Configuration: &aiservicepb.MessageGenerationConfiguration{ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW},
	}
	generateMessageResponse, err := s.aiServiceClient.GenerateMessage(ownerCtx, generateMessageRequest)
	if err != nil {
		return "", status.FromError(err, "compacting transcript with %s as the agent's owner", modelName).Err()
	}
	summary := strings.TrimSpace(messageText(generateMessageResponse.GetGeneratedMessage()))
	if summary == "" {
		return "", status.Errorf(codes.Internal, "the model replied without a summary").Err()
	}
	return summary, nil
}

// seedForkedChat writes the new agent's system instructions and, when present, the compacted handoff context into its
// chat before any user turn runs.
func (s *Service) seedForkedChat(ctx context.Context, forkedAgent, sourceAgent *agentpb.Agent, summary string) error {
	instructions, err := agentInstructions(forkedAgent)
	if err != nil {
		return err
	}
	instructionsRequest := &aiservicepb.CreateMessageRequest{
		Parent:    forkedAgent.GetChat(),
		Message:   ai.NewSystemMessage(ai.NewTextBlock(instructions)),
		MessageId: instructionsMessageID,
	}
	if _, err := s.aiServiceClient.CreateMessage(s.asService(ctx), instructionsRequest); err != nil && !status.HasCode(err, codes.AlreadyExists) {
		return status.FromError(err, "creating instructions message").Err()
	}
	if summary == "" {
		return nil
	}
	header := fmt.Sprintf("[Compacted context forked from %s]", sourceAgent.GetName())
	if sourceAgent.GetTitle() != "" {
		header = fmt.Sprintf("[Compacted context forked from %s (%q)]", sourceAgent.GetName(), sourceAgent.GetTitle())
	}
	handoff := ai.NewUserMessage(ai.NewTextBlock(header + "\n\n" + summary))
	agentpb.Annotations.ForkedFrom.Set(handoff, sourceAgent.GetName())
	handoffRequest := &aiservicepb.CreateMessageRequest{
		Parent:    forkedAgent.GetChat(),
		Message:   handoff,
		MessageId: forkContextMessageID,
	}
	if _, err := s.aiServiceClient.CreateMessage(s.asService(ctx), handoffRequest); err != nil && !status.HasCode(err, codes.AlreadyExists) {
		return status.FromError(err, "creating fork context message").Err()
	}
	return nil
}
