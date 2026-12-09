package agent_service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

const (
	compactionSummaryHeader = "[Conversation compacted — summary of earlier history]"

	compactionPrompt = `Summarize our conversation so far into a concise, structured handoff so we can continue seamlessly in a fresh context window.

Include:
- **Goal & Current Status**: What the user asked for and what has been completed vs what remains.
- **Key Decisions & Findings**: Important technical conclusions, constraints, and answers discovered.
- **Files, Resources & Identifiers**: Exact file paths, branches, PRs, issue names, resource names, or IDs referenced or modified.
- **Next Steps**: Concrete pending actions or open questions.

Be thorough on exact identifiers and state, brief on everything else. Reply with the summary only, with no preamble and no tool calls.`

	// maxCompactionTranscriptChars bounds the shrunk transcript sent to the overflow fallback scratch chat.
	maxCompactionTranscriptChars = 200_000
	// maxCompactionToolResultChars caps each tool result block when shrinking for overflow fallback.
	maxCompactionToolResultChars = 2_000
	// maxCompactionToolArgsChars caps each tool call arguments block when shrinking for overflow fallback.
	maxCompactionToolArgsChars = 1_000
)

// CompactAgent queues a conversation compaction on an idle agent and transitions it to RUNNING so the compaction
// executes under the agent's lease loop.
func (s *Service) CompactAgent(ctx context.Context, request *agentservicepb.CompactAgentRequest) (*agentpb.Agent, error) {
	agentRn, err := agentpb.ParseAgentRn(request.Name)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing agent name: %v", err).Err()
	}
	if err := s.checkSpendLimit(ctx, agentRn.UserRn()); err != nil {
		return nil, err
	}
	requestID := request.RequestId
	if requestID == "" {
		requestID = uuid.MustNewV7().String()
	}
	var agent *agentpb.Agent
	if err := s.transact(ctx, func(ctx context.Context, t *txn) error {
		var err error
		if agent, err = t.getLiveAgent(ctx, request.Name); err != nil {
			return err
		}
		if agent.GetPendingCompaction().GetRequestId() == requestID {
			return nil
		}
		chatRn, err := aipb.ParseChatRn(agent.Chat)
		if err != nil {
			return status.Errorf(codes.Internal, "parsing chat name: %v", err).Err()
		}
		summaryMessageName := chatRn.MessageRn(compactionSummaryMessageID(requestID)).String()
		getMessageRequest := &aiservicepb.GetMessageRequest{Name: summaryMessageName}
		if _, err := t.service.aiServiceClient.GetMessage(t.service.asService(ctx), getMessageRequest); err == nil {
			return nil
		} else if !status.HasCode(err, codes.NotFound) {
			return status.FromError(err, "getting compaction summary message %s", summaryMessageName).Err()
		}
		if agent.State != agentpb.Agent_STATE_IDLE {
			return status.Errorf(codes.FailedPrecondition, "agent %s is %s; wait for it to become idle before compacting", agent.Name, agent.State).Err()
		}
		agent.PendingCompaction = &agentpb.PendingCompaction{
			RequestId:    requestID,
			Instructions: strings.TrimSpace(request.Instructions),
		}
		return t.claimTurn(ctx, agent)
	}); err != nil {
		return nil, err
	}
	return agent, nil
}

// compactionSummaryMessageID derives the deterministic message id of a compaction boundary message from its request id.
func compactionSummaryMessageID(requestID string) string {
	return aip.NewDeterministicBase32ResourceID(agentNamespace, "compact/summary/"+requestID)
}

// runCompaction summarizes the agent's active history (since the last compaction boundary) and persists a ROLE_USER
// boundary message labelled ai.malonaz.com/compaction-summary="true". On the fast path it generates directly in
// agent.chat with the agent's tools and TOOL_CHOICE_MODE_NONE to reuse the prompt cache; if that overflows the
// model's context window, it shrinks the history in memory and summarizes in a scratch chat.
func (r *turnRunner) runCompaction(ctx context.Context) error {
	if err := r.fence(ctx); err != nil {
		return err
	}
	pending := r.agent.GetPendingCompaction()
	if pending == nil {
		return nil
	}
	agentRn, err := agentpb.ParseAgentRn(r.agent.GetName())
	if err != nil {
		return status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	chatRn, err := aipb.ParseChatRn(r.agent.GetChat())
	if err != nil {
		return status.Errorf(codes.Internal, "parsing chat name: %v", err).Err()
	}

	summaryMessageID := compactionSummaryMessageID(pending.GetRequestId())
	summaryMessageName := chatRn.MessageRn(summaryMessageID).String()

	// Idempotent replay: if a previous replica persisted the boundary message before crashing, publish and finish.
	getMessageRequest := &aiservicepb.GetMessageRequest{Name: summaryMessageName}
	if existingSummary, err := r.service.aiServiceClient.GetMessage(ctx, getMessageRequest); err == nil {
		r.publishMessage(existingSummary)
		return nil
	} else if !status.HasCode(err, codes.NotFound) {
		return status.FromError(err, "checking compaction summary message").Err()
	}

	listMessagesRequest := &aiservicepb.ListMessagesRequest{
		Parent:  r.agent.GetChat(),
		Filter:  ai.HistoryFilter,
		OrderBy: "create_time asc",
	}
	allHistory, err := aip.Paginate[*aipb.Message](ctx, listMessagesRequest, r.service.aiServiceClient.ListMessages)
	if err != nil {
		return status.FromError(err, "listing chat history for compaction").Err()
	}
	activeHistory := ai.SinceLatestCompaction(allHistory)
	if !hasCompactableMessages(activeHistory) {
		return nil
	}

	select {
	case <-r.service.turns.draining:
		return errShuttingDown
	default:
	}
	if err := r.fence(ctx); err != nil {
		return err
	}
	if err := r.service.checkSpendLimit(ctx, agentRn.UserRn()); err != nil {
		return err
	}
	toolbox, err := r.service.newToolbox(ctx, r.agent)
	if err != nil {
		return err
	}
	r.toolbox = toolbox

	genCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopDraining := r.service.onDraining(cancel)
	defer stopDraining()

	summaryText, err := r.compactInChat(genCtx, toolbox, agentRn, pending.GetInstructions())
	if err != nil && isContextOverflowError(err) {
		summaryText, err = r.compactOverflow(genCtx, toolbox, agentRn, activeHistory, pending)
	}
	if err != nil {
		select {
		case <-r.service.turns.draining:
			return errShuttingDown
		default:
			return status.FromError(err, "compacting agent with %s as the agent's owner", r.agent.GetSpec().GetModel()).Err()
		}
	}
	summaryText = strings.TrimSpace(summaryText)
	if summaryText == "" {
		return status.Errorf(codes.Internal, "compaction produced an empty summary").Err()
	}

	if err := r.fence(ctx); err != nil {
		return err
	}
	boundaryMessage := ai.NewUserMessage(ai.NewTextBlock(compactionSummaryHeader + "\n\n" + summaryText))
	aip.SetLabel(boundaryMessage, aipb.Labels.CompactionSummary.GetKey(), aip.LabelValueTrue)
	createMessageRequest := &aiservicepb.CreateMessageRequest{
		Parent:    r.agent.GetChat(),
		Message:   boundaryMessage,
		MessageId: summaryMessageID,
		RequestId: uuid.NewV5(agentNamespace, "compact/summary/"+r.agent.GetChat()+"/"+pending.GetRequestId()).String(),
	}
	persistedSummary, err := r.service.aiServiceClient.CreateMessage(ctx, createMessageRequest)
	if err != nil {
		if !status.HasCode(err, codes.AlreadyExists) {
			return status.FromError(err, "persisting compaction summary message").Err()
		}
		persistedSummary, err = r.service.aiServiceClient.GetMessage(ctx, getMessageRequest)
		if err != nil {
			return status.FromError(err, "getting existing compaction summary message").Err()
		}
	}
	r.publishMessage(persistedSummary)
	return nil
}

// compactInChat runs the fast-path compaction directly in agent.chat so the provider reuses the prompt cache.
// Both the compaction prompt and raw assistant reply are labelled superseded so they are excluded from subsequent
// history assembly and hidden from the user-facing transcript.
func (r *turnRunner) compactInChat(ctx context.Context, toolbox *toolbox, agentRn *agentpb.AgentRn, instructions string) (string, error) {
	ownerCtx, err := toolbox.asOwner(ctx)
	if err != nil {
		return "", err
	}
	promptMessage := ai.NewUserMessage(ai.NewTextBlock(buildCompactionPrompt(instructions)))
	aip.SetLabel(promptMessage, aipb.Labels.Superseded.GetKey(), aip.LabelValueTrue)

	promptCacheTTL := 5 * time.Minute
	if r.agent.GetParentAgent() == "" {
		promptCacheTTL = time.Hour
	}

	generateMessageRequest := &aiservicepb.GenerateMessageRequest{
		Parent:   r.agent.GetChat(),
		Model:    r.agent.GetSpec().GetModel(),
		Messages: []*aipb.Message{promptMessage},
		Tools:    toolbox.tools,
		ToolSets: toolbox.toolSets,
		Labels: map[string]string{
			aipb.Labels.Superseded.GetKey(): aip.LabelValueTrue,
		},
		Configuration: &aiservicepb.MessageGenerationConfiguration{
			ToolChoice:      &aipb.ToolChoice{Choice: &aipb.ToolChoice_Mode{Mode: aipb.ToolChoiceMode_TOOL_CHOICE_MODE_NONE}},
			ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
			PromptCacheTtl:  durationpb.New(promptCacheTTL),
		},
	}
	generateMessageResponse, err := r.service.aiServiceClient.GenerateMessage(ownerCtx, generateMessageRequest)
	if err != nil {
		return "", err
	}
	generatedMessage := generateMessageResponse.GetGeneratedMessage()
	r.service.recordSpend(agentRn.UserRn(), generatedMessage.GetPrice())
	return messageText(generatedMessage), nil
}

// compactOverflow shrinks activeHistory in memory and summarizes it in a dedicated scratch chat labelled
// agent.ai.malonaz.com/purpose=compact.
func (r *turnRunner) compactOverflow(
	ctx context.Context,
	toolbox *toolbox,
	agentRn *agentpb.AgentRn,
	activeHistory []*aipb.Message,
	pending *agentpb.PendingCompaction,
) (string, error) {
	createChatRequest := &aiservicepb.CreateChatRequest{
		Parent: (&aipb.OrganizationRn{Organization: agentRn.Organization}).UserRn(agentRn.User).String(),
		Chat: &aipb.Chat{Labels: map[string]string{
			agentpb.Labels.Agent.GetKey():   agentRn.Agent,
			agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Compact,
		}},
		RequestId: uuid.NewV5(agentNamespace, "compact/chat/"+r.agent.GetName()+"/"+pending.GetRequestId()).String(),
	}
	scratchChat, err := r.service.aiServiceClient.CreateChat(r.service.asService(ctx), createChatRequest)
	if err != nil {
		return "", status.FromError(err, "creating compaction scratch chat").Err()
	}
	ownerCtx, err := toolbox.asOwner(ctx)
	if err != nil {
		return "", err
	}
	shrunkTranscript := shrinkHistoryForCompaction(activeHistory, maxCompactionTranscriptChars)
	promptText := buildCompactionPrompt(pending.GetInstructions()) + "\n\nConversation transcript:\n\n" + shrunkTranscript
	generateMessageRequest := &aiservicepb.GenerateMessageRequest{
		Parent:   scratchChat.GetName(),
		Model:    r.agent.GetSpec().GetModel(),
		Messages: []*aipb.Message{ai.NewUserMessage(ai.NewTextBlock(promptText))},
		Configuration: &aiservicepb.MessageGenerationConfiguration{
			ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
		},
	}
	generateMessageResponse, err := r.service.aiServiceClient.GenerateMessage(ownerCtx, generateMessageRequest)
	if err != nil {
		return "", err
	}
	generatedMessage := generateMessageResponse.GetGeneratedMessage()
	r.service.recordSpend(agentRn.UserRn(), generatedMessage.GetPrice())
	return messageText(generatedMessage), nil
}

func buildCompactionPrompt(instructions string) string {
	if instructions == "" {
		return compactionPrompt
	}
	return compactionPrompt + "\n\nAdditional focus instructions from the user:\n" + instructions
}

// hasCompactableMessages reports whether activeHistory contains any conversation messages beyond SYSTEM instructions
// and an existing compaction boundary.
func hasCompactableMessages(activeHistory []*aipb.Message) bool {
	compactionKey := aipb.Labels.CompactionSummary.GetKey()
	for _, message := range activeHistory {
		if message.GetRole() == aipb.Role_ROLE_SYSTEM {
			continue
		}
		if _, ok := message.GetLabels()[compactionKey]; ok {
			continue
		}
		return true
	}
	return false
}

// isContextOverflowError reports whether err is a provider error indicating the prompt exceeded the model's context window.
func isContextOverflowError(err error) bool {
	if err == nil {
		return false
	}
	if !status.HasCode(err, codes.InvalidArgument, codes.ResourceExhausted, codes.Unknown) {
		return false
	}
	message := strings.ToLower(grpcstatus.Convert(err).Message())
	for _, pattern := range []string{
		"prompt is too long",
		"context_length_exceeded",
		"context length",
		"context window",
		"maximum number of tokens",
		"token count exceeds",
		"too many tokens",
		"exceeds the maximum",
		"input is too long",
		"request too large",
	} {
		if strings.Contains(message, pattern) {
			return true
		}
	}
	return false
}

// shrinkHistoryForCompaction formats non-system messages into a compact transcript: thoughts and binary media are
// stripped, large tool results are truncated, and the oldest message groups are dropped until the result fits
// within maxChars.
func shrinkHistoryForCompaction(history []*aipb.Message, maxChars int) string {
	var groups []string
	for i := 0; i < len(history); {
		message := history[i]
		if message.GetRole() == aipb.Role_ROLE_SYSTEM {
			i++
			continue
		}
		// Keep an assistant message paired with its immediately following tool result messages so dropping oldest
		// groups never splits a tool call from its result.
		var groupParts []string
		if formatted := formatMessageForCompaction(message); formatted != "" {
			groupParts = append(groupParts, formatted)
		}
		i++
		if message.GetRole() == aipb.Role_ROLE_ASSISTANT {
			for i < len(history) && history[i].GetRole() == aipb.Role_ROLE_TOOL {
				if formatted := formatMessageForCompaction(history[i]); formatted != "" {
					groupParts = append(groupParts, formatted)
				}
				i++
			}
		}
		if len(groupParts) > 0 {
			groups = append(groups, strings.Join(groupParts, "\n"))
		}
	}

	totalChars := 0
	for _, group := range groups {
		totalChars += len(group) + 2
	}
	dropped := false
	for len(groups) > 1 && totalChars > maxChars {
		totalChars -= len(groups[0]) + 2
		groups = groups[1:]
		dropped = true
	}

	result := strings.Join(groups, "\n\n")
	if dropped {
		result = "[Earlier conversation messages omitted to fit context window.]\n\n" + result
	}
	if len(result) > maxChars {
		result = truncateMiddle(result, maxChars)
	}
	return result
}

func formatMessageForCompaction(message *aipb.Message) string {
	var parts []string
	for _, block := range message.GetBlocks() {
		switch content := block.GetContent().(type) {
		case *aipb.Block_Text:
			if text := strings.TrimSpace(content.Text); text != "" {
				parts = append(parts, text)
			}
		case *aipb.Block_Thought:
			// Strip thoughts.
		case *aipb.Block_Image:
			parts = append(parts, "[image omitted]")
		case *aipb.Block_Document:
			parts = append(parts, "[document omitted]")
		case *aipb.Block_ToolCall:
			args := ""
			if content.ToolCall.GetArguments() != nil {
				if raw, err := ai.JSONMarshal(content.ToolCall.GetArguments()); err == nil {
					args = " " + truncateMiddle(string(raw), maxCompactionToolArgsChars)
				}
			}
			parts = append(parts, fmt.Sprintf("[tool_call %s]%s", content.ToolCall.GetName(), args))
		case *aipb.Block_ToolResult:
			resultText, _ := ai.ParseToolResult(content.ToolResult)
			resultText = truncateMiddle(resultText, maxCompactionToolResultChars)
			parts = append(parts, fmt.Sprintf("[tool_result %s]\n%s", content.ToolResult.GetToolName(), resultText))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	role := strings.TrimPrefix(message.GetRole().String(), "ROLE_")
	return fmt.Sprintf("[%s]\n%s", role, strings.Join(parts, "\n"))
}

func truncateMiddle(text string, maxChars int) string {
	if len(text) <= maxChars || maxChars <= 0 {
		return text
	}
	const marker = "\n... [truncated] ...\n"
	if maxChars <= len(marker)+2 {
		return text[:maxChars]
	}
	head := (maxChars - len(marker)) * 2 / 3
	tail := maxChars - len(marker) - head
	return text[:head] + marker + text[len(text)-tail:]
}
