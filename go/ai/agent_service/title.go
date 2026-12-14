package agent_service

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
	"github.com/malonaz/core/go/uuid"
)

const (
	// titleTimeout bounds the titling of an agent.
	titleTimeout = time.Minute
	// titleInputMaxLength caps the characters of the message an agent's title is generated from.
	titleInputMaxLength = 4000
	// titleMaxLength is an agent title's max_len.
	titleMaxLength = 512
	titlePrompt    = "Write a title for a conversation that opens with the message below. Reply with the title only: at most 6 " +
		"words, plain text, no quotes or trailing punctuation."
)

var chatTitleMask = pbfieldmask.FromPaths("title").MustValidate(&aipb.Chat{}).Proto()

// startTitling titles an untitled agent from the text of the first message delivered to it, in the background: a
// failure is only logged, never the turn's.
func (r *turnRunner) startTitling(agent *agentpb.Agent) {
	if agent.GetTitle() != "" || agent.GetSpec().GetModel() == "" || ai.IsAutoModel(agent.GetSpec().GetModel()) {
		return
	}
	for _, queuedMessage := range agent.GetQueuedMessages() {
		if text := messageText(queuedMessage); text != "" {
			r.startTitlingWithText(agent, text)
			return
		}
	}
}

func (r *turnRunner) startTitlingFromMessage(agent *agentpb.Agent, message *aipb.Message) {
	if agent.GetTitle() != "" || agent.GetSpec().GetModel() == "" || ai.IsAutoModel(agent.GetSpec().GetModel()) {
		return
	}
	if text := messageText(message); text != "" {
		r.startTitlingWithText(agent, text)
	}
}

func (r *turnRunner) startTitlingWithText(agent *agentpb.Agent, text string) {
	if runes := []rune(text); len(runes) > titleInputMaxLength {
		text = string(runes[:titleInputMaxLength])
	}
	go func() {
		ctx, cancel := context.WithTimeout(r.service.runCtx, titleTimeout)
		defer cancel()
		stopDraining := r.service.onDraining(cancel)
		defer stopDraining()
		if err := r.service.titleAgent(ctx, r.toolbox, agent, text); err != nil {
			r.service.log.Warn("titling agent", "agent", agent.GetName(), "error", err)
		}
	}()
}

// titleAgent generates a title from text as the agent's owner, in a scratch chat of theirs that a replay reuses, and
// sets it if the agent is still untitled, then on its chat.
func (s *Service) titleAgent(ctx context.Context, toolbox *toolbox, agent *agentpb.Agent, text string) error {
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	createChatRequest := &aiservicepb.CreateChatRequest{
		Parent: (&aipb.OrganizationRn{Organization: agentRn.Organization}).UserRn(agentRn.User).String(),
		Chat: &aipb.Chat{Labels: map[string]string{
			agentpb.Labels.Agent.GetKey():   agentRn.Agent,
			agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Title,
		}},
		RequestId: uuid.NewV5(agentNamespace, "title/"+agent.GetName()).String(),
	}
	chat, err := s.aiServiceClient.CreateChat(s.asService(ctx), createChatRequest)
	if err != nil {
		return status.FromError(err, "creating title chat").Err()
	}
	ownerCtx, err := toolbox.asOwner(ctx)
	if err != nil {
		return err
	}
	generateMessageRequest := &aiservicepb.GenerateMessageRequest{
		Parent:        chat.GetName(),
		Model:         agent.GetSpec().GetModel(),
		Messages:      []*aipb.Message{ai.NewUserMessage(ai.NewTextBlock(titlePrompt + "\n\n" + text))},
		Configuration: &aiservicepb.MessageGenerationConfiguration{ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW},
	}
	generateMessageResponse, err := s.aiServiceClient.GenerateMessage(ownerCtx, generateMessageRequest)
	if err != nil {
		return status.FromError(err, "generating title with %s as the agent's owner", generateMessageRequest.GetModel()).Err()
	}
	title := cleanTitle(messageText(generateMessageResponse.GetGeneratedMessage()))
	if title == "" {
		return status.Errorf(codes.Internal, "the model replied without a title").Err()
	}

	var titled bool
	if err := s.transact(ctx, func(ctx context.Context, t *txn) error {
		titled = false
		agent, err := t.getAgent(ctx, agent.GetName())
		if err != nil {
			return err
		}
		// A title set meanwhile wins.
		if agent.Title != "" || agent.DeleteTime != nil {
			return nil
		}
		agent.Title = title
		titled = true
		return t.saveAgent(ctx, agent)
	}); err != nil {
		return err
	}
	if !titled {
		return nil
	}
	updateChatRequest := &aiservicepb.UpdateChatRequest{
		Chat:       &aipb.Chat{Name: agent.GetChat(), Title: title},
		UpdateMask: chatTitleMask,
	}
	if _, err := s.aiServiceClient.UpdateChat(s.asService(ctx), updateChatRequest); err != nil {
		return status.FromError(err, "titling chat").Err()
	}
	return nil
}

// cleanTitle returns a generated title on one line, without surrounding quotes, capped to an agent title's length.
func cleanTitle(text string) string {
	title := strings.Join(strings.Fields(text), " ")
	title = strings.TrimSpace(strings.Trim(title, "\"'`“”‘’"))
	if runes := []rune(title); len(runes) > titleMaxLength {
		title = strings.TrimSpace(string(runes[:titleMaxLength]))
	}
	return title
}
