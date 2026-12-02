package agent_service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/codes"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	aippb "github.com/malonaz/core/genproto/aip/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	searchChatsToolDescription = "Search your user's past chats, with you, other agents or them, to recall earlier decisions, " +
		"facts or work. A full-text search over the messages' text: every word of a query must appear in a message, " +
		"matched by its stem and as a prefix (deploy finds deployed and deployment), and common words are ignored. " +
		`Widen it yourself: OR (uppercase) separates alternatives, each a set of words, e.g. deploy freeze OR moratorium; ` +
		`quotes match an exact phrase, e.g. "rollback plan" OR "revert plan". At most 4 alternatives of 8 words each. ` +
		"When nothing matches, search again with other words: synonyms, related terms, fewer words. Returns the most " +
		"relevant messages first: each one's name, role and time, its matched terms highlighted with ** and the start of " +
		"its text. Your current chat is left out."

	// searchChatsNoMatch answers a search finding nothing, steering the model to another try.
	searchChatsNoMatch = "No message matches. Search again with other words: synonyms, related terms, fewer words, or OR alternatives."

	// searchChatsDefaultLimit is the number of messages search_chats returns unless asked for another.
	searchChatsDefaultLimit = 10

	// searchChatsExcerptLength bounds the text quoted per message: enough to recall it, cheap on context.
	searchChatsExcerptLength = 400

	// searchChatsFilter leaves out system messages (an agent's instructions, the same in every chat) and tool messages
	// (no text).
	searchChatsFilter = "role = ROLE_USER OR role = ROLE_ASSISTANT"
)

// searchChats searches the agent owner's chats, never anyone else's: the parent is the owner's, whatever the model asks.
func searchChats(ctx context.Context, s *Service, agent *agentpb.Agent, toolCall *aipb.ToolCall, arguments *agentservicepb.SearchChatsToolArguments) (*aipb.ToolResult, error) {
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	limit := int(arguments.GetLimit())
	if limit == 0 {
		limit = searchChatsDefaultLimit
	}
	allChats := (&aipb.UserRn{Organization: agentRn.Organization, User: agentRn.User}).ChatRn("-").String()
	searchMessagesRequest := &aiservicepb.SearchMessagesRequest{
		Parent:          allChats,
		Query:           arguments.GetQuery(),
		Filter:          searchChatsFilter,
		PageSize:        int32(limit),
		IncludeSnippets: true,
	}
	var lines []string
	for len(lines) < limit {
		searchMessagesResponse, err := s.aiServiceClient.SearchMessages(s.asService(ctx), searchMessagesRequest)
		if err != nil {
			return nil, err
		}
		for i, message := range searchMessagesResponse.GetMessages() {
			if len(lines) == limit {
				break
			}
			// The current chat is already in the agent's context.
			if strings.HasPrefix(message.GetName(), agent.GetChat()+"/") {
				continue
			}
			lines = append(lines, searchChatsLine(message, searchMessagesResponse.GetSnippets()[i]))
		}
		if searchMessagesResponse.GetNextPageToken() == "" {
			break
		}
		searchMessagesRequest.PageToken = searchMessagesResponse.GetNextPageToken()
	}
	if len(lines) == 0 {
		return ai.NewToolResult(toolCall.GetName(), toolCall.GetId(), searchChatsNoMatch), nil
	}
	return ai.NewToolResult(toolCall.GetName(), toolCall.GetId(), strings.Join(lines, "\n")), nil
}

// searchChatsLine renders a found message compactly for the model.
func searchChatsLine(message *aipb.Message, snippet *aippb.SearchSnippet) string {
	role := strings.ToLower(strings.TrimPrefix(message.GetRole().String(), "ROLE_"))
	line := fmt.Sprintf("- %s (%s, %s)", message.GetName(), role, message.GetCreateTime().AsTime().Format(time.RFC3339))
	for _, match := range snippet.GetMatches() {
		line += "\n  match: " + match.GetMatch()
	}
	var texts []string
	for _, block := range message.GetBlocks() {
		if text := block.GetText(); text != "" {
			texts = append(texts, text)
		}
	}
	excerpt := strings.Join(strings.Fields(strings.Join(texts, " ")), " ")
	if runes := []rune(excerpt); len(runes) > searchChatsExcerptLength {
		excerpt = string(runes[:searchChatsExcerptLength]) + "…"
	}
	return line + "\n  text: " + excerpt
}
