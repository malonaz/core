package agent_service

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
)

// newSearchResult returns a message of a chat as SearchMessages would find it.
func newSearchResult(chat, id string, role aipb.Role, texts ...string) *aipb.Message {
	message := &aipb.Message{
		Name:       chat + "/messages/" + id,
		Role:       role,
		CreateTime: timestamppb.New(time.Date(2026, 11, 30, 14, 2, 5, 0, time.UTC)),
	}
	for _, text := range texts {
		message.Blocks = append(message.Blocks, &aipb.Block{Content: &aipb.Block_Text{Text: text}})
	}
	return message
}

func TestBuiltinTools_SearchChats(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	require.NoError(t, err)
	otherChat := agentRn.UserRn().String() + "/chats/other"
	service.aiService.searchResults = []*aipb.Message{
		newSearchResult(otherChat, "first", aipb.Role_ROLE_USER, "We moved the pricing page", "to the footer."),
		// The agent's own chat is already in its context.
		newSearchResult(agent.GetChat(), "own", aipb.Role_ROLE_ASSISTANT, "pricing page, again"),
		newSearchResult(otherChat, "second", aipb.Role_ROLE_ASSISTANT, strings.Repeat("pricing ", 100)),
		newSearchResult(otherChat, "third", aipb.Role_ROLE_ASSISTANT, "pricing"),
	}

	toolResult := callBuiltinTool(t, service, agent, newToolCall("call-1", searchChatsToolName, map[string]any{
		"tool_call_title": "Recall", "query": "pricing page", "limit": 2,
	}))

	require.Nil(t, toolResult.GetError())
	lines := strings.Split(toolResult.GetContent(), "\n")
	require.Equal(t, []string{
		"- " + otherChat + "/messages/first (user, 2026-11-30T14:02:05Z)",
		"  match: **We moved the pricing page**",
		"  text: We moved the pricing page to the footer.",
		"- " + otherChat + "/messages/second (assistant, 2026-11-30T14:02:05Z)",
	}, lines[:4])
	// Long texts are cut.
	require.Equal(t, "  text: "+strings.Repeat("pricing ", 50)[:400]+"…", lines[5])
	require.Len(t, lines, 6)

	// Pinned to the owner's chats, as the service, past system and tool messages: the model names none of it.
	searchRequests := service.aiService.searchRequests
	require.Len(t, searchRequests, 2)
	for _, searchRequest := range searchRequests {
		require.Equal(t, agentRn.UserRn().String()+"/chats/-", searchRequest.GetParent())
		require.Equal(t, "pricing page", searchRequest.GetQuery())
		require.Equal(t, searchChatsFilter, searchRequest.GetFilter())
		require.True(t, searchRequest.GetIncludeSnippets())
	}
	require.Equal(t, "2", searchRequests[1].GetPageToken())
}

func TestBuiltinTools_SearchChatsFindsNothing(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)

	toolResult := callBuiltinTool(t, service, agent, newToolCall("call-1", searchChatsToolName, map[string]any{
		"tool_call_title": "Recall", "query": "anything",
	}))

	require.Nil(t, toolResult.GetError())
	require.Equal(t, "No message matches.", toolResult.GetContent())
	require.Equal(t, int32(searchChatsDefaultLimit), service.aiService.searchRequests[0].GetPageSize())
}
