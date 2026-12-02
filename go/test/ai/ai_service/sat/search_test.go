package sat

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

// newSearchChat creates a chat under the user.
func newSearchChat(t *testing.T, userParent string) string {
	t.Helper()
	createChatRequest := &aiservicepb.CreateChatRequest{
		Parent: userParent,
		Chat:   &aipb.Chat{},
		ChatId: uuid.MustNewV7().String(),
	}
	chat, err := aiServiceClient.CreateChat(ctx, createChatRequest)
	require.NoError(t, err)
	return chat.GetName()
}

// createMessage creates a message with the given blocks in the chat.
func createMessage(t *testing.T, chat string, role aipb.Role, blocks ...*aipb.Block) *aipb.Message {
	t.Helper()
	createMessageRequest := &aiservicepb.CreateMessageRequest{
		Parent:  chat,
		Message: &aipb.Message{Role: role, Blocks: blocks},
	}
	message, err := aiServiceClient.CreateMessage(ctx, createMessageRequest)
	require.NoError(t, err)
	return message
}

func textBlock(text string) *aipb.Block {
	return &aipb.Block{Content: &aipb.Block_Text{Text: text}}
}

// searchMessages searches with snippets and returns the matched names in rank order.
func searchMessages(t *testing.T, client aiservicepb.AiServiceClient, request *aiservicepb.SearchMessagesRequest) ([]string, *aiservicepb.SearchMessagesResponse) {
	t.Helper()
	request.IncludeSnippets = true
	response, err := client.SearchMessages(ctx, request)
	require.NoError(t, err)
	require.Len(t, response.GetSnippets(), len(response.GetMessages()))
	names := make([]string, 0, len(response.GetMessages()))
	for _, message := range response.GetMessages() {
		names = append(names, message.GetName())
	}
	return names, response
}

// Keyword search reads the text blocks only, across a user's chats, and composes with filters.
func TestSearchMessagesKeyword(t *testing.T) {
	t.Parallel()
	userParent := newUserParent()
	chat := newSearchChat(t, userParent)
	otherChat := newSearchChat(t, userParent)
	allChats := userParent + "/chats/-"

	question := createMessage(t, chat, aipb.Role_ROLE_USER, textBlock("Where did we park the zanzibar invoices?"))
	arguments, err := structpb.NewStruct(map[string]any{"query": "zanzibar"})
	require.NoError(t, err)
	// A thought and a tool call naming the term are not indexed: only the text block is.
	answer := createMessage(t, chat, aipb.Role_ROLE_ASSISTANT,
		&aipb.Block{Content: &aipb.Block_Thought{Thought: "zanzibar again"}},
		textBlock("They live in the shared drive."),
		&aipb.Block{Content: &aipb.Block_ToolCall{ToolCall: &aipb.ToolCall{Id: "call-1", Name: "search", Arguments: arguments}}},
	)
	// Every text block counts, the second one too.
	elsewhere := createMessage(t, otherChat, aipb.Role_ROLE_ASSISTANT, textBlock("Done."), textBlock("Zanzibar invoices archived."))
	// Another user's identical words are never searched.
	createMessage(t, newSearchChat(t, newUserParent()), aipb.Role_ROLE_USER, textBlock("zanzibar invoices"))

	t.Run("AcrossChats", func(t *testing.T) {
		names, response := searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: "zanzibar invoices"})
		require.ElementsMatch(t, []string{question.GetName(), elsewhere.GetName()}, names)
		for _, snippet := range response.GetSnippets() {
			require.Len(t, snippet.GetMatches(), 1)
			require.Equal(t, "blocks.text", snippet.GetMatches()[0].GetPath())
			require.Contains(t, strings.ToLower(snippet.GetMatches()[0].GetMatch()), "**zanzibar**")
		}
	})

	t.Run("OneChat", func(t *testing.T) {
		names, _ := searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: otherChat, Query: "zanz"})
		require.Equal(t, []string{elsewhere.GetName()}, names)
	})

	t.Run("TextBlocksOnly", func(t *testing.T) {
		names, _ := searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: "shared drive"})
		require.Equal(t, []string{answer.GetName()}, names)
	})

	t.Run("Filter", func(t *testing.T) {
		names, _ := searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: "zanzibar", Filter: "role = ROLE_USER"})
		require.Equal(t, []string{question.GetName()}, names)
	})

	t.Run("NoSearchableTerm", func(t *testing.T) {
		_, err := aiServiceClient.SearchMessages(ctx, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: "?!"})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}

// Soft-deleted messages are left out unless show_deleted.
func TestSearchMessagesDeleted(t *testing.T) {
	t.Parallel()
	chat := newSearchChat(t, newUserParent())
	message := createMessage(t, chat, aipb.Role_ROLE_USER, textBlock("the quokka budget"))
	_, err := aiServiceClient.DeleteMessage(ctx, &aiservicepb.DeleteMessageRequest{Name: message.GetName()})
	require.NoError(t, err)

	names, _ := searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: "quokka"})
	require.Empty(t, names)
	names, _ = searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: "quokka", ShowDeleted: true})
	require.Equal(t, []string{message.GetName()}, names)
}

// Messages are parsed as English and queries take OR and "phrases": the recall an agent widens itself.
func TestSearchMessagesLexical(t *testing.T) {
	t.Parallel()
	chat := newSearchChat(t, newUserParent())
	freeze := createMessage(t, chat, aipb.Role_ROLE_USER, textBlock("Are we freezing deploys over the holidays?"))
	moratorium := createMessage(t, chat, aipb.Role_ROLE_ASSISTANT, textBlock("Yes: the release moratorium starts Friday, and we need a rollback plan."))
	both := createMessage(t, chat, aipb.Role_ROLE_ASSISTANT, textBlock("The deploy freeze is the moratorium: no deploys until January."))
	createMessage(t, chat, aipb.Role_ROLE_USER, textBlock("Plan the rollback of the planet service."))

	for _, tc := range []struct {
		name     string
		query    string
		expected []string
		// The best match, ranked first; unchecked when empty.
		first string
	}{
		{name: "Stemmed", query: "freeze deployment", expected: []string{freeze.GetName(), both.GetName()}},
		{name: "Or", query: "moratorium OR freeze", expected: []string{both.GetName(), freeze.GetName(), moratorium.GetName()}, first: both.GetName()},
		{name: "OrAlternatives", query: `"deploy freeze" OR "release moratorium"`, expected: []string{both.GetName(), moratorium.GetName()}},
		{name: "Phrase", query: `"rollback plan"`, expected: []string{moratorium.GetName()}},
		{name: "StopWordsOnly", query: "the OR we"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			names, _ := searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: tc.query})
			require.ElementsMatch(t, tc.expected, names)
			if tc.first != "" {
				require.Equal(t, tc.first, names[0])
			}
		})
	}
}
