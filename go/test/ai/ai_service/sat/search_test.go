package sat

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/postgres"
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

// searchClients are both replicas: keyword-only, and hybrid (whose semantic arm adds nothing to these cases:
// the mock embeds by shared words).
var searchClients = map[string]*aiservicepb.AiServiceClient{"Keyword": &keywordAiServiceClient, "Hybrid": &aiServiceClient}

// Keyword search reads the text blocks only, across a user's chats, and composes with filters.
func TestSearchMessagesKeyword(t *testing.T) {
	t.Parallel()
	for name, client := range searchClients {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testSearchMessagesKeyword(t, *client)
		})
	}
}

func testSearchMessagesKeyword(t *testing.T, client aiservicepb.AiServiceClient) {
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
		names, response := searchMessages(t, client, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: "zanzibar invoices"})
		require.ElementsMatch(t, []string{question.GetName(), elsewhere.GetName()}, names)
		for _, snippet := range response.GetSnippets() {
			require.Len(t, snippet.GetMatches(), 1)
			require.Equal(t, "blocks.text", snippet.GetMatches()[0].GetPath())
			require.Contains(t, strings.ToLower(snippet.GetMatches()[0].GetMatch()), "**zanzibar**")
		}
	})

	t.Run("OneChat", func(t *testing.T) {
		names, _ := searchMessages(t, client, &aiservicepb.SearchMessagesRequest{Parent: otherChat, Query: "zanz"})
		require.Equal(t, []string{elsewhere.GetName()}, names)
	})

	t.Run("TextBlocksOnly", func(t *testing.T) {
		names, _ := searchMessages(t, client, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: "shared drive"})
		require.Equal(t, []string{answer.GetName()}, names)
	})

	t.Run("Filter", func(t *testing.T) {
		names, _ := searchMessages(t, client, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: "zanzibar", Filter: "role = ROLE_USER"})
		require.Equal(t, []string{question.GetName()}, names)
	})

	t.Run("NoSearchableTerm", func(t *testing.T) {
		_, err := client.SearchMessages(ctx, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: "?!"})
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}

// Soft-deleted messages are left out unless show_deleted.
func TestSearchMessagesDeleted(t *testing.T) {
	t.Parallel()
	for name, client := range searchClients {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testSearchMessagesDeleted(t, *client)
		})
	}
}

func testSearchMessagesDeleted(t *testing.T, client aiservicepb.AiServiceClient) {
	chat := newSearchChat(t, newUserParent())
	message := createMessage(t, chat, aipb.Role_ROLE_USER, textBlock("the quokka budget"))
	_, err := aiServiceClient.DeleteMessage(ctx, &aiservicepb.DeleteMessageRequest{Name: message.GetName()})
	require.NoError(t, err)

	names, _ := searchMessages(t, client, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: "quokka"})
	require.Empty(t, names)
	names, _ = searchMessages(t, client, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: "quokka", ShowDeleted: true})
	require.Equal(t, []string{message.GetName()}, names)
}

// waitForSearch searches until the names match, the indexer embedding messages in the background.
func waitForSearch(t *testing.T, request *aiservicepb.SearchMessagesRequest, want ...string) *aiservicepb.SearchMessagesResponse {
	t.Helper()
	var names []string
	var response *aiservicepb.SearchMessagesResponse
	require.Eventuallyf(t, func() bool {
		names, response = searchMessages(t, aiServiceClient, request)
		return slices.Equal(want, names)
	}, 10*time.Second, 50*time.Millisecond, "searching %q: want %v", request.GetQuery(), want)
	return response
}

// The semantic arm finds what the keyword arm cannot, fuses with it, follows edits and keeps every scope.
// The mock embeds by shared words: a query sharing most of a message's words, but one word it lacks (the
// keyword arm ANDs every term), is a semantic-only hit.
func TestSearchMessagesSemantic(t *testing.T) {
	t.Parallel()
	userParent := newUserParent()
	chat := newSearchChat(t, userParent)
	otherChat := newSearchChat(t, userParent)
	allChats := userParent + "/chats/-"
	const query = "lighthouse keeper harbour pension"

	keeper := createMessage(t, chat, aipb.Role_ROLE_USER, textBlock("The harbour lighthouse keeper retired last spring."))
	createMessage(t, chat, aipb.Role_ROLE_ASSISTANT, textBlock("Quarterly revenue grew in every region."))
	// Another user's identical words are never searched.
	createMessage(t, newSearchChat(t, newUserParent()), aipb.Role_ROLE_USER, textBlock("The harbour lighthouse keeper retired last spring."))

	t.Run("SemanticOnly", func(t *testing.T) {
		response := waitForSearch(t, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: query}, keeper.GetName())
		// No keyword match, yet the snippet highlights the query's terms the text holds.
		match := response.GetSnippets()[0].GetMatches()[0]
		require.Equal(t, "blocks.text", match.GetPath())
		require.Contains(t, match.GetMatch(), "**harbour** **lighthouse** **keeper**")
		// Keyword search alone finds nothing.
		names, _ := searchMessages(t, keywordAiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: query})
		require.Empty(t, names)
	})

	t.Run("Fused", func(t *testing.T) {
		// Both arms rank it first; a message only the semantic arm finds follows.
		closer := createMessage(t, otherChat, aipb.Role_ROLE_ASSISTANT, textBlock("A lighthouse keeper's pension, paid by the harbour."))
		response := waitForSearch(t, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: query}, closer.GetName(), keeper.GetName())
		require.Contains(t, response.GetSnippets()[0].GetMatches()[0].GetMatch(), "**pension**")
	})

	t.Run("Filter", func(t *testing.T) {
		waitForSearch(t, &aiservicepb.SearchMessagesRequest{Parent: allChats, Query: query, Filter: "role = ROLE_USER"}, keeper.GetName())
	})

	t.Run("OneChat", func(t *testing.T) {
		waitForSearch(t, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: query}, keeper.GetName())
	})
}

// An edited message is re-embedded: its stale embedding never answers for its new text.
func TestSearchMessagesReindexed(t *testing.T) {
	t.Parallel()
	chat := newSearchChat(t, newUserParent())
	const query = "walrus colony census report"
	message := createMessage(t, chat, aipb.Role_ROLE_USER, textBlock("The walrus colony census was finished."))
	waitForSearch(t, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: query}, message.GetName())

	message.Blocks = []*aipb.Block{textBlock("Lunch is at noon on Friday.")}
	updateMessageRequest := &aiservicepb.UpdateMessageRequest{Message: message, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"blocks"}}}
	_, err := aiServiceClient.UpdateMessage(ctx, updateMessageRequest)
	require.NoError(t, err)
	// Gone at once: the stored embedding no longer embeds the message's text.
	names, _ := searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: query})
	require.Empty(t, names)
	// Found by its new text once re-embedded.
	waitForSearch(t, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: "friday lunch noon menu"}, message.GetName())

	// Deleted: left out of both arms.
	_, err = aiServiceClient.DeleteMessage(ctx, &aiservicepb.DeleteMessageRequest{Name: message.GetName()})
	require.NoError(t, err)
	names, _ = searchMessages(t, aiServiceClient, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: "friday lunch noon menu"})
	require.Empty(t, names)
}

// Rows another embedding model embedded are re-embedded by the current one.
func TestSearchMessagesModelChange(t *testing.T) {
	t.Parallel()
	chat := newSearchChat(t, newUserParent())
	const query = "narwhal tusk measurement survey"
	message := createMessage(t, chat, aipb.Role_ROLE_USER, textBlock("The narwhal tusk measurement was logged."))
	waitForSearch(t, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: query}, message.GetName())

	postgresClient := postgres.NewClient(&postgres.Opts{
		Host: postgresHost, Port: postgresPort, User: "ai", Password: "ai", Database: "ai", MaxConns: 1,
	})
	require.NoError(t, postgresClient.Start(ctx))
	defer postgresClient.Close()
	messageRn, err := aipb.ParseMessageRn(message.GetName())
	require.NoError(t, err)
	selectEmbeddingModel := func() string {
		var embeddingModel string
		require.NoError(t, postgresClient.QueryRow(ctx, `SELECT embedding_model FROM message WHERE message_id = $1`, messageRn.Message).Scan(&embeddingModel))
		return embeddingModel
	}
	require.Equal(t, mockEmbeddingModel, selectEmbeddingModel())

	// As an earlier model would have left it.
	commandTag, err := postgresClient.Exec(ctx, `UPDATE message SET embedding_model = 'providers/mock/models/retired' WHERE message_id = $1`, messageRn.Message)
	require.NoError(t, err)
	require.Equal(t, int64(1), commandTag.RowsAffected())
	require.Eventually(t, func() bool { return selectEmbeddingModel() == mockEmbeddingModel }, 10*time.Second, 50*time.Millisecond)
	waitForSearch(t, &aiservicepb.SearchMessagesRequest{Parent: chat, Query: query}, message.GetName())
}
