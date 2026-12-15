package sat

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func createMessage(t *testing.T, parent string, message *aipb.Message) *aipb.Message {
	t.Helper()
	createMessageRequest := &aiservicepb.CreateMessageRequest{Parent: parent, Message: message}
	createdMessage, err := aiServiceClient.CreateMessage(ctx, createMessageRequest)
	require.NoError(t, err)
	return createdMessage
}

// MESSAGE_VIEW_BASIC omits inline image and document bytes: the default and
// MESSAGE_VIEW_FULL return every message whole.
func TestMessageView(t *testing.T) {
	t.Parallel()
	parent := newChatParent()
	chatRn, err := aipb.ParseChatRn(parent)
	require.NoError(t, err)
	createChatRequest := &aiservicepb.CreateChatRequest{Parent: chatRn.UserRn().String(), ChatId: chatRn.Chat, Chat: &aipb.Chat{}}
	_, err = aiServiceClient.CreateChat(ctx, createChatRequest)
	require.NoError(t, err)
	pngBytes := []byte("\x89PNG\r\n\x1a\nsat-screenshot")
	pdfBytes := []byte("%PDF-1.7 sat-document")
	document := ai.NewDocumentFromData(pdfBytes, "application/pdf")
	document.Title = "report.pdf"
	userMessage := createMessage(t, parent, ai.NewUserMessage(
		ai.NewTextBlock("see attached"),
		ai.NewImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
		ai.NewDocumentBlock(document),
	))
	assistantMessage := createMessage(t, parent, ai.NewAssistantMessage(ai.NewToolCallBlock(&aipb.ToolCall{
		Id:        "call-shot",
		Name:      "ToolA",
		Arguments: &structpb.Struct{},
		Result:    ai.NewContentBlocksToolResult("ToolA", "call-shot", ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png"))),
	})))
	toolMessage := createMessage(t, parent, ai.NewToolMessage(ai.NewToolResultBlock(ai.NewContentBlocksToolResult(
		"ToolA", "call-shot",
		ai.NewToolResultTextBlock("viewport 1280x720"),
		ai.NewToolResultImageBlock(ai.NewImageFromData(pngBytes, "image/png")),
	))))
	basicUserMessage := proto.CloneOf(userMessage)
	basicUserMessage.GetBlocks()[1].GetImage().Source = nil
	basicUserMessage.GetBlocks()[2].GetDocument().Source = nil
	basicAssistantMessage := proto.CloneOf(assistantMessage)
	basicAssistantMessage.GetBlocks()[0].GetToolCall().GetResult().GetContentBlocks().GetBlocks()[0].GetImage().Source = nil
	basicToolMessage := proto.CloneOf(toolMessage)
	basicToolMessage.GetBlocks()[0].GetToolResult().GetContentBlocks().GetBlocks()[1].GetImage().Source = nil

	viewToExpectedMessages := map[aipb.MessageView][]*aipb.Message{
		aipb.MessageView_MESSAGE_VIEW_UNSPECIFIED: {userMessage, assistantMessage, toolMessage},
		aipb.MessageView_MESSAGE_VIEW_FULL:        {userMessage, assistantMessage, toolMessage},
		aipb.MessageView_MESSAGE_VIEW_BASIC:       {basicUserMessage, basicAssistantMessage, basicToolMessage},
	}
	for view, expectedMessages := range viewToExpectedMessages {
		t.Run(view.String(), func(t *testing.T) {
			listMessagesRequest := &aiservicepb.ListMessagesRequest{Parent: parent, OrderBy: "create_time asc", View: view}
			listMessagesResponse, err := aiServiceClient.ListMessages(ctx, listMessagesRequest)
			require.NoError(t, err)
			grpcrequire.Equal(t, &aiservicepb.ListMessagesResponse{Messages: expectedMessages}, listMessagesResponse)

			getMessageRequest := &aiservicepb.GetMessageRequest{Name: toolMessage.GetName(), View: view}
			message, err := aiServiceClient.GetMessage(ctx, getMessageRequest)
			require.NoError(t, err)
			grpcrequire.Equal(t, expectedMessages[2], message)

			batchGetMessagesRequest := &aiservicepb.BatchGetMessagesRequest{Names: []string{userMessage.GetName(), assistantMessage.GetName(), toolMessage.GetName()}, View: view}
			batchGetMessagesResponse, err := aiServiceClient.BatchGetMessages(ctx, batchGetMessagesRequest)
			require.NoError(t, err)
			grpcrequire.Equal(t, &aiservicepb.BatchGetMessagesResponse{Messages: expectedMessages}, batchGetMessagesResponse)
		})
	}
}
