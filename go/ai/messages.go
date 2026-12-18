package ai

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/types/known/structpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	// MaxToolResultImageBytes bounds one inline image in a tool result, as its CEL rule does (Anthropic's 5 MiB limit).
	MaxToolResultImageBytes = 5 << 20
	// MaxToolResultTotalImageBytes bounds a tool result's inline image bytes across its blocks.
	MaxToolResultTotalImageBytes = 10 << 20
	// MaxToolResultTextBytes bounds a tool result's text bytes across its blocks.
	MaxToolResultTextBytes = 128 << 10
	// MaxRequestAttachmentBytes bounds the attachment bytes one request inlines: base64 makes them 400 MiB, under
	// Gemini's 500 MiB request cap with room for the text.
	MaxRequestAttachmentBytes = 300 << 20
)

// HistoryFilter is the AIP-160 filter of the messages of a chat making up its conversation history: those neither
// failed nor superseded.
var HistoryFilter = fmt.Sprintf("-status:* AND -labels.%q:*", aipb.Labels.Superseded.GetKey())

type BlockType int

const (
	BlockTypeText BlockType = iota
	BlockTypeThought
	BlockTypeToolCall
	BlockTypeToolResult
	BlockTypeImage
	BlockTypePartialToolCall
	BlockTypeDocument
)

func newMessage(role aipb.Role, blocks ...*aipb.Block) *aipb.Message {
	return &aipb.Message{
		Role:   role,
		Blocks: blocks,
	}
}

func NewSystemMessage(blocks ...*aipb.Block) *aipb.Message {
	return newMessage(aipb.Role_ROLE_SYSTEM, blocks...)
}

func NewAssistantMessage(blocks ...*aipb.Block) *aipb.Message {
	return newMessage(aipb.Role_ROLE_ASSISTANT, blocks...)
}

func NewUserMessage(blocks ...*aipb.Block) *aipb.Message {
	return newMessage(aipb.Role_ROLE_USER, blocks...)
}

func NewToolMessage(blocks ...*aipb.Block) *aipb.Message {
	return newMessage(aipb.Role_ROLE_TOOL, blocks...)
}

func NewTextBlock(text string) *aipb.Block {
	return &aipb.Block{Content: &aipb.Block_Text{Text: text}}
}

func NewThoughtBlock(thought string) *aipb.Block {
	return &aipb.Block{Content: &aipb.Block_Thought{Thought: thought}}
}

func NewToolCallBlock(toolCall *aipb.ToolCall) *aipb.Block {
	return &aipb.Block{Content: &aipb.Block_ToolCall{ToolCall: toolCall}}
}

func NewToolResultBlock(toolResult *aipb.ToolResult) *aipb.Block {
	return &aipb.Block{Content: &aipb.Block_ToolResult{ToolResult: toolResult}}
}

func NewImageBlock(image *aipb.Image) *aipb.Block {
	return &aipb.Block{Content: &aipb.Block_Image{Image: image}}
}

func NewImageFromURL(url string) *aipb.Image {
	return &aipb.Image{Source: &aipb.Image_Url{Url: url}}
}

func NewImageFromData(data []byte, mediaType string) *aipb.Image {
	return &aipb.Image{
		Source:    &aipb.Image_Data{Data: data},
		MediaType: mediaType,
	}
}

func NewDocumentBlock(document *aipb.Document) *aipb.Block {
	return &aipb.Block{Content: &aipb.Block_Document{Document: document}}
}

// Providers that inline URL sources (openai, google) need the media type up front.
func NewDocumentFromURL(url, mediaType string) *aipb.Document {
	return &aipb.Document{
		Source:    &aipb.Document_Url{Url: url},
		MediaType: mediaType,
	}
}

func NewDocumentFromData(data []byte, mediaType string) *aipb.Document {
	return &aipb.Document{
		Source:    &aipb.Document_Data{Data: data},
		MediaType: mediaType,
	}
}

func NewToolResult(toolName, toolCallID, content string) *aipb.ToolResult {
	return &aipb.ToolResult{
		ToolName:   toolName,
		ToolCallId: toolCallID,
		Result:     &aipb.ToolResult_Content{Content: content},
	}
}

func NewStructuredToolResult(toolName, toolCallID string, content *structpb.Value) *aipb.ToolResult {
	return &aipb.ToolResult{
		ToolName:   toolName,
		ToolCallId: toolCallID,
		Result:     &aipb.ToolResult_StructuredContent{StructuredContent: content},
	}
}

func NewErrorToolResult(toolName, toolCallID string, err error) *aipb.ToolResult {
	return &aipb.ToolResult{
		ToolName:   toolName,
		ToolCallId: toolCallID,
		Result:     &aipb.ToolResult_Error{Error: status.Convert(err).Proto()},
	}
}

func NewToolResultTextBlock(text string) *aipb.ToolResultBlock {
	return &aipb.ToolResultBlock{Content: &aipb.ToolResultBlock_Text{Text: text}}
}

func NewToolResultImageBlock(image *aipb.Image) *aipb.ToolResultBlock {
	return &aipb.ToolResultBlock{Content: &aipb.ToolResultBlock_Image{Image: image}}
}

func NewContentBlocksToolResult(toolName, toolCallID string, blocks ...*aipb.ToolResultBlock) *aipb.ToolResult {
	return &aipb.ToolResult{
		ToolName:   toolName,
		ToolCallId: toolCallID,
		Result:     &aipb.ToolResult_ContentBlocks{ContentBlocks: &aipb.ToolResultContent{Blocks: blocks}},
	}
}

// ValidateToolResult enforces the totals across a tool result's content blocks that CEL cannot sum: its
// per-block limits are protovalidate's.
func ValidateToolResult(toolResult *aipb.ToolResult) error {
	var totalTextBytes, totalImageBytes int
	for _, block := range toolResult.GetContentBlocks().GetBlocks() {
		totalTextBytes += len(block.GetText())
		totalImageBytes += len(block.GetImage().GetData())
	}
	if totalTextBytes > MaxToolResultTextBytes {
		return fmt.Errorf("the tool result text is %d bytes, over the %d a tool result may hold", totalTextBytes, MaxToolResultTextBytes)
	}
	if totalImageBytes > MaxToolResultTotalImageBytes {
		return fmt.Errorf("the tool result inline images are %d bytes, over the %d a tool result may hold", totalImageBytes, MaxToolResultTotalImageBytes)
	}
	return nil
}

func ParseToolResult(toolResult *aipb.ToolResult) (string, error) {
	switch r := toolResult.GetResult().(type) {
	case *aipb.ToolResult_Content:
		return r.Content, nil
	case *aipb.ToolResult_StructuredContent:
		bytes, err := JSONMarshal(r.StructuredContent)
		if err != nil {
			return "", fmt.Errorf("marshaling tool result structured content: %v", err)
		}
		return string(bytes), nil
	case *aipb.ToolResult_Error:
		bytes, err := JSONMarshal(r.Error)
		if err != nil {
			return "", fmt.Errorf("marshaling tool result error content: %v", err)
		}
		return string(bytes), nil
	case *aipb.ToolResult_ContentBlocks:
		texts := make([]string, 0, len(r.ContentBlocks.GetBlocks()))
		for _, block := range r.ContentBlocks.GetBlocks() {
			switch content := block.GetContent().(type) {
			case *aipb.ToolResultBlock_Text:
				texts = append(texts, content.Text)
			case *aipb.ToolResultBlock_Image:
				// A text-only model sees where an image was: failing would fail every later turn of the chat.
				texts = append(texts, "[image omitted]")
			default:
				return "", fmt.Errorf("unknown tool result block type: %T", content)
			}
		}
		return strings.Join(texts, "\n"), nil
	default:
		return "", fmt.Errorf("unknown tool result type: %T", r)
	}
}

// MessageText returns a message's text blocks, one per line, then a count of its attached images and documents.
func MessageText(message *aipb.Message) string {
	var parts []string
	var images, documents int
	for _, block := range message.GetBlocks() {
		switch {
		case block.GetText() != "":
			parts = append(parts, block.GetText())
		case block.GetImage() != nil:
			images++
		case block.GetDocument() != nil:
			documents++
		}
	}
	if images > 0 {
		parts = append(parts, fmt.Sprintf("[%d attached image(s)]", images))
	}
	if documents > 0 {
		parts = append(parts, fmt.Sprintf("[%d attached document(s)]", documents))
	}
	return strings.TrimSpace(strings.Join(parts, "\n"))
}

func FilterBlocks(blocks []*aipb.Block, blockTypes ...BlockType) []*aipb.Block {
	typeSet := make(map[BlockType]struct{}, len(blockTypes))
	for _, bt := range blockTypes {
		typeSet[bt] = struct{}{}
	}

	var filteredBlocks []*aipb.Block
	for _, block := range blocks {
		var bt BlockType
		switch block.Content.(type) {
		case *aipb.Block_Text:
			bt = BlockTypeText
		case *aipb.Block_Thought:
			bt = BlockTypeThought
		case *aipb.Block_ToolCall:
			bt = BlockTypeToolCall
		case *aipb.Block_PartialToolCall:
			bt = BlockTypePartialToolCall
		case *aipb.Block_ToolResult:
			bt = BlockTypeToolResult
		case *aipb.Block_Image:
			bt = BlockTypeImage
		case *aipb.Block_Document:
			bt = BlockTypeDocument
		}
		if _, ok := typeSet[bt]; ok {
			filteredBlocks = append(filteredBlocks, block)
		}
	}
	return filteredBlocks
}
