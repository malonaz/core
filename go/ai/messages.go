package ai

import (
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

// ErrToolResultLimitExceeded is returned by ValidateToolResult when a multimodal tool result
// exceeds block count, image count, text byte, or inline image byte caps.
var ErrToolResultLimitExceeded = errors.New("tool result limit exceeded")

const (
	// MaxToolResultBlocks bounds the number of blocks in a multimodal tool result.
	MaxToolResultBlocks = 16
	// MaxToolResultImages bounds the number of image blocks in a multimodal tool result.
	MaxToolResultImages = 8
	// MaxToolResultImageBytes bounds a single inline image in a tool result (matches Anthropic's 5 MiB limit).
	MaxToolResultImageBytes = 5 << 20
	// MaxToolResultTotalImageBytes bounds total inline image data across all image blocks in a tool result.
	MaxToolResultTotalImageBytes = 10 << 20
	// MaxToolResultTextBytes bounds total text bytes across all text blocks in a multimodal tool result.
	MaxToolResultTextBytes = 128 << 10
	// MaxToolResultImageURLBytes bounds the length of an HTTPS image URL in a multimodal tool result.
	MaxToolResultImageURLBytes = 2048
)

// SupportedToolResultImageMediaTypeSet is the set of image MIME types accepted in multimodal tool results
// (the intersection supported by Anthropic, Google/Vertex, and OpenAI).
var SupportedToolResultImageMediaTypeSet = map[string]struct{}{
	"image/png":  {},
	"image/jpeg": {},
	"image/webp": {},
	"image/gif":  {},
}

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

// ValidateToolResult enforces the per-block and aggregate byte/count/MIME limits on a tool result.
// Protobuf validation enforces per-block bounds; this also checks aggregate text and image totals
// across blocks that CEL cannot sum.
func ValidateToolResult(toolResult *aipb.ToolResult) error {
	contentBlocks := toolResult.GetContentBlocks()
	if contentBlocks == nil {
		return nil
	}
	blocks := contentBlocks.GetBlocks()
	if len(blocks) == 0 {
		return fmt.Errorf("content_blocks must contain at least 1 block")
	}
	if len(blocks) > MaxToolResultBlocks {
		return fmt.Errorf("%w: content_blocks has %d blocks, over the %d maximum", ErrToolResultLimitExceeded, len(blocks), MaxToolResultBlocks)
	}
	var imageCount int
	var totalImageBytes int
	var totalTextBytes int
	for i, block := range blocks {
		switch content := block.GetContent().(type) {
		case *aipb.ToolResultBlock_Text:
			totalTextBytes += len(content.Text)
			if totalTextBytes > MaxToolResultTextBytes {
				return fmt.Errorf("%w: content_blocks text is %d bytes, over the %d byte maximum", ErrToolResultLimitExceeded, totalTextBytes, MaxToolResultTextBytes)
			}
		case *aipb.ToolResultBlock_Image:
			image := content.Image
			if image == nil {
				return fmt.Errorf("content_blocks[%d]: image is required", i)
			}
			imageCount++
			if imageCount > MaxToolResultImages {
				return fmt.Errorf("%w: content_blocks has %d images, over the %d maximum", ErrToolResultLimitExceeded, imageCount, MaxToolResultImages)
			}
			if image.MediaType != "" {
				if _, ok := SupportedToolResultImageMediaTypeSet[image.MediaType]; !ok {
					return fmt.Errorf("content_blocks[%d]: unsupported image media_type %q", i, image.MediaType)
				}
			}
			switch source := image.GetSource().(type) {
			case *aipb.Image_Data:
				if image.MediaType == "" {
					return fmt.Errorf("content_blocks[%d]: media_type is required for inline image data", i)
				}
				if len(source.Data) == 0 {
					return fmt.Errorf("content_blocks[%d]: inline image data cannot be empty", i)
				}
				if len(source.Data) > MaxToolResultImageBytes {
					return fmt.Errorf("%w: content_blocks[%d]: inline image is %d bytes, over the %d byte maximum", ErrToolResultLimitExceeded, i, len(source.Data), MaxToolResultImageBytes)
				}
				totalImageBytes += len(source.Data)
				if totalImageBytes > MaxToolResultTotalImageBytes {
					return fmt.Errorf("%w: content_blocks total inline image data is %d bytes, over the %d byte maximum", ErrToolResultLimitExceeded, totalImageBytes, MaxToolResultTotalImageBytes)
				}
			case *aipb.Image_Url:
				if source.Url == "" {
					return fmt.Errorf("content_blocks[%d]: image url cannot be empty", i)
				}
				if !strings.HasPrefix(strings.ToLower(source.Url), "https://") {
					return fmt.Errorf("content_blocks[%d]: image url must use https:// (pass inline image bytes via image.data)", i)
				}
				if len(source.Url) > MaxToolResultImageURLBytes {
					return fmt.Errorf("%w: content_blocks[%d]: image url is %d bytes, over the %d byte maximum", ErrToolResultLimitExceeded, i, len(source.Url), MaxToolResultImageURLBytes)
				}
			default:
				return fmt.Errorf("content_blocks[%d]: image source is required", i)
			}
		default:
			return fmt.Errorf("content_blocks[%d]: content is required", i)
		}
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
				return "", fmt.Errorf("tool result contains image blocks")
			default:
				return "", fmt.Errorf("unknown tool result block type: %T", content)
			}
		}
		return strings.Join(texts, "\n"), nil
	default:
		return "", fmt.Errorf("unknown tool result type: %T", r)
	}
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
