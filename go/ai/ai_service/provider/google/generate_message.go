package google

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/genai"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	blockTypeText     = "text"
	blockTypeThought  = "thought"
	blockTypeImage    = "image"
	blockTypeToolCall = "tool_call"
)

// StreamGenerateMessage handles a streaming generation request using the Google GenAI API.
// It converts proto messages to genai contents, streams the response, and sends blocks back to the caller.
func (c *Client) StreamGenerateMessage(
	ctx context.Context,
	request *aiservicepb.GenerateMessageRequest,
	requestMessages []*aipb.Message,
	sender *provider.AsyncMessageContentSender,
) error {
	model, err := c.modelService.GetModel(ctx, &aiservicepb.GetModelRequest{Name: request.Model})
	if err != nil {
		return err
	}

	contents, systemInstruction, err := c.buildContents(ctx, requestMessages)
	if err != nil {
		if status.HasCode(err, codes.Unknown) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			return status.Errorf(codes.InvalidArgument, "building contents: %v", err).Err()
		}
		return status.FromError(err, "building contents").Err()
	}

	config := &genai.GenerateContentConfig{}

	if systemInstruction != "" {
		config.SystemInstruction = &genai.Content{
			Parts: []*genai.Part{{Text: systemInstruction}},
		}
	}

	// Enable image output modality if image config is provided.
	if imageConfig := request.GetConfiguration().GetImageConfiguration(); imageConfig != nil {
		config.ResponseModalities = []string{string(genai.MediaModalityText), string(genai.MediaModalityImage)}
		config.ImageConfig = &genai.ImageConfig{
			AspectRatio: imageConfig.GetAspectRatio(),
			ImageSize:   imageConfig.GetImageSize(),
		}
	}

	if request.GetConfiguration().GetMaxTokens() > 0 {
		config.MaxOutputTokens = int32(request.GetConfiguration().GetMaxTokens())
	}

	if request.GetConfiguration().GetTemperature() > 0 {
		temp := float32(request.GetConfiguration().GetTemperature())
		config.Temperature = &temp
	}

	// Configure extended thinking/reasoning if the model supports it.
	if model.GetTtt().GetReasoning() {
		thinkingConfig, err := buildThinkingConfig(model, request.GetConfiguration().GetReasoningEffort())
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "building thinking config: %v", err).Err()
		}
		config.ThinkingConfig = thinkingConfig
	}

	if len(request.Tools) > 0 {
		tools, err := buildTools(request.Tools)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "building tools: %v", err).Err()
		}
		config.Tools = tools

		toolConfig, err := buildToolConfig(request.GetConfiguration(), c.config.Backend)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "building tool config: %v", err).Err()
		}
		config.ToolConfig = toolConfig
	}

	startTime := time.Now()
	generateContentStream := c.client.Models.GenerateContentStream(ctx, model.ProviderModelId, contents, config)

	// A discovered tool is called without being declared: its schema is its tool set's.
	tools := slices.Clone(request.GetTools())
	for _, toolSet := range request.GetToolSets() {
		tools = append(tools, toolSet.GetTools()...)
	}
	tca := provider.NewToolCallAccumulator(tools...)

	var sentTtfb bool
	var stopReason aiservicepb.StopReason
	var finishReason genai.FinishReason

	// Track block indexing to coalesce consecutive blocks of the same type.
	var currentBlockIndex int64 = -1
	var currentBlockType string

	for resp, err := range generateContentStream {
		if err != nil {
			// Map Google API errors to gRPC status codes for consistent error handling.
			if apiError, ok := errors.AsType[genai.APIError](err); ok {
				return c.statusFromAPIError(model, request, apiError).Err()
			}
			return status.FromError(err, "reading stream").Err()
		}

		if sender.Err() != nil {
			break
		}

		// Send time-to-first-byte metric on the first chunk.
		if !sentTtfb {
			sender.SendGenerationMetrics(ctx, &aipb.GenerationMetrics{
				Ttfb: durationpb.New(time.Since(startTime)),
			})
			sentTtfb = true
		}

		// A blocked prompt comes back with no candidates, only the reason in the prompt feedback.
		if resp.PromptFeedback != nil && resp.PromptFeedback.BlockReason != "" && resp.PromptFeedback.BlockReason != genai.BlockedReasonUnspecified {
			stopReason = aiservicepb.StopReason_STOP_REASON_REFUSAL
		}

		for _, candidate := range resp.Candidates {
			if candidate.FinishReason != genai.FinishReasonUnspecified {
				finishReason = candidate.FinishReason
				var ok bool
				stopReason, ok = finishReasonToPb[candidate.FinishReason]
				if !ok {
					return status.Errorf(codes.Internal, "unknown finish reason: %v", candidate.FinishReason).Err()
				}
			}
			if candidate.Content == nil {
				continue
			}

			for _, part := range candidate.Content.Parts {
				var signature string
				if len(part.ThoughtSignature) > 0 {
					signature = base64.StdEncoding.EncodeToString(part.ThoughtSignature)
				}

				// Gemini can emit a part carrying only a thought signature (no
				// text/data/call). Dropping it yields an empty assistant message,
				// which Vertex later rejects on replay ("must include at least one
				// parts field"). Preserve it as an empty thought block so the
				// signature round-trips through the message history.
				if signature != "" && part.Text == "" && part.InlineData == nil && part.FunctionCall == nil {
					if currentBlockType != blockTypeThought {
						currentBlockIndex++
						currentBlockType = blockTypeThought
					}
					sender.SendBlocks(ctx, &aipb.Block{
						Index:     currentBlockIndex,
						Content:   &aipb.Block_Thought{Thought: ""},
						Signature: signature,
					})
					continue
				}

				// Handle text and thought blocks, coalescing consecutive blocks of the same type
				// into the same block index.
				if part.Text != "" {
					if part.Thought {
						if currentBlockType != blockTypeThought {
							currentBlockIndex++
							currentBlockType = blockTypeThought
						}
						sender.SendBlocks(ctx, &aipb.Block{
							Index:     currentBlockIndex,
							Content:   &aipb.Block_Thought{Thought: part.Text},
							Signature: signature,
						})
					} else {
						if currentBlockType != blockTypeText {
							currentBlockIndex++
							currentBlockType = blockTypeText
						}
						sender.SendBlocks(ctx, &aipb.Block{
							Index:     currentBlockIndex,
							Content:   &aipb.Block_Text{Text: part.Text},
							Signature: signature,
						})
					}
				}

				// Images always get their own block index since they can't be coalesced.
				if part.InlineData != nil {
					currentBlockIndex++
					currentBlockType = blockTypeImage
					sender.SendBlocks(ctx, &aipb.Block{
						Index: currentBlockIndex,
						Content: &aipb.Block_Image{Image: &aipb.Image{
							Source:    &aipb.Image_Data{Data: part.InlineData.Data},
							MediaType: part.InlineData.MIMEType,
						}},
						Signature: signature,
					})
				}

				// Handle function calls, which may arrive as partial args across multiple chunks
				// or as complete calls in a single chunk.
				if part.FunctionCall != nil {
					fc := part.FunctionCall

					var signature string
					if len(part.ThoughtSignature) > 0 {
						signature = base64.StdEncoding.EncodeToString(part.ThoughtSignature)
					}

					// Route the chunk to its call. A call boundary may be signaled
					// by the next call's first chunk (new id/name) rather than a
					// will_continue=false terminator on the previous one, so the
					// chunk's identity — when present — is authoritative; position
					// is only trusted when the open entry's identity is compatible.
					// Routing by position alone merged consecutive parallel calls
					// into one entry — dropping calls (so tool results no longer
					// matched tool calls one-to-one, which Gemini rejects) and
					// corrupting arguments.
					resolveIndex := func() (int64, bool) {
						if index, ok := tca.IndexOf(fc.ID); ok {
							return index, true
						}
						if currentBlockType == blockTypeToolCall && tca.Matches(currentBlockIndex, fc.ID, fc.Name) {
							return currentBlockIndex, true
						}
						return 0, false
					}

					if len(fc.PartialArgs) > 0 {
						// Streaming partial args mode: accumulate individual arg paths.
						index, ok := resolveIndex()
						if !ok {
							currentBlockIndex++
							currentBlockType = blockTypeToolCall
							tca.Start(currentBlockIndex, fc.ID, fc.Name)
							index = currentBlockIndex
						}

						for _, partialArg := range fc.PartialArgs {
							value := resolvePartialArgValue(partialArg)
							tca.AppendArg(index, partialArg.JsonPath, value)
						}

						if fc.WillContinue != nil && !*fc.WillContinue {
							block, err := tca.Build(index)
							if err != nil {
								return err
							}
							block.Signature = signature
							sender.SendBlocks(ctx, block)
						} else {
							block, err := tca.BuildPartial(index)
							if err != nil {
								return err
							}
							block.Signature = signature
							sender.SendBlocks(ctx, block)
						}
					} else if fc.WillContinue != nil && *fc.WillContinue {
						// Streaming JSON args mode: the call will continue in future chunks.
						index, ok := resolveIndex()
						if !ok {
							currentBlockIndex++
							currentBlockType = blockTypeToolCall
							tca.Start(currentBlockIndex, fc.ID, fc.Name)
							index = currentBlockIndex
						} else {
							tca.StartOrUpdate(index, fc.ID, fc.Name)
						}
						if fc.Args != nil {
							// In partial-args mode a chunk carrying Args is a full
							// snapshot, not a JSON delta: replace, don't append.
							if tca.HasStructuredArgs(index) {
								tca.SetStructuredArgs(index, fc.Args)
							} else {
								argsJSON, err := json.Marshal(fc.Args)
								if err != nil {
									return status.Errorf(codes.Internal, "marshaling function call args: %v", err).Err()
								}
								tca.AppendArgs(index, string(argsJSON))
							}
						}
						block, err := tca.BuildPartial(index)
						if err != nil {
							return err
						}
						block.Signature = signature
						sender.SendBlocks(ctx, block)
					} else if index, ok := resolveIndex(); ok {
						// Final chunk of a streaming tool call: finalize the accumulated call.
						tca.StartOrUpdate(index, fc.ID, fc.Name)
						if fc.Args != nil {
							// A partial-args stream may close with the complete
							// Args map. The per-path accumulation can hold
							// placeholder announcements (empty strings where
							// nested objects belong — e.g. Table rows/cells), so
							// the authoritative snapshot must replace it rather
							// than be appended to a builder that Build ignores.
							if tca.HasStructuredArgs(index) {
								tca.SetStructuredArgs(index, fc.Args)
							} else {
								argsJSON, err := json.Marshal(fc.Args)
								if err != nil {
									return status.Errorf(codes.Internal, "marshaling function call args: %v", err).Err()
								}
								tca.AppendArgs(index, string(argsJSON))
							}
						}
						block, err := tca.Build(index)
						if err != nil {
							return err
						}
						block.Signature = signature
						sender.SendBlocks(ctx, block)
					} else {
						// Non-streaming tool call: complete call in a single chunk.
						// Always bump the index: parallel tool calls arrive as consecutive
						// complete FunctionCall parts and must not share a block index,
						// otherwise downstream accumulators overwrite earlier calls.
						currentBlockIndex++
						currentBlockType = blockTypeToolCall

						argsJSON := []byte("{}")
						if fc.Args != nil {
							var marshalErr error
							argsJSON, marshalErr = json.Marshal(fc.Args)
							if marshalErr != nil {
								return status.Errorf(codes.Internal, "marshaling function call args: %v", marshalErr).Err()
							}
						}

						tca.Start(currentBlockIndex, fc.ID, fc.Name)
						tca.AppendArgs(currentBlockIndex, string(argsJSON))

						block, err := tca.Build(currentBlockIndex)
						if err != nil {
							return err
						}
						block.Signature = signature
						sender.SendBlocks(ctx, block)
					}
				}
			}
		}

		if resp.UsageMetadata != nil {
			modelUsage, err := buildModelUsage(request.Model, resp.UsageMetadata)
			if err != nil {
				return status.Errorf(codes.Internal, "building model usage: %v", err).Err()
			}
			sender.SendModelUsage(ctx, modelUsage)
		}
	}

	// Vertex may end its last call at STOP with no closing chunk; any other end
	// (MALFORMED_FUNCTION_CALL, MAX_TOKENS, a cut stream) drops it mid-arguments.
	if toolName, ok := tca.Unfinished(); ok && finishReason != genai.FinishReasonStop && sender.Err() == nil {
		return status.Errorf(codes.Unavailable, "%s: stream ended before tool call %q was complete (finish reason %q)", model.GetProviderModelId(), toolName, finishReason).
			WithErrorInfo(ai.ErrorInfoReasonToolCallUnfinished, c.ProviderId(), map[string]string{
				"model":         model.GetName(),
				"tool_name":     toolName,
				"finish_reason": string(finishReason),
			}).Err()
	}

	// Emit the calls a later call ended without a closing chunk.
	toolCalls, err := tca.BuildRemaining()
	if err != nil {
		return err
	}
	sender.SendBlocks(ctx, toolCalls...)

	if stopReason != aiservicepb.StopReason_STOP_REASON_UNSPECIFIED {
		sender.SendStopReason(ctx, stopReason)
	}

	// Send time-to-last-byte metric.
	sender.SendGenerationMetrics(ctx, &aipb.GenerationMetrics{
		Ttlb: durationpb.New(time.Since(startTime)),
	})

	return nil
}

// buildContents converts proto messages to genai contents, extracting system instructions separately
// since the GenAI API treats them as a top-level config field rather than a message in the conversation.
func (c *Client) buildContents(ctx context.Context, messages []*aipb.Message) ([]*genai.Content, string, error) {
	var contents []*genai.Content
	var systemInstruction string

	for i, message := range messages {
		switch message.Role {
		case aipb.Role_ROLE_SYSTEM:
			for j, block := range message.Blocks {
				switch content := block.Content.(type) {
				case *aipb.Block_Text:
					if systemInstruction != "" {
						systemInstruction += "\n\n"
					}
					systemInstruction += content.Text
				default:
					return nil, "", fmt.Errorf("message [%d] block [%d]: unexpected block type %T for SYSTEM role", i, j, content)
				}
			}

		case aipb.Role_ROLE_USER:
			parts, err := c.buildUserParts(ctx, message.Blocks)
			if err != nil {
				return nil, "", fmt.Errorf("message [%d]: %w", i, err)
			}
			contents = append(contents, &genai.Content{
				Role:  genai.RoleUser,
				Parts: parts,
			})

		case aipb.Role_ROLE_ASSISTANT:
			parts, err := c.buildAssistantParts(ctx, message.Blocks)
			if err != nil {
				return nil, "", fmt.Errorf("message [%d]: %w", i, err)
			}
			contents = append(contents, &genai.Content{
				Role:  genai.RoleModel,
				Parts: parts,
			})

		case aipb.Role_ROLE_TOOL:
			// All tool results of a message must land in a single Content:
			// Gemini requires the turn following a function-call turn to carry
			// exactly as many FunctionResponse parts as there were FunctionCall
			// parts. Splitting parallel results into one Content each makes the
			// API reject the request with a call/response count mismatch.
			parts := make([]*genai.Part, 0, len(message.Blocks))
			for j, block := range message.Blocks {
				switch content := block.Content.(type) {
				case *aipb.Block_ToolResult:
					part, err := c.buildToolResultPart(ctx, content.ToolResult)
					if err != nil {
						return nil, "", fmt.Errorf("message [%d] block [%d]: %w", i, j, err)
					}
					parts = append(parts, part)
				default:
					return nil, "", fmt.Errorf("message [%d] block [%d]: unexpected block type %T for TOOL role", i, j, content)
				}
			}
			contents = append(contents, &genai.Content{
				Role:  genai.RoleUser,
				Parts: parts,
			})

		default:
			return nil, "", fmt.Errorf("message [%d]: unexpected role %v", i, message.Role)
		}
	}

	return contents, systemInstruction, nil
}

// buildUserParts converts user message blocks into genai parts.
// Images are uploaded via the Files API using content-addressable naming.
func (c *Client) buildUserParts(ctx context.Context, blocks []*aipb.Block) ([]*genai.Part, error) {
	parts := make([]*genai.Part, 0, len(blocks))

	for j, block := range blocks {
		switch content := block.Content.(type) {
		case *aipb.Block_Text:
			parts = append(parts, &genai.Part{Text: content.Text})

		case *aipb.Block_Image:
			part, err := c.buildImagePart(ctx, content.Image)
			if err != nil {
				return nil, fmt.Errorf("block [%d]: %w", j, err)
			}
			parts = append(parts, part)

		case *aipb.Block_Document:
			part, err := buildDocumentPart(ctx, content.Document)
			if err != nil {
				return nil, fmt.Errorf("block [%d]: %w", j, err)
			}
			parts = append(parts, part)

		default:
			return nil, fmt.Errorf("block [%d]: unexpected block type %T for USER role", j, content)
		}
	}

	return parts, nil
}

// buildImagePart converts an image proto to a genai Part with inline data.
// URL-sourced images are downloaded and submitted as inline data.
func (c *Client) buildImagePart(ctx context.Context, img *aipb.Image) (*genai.Part, error) {
	if img.MediaType == "" {
		return nil, fmt.Errorf("media_type required for image data")
	}

	switch source := img.Source.(type) {
	case *aipb.Image_Data:
		return inlinePart(source.Data, img.MediaType), nil

	case *aipb.Image_Url:
		data, err := provider.Download(ctx, source.Url)
		if err != nil {
			return nil, fmt.Errorf("downloading image: %w", err)
		}
		return inlinePart(data, img.MediaType), nil

	default:
		return nil, fmt.Errorf("unknown image source type: %T", source)
	}
}

// buildDocumentPart converts a document proto to a genai Part with inline data.
// URL-sourced documents are downloaded and submitted as inline data.
func buildDocumentPart(ctx context.Context, doc *aipb.Document) (*genai.Part, error) {
	if doc.MediaType == "" {
		return nil, fmt.Errorf("media_type required for document data")
	}

	switch source := doc.Source.(type) {
	case *aipb.Document_Data:
		return inlinePart(source.Data, doc.MediaType), nil

	case *aipb.Document_Url:
		data, err := provider.Download(ctx, source.Url)
		if err != nil {
			return nil, fmt.Errorf("downloading document: %w", err)
		}
		return inlinePart(data, doc.MediaType), nil

	default:
		return nil, fmt.Errorf("unknown document source type: %T", source)
	}
}

func inlinePart(data []byte, mediaType string) *genai.Part {
	return &genai.Part{InlineData: &genai.Blob{Data: data, MIMEType: mediaType}}
}

// buildAssistantParts converts assistant message blocks into genai parts, preserving
// thought signatures for multi-turn reasoning continuity.
func (c *Client) buildAssistantParts(ctx context.Context, blocks []*aipb.Block) ([]*genai.Part, error) {
	var parts []*genai.Part

	for j, block := range blocks {
		var thoughtSignature []byte
		if block.Signature != "" {
			decoded, err := base64.StdEncoding.DecodeString(block.Signature)
			if err != nil {
				return nil, fmt.Errorf("block [%d]: decoding thought signature: %w", j, err)
			}
			thoughtSignature = decoded
		}

		switch content := block.Content.(type) {
		case *aipb.Block_Thought:
			// A signature-only part is stored as an empty thought; Vertex intermittently
			// rejects empty parts on replay, so ride the signature on the preceding part.
			if content.Thought == "" && len(parts) > 0 {
				parts[len(parts)-1].ThoughtSignature = thoughtSignature
				continue
			}
			parts = append(parts, &genai.Part{
				Text:             content.Thought,
				Thought:          true,
				ThoughtSignature: thoughtSignature,
			})

		case *aipb.Block_Text:
			parts = append(parts, &genai.Part{
				Text:             content.Text,
				ThoughtSignature: thoughtSignature,
			})

		case *aipb.Block_ToolCall:
			tc := content.ToolCall
			if tc.Name == "" {
				return nil, fmt.Errorf("block [%d]: tool call missing name", j)
			}
			parts = append(parts, &genai.Part{
				FunctionCall: &genai.FunctionCall{
					Name: tc.Name,
					Args: tc.Arguments.AsMap(),
				},
				ThoughtSignature: thoughtSignature,
			})

		case *aipb.Block_Image:
			imagePart, err := c.buildImagePart(ctx, content.Image)
			if err != nil {
				return nil, fmt.Errorf("block [%d]: building image part: %w", j, err)
			}
			imagePart.ThoughtSignature = thoughtSignature
			parts = append(parts, imagePart)

		default:
			return nil, fmt.Errorf("block [%d]: unexpected block type %T for ASSISTANT role", j, content)
		}
	}

	return parts, nil
}

// buildToolResultPart wraps a tool result into a genai FunctionResponse part.
// Uses "output" as the key for successful results and "error" for failures.
// Multimodal tool results carry text under "output" and image blocks as native FunctionResponse.Parts.
func (c *Client) buildToolResultPart(ctx context.Context, toolResult *aipb.ToolResult) (*genai.Part, error) {
	if contentBlocks := toolResult.GetContentBlocks(); contentBlocks != nil {
		if err := ai.ValidateToolResult(toolResult); err != nil {
			return nil, fmt.Errorf("validating tool result: %w", err)
		}
		var texts []string
		var parts []*genai.FunctionResponsePart
		var totalImageBytes int
		for i, block := range contentBlocks.GetBlocks() {
			switch content := block.GetContent().(type) {
			case *aipb.ToolResultBlock_Text:
				texts = append(texts, content.Text)
			case *aipb.ToolResultBlock_Image:
				image := content.Image
				mediaType := image.MediaType
				var data []byte
				switch source := image.GetSource().(type) {
				case *aipb.Image_Data:
					if mediaType == "" {
						return nil, fmt.Errorf("content block [%d]: media_type required for image", i)
					}
					data = source.Data
				case *aipb.Image_Url:
					downloaded, contentType, err := provider.DownloadLimitedWithClient(ctx, c.downloadHTTPClient, source.Url, ai.MaxToolResultImageBytes)
					if err != nil {
						return nil, fmt.Errorf("content block [%d]: downloading image: %w", i, err)
					}
					if len(downloaded) == 0 {
						return nil, fmt.Errorf("content block [%d]: downloaded image is empty", i)
					}
					if mediaType == "" {
						inferred, err := inferToolResultImageMediaType(contentType, downloaded)
						if err != nil {
							return nil, fmt.Errorf("content block [%d]: %w", i, err)
						}
						mediaType = inferred
					}
					data = downloaded
				default:
					return nil, fmt.Errorf("content block [%d]: unknown image source type %T", i, source)
				}
				totalImageBytes += len(data)
				if totalImageBytes > ai.MaxToolResultTotalImageBytes {
					return nil, fmt.Errorf("content_blocks total image data is %d bytes, over the %d byte maximum", totalImageBytes, ai.MaxToolResultTotalImageBytes)
				}
				parts = append(parts, genai.NewFunctionResponsePartFromBytes(data, mediaType))
			default:
				return nil, fmt.Errorf("content block [%d]: unknown tool result block type %T", i, content)
			}
		}
		functionResponse := &genai.FunctionResponse{
			ID:       toolResult.ToolCallId,
			Name:     toolResult.ToolName,
			Response: map[string]any{"output": strings.Join(texts, "\n")},
			Parts:    parts,
		}
		return &genai.Part{FunctionResponse: functionResponse}, nil
	}

	content, err := ai.ParseToolResult(toolResult)
	if err != nil {
		return nil, fmt.Errorf("parsing tool result: %w", err)
	}
	key := "output"
	if toolResult.GetError() != nil {
		key = "error"
	}
	functionResponse := &genai.FunctionResponse{
		ID:       toolResult.ToolCallId,
		Name:     toolResult.ToolName,
		Response: map[string]any{key: content},
	}

	return &genai.Part{FunctionResponse: functionResponse}, nil
}

// inferToolResultImageMediaType resolves a URL-sourced tool result image's MIME type from the
// HTTP Content-Type header, falling back to content sniffing when missing or generic, and
// validates it against SupportedToolResultImageMediaTypeSet.
func inferToolResultImageMediaType(contentTypeHeader string, data []byte) (string, error) {
	var mediaType string
	if contentTypeHeader != "" {
		if parsedType, _, err := mime.ParseMediaType(contentTypeHeader); err == nil {
			mediaType = parsedType
		}
	}
	if mediaType == "" || mediaType == "application/octet-stream" {
		detected := http.DetectContentType(data)
		if parsedType, _, err := mime.ParseMediaType(detected); err == nil {
			mediaType = parsedType
		} else {
			mediaType = detected
		}
	}
	if _, ok := ai.SupportedToolResultImageMediaTypeSet[mediaType]; !ok {
		return "", fmt.Errorf("unsupported inferred image media_type %q", mediaType)
	}
	return mediaType, nil
}

// buildTools converts proto tool definitions to genai function declarations.
// All declarations are grouped into a single genai.Tool per the API convention.
func buildTools(tools []*aipb.Tool) ([]*genai.Tool, error) {
	functionDeclarations := make([]*genai.FunctionDeclaration, 0, len(tools))

	for _, tool := range tools {
		fd := &genai.FunctionDeclaration{
			Name:        tool.Name,
			Description: tool.Description,
		}
		if tool.GetJsonSchema() != nil {
			jsonSchema, err := ai.JSONSchemaMarshal(tool.GetJsonSchema())
			if err != nil {
				return nil, fmt.Errorf("tool %s: marshaling json schema: %w", tool.Name, err)
			}
			fd.ParametersJsonSchema = json.RawMessage(jsonSchema)
		}
		functionDeclarations = append(functionDeclarations, fd)
	}

	return []*genai.Tool{
		{FunctionDeclarations: functionDeclarations},
	}, nil
}

// buildToolConfig maps our tool choice configuration to the GenAI FunctionCallingConfig,
// supporting none/auto/required modes and specific tool name targeting.
func buildToolConfig(configuration *aiservicepb.MessageGenerationConfiguration, backend genai.Backend) (*genai.ToolConfig, error) {
	functionCallingConfig := &genai.FunctionCallingConfig{}
	streamPartialToolCalls := configuration.GetStreamPartialToolCalls()
	// Only Vertex AI supports streaming partial tool call arguments.
	if streamPartialToolCalls && backend == genai.BackendVertexAI {
		functionCallingConfig.StreamFunctionCallArguments = &streamPartialToolCalls
	}
	if configuration.GetToolChoice() != nil {
		switch choice := configuration.GetToolChoice().Choice.(type) {
		case *aipb.ToolChoice_Mode:
			switch choice.Mode {
			case aipb.ToolChoiceMode_TOOL_CHOICE_MODE_NONE:
				functionCallingConfig.Mode = genai.FunctionCallingConfigModeNone

			case aipb.ToolChoiceMode_TOOL_CHOICE_MODE_AUTO:
				functionCallingConfig.Mode = genai.FunctionCallingConfigModeAuto

			// GenAI uses "Any" to mean "must call at least one function".
			case aipb.ToolChoiceMode_TOOL_CHOICE_MODE_REQUIRED:
				functionCallingConfig.Mode = genai.FunctionCallingConfigModeAny

			default:
				return nil, fmt.Errorf("unknown tool choice mode: %v", choice.Mode)
			}

		case *aipb.ToolChoice_ToolName:
			functionCallingConfig.Mode = genai.FunctionCallingConfigModeAny
			functionCallingConfig.AllowedFunctionNames = []string{choice.ToolName}

		default:
			return nil, fmt.Errorf("unknown tool choice type: %T", choice)
		}
	}

	return &genai.ToolConfig{
		FunctionCallingConfig: functionCallingConfig,
	}, nil
}

// buildThinkingConfig creates a thinking config from model provider settings.
// Models can use either a token budget or a named thinking level, configured via provider_settings.
func buildThinkingConfig(model *aipb.Model, reasoningEffort aipb.ReasoningEffort) (*genai.ThinkingConfig, error) {
	providerSettings := model.GetProviderSettings()
	if providerSettings == nil {
		return nil, fmt.Errorf("missing provider_settings for model %s", model.Name)
	}

	thinkingConfigKey := providerSettings.GetFields()["thinking_config_key"].GetStringValue()
	if thinkingConfigKey == "" {
		return nil, fmt.Errorf("missing thinking_config_key in provider_settings for model %s", model.Name)
	}

	configValue := providerSettings.GetFields()[reasoningEffort.String()]
	if configValue == nil {
		return nil, fmt.Errorf("missing provider config for reasoning effort %s", reasoningEffort)
	}

	config := &genai.ThinkingConfig{IncludeThoughts: true}

	switch thinkingConfigKey {
	case "thinking_budget":
		budget := int32(configValue.GetNumberValue())
		config.ThinkingBudget = &budget

	case "thinking_level":
		level := configValue.GetStringValue()
		config.ThinkingLevel = genai.ThinkingLevel(level)

	default:
		return nil, fmt.Errorf("unknown thinking_config_key: %s", thinkingConfigKey)
	}

	return config, nil
}

// buildModelUsage converts GenAI usage metadata into our ModelUsage proto, splitting tokens
// by modality (text vs image) and accounting for cached tokens to avoid double-counting.
func buildModelUsage(modelName string, usage *genai.GenerateContentResponseUsageMetadata) (*aipb.ModelUsage, error) {
	modelUsage := &aipb.ModelUsage{
		Model: modelName,
	}

	var inputImageTokens, outputImageTokens, cacheReadImageTokens int64
	var inputTextTokens, outputTextTokens, cacheReadTextTokens int64

	// Fall back to aggregate counts when per-modality details aren't available.
	if len(usage.PromptTokensDetails) > 0 {
		for _, detail := range usage.PromptTokensDetails {
			switch detail.Modality {
			case genai.MediaModalityImage:
				inputImageTokens += int64(detail.TokenCount)
			case genai.MediaModalityText:
				inputTextTokens += int64(detail.TokenCount)
			}
		}
	} else {
		inputTextTokens = int64(usage.PromptTokenCount)
	}

	if len(usage.CandidatesTokensDetails) > 0 {
		for _, detail := range usage.CandidatesTokensDetails {
			switch detail.Modality {
			case genai.MediaModalityImage:
				outputImageTokens += int64(detail.TokenCount)
			case genai.MediaModalityText:
				outputTextTokens += int64(detail.TokenCount)
			}
		}
	} else {
		outputTextTokens = int64(usage.CandidatesTokenCount)
	}

	if len(usage.CacheTokensDetails) > 0 {
		for _, detail := range usage.CacheTokensDetails {
			switch detail.Modality {
			case genai.MediaModalityImage:
				cacheReadImageTokens += int64(detail.TokenCount)
			case genai.MediaModalityText:
				cacheReadTextTokens += int64(detail.TokenCount)
			}
		}
	} else {
		cacheReadTextTokens = int64(usage.CachedContentTokenCount)
	}

	// Report uncached input tokens only (cached tokens are reported separately for pricing).
	if inputTextTokens > 0 {
		uncachedTextTokens := inputTextTokens - cacheReadTextTokens
		if uncachedTextTokens < 0 {
			return nil, fmt.Errorf("negative uncached text tokens: input=%d, cacheRead=%d", inputTextTokens, cacheReadTextTokens)
		}
		modelUsage.InputToken = ai.NewResourceConsumption(uncachedTextTokens)
	}
	if inputImageTokens > 0 {
		uncachedImageTokens := inputImageTokens - cacheReadImageTokens
		if uncachedImageTokens < 0 {
			return nil, fmt.Errorf("negative uncached image tokens: input=%d, cacheRead=%d", inputImageTokens, cacheReadImageTokens)
		}
		modelUsage.InputImageToken = ai.NewResourceConsumption(uncachedImageTokens)
	}

	modelUsage.InputTokenCacheRead = ai.NewResourceConsumption(cacheReadTextTokens)
	modelUsage.OutputToken = ai.NewResourceConsumption(outputTextTokens)
	modelUsage.OutputReasoningToken = ai.NewResourceConsumption(int64(usage.ThoughtsTokenCount))
	modelUsage.InputImageTokenCacheRead = ai.NewResourceConsumption(cacheReadImageTokens)
	modelUsage.OutputImageToken = ai.NewResourceConsumption(outputImageTokens)

	return modelUsage, nil
}

// finishReasonToPb maps GenAI finish reasons to our proto stop reasons.
// Safety/content-policy reasons map to REFUSAL; everything else maps to END_TURN or MAX_TOKENS.
var finishReasonToPb = map[genai.FinishReason]aiservicepb.StopReason{
	genai.FinishReason(""):                   aiservicepb.StopReason_STOP_REASON_END_TURN,
	genai.FinishReasonStop:                   aiservicepb.StopReason_STOP_REASON_END_TURN,
	genai.FinishReasonMaxTokens:              aiservicepb.StopReason_STOP_REASON_MAX_TOKENS,
	genai.FinishReasonSafety:                 aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonRecitation:             aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonLanguage:               aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonOther:                  aiservicepb.StopReason_STOP_REASON_END_TURN,
	genai.FinishReasonBlocklist:              aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonProhibitedContent:      aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonSPII:                   aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonMalformedFunctionCall:  aiservicepb.StopReason_STOP_REASON_END_TURN,
	genai.FinishReasonImageSafety:            aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonUnexpectedToolCall:     aiservicepb.StopReason_STOP_REASON_END_TURN,
	genai.FinishReasonImageProhibitedContent: aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonNoImage:                aiservicepb.StopReason_STOP_REASON_END_TURN,
	genai.FinishReasonImageRecitation:        aiservicepb.StopReason_STOP_REASON_REFUSAL,
	genai.FinishReasonImageOther:             aiservicepb.StopReason_STOP_REASON_END_TURN,
}

// Vertex streams an enum-typed string value as Go's missing-verb artifact,
// `%!(EXTRA string=INDUSTRY_ELECTRICAL)`: their formatting bug, our input.
var vertexExtraStringRegexp = regexp.MustCompile(`^%!\(EXTRA string=(.*)\)$`)

// resolvePartialArgValue extracts the typed value from a PartialArg, which uses a union-like
// encoding where only one of the value fields is set.
func resolvePartialArgValue(partialArg *genai.PartialArg) any {
	if partialArg.NULLValue != "" {
		return nil
	}
	if partialArg.NumberValue != nil {
		return *partialArg.NumberValue
	}
	if partialArg.BoolValue != nil {
		return *partialArg.BoolValue
	}
	if match := vertexExtraStringRegexp.FindStringSubmatch(partialArg.StringValue); match != nil {
		return match[1]
	}
	return partialArg.StringValue
}

// statusFromAPIError converts a genai.APIError into our status error. Vertex collapses
// request-shape rejections into the useless message "Request contains an invalid argument."
// and puts the actionable part — the offending field path or function declaration — in
// Details, so callers several services up are blind unless we inline it in the message
// (gRPC error details do not survive the wrapping done by intermediate services).
func (c *Client) statusFromAPIError(model *aipb.Model, request *aiservicepb.GenerateMessageRequest, apiError genai.APIError) *status.Error {
	message := apiError.Message
	if len(apiError.Details) > 0 {
		details, err := json.Marshal(apiError.Details)
		if err == nil {
			message = fmt.Sprintf("%s details=%s", message, details)
		}
	}

	toolNames := make([]string, 0, len(request.GetTools()))
	for _, tool := range request.GetTools() {
		toolNames = append(toolNames, tool.GetName())
	}

	code := provider.CodeFromHTTPStatus(apiError.Code)
	// Vertex's 429 is its shared pay-as-you-go capacity running out: transient, as Anthropic's 529.
	if c.config.Backend == genai.BackendVertexAI && apiError.Code == http.StatusTooManyRequests {
		code = codes.Unavailable
	}
	return status.Errorf(code, "%s: %s", model.GetProviderModelId(), message).
		WithErrorInfo(apiError.Status, c.ProviderId(), map[string]string{
			"model":             model.GetName(),
			"provider_model_id": model.GetProviderModelId(),
			"http_code":         fmt.Sprint(apiError.Code),
			"tools":             strings.Join(toolNames, ","),
		})
}
