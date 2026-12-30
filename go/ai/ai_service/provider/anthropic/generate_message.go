package anthropic

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/shared/constant"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	"github.com/malonaz/core/go/grpc/status"
)

func (c *Client) StreamGenerateMessage(
	ctx context.Context,
	request *aiservicepb.GenerateMessageRequest,
	requestMessages []*aipb.Message,
	sender *provider.AsyncMessageContentSender,
) error {
	getModelRequest := &aiservicepb.GetModelRequest{Name: request.Model}
	model, err := c.modelService.GetModel(ctx, getModelRequest)
	if err != nil {
		return err
	}

	systemBlocks, messages, err := buildMessages(requestMessages)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "%v", err).Err()
	}

	messageParams := anthropic.MessageNewParams{
		Model:     anthropic.Model(model.ProviderModelId),
		Messages:  messages,
		MaxTokens: int64(request.Configuration.GetMaxTokens()),
		// Top-level cache_control enables automatic prompt caching: the API
		// places the breakpoint on the last cacheable block and moves it
		// forward as the conversation grows.
		CacheControl: cacheControlForTTL(request.GetConfiguration().GetPromptCacheTtl()),
	}
	if request.Configuration.GetTemperature() > 0 {
		// Newer models (opus-4.7+, opus-5/5.5, sonnet-5, fable-5+) reject non-default sampling parameters on every request.
		if model.GetProviderSettings().GetFields()["sampling_parameters_unsupported"].GetBoolValue() {
			return status.Errorf(codes.InvalidArgument, "%s does not support temperature", request.Model).Err()
		}
		messageParams.Temperature = anthropic.Float(request.Configuration.GetTemperature())
	}
	if len(systemBlocks) > 0 {
		messageParams.System = systemBlocks
	}

	if model.Ttt.Reasoning {
		providerSettings := model.GetProviderSettings().GetFields()
		effortValue, hasEffort := providerSettings[request.Configuration.GetReasoningEffort().String()]
		effort := effortValue.GetStringValue()

		// `output_config.effort` is supported wherever the model config maps ReasoningEffort levels,
		// including extended-thinking-only models (opus-4.5) where it works alongside budget_tokens.
		if hasEffort && effort != "disabled" {
			messageParams.OutputConfig = anthropic.OutputConfigParam{Effort: anthropic.OutputConfigEffort(effort)}
		}

		if providerSettings["thinking_config_key"].GetStringValue() == "effort" {
			// Adaptive-thinking models (4.6+): thinking.type=enabled is deprecated (4.6) or rejected (4.7+).
			switch {
			case !hasEffort:
				// No mapping for this ReasoningEffort: omit thinking and effort entirely, API defaults apply.
			case effort == "disabled":
				messageParams.Thinking = anthropic.ThinkingConfigParamUnion{OfDisabled: &anthropic.ThinkingConfigDisabledParam{}}
			default:
				messageParams.Thinking = anthropic.ThinkingConfigParamUnion{OfAdaptive: &anthropic.ThinkingConfigAdaptiveParam{
					// display defaults to "omitted" (empty thinking blocks) on newer models; we want the summarized text streamed.
					Display: anthropic.ThinkingConfigAdaptiveDisplaySummarized,
				}}
			}
		} else if budget := pbReasoningEffortToAnthropicBudget(request.Configuration.GetReasoningEffort()); budget > 0 {
			// Extended-thinking models: fixed thinking token budget.
			messageParams.Thinking = anthropic.ThinkingConfigParamOfEnabled(budget)
		}
	}

	if len(request.Tools) > 0 {
		tools := make([]anthropic.ToolUnionParam, 0, len(request.Tools))
		for i, tool := range request.Tools {
			anthropicTool, err := pbToolToAnthropic(tool, request.GetConfiguration().GetStreamPartialToolCalls())
			if err != nil {
				return status.Errorf(codes.InvalidArgument, "tool [%d]: %v", i, err).Err()
			}
			tools = append(tools, anthropicTool)
		}
		messageParams.Tools = tools
	}

	if request.GetConfiguration().GetToolChoice() != nil {
		toolChoice, err := pbToolChoiceToAnthropic(request.GetConfiguration().GetToolChoice())
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "tool choice: %v", err).Err()
		}
		messageParams.ToolChoice = toolChoice
	}

	startTime := time.Now()
	messageStream := c.client.Messages.NewStreaming(ctx, messageParams)

	tca := provider.NewToolCallAccumulator()
	redactedThinkingIndexSet := map[int64]struct{}{}
	var sentTtfb bool
	var anthropicStopReason anthropic.StopReason

	for messageStream.Next() && sender.Err() == nil {
		event := messageStream.Current()

		if !sentTtfb {
			sender.SendGenerationMetrics(ctx, &aipb.GenerationMetrics{Ttfb: durationpb.New(time.Since(startTime))})
			sentTtfb = true
		}

		switch variant := event.AsAny().(type) {
		case anthropic.MessageStartEvent:
			modelUsage := &aipb.ModelUsage{Model: request.Model}
			if variant.Message.Usage.InputTokens > 0 {
				modelUsage.InputToken = &aipb.ResourceConsumption{Quantity: int64(variant.Message.Usage.InputTokens)}
			}
			if variant.Message.Usage.CacheReadInputTokens > 0 {
				modelUsage.InputTokenCacheRead = &aipb.ResourceConsumption{Quantity: int64(variant.Message.Usage.CacheReadInputTokens)}
			}
			if variant.Message.Usage.CacheCreationInputTokens > 0 {
				modelUsage.InputTokenCacheWrite = cacheWriteConsumption(variant.Message.Usage, model.GetTtt().GetPricing())
			}
			sender.SendModelUsage(ctx, modelUsage)

		case anthropic.ContentBlockStartEvent:
			switch contentBlock := variant.ContentBlock.AsAny().(type) {
			case anthropic.ToolUseBlock:
				tca.Start(variant.Index, contentBlock.ID, contentBlock.Name)
				if request.GetConfiguration().GetStreamPartialToolCalls() {
					block, err := tca.BuildPartial(variant.Index)
					if err != nil {
						return err
					}
					sender.SendBlocks(ctx, block)
				}
			case anthropic.TextBlock:
			case anthropic.ThinkingBlock:
				// Adaptive thinking (effort-based models) can deliver the summarized thought
				// directly in the start event with no subsequent thinking deltas.
				if contentBlock.Thinking != "" {
					sender.SendBlocks(ctx, &aipb.Block{Index: variant.Index, Signature: contentBlock.Signature, Content: &aipb.Block_Thought{Thought: contentBlock.Thinking}})
				} else {
					redactedThinkingIndexSet[variant.Index] = struct{}{}
				}
			case anthropic.RedactedThinkingBlock:
				redactedThinkingIndexSet[variant.Index] = struct{}{}
			case anthropic.ServerToolUseBlock:
			case anthropic.WebSearchToolResultBlock:
			default:
				return status.Errorf(codes.Internal, "unexpected content block type: %T", contentBlock).Err()
			}

		case anthropic.ContentBlockDeltaEvent:
			switch delta := variant.Delta.AsAny().(type) {
			case anthropic.TextDelta:
				sender.SendBlocks(ctx, &aipb.Block{Index: variant.Index, Content: &aipb.Block_Text{Text: delta.Text}})
			case anthropic.ThinkingDelta:
				delete(redactedThinkingIndexSet, variant.Index)
				sender.SendBlocks(ctx, &aipb.Block{Index: variant.Index, Content: &aipb.Block_Thought{Thought: delta.Thinking}})
			case anthropic.SignatureDelta:
				sender.SendBlocks(ctx, &aipb.Block{Index: variant.Index, Signature: delta.Signature})
			case anthropic.InputJSONDelta:
				tca.AppendArgs(variant.Index, delta.PartialJSON)
				if request.GetConfiguration().GetStreamPartialToolCalls() {
					block, err := tca.BuildPartial(variant.Index)
					if err != nil {
						return err
					}
					sender.SendBlocks(ctx, block)
				}
			default:
				return status.Errorf(codes.Internal, "unexpected delta type: %T", delta).Err()
			}

		case anthropic.ContentBlockStopEvent:
			if _, ok := redactedThinkingIndexSet[variant.Index]; ok {
				sender.SendBlocks(ctx, &aipb.Block{Index: variant.Index, Content: &aipb.Block_Thought{Thought: "Thinking... [redacted]"}})
			}
			if tca.Has(variant.Index) {
				block, err := tca.Build(variant.Index)
				if err != nil {
					return err
				}
				sender.SendBlocks(ctx, block)
			}

		case anthropic.MessageDeltaEvent:
			modelUsage := &aipb.ModelUsage{Model: request.Model}
			// Anthropic reports thinking_tokens as a subset of output_tokens, but ModelUsage
			// consumptions must be disjoint since each is priced separately, so split them out.
			thinkingTokens := int64(variant.Usage.OutputTokensDetails.ThinkingTokens)
			if outputTokens := int64(variant.Usage.OutputTokens) - thinkingTokens; outputTokens > 0 {
				modelUsage.OutputToken = &aipb.ResourceConsumption{Quantity: outputTokens}
			}
			if thinkingTokens > 0 {
				modelUsage.OutputReasoningToken = &aipb.ResourceConsumption{Quantity: thinkingTokens}
			}
			sender.SendModelUsage(ctx, modelUsage)

			anthropicStopReason = variant.Delta.StopReason
			stopReason, ok := anthropicStopReasonToPb[variant.Delta.StopReason]
			if !ok {
				return status.Errorf(codes.Internal, "unknown stop reason: %s", variant.Delta.StopReason).Err()
			}
			sender.SendStopReason(ctx, stopReason)

		case anthropic.MessageStopEvent:
			sender.SendGenerationMetrics(ctx, &aipb.GenerationMetrics{Ttlb: durationpb.New(time.Since(startTime))})

		default:
			return status.Errorf(codes.Internal, "unexpected event type: %T", variant).Err()
		}
	}

	if err := messageStream.Err(); err != nil {
		return provider.TransportError(ctx, err, "streaming from anthropic").Err()
	}

	// A refusal, MAX_TOKENS or a cut stream drops the call mid-arguments.
	if toolName, ok := tca.Unfinished(); ok && sender.Err() == nil {
		return status.Errorf(codes.Unavailable, "%s: stream ended before tool call %q was complete (stop reason %q)", model.GetProviderModelId(), toolName, anthropicStopReason).
			WithErrorInfo(ai.ErrorInfoReasonToolCallUnfinished, c.ProviderId(), map[string]string{
				"model":         model.GetName(),
				"tool_name":     toolName,
				"finish_reason": string(anthropicStopReason),
			}).Err()
	}
	return nil
}

// buildMessages converts proto messages to Anthropic system blocks and conversation messages.
func buildMessages(requestMessages []*aipb.Message) ([]anthropic.TextBlockParam, []anthropic.MessageParam, error) {
	var systemBlocks []anthropic.TextBlockParam
	messages := make([]anthropic.MessageParam, 0, len(requestMessages))

	for i, message := range requestMessages {
		switch message.Role {
		case aipb.Role_ROLE_SYSTEM:
			for j, block := range message.Blocks {
				switch content := block.Content.(type) {
				case *aipb.Block_Text:
					systemBlocks = append(systemBlocks, anthropic.TextBlockParam{Text: content.Text})
				default:
					return nil, nil, fmt.Errorf("message [%d] block [%d]: unexpected block type %T for SYSTEM role", i, j, content)
				}
			}

		case aipb.Role_ROLE_USER:
			var contentBlocks []anthropic.ContentBlockParamUnion
			for j, block := range message.Blocks {
				switch content := block.Content.(type) {
				case *aipb.Block_Text:
					contentBlocks = append(contentBlocks, anthropic.NewTextBlock(content.Text))
				case *aipb.Block_Image:
					imageBlock, err := buildImageBlockParam(content.Image)
					if err != nil {
						return nil, nil, fmt.Errorf("message [%d] block [%d]: %w", i, j, err)
					}
					contentBlocks = append(contentBlocks, anthropic.ContentBlockParamUnion{OfImage: imageBlock})
				case *aipb.Block_Document:
					documentBlock, err := buildDocumentBlock(content.Document)
					if err != nil {
						return nil, nil, fmt.Errorf("message [%d] block [%d]: %w", i, j, err)
					}
					contentBlocks = append(contentBlocks, documentBlock)
				default:
					return nil, nil, fmt.Errorf("message [%d] block [%d]: unexpected block type %T for USER role", i, j, content)
				}
			}
			messages = append(messages, anthropic.NewUserMessage(contentBlocks...))

		case aipb.Role_ROLE_ASSISTANT:
			var contentBlocks []anthropic.ContentBlockParamUnion
			for j, block := range message.Blocks {
				switch content := block.Content.(type) {
				case *aipb.Block_Text:
					contentBlocks = append(contentBlocks, anthropic.NewTextBlock(content.Text))
				case *aipb.Block_Thought:
					contentBlocks = append(contentBlocks, anthropic.NewThinkingBlock(block.Signature, content.Thought))
				case *aipb.Block_ToolCall:
					toolCall := content.ToolCall
					bytes, err := ai.JSONMarshal(toolCall.Arguments)
					if err != nil {
						return nil, nil, fmt.Errorf("message [%d] block [%d]: marshaling tool call arguments: %w", i, j, err)
					}
					contentBlocks = append(contentBlocks, anthropic.NewToolUseBlock(toolCall.Id, json.RawMessage(bytes), toolCall.Name))
				default:
					return nil, nil, fmt.Errorf("message [%d] block [%d]: unexpected block type %T for ASSISTANT role", i, j, content)
				}
			}
			messages = append(messages, anthropic.NewAssistantMessage(contentBlocks...))

		case aipb.Role_ROLE_TOOL:
			for j, block := range message.Blocks {
				switch content := block.Content.(type) {
				case *aipb.Block_ToolResult:
					toolResultBlock, err := buildToolResultBlock(content.ToolResult)
					if err != nil {
						return nil, nil, fmt.Errorf("message [%d] block [%d]: converting tool result: %w", i, j, err)
					}
					messages = append(messages, anthropic.NewUserMessage(toolResultBlock))
				default:
					return nil, nil, fmt.Errorf("message [%d] block [%d]: unexpected block type %T for TOOL role", i, j, content)
				}
			}

		default:
			return nil, nil, fmt.Errorf("message [%d]: unexpected role %v", i, message.Role)
		}
	}

	return systemBlocks, messages, nil
}

func buildImageBlockParam(image *aipb.Image) (*anthropic.ImageBlockParam, error) {
	switch source := image.GetSource().(type) {
	case *aipb.Image_Url:
		return &anthropic.ImageBlockParam{
			Source: anthropic.ImageBlockParamSourceUnion{
				OfURL: &anthropic.URLImageSourceParam{URL: source.Url},
			},
		}, nil
	case *aipb.Image_Data:
		mediaType := anthropic.Base64ImageSourceMediaType(image.MediaType)
		if _, ok := imageSourceMediaTypeSet[mediaType]; !ok {
			return nil, fmt.Errorf("unsupported media type %s", image.MediaType)
		}
		return &anthropic.ImageBlockParam{
			Source: anthropic.ImageBlockParamSourceUnion{
				OfBase64: &anthropic.Base64ImageSourceParam{
					Data:      base64.StdEncoding.EncodeToString(source.Data),
					MediaType: mediaType,
				},
			},
		}, nil
	default:
		return nil, fmt.Errorf("unexpected image source type %T", source)
	}
}

func buildToolResultBlock(toolResult *aipb.ToolResult) (anthropic.ContentBlockParamUnion, error) {
	if contentBlocks := toolResult.GetContentBlocks(); contentBlocks != nil {
		blocks := make([]anthropic.ToolResultBlockParamContentUnion, 0, len(contentBlocks.GetBlocks()))
		for i, block := range contentBlocks.GetBlocks() {
			switch content := block.GetContent().(type) {
			case *aipb.ToolResultBlock_Text:
				blocks = append(blocks, anthropic.ToolResultBlockParamContentUnion{
					OfText: &anthropic.TextBlockParam{Text: content.Text},
				})
			case *aipb.ToolResultBlock_Image:
				imageBlock, err := buildImageBlockParam(content.Image)
				if err != nil {
					return anthropic.ContentBlockParamUnion{}, fmt.Errorf("content block [%d]: %w", i, err)
				}
				blocks = append(blocks, anthropic.ToolResultBlockParamContentUnion{OfImage: imageBlock})
			default:
				return anthropic.ContentBlockParamUnion{}, fmt.Errorf("content block [%d]: unexpected block type %T", i, content)
			}
		}
		return anthropic.ContentBlockParamUnion{
			OfToolResult: &anthropic.ToolResultBlockParam{
				ToolUseID: toolResult.ToolCallId,
				Content:   blocks,
			},
		}, nil
	}

	text, err := ai.ParseToolResult(toolResult)
	if err != nil {
		return anthropic.ContentBlockParamUnion{}, err
	}
	return anthropic.NewToolResultBlock(toolResult.ToolCallId, text, toolResult.GetError() != nil), nil
}

func pbToolChoiceToAnthropic(toolChoice *aipb.ToolChoice) (anthropic.ToolChoiceUnionParam, error) {
	switch choice := toolChoice.Choice.(type) {
	case *aipb.ToolChoice_Mode:
		switch choice.Mode {
		case aipb.ToolChoiceMode_TOOL_CHOICE_MODE_NONE:
			return anthropic.ToolChoiceUnionParam{OfNone: &anthropic.ToolChoiceNoneParam{}}, nil
		case aipb.ToolChoiceMode_TOOL_CHOICE_MODE_AUTO:
			return anthropic.ToolChoiceUnionParam{OfAuto: &anthropic.ToolChoiceAutoParam{}}, nil
		case aipb.ToolChoiceMode_TOOL_CHOICE_MODE_REQUIRED:
			return anthropic.ToolChoiceUnionParam{OfAny: &anthropic.ToolChoiceAnyParam{}}, nil
		default:
			return anthropic.ToolChoiceUnionParam{}, fmt.Errorf("unknown tool choice mode: %s", choice.Mode)
		}
	case *aipb.ToolChoice_ToolName:
		return anthropic.ToolChoiceUnionParam{OfTool: &anthropic.ToolChoiceToolParam{Name: choice.ToolName}}, nil
	default:
		return anthropic.ToolChoiceUnionParam{}, fmt.Errorf("unknown tool choice type: %T", choice)
	}
}

func pbReasoningEffortToAnthropicBudget(reasoningEffort aipb.ReasoningEffort) int64 {
	switch reasoningEffort {
	case aipb.ReasoningEffort_REASONING_EFFORT_LOW:
		return 1024
	case aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM, aipb.ReasoningEffort_REASONING_EFFORT_DEFAULT:
		return 5000
	case aipb.ReasoningEffort_REASONING_EFFORT_HIGH:
		return 10000
	case aipb.ReasoningEffort_REASONING_EFFORT_XHIGH:
		return 20000
	case aipb.ReasoningEffort_REASONING_EFFORT_MAX:
		// Budgets above 32k are discouraged outside batch processing (timeouts), so cap here.
		return 32000
	default:
		return 0
	}
}

func pbToolToAnthropic(tool *aipb.Tool, eagerInputStreaming bool) (anthropic.ToolUnionParam, error) {
	properties := make(map[string]json.RawMessage, len(tool.GetJsonSchema().GetProperties()))
	inputSchema := anthropic.ToolInputSchemaParam{
		Type:       "object",
		Properties: properties,
	}
	description := tool.GetDescription()
	if tool.GetJsonSchema() != nil {
		inputSchema.Type = constant.Object(tool.JsonSchema.Type)
		for name, property := range tool.GetJsonSchema().GetProperties() {
			bytes, err := ai.JSONSchemaMarshal(property)
			if err != nil {
				return anthropic.ToolUnionParam{}, fmt.Errorf("marshaling json schema of property %s: %w", name, err)
			}
			properties[name] = bytes
		}
		inputSchema.Required = tool.GetJsonSchema().GetRequired()
		if desc := tool.GetJsonSchema().GetDescription(); desc != "" {
			description += ". Schema description: " + desc
		}
	}
	toolParam := &anthropic.ToolParam{
		Name:        tool.Name,
		Description: anthropic.String(description),
		Type:        anthropic.ToolTypeCustom,
		InputSchema: inputSchema,
	}
	// Eager streaming emits input deltas before the JSON is well-formed, so only opt in when the caller consumes partials.
	if eagerInputStreaming {
		toolParam.EagerInputStreaming = anthropic.Bool(true)
	}
	return anthropic.ToolUnionParam{OfTool: toolParam}, nil
}

var anthropicStopReasonToPb = map[anthropic.StopReason]aiservicepb.StopReason{
	anthropic.StopReasonEndTurn:      aiservicepb.StopReason_STOP_REASON_END_TURN,
	anthropic.StopReasonMaxTokens:    aiservicepb.StopReason_STOP_REASON_MAX_TOKENS,
	anthropic.StopReasonToolUse:      aiservicepb.StopReason_STOP_REASON_TOOL_CALL,
	anthropic.StopReasonStopSequence: aiservicepb.StopReason_STOP_REASON_STOP_SEQUENCE,
	anthropic.StopReasonPauseTurn:    aiservicepb.StopReason_STOP_REASON_PAUSE_TURN,
	anthropic.StopReasonRefusal:      aiservicepb.StopReason_STOP_REASON_REFUSAL,
}

const (
	mediaTypePDF       = "application/pdf"
	mediaTypePlainText = "text/plain"
)

// buildDocumentBlock converts a document proto to an anthropic document block.
// Anthropic only accepts PDFs by URL; inline data may be a PDF or plain text.
func buildDocumentBlock(doc *aipb.Document) (anthropic.ContentBlockParamUnion, error) {
	var block anthropic.ContentBlockParamUnion
	switch source := doc.Source.(type) {
	case *aipb.Document_Url:
		// URL sources are PDF-only; the SDK has no media type to carry anything else.
		if doc.MediaType != "" && doc.MediaType != mediaTypePDF {
			return block, fmt.Errorf("unsupported document media type %s for url source", doc.MediaType)
		}
		block = anthropic.NewDocumentBlock(anthropic.URLPDFSourceParam{URL: source.Url})
	case *aipb.Document_Data:
		switch doc.MediaType {
		case mediaTypePDF:
			block = anthropic.NewDocumentBlock(anthropic.Base64PDFSourceParam{Data: base64.StdEncoding.EncodeToString(source.Data)})
		case mediaTypePlainText:
			block = anthropic.NewDocumentBlock(anthropic.PlainTextSourceParam{Data: string(source.Data)})
		default:
			return block, fmt.Errorf("unsupported document media type %s", doc.MediaType)
		}
	default:
		return block, fmt.Errorf("unexpected document source type %T", source)
	}
	if doc.Title != "" {
		block.OfDocument.Title = anthropic.String(doc.Title)
	}
	return block, nil
}

var imageSourceMediaTypeSet = map[anthropic.Base64ImageSourceMediaType]struct{}{
	anthropic.Base64ImageSourceMediaTypeImageJPEG: {},
	anthropic.Base64ImageSourceMediaTypeImagePNG:  {},
	anthropic.Base64ImageSourceMediaTypeImageGIF:  {},
	anthropic.Base64ImageSourceMediaTypeImageWebP: {},
}

func cacheControlForTTL(ttl *durationpb.Duration) anthropic.CacheControlEphemeralParam {
	cacheControl := anthropic.NewCacheControlEphemeralParam()
	if ttl == nil || ttl.AsDuration() <= 0 {
		return cacheControl
	}
	if ttl.AsDuration() <= 5*time.Minute {
		cacheControl.TTL = anthropic.CacheControlEphemeralTTLTTL5m
		return cacheControl
	}
	cacheControl.TTL = anthropic.CacheControlEphemeralTTLTTL1h
	return cacheControl
}

func cacheWriteConsumption(usage anthropic.Usage, pricing *aipb.TttModelPricing) *aipb.ResourceConsumption {
	consumption := &aipb.ResourceConsumption{Quantity: usage.CacheCreationInputTokens}
	if usage.CacheCreation.Ephemeral1hInputTokens > 0 {
		// Anthropic bills 1h cache writes at 2x base input price (vs 1.25x for 5m).
		price5m := float64(usage.CacheCreation.Ephemeral5mInputTokens) * pricing.GetInputTokenCacheWritePricePerMillion() / 1_000_000
		price1h := float64(usage.CacheCreation.Ephemeral1hInputTokens) * (2 * pricing.GetInputTokenPricePerMillion()) / 1_000_000
		consumption.Price = price5m + price1h
	}
	return consumption
}
