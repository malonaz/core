package ai_service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"buf.build/go/protovalidate"
	"golang.org/x/sync/errgroup"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	pb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/ai/ai_service/provider"
	aitool "github.com/malonaz/core/go/ai/tool"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/grpcinproc"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
)

const (
	// maxFailedPartialMessageBytes bounds a failed generation's persisted partial
	// assistant message so it can never push GetMessage or ListMessages past the
	// 20 MiB gRPC limit.
	maxFailedPartialMessageBytes = 1 << 20
	failedPartialTruncatedSuffix = "... [truncated]"
)

type generateMessageAccumulatorKey struct{}

// GenerateMessage is the unary flavor of StreamGenerateMessage: it drains the
// stream through an accumulator and returns the aggregate response.
func (s *Service) GenerateMessage(ctx context.Context, request *pb.GenerateMessageRequest) (*pb.GenerateMessageResponse, error) {
	accumulator := ai.NewMessageAccumulator()
	ctx = context.WithValue(ctx, generateMessageAccumulatorKey{}, accumulator)

	serverStreamClient := grpcinproc.NewServerStreamAsClient[
		pb.GenerateMessageRequest,
		pb.StreamGenerateMessageResponse,
		pb.AiService_StreamGenerateMessageServer,
	](s.StreamGenerateMessage)

	stream, err := serverStreamClient(ctx, request)
	if err != nil {
		return nil, err
	}
	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
	}

	return &pb.GenerateMessageResponse{
		GeneratedMessage:  accumulator.Message,
		StopReason:        accumulator.StopReason,
		ModelUsage:        accumulator.ModelUsage,
		GenerationMetrics: accumulator.GenerationMetrics,
	}, nil
}

func (s *Service) StreamGenerateMessage(request *pb.GenerateMessageRequest, srv pb.AiService_StreamGenerateMessageServer) error {
	ctx := srv.Context()

	// GenerateMessage plants an accumulator in the context to capture the stream.
	accumulator, _ := ctx.Value(generateMessageAccumulatorKey{}).(*ai.MessageAccumulator)
	if accumulator == nil {
		accumulator = ai.NewMessageAccumulator()
	}

	chatRn, err := aipb.ParseChatRn(request.GetParent())
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "unmarshaling parent: %v", err).Err()
	}

	providerClient, model, err := s.GetGenerateMessageProvider(ctx, request.Model)
	if err != nil {
		return err
	}
	if err := checkModelDeprecation(model); err != nil {
		return status.Errorf(codes.FailedPrecondition, "%s", err.Error()).Err()
	}

	if request.Configuration == nil {
		request.Configuration = &pb.MessageGenerationConfiguration{}
	}
	if request.Configuration.MaxTokens == 0 {
		request.Configuration.MaxTokens = model.Ttt.OutputTokenLimit
	}
	if request.Configuration.GetReasoningEffort() != aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED && !model.GetTtt().GetReasoning() {
		return status.Errorf(codes.InvalidArgument, "%s does not support reasoning", request.Model).Err()
	}
	if (len(request.GetTools()) > 0 || len(request.GetToolSets()) > 0) && !model.GetTtt().GetToolCall() {
		return status.Errorf(codes.InvalidArgument, "%s does not support tool calling", request.Model).Err()
	}

	// Ensure the chat exists (lazily creating it), and load its valid message
	// history: errored and superseded messages are left out.
	var history []*aipb.Message
	eg, ctxEg := errgroup.WithContext(ctx)
	eg.Go(func() error {
		getChatRequest := &pb.GetChatRequest{Name: chatRn.String()}
		_, err := s.GetChat(ctxEg, getChatRequest)
		if err != nil {
			if !status.HasCode(err, codes.NotFound) {
				return err
			}
			createChatRequest := &pb.CreateChatRequest{
				Parent: chatRn.UserRn().String(),
				ChatId: chatRn.Chat,
				Chat:   &aipb.Chat{},
			}
			_, err = s.CreateChat(ctxEg, createChatRequest)
		}
		return err
	})
	eg.Go(func() error {
		listMessagesRequest := &pb.ListMessagesRequest{
			Parent: chatRn.String(),
			Filter: ai.HistoryFilter,
			// create_time asc keeps the conversation in order and stable while paginating.
			OrderBy: "create_time asc",
		}
		var err error
		history, err = aip.Paginate[*aipb.Message](ctxEg, listMessagesRequest, s.ListMessages)
		return err
	})
	if err := eg.Wait(); err != nil {
		return err
	}

	// Fork: truncate the history after previous_message, superseding the tail.
	if request.GetPreviousMessage() != "" {
		previousMessageIndex := -1
		for i, message := range history {
			if message.GetName() == request.GetPreviousMessage() {
				previousMessageIndex = i
				break
			}
		}
		if previousMessageIndex == -1 {
			return status.Errorf(codes.NotFound, "previous message %q not found in chat %q", request.GetPreviousMessage(), chatRn.String()).Err()
		}
		if history[previousMessageIndex].GetRole() != aipb.Role_ROLE_ASSISTANT {
			return status.Errorf(codes.InvalidArgument, "previous message %q is not an assistant message", request.GetPreviousMessage()).Err()
		}
		for _, supersededMessage := range history[previousMessageIndex+1:] {
			aip.SetLabel(supersededMessage, aipb.Labels.Superseded.GetKey(), aip.LabelValueTrue)
			updateMessageRequest := &pb.UpdateMessageRequest{
				Message:    supersededMessage,
				UpdateMask: pbfieldmask.FromPaths("labels").Proto(),
			}
			if _, err := s.UpdateMessage(ctx, updateMessageRequest); err != nil {
				return err
			}
		}
		history = history[:previousMessageIndex+1]
	}

	// Persist the input messages, in order. They are not echoed back to the client.
	// Strip NUL bytes (pasted text, tool output) and re-validate if modified so
	// required fields cannot become empty.
	inputMessages := make([]*aipb.Message, 0, len(request.GetMessages()))
	for _, message := range request.GetMessages() {
		if pbutil.StripNulBytes(message) {
			if err := protovalidate.Validate(message); err != nil {
				return status.Errorf(codes.InvalidArgument, "validating message: %v", err).Err()
			}
		}
		createMessageRequest := &pb.CreateMessageRequest{
			Parent:  chatRn.String(),
			Message: message,
		}
		inputMessage, err := s.CreateMessage(ctx, createMessageRequest)
		if err != nil {
			return err
		}
		inputMessages = append(inputMessages, inputMessage)
	}
	history = append(history, inputMessages...)
	history = withoutPartialToolCalls(history)
	history = withoutForeignThoughts(history, providerClient.ProviderId())
	// A model may legitimately end its turn with no content; providers reject
	// such turns on replay, so they are persisted but never sent back.
	history = slices.DeleteFunc(history, func(message *aipb.Message) bool {
		return message.GetRole() == aipb.Role_ROLE_ASSISTANT && len(message.GetBlocks()) == 0
	})
	history = pairToolCalls(history)
	if len(history) == 0 {
		return status.Errorf(codes.FailedPrecondition, "chat %q has no messages to generate from", chatRn.String()).Err()
	}
	// A late tool message, dropped above, leaves nothing new to answer: the turn
	// ends empty, as clients requeue the messages of a failed one and resend them.
	nothingToAnswer := len(inputMessages) > 0 &&
		inputMessages[len(inputMessages)-1].GetRole() == aipb.Role_ROLE_TOOL &&
		history[len(history)-1].GetRole() == aipb.Role_ROLE_ASSISTANT

	// Index tools & tool sets, injecting discovery tools and pre-discovered tools.
	// Discoverable tools are never added to the provider-visible tool list:
	// they are called directly by name once discovered (or via execute_tool on
	// strict_tool_names models), keeping the tool list static so the prompt
	// cache survives discoveries.
	toolNameToTool, toolSetNameToToolNameToTool, useExecuteTool := prepareTools(request, model.GetTtt().GetStrictToolNames())
	if useExecuteTool {
		history = wrapUndeclaredToolCalls(history, toolNameToTool)
	}

	// Replay discovery tool call results from the conversation history so that
	// previously discovered tools remain available to the model. Replay is
	// strictly best-effort: history is immutable, so anything unreplayable
	// (a tool set or tool that no longer exists, a stale annotation) is
	// skipped — erroring here would poison the whole chat for the rest of
	// its life.
	for _, message := range history {
		for _, block := range ai.FilterBlocks(message.GetBlocks(), ai.BlockTypeToolResult) {
			toolResult := block.GetToolResult()
			toolSetName, ok := aipb.Annotations.ToolSetName.Get(toolResult)
			if !ok {
				continue
			}
			toolNameToToolInSet, ok := toolSetNameToToolNameToTool[toolSetName]
			if !ok {
				continue
			}
			discoveredToolsString, ok := aipb.Annotations.DiscoveredTools.Get(toolResult)
			if !ok {
				continue
			}
			for _, discoveredTool := range strings.Split(discoveredToolsString, ",") {
				tool, ok := toolNameToToolInSet[discoveredTool]
				if !ok {
					continue
				}
				// Register for direct-call routing only; the provider-visible
				// tool list stays untouched to preserve the prompt cache.
				toolNameToTool[tool.GetName()] = tool
			}
		}
	}

	wrapper := &generateMessageWrapper{
		AiService_StreamGenerateMessageServer: srv,
		messageAccumulator:                    accumulator,
		model:                                 model,
		modelUsage:                            &aipb.ModelUsage{Model: request.Model},
		toolNameToTool:                        toolNameToTool,
		toolSetNameToToolNameToTool:           toolSetNameToToolNameToTool,
		toolCallIDToToolCall:                  map[string]*aipb.ToolCall{},
		useExecuteTool:                        useExecuteTool,
	}

	// The service owns the sender lifecycle; providers only emit events.
	sender := provider.NewAsyncMessageContentSender(wrapper, 100)
	var generationError error
	if nothingToAnswer {
		s.log.WarnContext(ctx, "tool message answers no pending call: ending the turn empty", "chat", chatRn.String())
		sender.SendStopReason(ctx, pb.StopReason_STOP_REASON_END_TURN)
	} else {
		generationError = providerClient.StreamGenerateMessage(ctx, request, history, sender)
	}
	sender.Close()
	if generationError == nil {
		generationError = sender.Wait(ctx)
	}
	if generationError != nil {
		s.markGenerationFailure(ctx, chatRn, inputMessages, accumulator, generationError)
		return generationError
	}

	ai.SetModelUsagePrices(wrapper.modelUsage, model.GetTtt().GetPricing())
	recordModelUsage(wrapper.modelUsage)
	recordGenerationMetrics(request.GetModel(), accumulator.GenerationMetrics)

	// Persist the generated assistant message.
	generatedMessage := accumulator.Message
	generatedMessage.Labels = request.GetLabels()
	generatedMessage.Model = request.GetModel()
	generatedMessage.ModelUsage = wrapper.modelUsage
	generatedMessage.Price = ai.ModelUsageCost(wrapper.modelUsage)
	createMessageRequest := &pb.CreateMessageRequest{
		Parent:  chatRn.String(),
		Message: generatedMessage,
	}
	persistedMessage, err := s.CreateMessage(ctx, createMessageRequest)
	if err != nil {
		return err
	}

	// Roll the generation's spend up into the chat, and track the last user message.
	var lastUserMessage string
	for i := len(history) - 1; i >= 0; i-- {
		if history[i].GetRole() == aipb.Role_ROLE_USER {
			lastUserMessage = history[i].GetName()
			break
		}
	}
	_, err = s.mutateChat(ctx, chatRn.String(), func(chat *aipb.Chat) []string {
		chat.Price += persistedMessage.GetPrice()
		chat.ModelUsages = ai.AddModelUsage(chat.ModelUsages, persistedMessage.GetModelUsage())
		paths := []string{"price", "model_usages"}
		if lastUserMessage != "" {
			chat.LastUserMessage = lastUserMessage
			paths = append(paths, "last_user_message")
		}
		return paths
	})
	if err != nil {
		return err
	}

	// The persisted message is the final event of the stream.
	finalResponse := &pb.StreamGenerateMessageResponse{
		Content: &pb.StreamGenerateMessageResponse_GeneratedMessage{GeneratedMessage: persistedMessage},
	}
	return srv.Send(finalResponse)
}

// prepareTools indexes request.ToolSets and appends each set's discovery tool
// (rewritten for execute_tool when strictToolNames is true), any pre-discovered
// tools, and the execute_tool proxy when needed to request.Tools.
func prepareTools(
	request *pb.GenerateMessageRequest,
	strictToolNames bool,
) (map[string]*aipb.Tool, map[string]map[string]*aipb.Tool, bool) {
	toolSetNameToToolNameToTool := make(map[string]map[string]*aipb.Tool, len(request.GetToolSets()))
	var hasDiscoverableTools bool
	for _, toolSet := range request.GetToolSets() {
		toolNameToTool := make(map[string]*aipb.Tool, len(toolSet.GetTools()))
		var discoveredTools []*aipb.Tool
		for _, tool := range toolSet.GetTools() {
			toolNameToTool[tool.GetName()] = tool
			if val, _ := aipb.Annotations.PreDiscoveredTool.Get(tool); val == aip.LabelValueTrue {
				discoveredTools = append(discoveredTools, tool)
			}
		}
		toolSetNameToToolNameToTool[toolSet.GetName()] = toolNameToTool
		if len(discoveredTools) != len(toolSet.GetTools()) {
			discoveryTool := toolSet.DiscoveryTool
			if strictToolNames {
				discoveryTool = aitool.RewriteDiscoveryToolForExecuteTool(discoveryTool)
			}
			request.Tools = append(request.Tools, discoveryTool)
			hasDiscoverableTools = true
		}
		request.Tools = append(request.Tools, discoveredTools...)
	}
	// Strict providers reject calls to undeclared names, so discovered tools
	// are reached through a declared proxy that Send unwraps into the real call.
	useExecuteTool := hasDiscoverableTools && strictToolNames
	if useExecuteTool {
		request.Tools = append(request.Tools, aitool.CreateExecuteTool())
	}
	toolNameToTool := make(map[string]*aipb.Tool, len(request.GetTools()))
	for _, tool := range request.GetTools() {
		toolNameToTool[tool.GetName()] = tool
	}
	return toolNameToTool, toolSetNameToToolNameToTool, useExecuteTool
}

// wrapUndeclaredToolCalls rewrites historical calls to tools outside the
// provider-declared tool list as execute_tool calls, matching how strict
// models must emit them. Only the provider-bound history is rewritten.
func wrapUndeclaredToolCalls(history []*aipb.Message, declaredToolNameToTool map[string]*aipb.Tool) []*aipb.Message {
	wrappedHistory := make([]*aipb.Message, 0, len(history))
	for _, message := range history {
		if message.GetRole() != aipb.Role_ROLE_ASSISTANT {
			wrappedHistory = append(wrappedHistory, message)
			continue
		}
		var clonedMessage *aipb.Message
		for i, block := range message.GetBlocks() {
			toolCall := block.GetToolCall()
			if toolCall == nil || toolCall.GetName() == "" {
				continue
			}
			if _, declared := declaredToolNameToTool[toolCall.GetName()]; declared {
				continue
			}
			if clonedMessage == nil {
				clonedMessage = proto.CloneOf(message)
			}
			clonedMessage.Blocks[i].Content = &aipb.Block_ToolCall{
				ToolCall: aitool.WrapExecuteToolCall(toolCall),
			}
		}
		if clonedMessage != nil {
			wrappedHistory = append(wrappedHistory, clonedMessage)
		} else {
			wrappedHistory = append(wrappedHistory, message)
		}
	}
	return wrappedHistory
}

// withoutPartialToolCalls drops the calls a generation never finished, which
// every provider rejects, and the messages they leave with nothing but
// thoughts. Only the provider-bound history is rewritten.
func withoutPartialToolCalls(history []*aipb.Message) []*aipb.Message {
	completeHistory := make([]*aipb.Message, 0, len(history))
	for _, message := range history {
		if len(ai.FilterBlocks(message.GetBlocks(), ai.BlockTypePartialToolCall)) == 0 {
			completeHistory = append(completeHistory, message)
			continue
		}
		message = proto.CloneOf(message)
		message.Blocks = slices.DeleteFunc(message.Blocks, func(block *aipb.Block) bool {
			return block.GetPartialToolCall() != nil
		})
		if len(ai.FilterBlocks(message.Blocks, ai.BlockTypeText, ai.BlockTypeToolCall, ai.BlockTypeImage)) > 0 {
			completeHistory = append(completeHistory, message)
		}
	}
	return completeHistory
}

// withoutForeignThoughts drops the thoughts and block signatures of messages
// another provider generated: they are bound to the provider that issued them,
// and any other rejects them. Only the provider-bound history is rewritten.
func withoutForeignThoughts(history []*aipb.Message, providerID string) []*aipb.Message {
	ownHistory := make([]*aipb.Message, 0, len(history))
	for _, message := range history {
		if aipb.MatchModelRn(message.GetModel()) {
			modelRn, _ := aipb.ParseModelRn(message.GetModel())
			if modelRn.Provider != providerID {
				message = proto.Clone(message).(*aipb.Message)
				message.Blocks = slices.DeleteFunc(message.Blocks, func(block *aipb.Block) bool {
					_, isThought := block.Content.(*aipb.Block_Thought)
					return isThought
				})
				for _, block := range message.Blocks {
					block.Signature = ""
				}
			}
		}
		ownHistory = append(ownHistory, message)
	}
	return ownHistory
}

// errToolResultMissing answers a tool call left without a result. Worded
// neutrally: most are calls a client chose not to answer, not failures.
var errToolResultMissing = errors.New("no result was provided for this tool call; it may or may not have run")

// pairToolCalls follows every assistant message carrying tool calls with a
// single tool message answering each call exactly once, in call order, and
// drops results answering no call: the only shape every provider accepts. A
// call goes unanswered whenever a client skips it or a turn dies before its
// tool message lands (a crash, a failed generation excluding its input tool
// message, a fork superseding it). Only the provider-bound history is
// rewritten, so a call awaiting the user stays open in storage.
func pairToolCalls(history []*aipb.Message) []*aipb.Message {
	pairedHistory := make([]*aipb.Message, 0, len(history))
	for i, message := range history {
		// Tool messages only ever answer the assistant message they follow.
		if message.GetRole() == aipb.Role_ROLE_TOOL {
			continue
		}
		pairedHistory = append(pairedHistory, message)
		toolCallBlocks := ai.FilterBlocks(message.GetBlocks(), ai.BlockTypeToolCall)
		if len(toolCallBlocks) == 0 {
			continue
		}

		toolCallIDToToolResultBlock := map[string]*aipb.Block{}
		for _, followingMessage := range history[i+1:] {
			if followingMessage.GetRole() != aipb.Role_ROLE_TOOL {
				break
			}
			for _, block := range followingMessage.GetBlocks() {
				toolCallID := block.GetToolResult().GetToolCallId()
				// A later duplicate must not rewrite an answer already sent.
				if _, ok := toolCallIDToToolResultBlock[toolCallID]; !ok {
					toolCallIDToToolResultBlock[toolCallID] = block
				}
			}
		}

		toolResultBlocks := make([]*aipb.Block, 0, len(toolCallBlocks))
		for _, toolCallBlock := range toolCallBlocks {
			toolCall := toolCallBlock.GetToolCall()
			toolResultBlock, ok := toolCallIDToToolResultBlock[toolCall.GetId()]
			if !ok {
				toolResultBlock = ai.NewToolResultBlock(missingToolResult(toolCall))
			}
			toolResultBlocks = append(toolResultBlocks, toolResultBlock)
		}
		pairedHistory = append(pairedHistory, ai.NewToolMessage(toolResultBlocks...))
	}
	return pairedHistory
}

// missingToolResult stands in for a tool call's missing result: its
// server-generated result if any, else an error saying none was provided.
func missingToolResult(toolCall *aipb.ToolCall) *aipb.ToolResult {
	if toolCall.GetResult() != nil {
		return toolCall.GetResult()
	}
	return ai.NewErrorToolResult(toolCall.GetName(), toolCall.GetId(), errToolResultMissing)
}

// markGenerationFailure flags the input messages of a failed generation (and
// any partially generated assistant message) with the generation error, so
// they are excluded from future generations. Best effort: the original
// generation error is what surfaces to the caller.
func (s *Service) markGenerationFailure(
	ctx context.Context,
	chatRn *aipb.ChatRn,
	inputMessages []*aipb.Message,
	accumulator *ai.MessageAccumulator,
	generationError error,
) {
	// The request context is typically already cancelled when generation fails,
	// so detach from it to ensure the failure is still persisted.
	ctx = context.WithoutCancel(ctx)
	errorStatus := status.Convert(generationError).Proto()
	pbutil.StripNulBytes(errorStatus)

	for _, inputMessage := range inputMessages {
		inputMessage.Status = errorStatus
		updateMessageRequest := &pb.UpdateMessageRequest{
			Message:    inputMessage,
			UpdateMask: pbfieldmask.FromPaths("status").Proto(),
		}
		if _, err := s.UpdateMessage(ctx, updateMessageRequest); err != nil {
			s.log.Error("marking input message as failed", "message", inputMessage.GetName(), "error", err)
		}
	}

	// Persist the partial assistant message for debugging. Failed partials are
	// never replayed to providers, so replay-only metadata (signatures, extra
	// fields, empty thought/text blocks) is stripped and total size is bounded.
	partialMessage := buildFailedPartialMessage(accumulator.Message, errorStatus, maxFailedPartialMessageBytes)
	if partialMessage == nil {
		return
	}
	createMessageRequest := &pb.CreateMessageRequest{
		Parent:  chatRn.String(),
		Message: partialMessage,
	}
	if _, err := s.CreateMessage(ctx, createMessageRequest); err != nil {
		s.log.Error("persisting partial assistant message", "chat", chatRn.String(), "error", err)
	}
}

// buildFailedPartialMessage prepares a failed generation's accumulated assistant
// message for persistence: drops partial tool calls, replay-only signatures and
// extra fields, empty thought/text blocks, and bounds the serialized proto size
// to maxBytes so reading the chat over gRPC can never hit RESOURCE_EXHAUSTED.
// Returns nil when nothing remains to persist.
func buildFailedPartialMessage(
	accumulated *aipb.Message,
	errorStatus *statuspb.Status,
	maxBytes int,
) *aipb.Message {
	partialMessage := ai.NewAssistantMessage()
	partialMessage.Status = errorStatus
	usedBytes := proto.Size(partialMessage)
	if usedBytes >= maxBytes {
		return nil
	}

	filteredBlocks := ai.FilterBlocks(
		accumulated.GetBlocks(),
		ai.BlockTypeText,
		ai.BlockTypeThought,
		ai.BlockTypeToolCall,
		ai.BlockTypeImage,
	)
	for _, block := range filteredBlocks {
		switch content := block.Content.(type) {
		case *aipb.Block_Thought:
			if content.Thought == "" {
				continue
			}
		case *aipb.Block_Text:
			if content.Text == "" {
				continue
			}
		}

		sanitizedBlock := proto.CloneOf(block)
		sanitizedBlock.Signature = ""
		sanitizedBlock.ExtraFields = nil

		blockWireBytes := messageBlockWireSize(sanitizedBlock)
		if usedBytes+blockWireBytes <= maxBytes {
			partialMessage.Blocks = append(partialMessage.Blocks, sanitizedBlock)
			usedBytes += blockWireBytes
			continue
		}

		switch sanitizedBlock.Content.(type) {
		case *aipb.Block_Text, *aipb.Block_Thought:
			if truncatedBlock := truncateBlockToFit(sanitizedBlock, maxBytes-usedBytes); truncatedBlock != nil {
				partialMessage.Blocks = append(partialMessage.Blocks, truncatedBlock)
			}
			return finalizeFailedPartialMessage(partialMessage)
		}
	}

	return finalizeFailedPartialMessage(partialMessage)
}

func finalizeFailedPartialMessage(partialMessage *aipb.Message) *aipb.Message {
	if len(partialMessage.Blocks) == 0 {
		return nil
	}
	return partialMessage
}

func messageBlockWireSize(block *aipb.Block) int {
	return proto.Size(&aipb.Message{Blocks: []*aipb.Block{block}})
}

// truncateBlockToFit trims a text or thought block's content to fit within
// maxBlockWireBytes of serialized Message wire size, returning nil when the
// remaining budget cannot hold the truncation suffix.
func truncateBlockToFit(block *aipb.Block, maxBlockWireBytes int) *aipb.Block {
	var (
		text       string
		emptyBlock *aipb.Block
		setText    func(*aipb.Block, string)
	)
	switch content := block.Content.(type) {
	case *aipb.Block_Text:
		text = content.Text
		emptyBlock = &aipb.Block{Index: block.Index, Content: &aipb.Block_Text{}}
		setText = func(target *aipb.Block, value string) { target.Content = &aipb.Block_Text{Text: value} }
	case *aipb.Block_Thought:
		text = content.Thought
		emptyBlock = &aipb.Block{Index: block.Index, Content: &aipb.Block_Thought{}}
		setText = func(target *aipb.Block, value string) { target.Content = &aipb.Block_Thought{Thought: value} }
	default:
		return nil
	}

	// Reserve 10 bytes for varint length growth on the string field and outer Block entry.
	const maxVarintGrowth = 10
	maxContentBytes := maxBlockWireBytes - messageBlockWireSize(emptyBlock) - maxVarintGrowth
	if maxContentBytes <= len(failedPartialTruncatedSuffix) {
		return nil
	}

	truncatedText := truncateUTF8(text, maxContentBytes-len(failedPartialTruncatedSuffix)) + failedPartialTruncatedSuffix
	setText(emptyBlock, truncatedText)
	return emptyBlock
}

func truncateUTF8(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	if maxBytes <= 0 {
		return ""
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(value[cut]) {
		cut--
	}
	return value[:cut]
}

type generateMessageWrapper struct {
	pb.AiService_StreamGenerateMessageServer
	messageAccumulator          *ai.MessageAccumulator
	model                       *aipb.Model
	modelUsage                  *aipb.ModelUsage
	toolNameToTool              map[string]*aipb.Tool
	toolSetNameToToolNameToTool map[string]map[string]*aipb.Tool
	toolCallIDToToolCall        map[string]*aipb.ToolCall
	useExecuteTool              bool
}

func (w *generateMessageWrapper) Send(response *pb.StreamGenerateMessageResponse) error {
	switch c := response.GetContent().(type) {
	case *pb.StreamGenerateMessageResponse_Block:
		// Strip NUL bytes up front so streamed deltas match the persisted message.
		pbutil.StripNulBytes(c.Block)
		var toolCall *aipb.ToolCall
		if c.Block.GetToolCall() != nil {
			toolCall = c.Block.GetToolCall()
		}
		if c.Block.GetPartialToolCall() != nil {
			toolCall = c.Block.GetPartialToolCall()
		}
		if toolCall != nil {
			// Partial proxy calls carry nothing to forward until the target name streams in.
			if w.useExecuteTool && toolCall.Name == aitool.ExecuteToolName && !aitool.UnwrapExecuteToolCall(toolCall) {
				return nil
			}
			if toolCall.Annotations == nil {
				toolCall.Annotations = map[string]string{}
			}
			tool, known := w.toolNameToTool[toolCall.Name]
			maps.Copy(toolCall.Annotations, tool.GetAnnotations())

			if !toolCall.GetPartial() {
				switch toolType, _ := aipb.Annotations.ToolType.Get(toolCall); {
				case !known:
					// The model's own mistake, answered in-stream like a bad discovery
					// call: the turn completes and the model corrects itself next turn.
					toolCall.Result = ai.NewErrorToolResult(toolCall.Name, toolCall.Id, fmt.Errorf("unknown tool %q: call only the tools you were given or discovered", toolCall.Name))
				case toolType == aitool.ToolTypeDiscovery:
					toolCall.Result = processDiscoveryToolCall(toolCall, w.toolSetNameToToolNameToTool, w.toolNameToTool)
				}
			}
		}

		if partialToolCall := c.Block.GetPartialToolCall(); partialToolCall != nil {
			if last, ok := w.toolCallIDToToolCall[partialToolCall.Id]; ok && proto.Equal(last, partialToolCall) {
				return nil
			}
			w.toolCallIDToToolCall[partialToolCall.Id] = partialToolCall
		}

	case *pb.StreamGenerateMessageResponse_ModelUsage:
		if ai.IsModelUsageEmpty(c.ModelUsage) {
			return nil
		}
		proto.Merge(w.modelUsage, c.ModelUsage)
		ai.SetModelUsagePrices(w.modelUsage, w.model.GetTtt().GetPricing())
		response = &pb.StreamGenerateMessageResponse{
			Content: &pb.StreamGenerateMessageResponse_ModelUsage{
				ModelUsage: w.modelUsage,
			},
		}
	}

	if err := w.messageAccumulator.Add(response); err != nil {
		return status.Errorf(codes.Internal, "accumulating stream events: %v", err).Err()
	}
	return w.AiService_StreamGenerateMessageServer.Send(response)
}

func processDiscoveryToolCall(
	toolCall *aipb.ToolCall,
	toolSetNameToToolNameToTool map[string]map[string]*aipb.Tool,
	toolNameToTool map[string]*aipb.Tool,
) *aipb.ToolResult {
	toolSetName, _ := aipb.Annotations.ToolSetName.Get(toolCall)
	toolNameToToolInSet, ok := toolSetNameToToolNameToTool[toolSetName]
	if !ok {
		return ai.NewErrorToolResult(toolCall.Name, toolCall.Id, fmt.Errorf("unknown tool set %q", toolSetName))
	}

	discoveryResult, err := aitool.ParseDiscoveryToolCall(toolCall)
	if err != nil {
		return ai.NewErrorToolResult(toolCall.Name, toolCall.Id, err)
	}

	var (
		newlyDiscoveredToolNames []string
		discoveredToolNames      []string
		discoveredTools          []*aipb.Tool
		unknownToolNames         []string
	)
	seenToolNameSet := make(map[string]struct{}, len(discoveryResult.GetToolNames()))
	for _, discoveredToolName := range discoveryResult.GetToolNames() {
		if _, seen := seenToolNameSet[discoveredToolName]; seen {
			continue
		}
		seenToolNameSet[discoveredToolName] = struct{}{}

		tool, exists := toolNameToToolInSet[discoveredToolName]
		if !exists {
			unknownToolNames = append(unknownToolNames, discoveredToolName)
			continue
		}
		// Only record newly discovered tools in the replay annotation, while
		// still returning schemas for already-discovered tools so a model that
		// re-discovers one later in a long chat gets its schema back.
		if _, alreadyDiscovered := toolNameToTool[tool.GetName()]; !alreadyDiscovered {
			toolNameToTool[tool.GetName()] = tool
			newlyDiscoveredToolNames = append(newlyDiscoveredToolNames, discoveredToolName)
		}
		discoveredToolNames = append(discoveredToolNames, discoveredToolName)
		discoveredTools = append(discoveredTools, tool)
	}

	// Only unknown tools were named: the model must correct itself, so surface an error.
	if len(discoveredTools) == 0 && len(unknownToolNames) > 0 {
		return ai.NewErrorToolResult(toolCall.Name, toolCall.Id, fmt.Errorf(
			"discovery references unknown tool(s) %s in tool set %q",
			strings.Join(unknownToolNames, ", "), toolSetName,
		))
	}

	annotations := map[string]string{
		aipb.Annotations.ToolSetName.Key: toolSetName,
	}
	// Only stamped when something new was discovered: joining an empty list
	// would persist a "" entry that replay could never resolve.
	if len(newlyDiscoveredToolNames) > 0 {
		annotations[aipb.Annotations.DiscoveredTools.Key] = strings.Join(newlyDiscoveredToolNames, ",")
	}

	// Return the discovered tools' schemas as the tool result so the model can
	// call them directly by name without any change to the provider-visible
	// tool list.
	// Only the fields the model needs are included: annotations are internal
	// routing metadata and would waste context tokens.
	modelVisibleTools := make([]*aipb.Tool, 0, len(discoveredTools))
	for _, discoveredTool := range discoveredTools {
		modelVisibleTools = append(modelVisibleTools, &aipb.Tool{
			Name:        discoveredTool.GetName(),
			Description: discoveredTool.GetDescription(),
			JsonSchema:  discoveredTool.GetJsonSchema(),
		})
	}
	discovery := &aipb.ToolCallDiscovery{
		ToolSetName:      toolSetName,
		ToolNames:        discoveredToolNames,
		Tools:            modelVisibleTools,
		UnknownToolNames: unknownToolNames,
	}
	discoveryStruct, err := pbutil.MarshalToStruct(discovery)
	if err != nil {
		toolResult := ai.NewErrorToolResult(toolCall.Name, toolCall.Id, fmt.Errorf("marshaling discovered tools: %w", err))
		toolResult.Annotations = annotations
		return toolResult
	}
	toolResult := ai.NewToolResult(toolCall.Name, toolCall.Id, "")
	toolResult.Result = &aipb.ToolResult_StructuredContent{StructuredContent: structpb.NewStructValue(discoveryStruct)}
	toolResult.Annotations = annotations
	return toolResult
}
