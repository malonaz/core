package agent_service

import (
	"context"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lestrrat-go/jwx/v2/jwt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/aip"
	coregrpc "github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/uuid"
)

// fakeGeneration scripts one StreamGenerateMessage call: its deltas, then the assistant message it persists, or
// err, or, with block, a wait until the call is cancelled.
type fakeGeneration struct {
	deltas  []*aipb.Block
	message *aipb.Message
	err     error
	block   bool
	// started, if set, is closed when the generation is requested.
	started chan struct{}
	// gate, if set, holds the generation back until it is closed.
	gate chan struct{}
}

// fakeAiService is an in-memory AiService client: chats, messages and scripted generations. It admits the service's
// identity alone, as the scheduler fake does, but on generations: the chat's owner's, an agent of theirs its actor.
// Methods not implemented panic.
type fakeAiService struct {
	aiservicepb.AiServiceClient

	mutex              sync.Mutex
	requestIDToChat    map[string]*aipb.Chat
	chatToMessages     map[string][]*aipb.Message
	requestIDToMessage map[string]*aipb.Message
	chatToGenerations  map[string][]*fakeGeneration
	generateRequests   []*aiservicepb.GenerateMessageRequest
	// The conversation history each generation would send its model, as the AiService filters it.
	generateHistories [][]*aipb.Message
	lastCreateTime    time.Time
	// defaultGeneration, if set, plays when a chat has no scripted generation left.
	defaultGeneration *fakeGeneration
	// GenerateMessage plays a user's scripted generations: the AgentService generates only titles with it.
	userToTitleGenerations map[string][]*fakeGeneration
	titleRequests          []*aiservicepb.GenerateMessageRequest
	// nameToSpend maps an organization or user resource name to its monthly AI spend.
	nameToSpend       map[string]float64
	computeStatsCalls int
	lastComputeStats  *aiservicepb.ComputeStatsRequest
	// updateMessageError, if set, fails every UpdateMessage.
	updateMessageError error
	// decision responses, scripted in order, plus optional error injection and replay cache.
	requestIDToDecision map[string]*aipb.Decision
	scriptedDecisions   []*fakeDecision
	decisionRequests    []*aiservicepb.CreateDecisionRequest
	// decide, if set, answers every CreateDecision in place of the scripted decisions.
	decide func(*aiservicepb.CreateDecisionRequest) *fakeDecision
}

// fakeDecision scripts one CreateDecision call: answers to return, or err.
type fakeDecision struct {
	answers []*aipb.Answer
	err     error
}

// refusedModel is a model no owner may generate with: the fake refuses it as a host's rule on the model would.
const refusedModel = "providers/test/models/refused"

// authenticateOwner refuses a generation not made as the chat's owner with an agent of theirs as actor: the token a
// turn exchanges, never the service's.
func authenticateOwner(ctx context.Context, chat string) error {
	callMetadata, err := coregrpc.CallMetadata(ctx)
	if err != nil {
		return err
	}
	chatRn := &aipb.ChatRn{}
	if err := chatRn.UnmarshalString(chat); err != nil {
		return status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	owner := chatRn.UserRn().String()
	token, err := jwt.ParseInsecure([]byte(strings.TrimPrefix(callMetadata["authorization"], "Bearer ")))
	if err != nil || token.Subject() != owner {
		return status.Errorf(codes.Unauthenticated, "not called as the chat's owner").Err()
	}
	act, _ := token.Get("act")
	actor, _ := act.(map[string]any)["sub"].(string)
	if !strings.HasPrefix(actor, owner+"/agents/") {
		return status.Errorf(codes.Unauthenticated, "not called by an agent of the chat's owner").Err()
	}
	return nil
}

func newFakeAiService() *fakeAiService {
	return &fakeAiService{
		requestIDToChat:        map[string]*aipb.Chat{},
		chatToMessages:         map[string][]*aipb.Message{},
		requestIDToMessage:     map[string]*aipb.Message{},
		chatToGenerations:      map[string][]*fakeGeneration{},
		userToTitleGenerations: map[string][]*fakeGeneration{},
		nameToSpend:            map[string]float64{},
		requestIDToDecision:    map[string]*aipb.Decision{},
	}
}

func (c *fakeAiService) scriptDecisions(decisions ...*fakeDecision) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.scriptedDecisions = append(c.scriptedDecisions, decisions...)
}

// setDecide answers every CreateDecision with decide, in place of the scripted decisions.
func (c *fakeAiService) setDecide(decide func(*aiservicepb.CreateDecisionRequest) *fakeDecision) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.decide = decide
}

// decisionRequestsByRequestID returns the CreateDecision requests that called the model, by request id.
func (c *fakeAiService) decisionRequestsByRequestID() map[string]*aiservicepb.CreateDecisionRequest {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	requestIDToRequest := map[string]*aiservicepb.CreateDecisionRequest{}
	for _, request := range c.decisionRequests {
		requestIDToRequest[request.GetRequestId()] = request
	}
	return requestIDToRequest
}

// storedDecision returns the decision created under a parent with a request id.
func (c *fakeAiService) storedDecision(parent, requestID string) *aipb.Decision {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return proto.CloneOf(c.requestIDToDecision[parent+"/"+requestID])
}

func (c *fakeAiService) decisionCallCount() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.decisionRequests)
}

func (c *fakeAiService) CreateDecision(ctx context.Context, request *aiservicepb.CreateDecisionRequest, _ ...grpc.CallOption) (*aipb.Decision, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	replayKey := request.GetParent() + "/" + request.GetRequestId()
	if request.GetRequestId() != "" {
		if existing, ok := c.requestIDToDecision[replayKey]; ok {
			return proto.CloneOf(existing), nil
		}
	}
	c.decisionRequests = append(c.decisionRequests, proto.CloneOf(request))
	var scripted *fakeDecision
	switch {
	case c.decide != nil:
		scripted = c.decide(request)
	case len(c.scriptedDecisions) == 0:
		return nil, status.Errorf(codes.Internal, "no scripted decision").Err()
	default:
		scripted = c.scriptedDecisions[0]
		c.scriptedDecisions = c.scriptedDecisions[1:]
	}
	if scripted.err != nil {
		return nil, scripted.err
	}
	decision := proto.CloneOf(request.GetDecision())
	decision.Name = request.GetParent() + "/decisions/dec-" + strconv.Itoa(len(c.decisionRequests))
	decision.Answers = scripted.answers
	if request.GetRequestId() != "" {
		c.requestIDToDecision[replayKey] = proto.CloneOf(decision)
	}
	return decision, nil
}

// scriptTitles queues generations for a user, played in order by GenerateMessage calls in their chats.
func (c *fakeAiService) scriptTitles(user string, generations ...*fakeGeneration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.userToTitleGenerations[user] = append(c.userToTitleGenerations[user], generations...)
}

// titleRequestsOf returns the GenerateMessage requests in a user's chats received so far.
func (c *fakeAiService) titleRequestsOf(user string) []*aiservicepb.GenerateMessageRequest {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	var titleRequests []*aiservicepb.GenerateMessageRequest
	for _, titleRequest := range c.titleRequests {
		if strings.HasPrefix(titleRequest.Parent, user+"/") {
			titleRequests = append(titleRequests, titleRequest)
		}
	}
	return titleRequests
}

// script queues generations for a chat, played in order by its StreamGenerateMessage calls.
func (c *fakeAiService) script(chat string, generations ...*fakeGeneration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.chatToGenerations[chat] = append(c.chatToGenerations[chat], generations...)
}

// chat returns a chat created by CreateChat.
func (c *fakeAiService) chat(name string) *aipb.Chat {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for _, chat := range c.requestIDToChat {
		if chat.Name == name {
			return proto.CloneOf(chat)
		}
	}
	return nil
}

// setDefaultGeneration sets the generation played by chats with no scripted generation left.
func (c *fakeAiService) setDefaultGeneration(generation *fakeGeneration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.defaultGeneration = generation
}

// messages returns the messages of a chat, oldest first.
func (c *fakeAiService) messages(chat string) []*aipb.Message {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	messages := make([]*aipb.Message, 0, len(c.chatToMessages[chat]))
	for _, message := range c.chatToMessages[chat] {
		messages = append(messages, proto.CloneOf(message))
	}
	return messages
}

// generateMessageHistories returns the conversation history of each generation of a chat so far.
func (c *fakeAiService) generateMessageHistories(chat string) [][]*aipb.Message {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	var histories [][]*aipb.Message
	for i, generateRequest := range c.generateRequests {
		if generateRequest.Parent == chat {
			histories = append(histories, c.generateHistories[i])
		}
	}
	return histories
}

// generateMessageRequests returns the StreamGenerateMessage requests of a chat received so far. Tests filter by chat:
// replicas also take over the agents other tests left running.
func (c *fakeAiService) generateMessageRequests(chat string) []*aiservicepb.GenerateMessageRequest {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	var generateRequests []*aiservicepb.GenerateMessageRequest
	for _, generateRequest := range c.generateRequests {
		if generateRequest.Parent == chat {
			generateRequests = append(generateRequests, generateRequest)
		}
	}
	return generateRequests
}

// CreateChat creates a chat named after its request id: replaying a request id returns the same chat.
func (c *fakeAiService) CreateChat(ctx context.Context, request *aiservicepb.CreateChatRequest, _ ...grpc.CallOption) (*aipb.Chat, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	requestID := request.RequestId
	if requestID == "" {
		requestID = uuid.MustNewV7().String()
	}
	if chat, ok := c.requestIDToChat[requestID]; ok {
		return proto.CloneOf(chat), nil
	}
	userRn, err := aipb.ParseUserRn(request.Parent)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	chat := proto.CloneOf(request.Chat)
	chat.Name = userRn.ChatRn(aip.NewDeterministicBase32ResourceID(aip.MustGetUUIDNamespace(&aipb.Chat{}), requestID)).String()
	c.requestIDToChat[requestID] = chat
	return proto.CloneOf(chat), nil
}

// UpdateChat updates a chat's title, the one field the AgentService updates.
func (c *fakeAiService) UpdateChat(ctx context.Context, request *aiservicepb.UpdateChatRequest, _ ...grpc.CallOption) (*aipb.Chat, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	if !slices.Equal(request.UpdateMask.GetPaths(), []string{"title"}) {
		return nil, status.Errorf(codes.InvalidArgument, "unsupported update mask %v", request.UpdateMask.GetPaths()).Err()
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for _, chat := range c.requestIDToChat {
		if chat.Name == request.Chat.Name {
			chat.Title = request.Chat.Title
			return proto.CloneOf(chat), nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "chat %s does not exist", request.Chat.Name).Err()
}

// CreateMessage appends a message to its chat: an existing message id is AlreadyExists, a replayed request id
// returns the message it created, and a NUL byte is InvalidArgument, as Postgres cannot store one.
func (c *fakeAiService) CreateMessage(ctx context.Context, request *aiservicepb.CreateMessageRequest, _ ...grpc.CallOption) (*aipb.Message, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	if err := pbutil.ValidateNoNulBytes(request.Message); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "validating resource: %v", err).Err()
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.createMessage(request)
}

func (c *fakeAiService) createMessage(request *aiservicepb.CreateMessageRequest) (*aipb.Message, error) {
	if request.RequestId != "" {
		if message, ok := c.requestIDToMessage[request.RequestId]; ok {
			return proto.CloneOf(message), nil
		}
	}
	chatRn, err := aipb.ParseChatRn(request.Parent)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	messageID := request.MessageId
	if messageID == "" {
		messageID = aip.NewSystemGeneratedBase32ResourceID()
	}
	message := proto.CloneOf(request.Message)
	message.Name = chatRn.MessageRn(messageID).String()
	for _, existingMessage := range c.chatToMessages[request.Parent] {
		if existingMessage.Name == message.Name {
			return nil, status.Errorf(codes.AlreadyExists, "message %s already exists", message.Name).Err()
		}
	}
	// Strictly increasing, so create_time orders the chat.
	createTime := time.Now().UTC()
	if !createTime.After(c.lastCreateTime) {
		createTime = c.lastCreateTime.Add(time.Microsecond)
	}
	c.lastCreateTime = createTime
	message.CreateTime = timestamppb.New(createTime)
	c.chatToMessages[request.Parent] = append(c.chatToMessages[request.Parent], message)
	if request.RequestId != "" {
		c.requestIDToMessage[request.RequestId] = message
	}
	return proto.CloneOf(message), nil
}

func (c *fakeAiService) GetMessage(ctx context.Context, request *aiservicepb.GetMessageRequest, _ ...grpc.CallOption) (*aipb.Message, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	messageRn, err := aipb.ParseMessageRn(request.Name)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}
	for _, message := range c.chatToMessages[messageRn.ChatRn().String()] {
		if message.Name == request.Name {
			return proto.CloneOf(message), nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "message %s does not exist", request.Name).Err()
}

// UpdateMessage replaces a message's blocks: the only path the AgentService updates.
func (c *fakeAiService) UpdateMessage(ctx context.Context, request *aiservicepb.UpdateMessageRequest, _ ...grpc.CallOption) (*aipb.Message, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.updateMessageError != nil {
		return nil, c.updateMessageError
	}
	if !slices.Equal(request.GetUpdateMask().GetPaths(), []string{"blocks"}) {
		return nil, status.Errorf(codes.InvalidArgument, "the fake updates only blocks, not %v", request.GetUpdateMask().GetPaths()).Err()
	}
	messageRn, err := aipb.ParseMessageRn(request.GetMessage().GetName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}
	for _, message := range c.chatToMessages[messageRn.ChatRn().String()] {
		if message.Name == request.GetMessage().GetName() {
			message.Blocks = proto.CloneOf(request.GetMessage()).GetBlocks()
			return proto.CloneOf(message), nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "message %s does not exist", request.GetMessage().GetName()).Err()
}

func (c *fakeAiService) setUpdateMessageError(err error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.updateMessageError = err
}

// ListMessages pages through a chat in create_time order, ascending unless ordered "create_time desc". It knows the
// filter the AgentService sends: the conversation history.
func (c *fakeAiService) ListMessages(ctx context.Context, request *aiservicepb.ListMessagesRequest, _ ...grpc.CallOption) (*aiservicepb.ListMessagesResponse, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	messages, err := filterMessages(c.chatToMessages[request.Parent], request.Filter)
	if err != nil {
		return nil, err
	}
	if request.OrderBy == "create_time desc" {
		slices.Reverse(messages)
	}
	offset := 0
	if request.PageToken != "" {
		if offset, err = strconv.Atoi(request.PageToken); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing page token: %v", err).Err()
		}
	}
	pageSize := int(request.PageSize)
	if pageSize == 0 {
		pageSize = 2
	}
	end := min(offset+pageSize, len(messages))
	listMessagesResponse := &aiservicepb.ListMessagesResponse{}
	for _, message := range messages[offset:end] {
		listMessagesResponse.Messages = append(listMessagesResponse.Messages, proto.CloneOf(message))
	}
	if end < len(messages) {
		listMessagesResponse.NextPageToken = strconv.Itoa(end)
	}
	return listMessagesResponse, nil
}

// filterMessages applies one of the filters the AgentService sends.
func filterMessages(messages []*aipb.Message, filter string) ([]*aipb.Message, error) {
	var keep func(*aipb.Message) bool
	switch filter {
	case "":
		keep = func(*aipb.Message) bool { return true }
	case ai.HistoryFilter:
		keep = func(message *aipb.Message) bool {
			return message.GetStatus() == nil && !aip.HasLabel(message, aipb.Labels.Superseded.GetKey())
		}
	case recentUserMessagesFilter:
		keep = func(message *aipb.Message) bool {
			return message.GetStatus() == nil && !aip.HasLabel(message, aipb.Labels.Superseded.GetKey()) && message.GetRole() == aipb.Role_ROLE_USER
		}
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported filter %q", filter).Err()
	}
	var kept []*aipb.Message
	for _, message := range messages {
		if keep(message) {
			kept = append(kept, message)
		}
	}
	return kept, nil
}

// StreamGenerateMessage plays the chat's next scripted generation, persisting its message as the AiService does.
func (c *fakeAiService) StreamGenerateMessage(ctx context.Context, request *aiservicepb.GenerateMessageRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[aiservicepb.StreamGenerateMessageResponse], error) {
	if err := authenticateOwner(ctx, request.Parent); err != nil {
		return nil, err
	}
	if request.Model == refusedModel {
		return nil, status.Errorf(codes.PermissionDenied, "no grant allows /malonaz.ai.ai_service.v1.AiService/StreamGenerateMessage").Err()
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.generateRequests = append(c.generateRequests, proto.CloneOf(request))
	history, _ := filterMessages(c.chatToMessages[request.Parent], ai.HistoryFilter)
	c.generateHistories = append(c.generateHistories, history)
	generations := c.chatToGenerations[request.Parent]
	var generation *fakeGeneration
	switch {
	case len(generations) > 0:
		generation = generations[0]
		c.chatToGenerations[request.Parent] = generations[1:]
		if generation.started != nil {
			close(generation.started)
		}
	case c.defaultGeneration != nil:
		generation = c.defaultGeneration
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "no generation scripted for chat %s", request.Parent).Err()
	}
	return &fakeGenerationStream{ctx: ctx, service: c, chat: request.Parent, generation: generation}, nil
}

// GenerateMessage plays the user's next scripted title generation, persisting its input and its message as the
// AiService does.
func (c *fakeAiService) GenerateMessage(ctx context.Context, request *aiservicepb.GenerateMessageRequest, _ ...grpc.CallOption) (*aiservicepb.GenerateMessageResponse, error) {
	if err := authenticateOwner(ctx, request.Parent); err != nil {
		return nil, err
	}
	chatRn, err := aipb.ParseChatRn(request.Parent)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	user := chatRn.UserRn().String()
	c.mutex.Lock()
	c.titleRequests = append(c.titleRequests, proto.CloneOf(request))
	generations := c.userToTitleGenerations[user]
	if len(generations) == 0 {
		c.mutex.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition, "no title generation scripted for user %s", user).Err()
	}
	generation := generations[0]
	c.userToTitleGenerations[user] = generations[1:]
	c.mutex.Unlock()

	if generation.started != nil {
		close(generation.started)
	}
	if generation.gate != nil {
		select {
		case <-generation.gate:
		case <-ctx.Done():
			return nil, status.FromError(ctx.Err(), "generating").Err()
		}
	}
	if generation.err != nil {
		return nil, generation.err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for _, message := range request.Messages {
		createMessageRequest := &aiservicepb.CreateMessageRequest{Parent: request.Parent, Message: message}
		if _, err := c.createMessage(createMessageRequest); err != nil {
			return nil, err
		}
	}
	createMessageRequest := &aiservicepb.CreateMessageRequest{Parent: request.Parent, Message: generation.message}
	message, err := c.createMessage(createMessageRequest)
	if err != nil {
		return nil, err
	}
	return &aiservicepb.GenerateMessageResponse{GeneratedMessage: message}, nil
}

type fakeGenerationStream struct {
	grpc.ClientStream
	ctx        context.Context
	service    *fakeAiService
	chat       string
	generation *fakeGeneration
	deltaIndex int
	done       bool
}

func (s *fakeGenerationStream) Recv() (*aiservicepb.StreamGenerateMessageResponse, error) {
	if s.generation.gate != nil {
		select {
		case <-s.generation.gate:
		case <-s.ctx.Done():
		}
	}
	if err := s.ctx.Err(); err != nil {
		return nil, status.FromError(err, "generating").Err()
	}
	if s.deltaIndex < len(s.generation.deltas) {
		block := s.generation.deltas[s.deltaIndex]
		s.deltaIndex++
		return &aiservicepb.StreamGenerateMessageResponse{Content: &aiservicepb.StreamGenerateMessageResponse_Block{Block: block}}, nil
	}
	switch {
	case s.done:
		return nil, io.EOF
	case s.generation.block:
		<-s.ctx.Done()
		return nil, status.FromError(s.ctx.Err(), "generating").Err()
	case s.generation.err != nil:
		return nil, s.generation.err
	}
	s.done = true
	s.service.mutex.Lock()
	defer s.service.mutex.Unlock()
	createMessageRequest := &aiservicepb.CreateMessageRequest{Parent: s.chat, Message: s.generation.message}
	message, err := s.service.createMessage(createMessageRequest)
	if err != nil {
		return nil, err
	}
	return &aiservicepb.StreamGenerateMessageResponse{Content: &aiservicepb.StreamGenerateMessageResponse_GeneratedMessage{GeneratedMessage: message}}, nil
}

// textGeneration scripts a final answer.
func textGeneration(text string) *fakeGeneration {
	return &fakeGeneration{message: ai.NewAssistantMessage(ai.NewTextBlock(text))}
}

// toolCallGeneration scripts an assistant message calling tools.
func toolCallGeneration(toolCalls ...*aipb.ToolCall) *fakeGeneration {
	blocks := make([]*aipb.Block, 0, len(toolCalls))
	for _, toolCall := range toolCalls {
		blocks = append(blocks, ai.NewToolCallBlock(toolCall))
	}
	return &fakeGeneration{message: ai.NewAssistantMessage(blocks...)}
}

// newToolCall returns a tool call with the given arguments, which must convert to a Struct.
func newToolCall(id, name string, arguments map[string]any) *aipb.ToolCall {
	argumentsStruct, err := structpb.NewStruct(arguments)
	if err != nil {
		panic(err)
	}
	return &aipb.ToolCall{Id: id, Name: name, Arguments: argumentsStruct}
}

func (f *fakeAiService) setSpend(name string, spend float64) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.nameToSpend[name] = spend
}

func (f *fakeAiService) computeStatsCallCount() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.computeStatsCalls
}

func (f *fakeAiService) ComputeStats(ctx context.Context, request *aiservicepb.ComputeStatsRequest, _ ...grpc.CallOption) (*aiservicepb.ComputeStatsResponse, error) {
	if err := authenticate(ctx); err != nil {
		return nil, err
	}
	f.mutex.Lock()
	f.computeStatsCalls++
	f.lastComputeStats = proto.CloneOf(request)
	spend := f.nameToSpend[request.GetName()]
	f.mutex.Unlock()
	return &aiservicepb.ComputeStatsResponse{
		Totals: &aipb.StatsSnapshot{
			Messages: &aipb.MessageStats{Price: spend},
		},
	}, nil
}
