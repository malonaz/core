package tool

import (
	"encoding/json"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/structpb"

	pb "github.com/malonaz/core/genproto/ai/ai_engine/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
	"github.com/malonaz/core/go/pbutil/pbjson"
)

func ParseDiscoveryToolCall(toolCall *aipb.ToolCall) (*aipb.ToolCallDiscovery, error) {
	args := toolCall.GetArguments().AsMap()
	toolNamesRaw, _ := args["tools"].([]any)
	var toolNames []string
	for _, name := range toolNamesRaw {
		if s, ok := name.(string); ok {
			toolNames = append(toolNames, s)
		}
	}

	toolSetName, ok := aipb.Annotations.ToolSetName.Get(toolCall)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "missing %s annotation", aipb.Annotations.ToolSetName.Key).Err()
	}

	return &aipb.ToolCallDiscovery{
		ToolSetName: toolSetName,
		ToolNames:   toolNames,
	}, nil
}

func ParseToolCall(schema *pbjson.SchemaBuilder, request *pb.ParseToolCallRequest) (*pb.ParseToolCallResponse, error) {
	toolCall := request.GetToolCall()
	toolSets := request.GetToolSets()
	payloadEncoding := request.GetPayloadEncoding()
	switch payloadEncoding {
	case pb.PayloadEncoding_PAYLOAD_ENCODING_UNSPECIFIED,
		pb.PayloadEncoding_PAYLOAD_ENCODING_STRUCT,
		pb.PayloadEncoding_PAYLOAD_ENCODING_ANY:
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown payload encoding %v", payloadEncoding).Err()
	}

	toolType, ok := aipb.Annotations.ToolType.Get(toolCall)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "missing annotations on tool call").Err()
	}
	switch toolType {
	case ToolTypeDiscovery:
		return parseDiscoveryToolCall(toolCall, toolSets)

	case ToolTypeGenerateRPCRequest:
		return parseRPCToolCall(schema, toolCall, toolSets, payloadEncoding)

	case ToolTypeGenerateMessage:
		return parseMessageToolCall(schema, toolCall, payloadEncoding)

	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown tool type %s", toolType).Err()
	}
}

func parseMessageToolCall(schema *pbjson.SchemaBuilder, toolCall *aipb.ToolCall, payloadEncoding pb.PayloadEncoding) (*pb.ParseToolCallResponse, error) {
	title, _ := pbjson.GetTitle(toolCall.GetArguments().AsMap())
	switch payloadEncoding {
	case pb.PayloadEncoding_PAYLOAD_ENCODING_UNSPECIFIED, pb.PayloadEncoding_PAYLOAD_ENCODING_STRUCT:
		message, err := ParseToolCallMessage(schema, toolCall)
		if err != nil {
			return nil, err
		}
		return &pb.ParseToolCallResponse{
			Result: &pb.ParseToolCallResponse_Message{Message: message},
			Title:  title,
		}, nil

	case pb.PayloadEncoding_PAYLOAD_ENCODING_ANY:
		anyMessage, err := ParseToolCallAny(schema, toolCall)
		if err != nil {
			return nil, err
		}
		return &pb.ParseToolCallResponse{
			Result: &pb.ParseToolCallResponse_AnyMessage{AnyMessage: anyMessage},
			Title:  title,
		}, nil

	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown payload encoding %v", payloadEncoding).Err()
	}
}

func parseDiscoveryToolCall(toolCall *aipb.ToolCall, toolSets []*aipb.ToolSet) (*pb.ParseToolCallResponse, error) {
	args := toolCall.GetArguments().AsMap()
	toolNamesRaw, _ := args["tools"].([]any)
	var toolNames []string
	for _, name := range toolNamesRaw {
		if s, ok := name.(string); ok {
			toolNames = append(toolNames, s)
		}
	}

	var targetToolSet *aipb.ToolSet
	for _, toolSet := range toolSets {
		if toolSet.GetDiscoveryTool().GetName() == toolCall.GetName() {
			targetToolSet = toolSet
			break
		}
	}
	if targetToolSet == nil {
		return nil, status.Errorf(codes.NotFound, "tool %q not found", toolCall.GetName()).Err()
	}

	return &pb.ParseToolCallResponse{
		Result: &pb.ParseToolCallResponse_Discovery{
			Discovery: &aipb.ToolCallDiscovery{
				ToolSetName: targetToolSet.GetName(),
				ToolNames:   toolNames,
			},
		},
	}, nil
}

func parseRPCToolCall(schema *pbjson.SchemaBuilder, toolCall *aipb.ToolCall, toolSets []*aipb.ToolSet, payloadEncoding pb.PayloadEncoding) (*pb.ParseToolCallResponse, error) {
	toolType, _ := aipb.Annotations.ToolType.Get(toolCall)
	methodFullName, ok := aipb.Annotations.GrpcMethod.Get(toolCall)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "tool of type %q missing annotation %q", toolType, aipb.Annotations.GrpcMethod.Key).Err()
	}
	serviceFullName, ok := aipb.Annotations.GrpcService.Get(toolCall)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "tool of type %q missing annotation %q", toolType, aipb.Annotations.GrpcService.Key).Err()
	}

	if aipb.Annotations.DiscoverableTool.Has(toolCall) {
		var found bool
		for _, toolSet := range toolSets {
			for _, tool := range toolSet.GetTools() {
				if toolCall.GetName() == tool.GetName() {
					found = true
					break
				}
			}
		}
		if !found {
			return nil, status.Errorf(codes.NotFound, "tool %q not found", toolCall.GetName()).Err()
		}
	}

	rpc := &aipb.ToolCallRpc{
		ServiceFullName: serviceFullName,
		MethodFullName:  methodFullName,
	}
	switch payloadEncoding {
	case pb.PayloadEncoding_PAYLOAD_ENCODING_UNSPECIFIED, pb.PayloadEncoding_PAYLOAD_ENCODING_STRUCT:
		rpcRequest, err := ParseToolCallMessage(schema, toolCall)
		if err != nil {
			return nil, err
		}
		rpc.Request = rpcRequest

	case pb.PayloadEncoding_PAYLOAD_ENCODING_ANY:
		anyRequest, err := ParseToolCallAny(schema, toolCall)
		if err != nil {
			return nil, err
		}
		rpc.AnyRequest = anyRequest

	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown payload encoding %v", payloadEncoding).Err()
	}

	readMask, _ := pbjson.GetResponseReadMask(toolCall.GetArguments().AsMap())
	title, _ := pbjson.GetTitle(toolCall.GetArguments().AsMap())
	rpc.ReadMask = readMask

	return &pb.ParseToolCallResponse{
		Result: &pb.ParseToolCallResponse_Rpc{
			Rpc: rpc,
		},
		Title: title,
	}, nil
}

func ParseToolCallMessage(schemaBuilder *pbjson.SchemaBuilder, toolCall *aipb.ToolCall) (*structpb.Struct, error) {
	dynamicMessage, err := BuildToolCallMessage(schemaBuilder, toolCall)
	if err != nil {
		return nil, err
	}
	message := &structpb.Struct{}
	if err := pbutil.UnmarshalFromDynamic(message, dynamicMessage); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "marshaling to struct: %v", err).Err()
	}
	return message, nil
}

func ParseToolCallAny(schemaBuilder *pbjson.SchemaBuilder, toolCall *aipb.ToolCall) (*anypb.Any, error) {
	dynamicMessage, err := BuildToolCallMessage(schemaBuilder, toolCall)
	if err != nil {
		return nil, err
	}
	anyMessage, err := anypb.New(dynamicMessage)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshaling to any: %v", err).Err()
	}
	return anyMessage, nil
}

// BuildToolCallMessage builds the message a tool call generates, named by its proto message annotation, from its
// arguments: unwrapped from a stray envelope, normalized to proto names, restricted to the generation field mask.
func BuildToolCallMessage(schemaBuilder *pbjson.SchemaBuilder, toolCall *aipb.ToolCall) (*dynamicpb.Message, error) {
	messageFullName, ok := aipb.Annotations.ProtoMessage.Get(toolCall)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "missing %s annotation", aipb.Annotations.ProtoMessage.Key).Err()
	}

	arguments := unwrapArgumentsEnvelope(toolCall.GetArguments().AsMap())
	// Normalize before pruning: the mask and the builder both speak proto names.
	arguments, err := schemaBuilder.NormalizeArguments(protoreflect.FullName(messageFullName), arguments)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "normalizing arguments: %v", err).Err()
	}

	var fieldMask *pbfieldmask.FieldMask
	if generationFieldMask, ok := aipb.Annotations.GenerationFieldMask.Get(toolCall); ok {
		fieldMask = pbfieldmask.FromString(generationFieldMask)
		// Prune before building: fields outside the mask were never in the schema
		// shown to the model, and hallucinated values may not even type-check
		// against the proto (e.g. an update_mask emitted as an object), which
		// would fail the build outright.
		arguments = pruneArguments(arguments, "", fieldMask)
	}

	dynamicMessage, err := schemaBuilder.BuildMessage(protoreflect.FullName(messageFullName), arguments)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "building message: %v", err).Err()
	}

	if fieldMask != nil {
		if err := fieldMask.Validate(dynamicMessage); err != nil {
			return nil, status.Errorf(codes.Internal, "validating generation field mask: %v", err).Err()
		}
		fieldMask.Apply(dynamicMessage)
	}
	return dynamicMessage, nil
}

// pruneArguments returns a copy of arguments restricted to the field mask.
// Keys on or below a mask path are kept whole; keys that are ancestors of a
// mask path are recursed into to strip disallowed siblings; everything else
// (i.e. fields the schema never exposed to the model) is dropped.
func pruneArguments(arguments map[string]any, prefix string, fieldMask *pbfieldmask.FieldMask) map[string]any {
	prunedArguments := make(map[string]any, len(arguments))
	for key, value := range arguments {
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		if maskAllowsSubtree(path, fieldMask) {
			prunedArguments[key] = value
			continue
		}
		if !fieldMask.Contains(path) {
			continue
		}
		// The path is a strict ancestor of a mask path: recurse to keep only
		// the allowed descendants.
		switch typedValue := value.(type) {
		case map[string]any:
			prunedArguments[key] = pruneArguments(typedValue, path, fieldMask)
		case []any:
			prunedItems := make([]any, 0, len(typedValue))
			for _, item := range typedValue {
				if itemMap, ok := item.(map[string]any); ok {
					prunedItems = append(prunedItems, pruneArguments(itemMap, path, fieldMask))
					continue
				}
				prunedItems = append(prunedItems, item)
			}
			prunedArguments[key] = prunedItems
		}
	}
	return prunedArguments
}

// maskAllowsSubtree reports whether the path is exactly on, or nested under,
// a mask path — in which case its entire subtree is retained.
func maskAllowsSubtree(path string, fieldMask *pbfieldmask.FieldMask) bool {
	for _, maskPath := range fieldMask.GetPaths() {
		if maskPath == pbfieldmask.WildcardPath || maskPath == path || strings.HasPrefix(path, maskPath+".") {
			return true
		}
	}
	return false
}

// unwrapArgumentsEnvelope handles a common model failure mode where the whole
// request is emitted under an "arguments" key — either as a JSON-encoded
// string ({"arguments": "{\"parent\": ...}"}) or as a nested object —
// instead of as top-level fields. Models sometimes add an Execute-style
// "tool_name" sibling, which is tolerated; any other sibling key means
// "arguments" is likely a genuine request field, so the map is left alone.
func unwrapArgumentsEnvelope(arguments map[string]any) map[string]any {
	inner, ok := arguments["arguments"]
	if !ok {
		return arguments
	}
	for key := range arguments {
		if key != "arguments" && key != "tool_name" {
			return arguments
		}
	}
	switch value := inner.(type) {
	case map[string]any:
		return value
	case string:
		if unwrapped, ok := decodeJSONObject(value); ok {
			return unwrapped
		}
	}
	return arguments
}

// decodeJSONObject reports whether value is a JSON-encoded object string, and
// if so returns the decoded map.
func decodeJSONObject(value any) (map[string]any, bool) {
	s, ok := value.(string)
	if !ok || len(s) == 0 || s[0] != '{' {
		return nil, false
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(s), &decoded); err != nil {
		return nil, false
	}
	return decoded, true
}
