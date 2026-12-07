package agent_service

import (
	"fmt"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/structpb"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aienginepb "github.com/malonaz/core/genproto/ai/ai_engine/v1"
	genuipb "github.com/malonaz/core/genproto/ai/genui/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	aitool "github.com/malonaz/core/go/ai/tool"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbjson"
)

const (
	// genuiToolSet is the id of the genui components' tool set.
	genuiToolSet = "genui"
	// genuiDiscoveryToolName is the tool a granted genui set reaches the model as.
	genuiDiscoveryToolName = "Genui_Discover"
	// genuiToolSetDescription leads the discovery tool's description, before each component's.
	genuiToolSetDescription = "Generative UI components, rendered by the clients following you: show the user structured content, or ask them for input."
)

// genuiComponent is a genui component an agent may render, by calling its tool.
type genuiComponent struct {
	tool *aipb.Tool
	// The component's resource name in the catalogue.
	resourceName string
	// The component's message full name.
	name protoreflect.FullName
	// The component's message.
	descriptor protoreflect.MessageDescriptor
	// Whether the component collects the user's answer: its call awaits the user.
	input bool
}

// genuiComponents are the genui components agents may render, served by this binary: they need no tool target.
type genuiComponents struct {
	// In declaration order.
	components          []*genuiComponent
	idToComponent       map[string]*genuiComponent
	toolNameToComponent map[string]*genuiComponent
	// toolSet is what a grant of the whole set reaches the model as: a component's schema enters the context only once
	// discovered.
	toolSet *aipb.ToolSet
}

func newGenuiComponents() (*genuiComponents, error) {
	builder, err := newInProcessBuilder()
	if err != nil {
		return nil, err
	}
	genuiComponents := &genuiComponents{idToComponent: map[string]*genuiComponent{}, toolNameToComponent: map[string]*genuiComponent{}}
	var discoverableTools []*aipb.Tool
	fields := (&genuipb.Component{}).ProtoReflect().Descriptor().Oneofs().ByName("component").Fields()
	for i := 0; i < fields.Len(); i++ {
		message := fields.Get(i).Message()
		input := proto.GetExtension(message.Options(), genuipb.E_Input).(bool)
		createToolRequest := &aienginepb.CreateToolRequest{
			DescriptorReference: &aienginepb.DescriptorReference{
				FullName: &aienginepb.DescriptorReference_Message{Message: string(message.FullName())},
			},
			SchemaConfiguration: aitool.NewSchemaConfiguration(aitool.WithTitle(toolCallTitleDescription)),
		}
		tool, err := builder.CreateTool(createToolRequest)
		if err != nil {
			return nil, fmt.Errorf("creating the tool of genui component %s: %w", message.FullName(), err)
		}
		tool.Description = fmt.Sprintf("Show the user a %s, rendered as you generate it.", message.Name())
		if input {
			tool.Description = fmt.Sprintf("Ask the user with a %s. END YOUR TURN after calling it: the user's answer arrives as this call's result.", message.Name())
		}
		resourceName := (&agentpb.ToolSetRn{ToolSet: genuiToolSet}).ToolRn(string(message.Name())).String()
		genuiComponent := &genuiComponent{tool: tool, resourceName: resourceName, name: message.FullName(), descriptor: message, input: input}
		genuiComponents.components = append(genuiComponents.components, genuiComponent)
		genuiComponents.idToComponent[string(message.Name())] = genuiComponent
		genuiComponents.toolNameToComponent[tool.GetName()] = genuiComponent
		// A clone: a component granted alone keeps its tool unannotated.
		discoverableTool := proto.CloneOf(tool)
		aipb.Annotations.ToolSetName.Set(discoverableTool, genuiToolSet)
		aipb.Annotations.DiscoverableTool.Set(discoverableTool, aip.LabelValueTrue)
		discoverableTools = append(discoverableTools, discoverableTool)
	}
	createDiscoveryToolRequest := &aitool.CreateDiscoveryToolRequest{
		Name:        genuiDiscoveryToolName,
		Description: genuiToolSetDescription,
		Tools:       discoverableTools,
	}
	discoveryTool := aitool.CreateDiscoveryTool(createDiscoveryToolRequest)
	aipb.Annotations.ToolSetName.Set(discoveryTool, genuiToolSet)
	genuiComponents.toolSet = &aipb.ToolSet{Name: genuiToolSet, DiscoveryTool: discoveryTool, Tools: discoverableTools}
	return genuiComponents, nil
}

// normalizeArguments rewrites a call's arguments as the component reads them, as server-run tools' are: models emit
// lists and messages as JSON-encoded strings, which clients rendering the call cannot parse. It reports whether they
// changed.
func (c *genuiComponent) normalizeArguments(toolCall *aipb.ToolCall) bool {
	arguments, err := structpb.NewStruct(pbjson.NormalizeArguments(c.descriptor, toolCall.GetArguments().AsMap()))
	if err != nil || proto.Equal(arguments, toolCall.GetArguments()) {
		return false
	}
	toolCall.Arguments = arguments
	return true
}

// build checks that a call's arguments build into the component: one that does not is refused, never rendered nor
// awaited.
func (c *genuiComponent) build(toolCall *aipb.ToolCall) error {
	arguments := pbjson.NormalizeArguments(c.descriptor, toolCall.GetArguments().AsMap())
	if _, err := pbjson.BuildMessage(c.descriptor, arguments); err != nil {
		return status.Errorf(codes.InvalidArgument, "the arguments do not build a %s: %v", c.name.Name(), err).Err()
	}
	return nil
}

// validateInputResponse checks that a result answering an input component's call carries the component's
// InputResponse, and fills its content with the response's canonical JSON if empty: the model reads the content. An
// error result, the call refused, carries none.
func (c *genuiComponents) validateInputResponse(toolName, toolCallID string, toolResult *aipb.ToolResult) error {
	component, ok := c.toolNameToComponent[toolName]
	if !ok || !component.input || toolResult.GetError() != nil {
		return nil
	}
	inputResponse, ok, err := genuipb.Annotations.InputResponse.Get(toolResult)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "reading the input response: %v", err).Err()
	}
	if !ok {
		return status.Errorf(codes.InvalidArgument, "the result answering input component %s must carry the %s annotation", component.name, genuipb.Annotations.InputResponse.Key).Err()
	}
	if err := protovalidate.Validate(inputResponse); err != nil {
		return status.Errorf(codes.InvalidArgument, "validating the input response: %v", err).Err()
	}
	if inputResponse.GetComponentId() != toolCallID {
		return status.Errorf(codes.InvalidArgument, "the input response answers component %q, not tool call %q", inputResponse.GetComponentId(), toolCallID).Err()
	}
	// Each component's answer is its message name suffixed with "Response".
	response := inputResponse.ProtoReflect().WhichOneof(inputResponse.ProtoReflect().Descriptor().Oneofs().ByName("response"))
	if response.Message().FullName() != component.name+"Response" {
		return status.Errorf(codes.InvalidArgument, "a %s does not answer a %s", response.Message().Name(), component.name.Name()).Err()
	}
	if toolResult.GetResult() == nil {
		content, err := pbutil.JSONMarshal(inputResponse)
		if err != nil {
			return status.Errorf(codes.Internal, "marshaling the input response: %v", err).Err()
		}
		toolResult.Result = &aipb.ToolResult_Content{Content: string(content)}
	}
	return nil
}
