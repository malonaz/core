package tool

import (
	"strings"

	"google.golang.org/protobuf/proto"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
)

const (
	directDiscoveryInstruction      = "After discovering tools, call them directly by name using their discovered schemas."
	executeToolDiscoveryInstruction = "After discovering tools, call them through `execute_tool` with their name and arguments matching their discovered schemas."
)

type CreateDiscoveryToolRequest struct {
	Name        string
	Description string
	Tools       []*aipb.Tool
}

func CreateDiscoveryTool(request *CreateDiscoveryToolRequest) *aipb.Tool {
	toolNames := make([]string, 0, len(request.Tools))
	for _, tool := range request.Tools {
		toolNames = append(toolNames, tool.Name)
	}

	var description strings.Builder
	if request.Description != "" {
		description.WriteString(request.Description)
		description.WriteString("\n\n")
	}
	description.WriteString(directDiscoveryInstruction + " Discover the following tools:")
	for _, tool := range request.Tools {
		description.WriteString("\n- " + tool.Name)
		if tool.Description != "" {
			firstLine := strings.SplitN(tool.Description, "\n", 2)[0]
			description.WriteString(": " + firstLine)
		}
	}

	return &aipb.Tool{
		Name:        request.Name,
		Description: description.String(),
		JsonSchema: &jsonpb.Schema{
			Type: "object",
			Properties: map[string]*jsonpb.Schema{
				"tools": {
					Type:        "array",
					Description: "Tool names to discover",
					Items:       &jsonpb.Schema{Type: "string", Enum: toolNames},
				},
			},
			Required: []string{"tools"},
		},
		Annotations: map[string]string{
			aipb.Annotations.ToolType.Key:     ToolTypeDiscovery,
			aipb.Annotations.NoSideEffect.Key: "true",
		},
	}
}

// RewriteDiscoveryToolForExecuteTool clones discoveryTool and replaces the
// direct-call instruction with one directing the model to invoke discovered
// tools via execute_tool (for providers with TttModelConfig.strict_tool_names).
func RewriteDiscoveryToolForExecuteTool(discoveryTool *aipb.Tool) *aipb.Tool {
	if discoveryTool == nil {
		return nil
	}
	updated := proto.CloneOf(discoveryTool)
	updated.Description = strings.Replace(
		updated.GetDescription(),
		directDiscoveryInstruction,
		executeToolDiscoveryInstruction,
		1,
	)
	return updated
}
