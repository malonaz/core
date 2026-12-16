package agent_service

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	workspacegatewayservicepb "github.com/malonaz/core/genproto/workspace/workspace_gateway_service/v1"
	"github.com/malonaz/core/go/certs"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/health"
)

const (
	workspaceService = "malonaz.workspace.workspace_gateway_service.v1.WorkspaceGatewayService"
	// workspaceDescriptorSet is the descriptor set the workspace gateway serves reflection from, comments included.
	workspaceDescriptorSet = "cmd/workspace-gateway/descriptor_set.bin"
)

// newTestWorkspaceTarget serves the WorkspaceGatewayService as the workspace gateway does, reflection from its descriptor set,
// and returns its endpoint.
func newTestWorkspaceTarget(t *testing.T) string {
	t.Helper()
	descriptorSet, err := os.ReadFile(workspaceDescriptorSet)
	require.NoError(t, err)
	socketDirectory, err := os.MkdirTemp("", "workspace")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(socketDirectory) })
	serverOpts := &grpc.ServerOpts{
		Health:              &health.GRPCOpts{Interval: time.Second, Timeout: time.Second, Startup: time.Second},
		DisableTLS:          true,
		EnableReflection:    true,
		GracefulStopTimeout: 1,
		SocketPath:          filepath.Join(socketDirectory, "grpc.sock"),
	}
	server, err := grpc.NewServer(serverOpts, &certs.Opts{}, nil, "workspace", grpc.ServerOptions{FileDescriptorSet: descriptorSet}, func(server *grpc.Server) {
		workspacegatewayservicepb.RegisterWorkspaceGatewayServiceServer(server.Raw, workspacegatewayservicepb.UnimplementedWorkspaceGatewayServiceServer{})
	})
	require.NoError(t, err)
	go server.Serve(context.Background())
	t.Cleanup(func() { server.Stop() })
	return "unix:" + serverOpts.SocketPath
}

func TestToolCatalogue_SetsListedByNameEachCarryingItsError(t *testing.T) {
	_, healthEndpoint := newTestToolTarget(t)
	const unreachable = "test.Unreachable"
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.MaxConcurrentTurns = 0
		opts.ToolTargets = map[string]string{
			healthService:    healthEndpoint,
			workspaceService: newTestWorkspaceTarget(t),
			unreachable:      "unix:" + filepath.Join(t.TempDir(), "absent.sock"),
		}
	})

	listToolSetsRequest := &agentservicepb.ListToolSetsRequest{}
	response, err := service.ListToolSets(context.Background(), listToolSetsRequest)
	require.NoError(t, err)
	require.Equal(t, []string{"toolSets/genui", healthToolSet, "toolSets/" + workspaceService, "toolSets/" + unreachable}, toolSetNames(response.ToolSets))
	// Comments travel with the reflection a descriptor set built with its source info serves.
	require.Contains(t, response.ToolSets[2].Description, "This API runs bash commands in a workspace")
	// An unreachable target is its set's error, not the list's.
	require.Nil(t, response.ToolSets[1].Error)
	require.Equal(t, int32(codes.Unavailable), response.ToolSets[3].Error.GetCode())

	listToolSetsRequest2 := &agentservicepb.ListToolSetsRequest{PageSize: 3}
	firstPage, err := service.ListToolSets(context.Background(), listToolSetsRequest2)
	require.NoError(t, err)
	listToolSetsRequest3 := &agentservicepb.ListToolSetsRequest{PageSize: 3, PageToken: firstPage.NextPageToken}
	secondPage, err := service.ListToolSets(context.Background(), listToolSetsRequest3)
	require.NoError(t, err)
	require.Equal(t, toolSetNames(response.ToolSets), append(toolSetNames(firstPage.ToolSets), toolSetNames(secondPage.ToolSets)...))
	require.Empty(t, secondPage.NextPageToken)

	getToolSetRequest := &agentservicepb.GetToolSetRequest{Name: "toolSets/" + unreachable}
	toolSet, err := service.GetToolSet(context.Background(), getToolSetRequest)
	require.NoError(t, err)
	require.Equal(t, int32(codes.Unavailable), toolSet.Error.GetCode())
	getToolSetRequest2 := &agentservicepb.GetToolSetRequest{Name: "toolSets/no.such.Service"}
	_, err = service.GetToolSet(context.Background(), getToolSetRequest2)
	require.True(t, status.HasCode(err, codes.NotFound), "%v", err)
}

func TestToolCatalogue_ToolsListedByNameWithTheirFacts(t *testing.T) {
	_, healthEndpoint := newTestToolTarget(t)
	const unreachable = "test.Unreachable"
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.MaxConcurrentTurns = 0
		opts.ToolTargets = map[string]string{
			healthService:    healthEndpoint,
			workspaceService: newTestWorkspaceTarget(t),
			unreachable:      "unix:" + filepath.Join(t.TempDir(), "absent.sock"),
		}
	})

	// Streaming methods are no tools: Watch is absent.
	listToolsRequest := &agentservicepb.ListToolsRequest{Parent: healthToolSet}
	response, err := service.ListTools(context.Background(), listToolsRequest)
	require.NoError(t, err)
	require.Equal(t, []string{healthCheckGrant, healthToolSet + "/tools/List"}, toolNames(response.Tools))

	listToolsRequest2 := &agentservicepb.ListToolsRequest{Parent: "toolSets/" + workspaceService}
	response, err = service.ListTools(context.Background(), listToolsRequest2)
	require.NoError(t, err)
	nameToTool := map[string]*agentpb.Tool{}
	for _, tool := range response.Tools {
		nameToTool[tool.Name] = tool
	}
	exec := nameToTool["toolSets/"+workspaceService+"/tools/Exec"]
	require.Contains(t, exec.Description, "Run a bash command in a fresh shell in the workspace")
	require.False(t, exec.ReadOnly)
	require.False(t, exec.ResolvedByClient)

	// Across sets, an unreadable one is left out; on its own, it fails.
	listToolsRequest3 := &agentservicepb.ListToolsRequest{Parent: "toolSets/-", PageSize: 1000}
	response, err = service.ListTools(context.Background(), listToolsRequest3)
	require.NoError(t, err)
	names := toolNames(response.Tools)
	require.True(t, slices.IsSorted(names))
	require.Contains(t, names, healthCheckGrant)
	require.Contains(t, names, "toolSets/genui/tools/Choice")
	listToolsRequest4 := &agentservicepb.ListToolsRequest{Parent: "toolSets/" + unreachable}
	_, err = service.ListTools(context.Background(), listToolsRequest4)
	require.True(t, status.HasCode(err, codes.Unavailable), "%v", err)

	// Genui components change nothing; input components await a client's result.
	getToolRequest := &agentservicepb.GetToolRequest{Name: "toolSets/genui/tools/Choice"}
	choice, err := service.GetTool(context.Background(), getToolRequest)
	require.NoError(t, err)
	require.True(t, choice.ReadOnly)
	require.True(t, choice.ResolvedByClient)
	getToolRequest2 := &agentservicepb.GetToolRequest{Name: "toolSets/genui/tools/Table"}
	table, err := service.GetTool(context.Background(), getToolRequest2)
	require.NoError(t, err)
	require.False(t, table.ResolvedByClient)
	getToolRequest3 := &agentservicepb.GetToolRequest{Name: healthToolSet + "/tools/Watch"}
	_, err = service.GetTool(context.Background(), getToolRequest3)
	require.True(t, status.HasCode(err, codes.NotFound), "%v", err)
}

func TestToolCatalogue_SpecsGrantWhatItLists(t *testing.T) {
	service := newTestService(t)
	for _, grant := range []*agentpb.AgentSpec_ToolGrant{
		toolGrant("toolSets/genui/tools/NoSuchComponent"),
		{Grant: &agentpb.AgentSpec_ToolGrant_ToolSet{ToolSet: "toolSets/genui"}, Approval: agentpb.AgentSpec_ToolGrant_APPROVAL_REQUIRED},
		toolGrant("toolSets/no.such.Service"),
	} {
		err := service.validateTools(&agentpb.AgentSpec{Model: testModel, Tools: []*agentpb.AgentSpec_ToolGrant{grant}})
		require.True(t, status.HasCode(err, codes.InvalidArgument), "%v: %v", grant, err)
	}
	require.NoError(t, service.validateTools(&agentpb.AgentSpec{Model: testModel, Tools: []*agentpb.AgentSpec_ToolGrant{toolGrant("toolSets/genui")}}))
	// A tool or set is granted at most once.
	twice := &agentpb.AgentSpec{Model: testModel, Tools: []*agentpb.AgentSpec_ToolGrant{toolGrant("toolSets/genui"), toolGrant("toolSets/genui")}}
	validationError := &protovalidate.ValidationError{}
	require.ErrorAs(t, protovalidate.Validate(twice), &validationError)
	require.Equal(t, "agent_spec.unique_tools", validationError.Violations[0].Proto.GetRuleId())
}

// toolSetNames returns the names of tool sets, in order.
func toolSetNames(toolSets []*agentpb.ToolSet) []string {
	names := make([]string, 0, len(toolSets))
	for _, toolSet := range toolSets {
		names = append(names, toolSet.Name)
	}
	return names
}

// toolNames returns the names of tools, in order.
func toolNames(tools []*agentpb.Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}
