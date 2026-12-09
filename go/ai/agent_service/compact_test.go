package agent_service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

func TestCompactAgentFastPath(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)

	service.aiService.script(
		agent.Chat,
		textGeneration("First answer."),
		textGeneration("Structured handoff summary."),
		textGeneration("Second answer after compaction."),
	)

	sendText(t, service, agent.Name, "First question")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	compactRequest := &agentservicepb.CompactAgentRequest{
		Name:         agent.Name,
		Instructions: "Keep the deployment notes",
		RequestId:    uuid.MustNewV7().String(),
	}
	compactingAgent, err := service.CompactAgent(ownerContext(t, agent.Name), compactRequest)
	require.NoError(t, err)
	require.Equal(t, agentpb.Agent_STATE_RUNNING, compactingAgent.State)
	require.NotNil(t, compactingAgent.PendingCompaction)

	agent = waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Nil(t, agent.PendingCompaction)

	// Verify the fast-path GenerateMessage request used TOOL_CHOICE_MODE_NONE, REASONING_EFFORT_LOW,
	// superseded labels, and included user focus instructions.
	requests := service.aiService.generateMessageRequests(agent.Chat)
	require.Len(t, requests, 2)
	compactionReq := requests[1]
	require.Equal(t, testModel, compactionReq.Model)
	require.Equal(t, aipb.ToolChoiceMode_TOOL_CHOICE_MODE_NONE, compactionReq.GetConfiguration().GetToolChoice().GetMode())
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_LOW, compactionReq.GetConfiguration().GetReasoningEffort())
	require.Equal(t, map[string]string{aipb.Labels.Superseded.GetKey(): aip.LabelValueTrue}, compactionReq.GetLabels())
	require.Len(t, compactionReq.GetMessages(), 1)
	require.Equal(t, aip.LabelValueTrue, compactionReq.GetMessages()[0].GetLabels()[aipb.Labels.Superseded.GetKey()])
	require.Contains(t, messageText(compactionReq.GetMessages()[0]), "Keep the deployment notes")

	// Verify earlier messages remain in storage and the boundary message is persisted at the end.
	allMessages := service.aiService.messages(agent.Chat)
	var boundary *aipb.Message
	for _, message := range allMessages {
		if aip.HasLabel(message, aipb.Labels.CompactionSummary.GetKey()) {
			boundary = message
		}
	}
	require.NotNil(t, boundary)
	require.Equal(t, aipb.Role_ROLE_USER, boundary.Role)
	require.Equal(t, compactionSummaryHeader+"\n\nStructured handoff summary.", messageText(boundary))

	// Next normal turn should only see [SYSTEM, compaction-summary, new-user-message].
	sendText(t, service, agent.Name, "Follow-up question")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	histories := service.aiService.generateMessageHistories(agent.Chat)
	require.Len(t, histories, 3)
	postCompactionHistory := histories[2]
	require.Len(t, postCompactionHistory, 3)
	require.Equal(t, aipb.Role_ROLE_SYSTEM, postCompactionHistory[0].Role)
	require.True(t, aip.HasLabel(postCompactionHistory[1], aipb.Labels.CompactionSummary.GetKey()))
	require.Equal(t, "Follow-up question", messageText(postCompactionHistory[2]))
}

func TestCompactAgentOverflowFallback(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)

	service.aiService.script(
		agent.Chat,
		textGeneration("Answer with lots of context."),
		&fakeGeneration{err: status.Errorf(codes.InvalidArgument, "prompt is too long: 210000 tokens > 200000 maximum").Err()},
	)
	service.aiService.scriptCompactions(
		agentRn.UserRn().String(),
		textGeneration("Overflow scratch summary."),
	)

	sendText(t, service, agent.Name, "Initial question")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	compactRequest := &agentservicepb.CompactAgentRequest{
		Name:      agent.Name,
		RequestId: uuid.MustNewV7().String(),
	}
	_, err = service.CompactAgent(ownerContext(t, agent.Name), compactRequest)
	require.NoError(t, err)

	agent = waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Nil(t, agent.PendingCompaction)

	compactReqs := service.aiService.compactRequestsOf(agentRn.UserRn().String())
	require.Len(t, compactReqs, 1)
	scratchChat := service.aiService.chat(compactReqs[0].Parent)
	require.Equal(t, map[string]string{
		agentpb.Labels.Agent.GetKey():   agentRn.Agent,
		agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Compact,
	}, scratchChat.GetLabels())
	require.Contains(t, messageText(compactReqs[0].GetMessages()[0]), "Initial question")

	var boundary *aipb.Message
	for _, message := range service.aiService.messages(agent.Chat) {
		if aip.HasLabel(message, aipb.Labels.CompactionSummary.GetKey()) {
			boundary = message
		}
	}
	require.NotNil(t, boundary)
	require.Equal(t, compactionSummaryHeader+"\n\nOverflow scratch summary.", messageText(boundary))
}

func TestCompactAgentNonOverflowErrorDoesNotFallback(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)

	service.aiService.script(
		agent.Chat,
		textGeneration("First answer."),
		&fakeGeneration{err: status.Errorf(codes.Unavailable, "upstream timeout").Err()},
	)

	sendText(t, service, agent.Name, "Hello")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	_, err = service.CompactAgent(ownerContext(t, agent.Name), &agentservicepb.CompactAgentRequest{
		Name:      agent.Name,
		RequestId: uuid.MustNewV7().String(),
	})
	require.NoError(t, err)

	agent = waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_FAILED)
	require.Nil(t, agent.PendingCompaction)
	require.Empty(t, service.aiService.compactRequestsOf(agentRn.UserRn().String()))
}

func TestCompactAgentPreconditionsAndNoOp(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)

	// Brand new agent with no conversation messages: compaction is a clean no-op.
	compactRequest := &agentservicepb.CompactAgentRequest{
		Name:      agent.Name,
		RequestId: uuid.MustNewV7().String(),
	}
	_, err := service.CompactAgent(ownerContext(t, agent.Name), compactRequest)
	require.NoError(t, err)
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Empty(t, service.aiService.generateMessageRequests(agent.Chat))

	// Running agent rejects compaction with FailedPrecondition.
	started := make(chan struct{})
	gate := make(chan struct{})
	service.aiService.script(agent.Chat, &fakeGeneration{
		message: ai.NewAssistantMessage(ai.NewTextBlock("Done.")),
		started: started,
		gate:    gate,
	})
	sendText(t, service, agent.Name, "Working")
	<-started

	_, err = service.CompactAgent(ownerContext(t, agent.Name), &agentservicepb.CompactAgentRequest{Name: agent.Name})
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "got %v", err)

	close(gate)
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	// Deleted agent rejects compaction with NotFound.
	_, err = service.DeleteAgent(ownerContext(t, agent.Name), &agentservicepb.DeleteAgentRequest{Name: agent.Name})
	require.NoError(t, err)
	_, err = service.CompactAgent(ownerContext(t, agent.Name), &agentservicepb.CompactAgentRequest{Name: agent.Name})
	require.True(t, status.HasCode(err, codes.NotFound), "got %v", err)
}

func TestCompactAgentIdempotentAndQueuedMessageDuringCompaction(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)

	started := make(chan struct{})
	gate := make(chan struct{})
	service.aiService.script(
		agent.Chat,
		textGeneration("First answer."),
		&fakeGeneration{
			message: ai.NewAssistantMessage(ai.NewTextBlock("Compacted summary.")),
			started: started,
			gate:    gate,
		},
		textGeneration("Answer to queued message."),
	)

	sendText(t, service, agent.Name, "Hello")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	requestID := uuid.MustNewV7().String()
	_, err := service.CompactAgent(ownerContext(t, agent.Name), &agentservicepb.CompactAgentRequest{
		Name:      agent.Name,
		RequestId: requestID,
	})
	require.NoError(t, err)
	<-started

	// Replaying CompactAgent with the same request_id while running is idempotent.
	replayed, err := service.CompactAgent(ownerContext(t, agent.Name), &agentservicepb.CompactAgentRequest{
		Name:      agent.Name,
		RequestId: requestID,
	})
	require.NoError(t, err)
	require.Equal(t, agentpb.Agent_STATE_RUNNING, replayed.State)

	// Queue a user message while compaction is in flight.
	sendText(t, service, agent.Name, "Queued during compaction")
	close(gate)

	// Agent should finish compaction and immediately proceed to answer the queued message.
	agent = waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Nil(t, agent.PendingCompaction)
	require.Empty(t, agent.QueuedMessages)

	histories := service.aiService.generateMessageHistories(agent.Chat)
	require.Len(t, histories, 3)
	require.Equal(t, "Queued during compaction", messageText(histories[2][len(histories[2])-1]))

	// Replaying CompactAgent with the same request_id after completion is also idempotent (no new generation).
	_, err = service.CompactAgent(ownerContext(t, agent.Name), &agentservicepb.CompactAgentRequest{
		Name:      agent.Name,
		RequestId: requestID,
	})
	require.NoError(t, err)
	require.Len(t, service.aiService.generateMessageRequests(agent.Chat), 3)
}

func TestCompactAgentSkipsParentReportForSubAgent(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)
	parent := createTestAgentWithSpec(t, service, user, &agentpb.AgentSpec{Model: testModel})
	child, err := service.CreateAgent(ownerContext(t, parent.Name), &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title:       "sub-agent",
			ParentAgent: parent.Name,
			Spec:        &agentpb.AgentSpec{Model: testModel},
		},
	})
	require.NoError(t, err)

	service.aiService.script(parent.Chat, textGeneration("Parent received report."))
	service.aiService.script(
		child.Chat,
		textGeneration("Child initial work."),
		textGeneration("Child compacted summary."),
	)

	sendText(t, service, child.Name, "Do task")
	waitForIdle(t, service, child.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	waitForIdle(t, service, parent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	parentMessagesBefore := len(service.aiService.messages(parent.Chat))

	_, err = service.CompactAgent(ownerContext(t, child.Name), &agentservicepb.CompactAgentRequest{
		Name:      child.Name,
		RequestId: uuid.MustNewV7().String(),
	})
	require.NoError(t, err)
	waitForIdle(t, service, child.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	// Parent must not receive any report or wake up from the child's compaction turn.
	require.Len(t, service.aiService.messages(parent.Chat), parentMessagesBefore)
	require.Equal(t, agentpb.Agent_STATE_IDLE, getAgent(t, service, parent.Name).State)
}

func TestIsContextOverflowError(t *testing.T) {
	t.Parallel()

	require.True(t, isContextOverflowError(status.Errorf(codes.InvalidArgument, "prompt is too long: 210000 tokens > 200000 maximum").Err()))
	require.True(t, isContextOverflowError(status.Errorf(codes.Unknown, "response failed: context_length_exceeded: Your input exceeds the context window").Err()))
	require.True(t, isContextOverflowError(status.Errorf(codes.InvalidArgument, "The input token count (1050000) exceeds the maximum number of tokens allowed (1048576).").Err()))
	require.False(t, isContextOverflowError(status.Errorf(codes.Unavailable, "rate limit exceeded").Err()))
	require.False(t, isContextOverflowError(status.Errorf(codes.PermissionDenied, "prompt is too long").Err()))
	require.False(t, isContextOverflowError(nil))
}

func TestShrinkHistoryForCompaction(t *testing.T) {
	t.Parallel()

	longResult := strings.Repeat("a", 5000)
	history := []*aipb.Message{
		ai.NewSystemMessage(ai.NewTextBlock("system instructions")),
		ai.NewUserMessage(ai.NewTextBlock("old user message")),
		ai.NewAssistantMessage(
			ai.NewThoughtBlock("secret thought"),
			ai.NewTextBlock("calling tool"),
			ai.NewToolCallBlock(&aipb.ToolCall{Id: "tc1", Name: "read_file"}),
		),
		ai.NewToolMessage(ai.NewToolResultBlock(ai.NewToolResult("read_file", "tc1", longResult))),
		ai.NewUserMessage(
			ai.NewTextBlock("recent user message"),
			ai.NewImageBlock(ai.NewImageFromData([]byte{1, 2, 3}, "image/png")),
		),
	}

	shrunk := shrinkHistoryForCompaction(history, 10_000)
	require.NotContains(t, shrunk, "system instructions")
	require.NotContains(t, shrunk, "secret thought")
	require.Contains(t, shrunk, "[image omitted]")
	require.Contains(t, shrunk, "... [truncated] ...")
	require.Contains(t, shrunk, "recent user message")

	// Tight budget drops oldest groups while keeping the newest group.
	tight := shrinkHistoryForCompaction(history, 120)
	require.Contains(t, tight, "[Earlier conversation messages omitted")
	require.Contains(t, tight, "recent user message")
	require.NotContains(t, tight, "old user message")
}
