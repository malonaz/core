package agent_service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil/pbjson"
	"github.com/malonaz/core/go/uuid"
)

func TestTurn_InputStartsATurnThatEndsIdle(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	service.aiService.script(agent.Chat, textGeneration("hello back"))

	sendText(t, service, agent.Name, "hello")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	messages := service.aiService.messages(agent.Chat)
	require.Equal(t, []aipb.Role{aipb.Role_ROLE_SYSTEM, aipb.Role_ROLE_USER, aipb.Role_ROLE_ASSISTANT}, roles(messages))
	// The user's message, delivered as sent, stamped with its sender.
	sender, _ := agentpb.Annotations.Sender.Get(messages[1])
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	require.Equal(t, agentRn.UserRn().String(), sender)
	require.Equal(t, []string{"hello"}, deliveredTexts(t, service, agent.Chat, messages[1].Name))
	require.Empty(t, getAgent(t, service, agent.Name).QueuedMessages)
}

func TestTurn_TheSystemMessageNamesTheAgentAndItsUser(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)
	agent := createTestAgentWithSpec(t, service, user, &agentpb.AgentSpec{Instructions: "Be helpful.", Model: testModel})
	bare := createTestAgentWithSpec(t, service, user, &agentpb.AgentSpec{Model: testModel})
	service.aiService.setDefaultGeneration(textGeneration("hi"))

	for _, testAgent := range []*agentpb.Agent{agent, bare} {
		sendText(t, service, testAgent.Name, "hello")
		waitForIdle(t, service, testAgent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	}

	preamble := func(agent *agentpb.Agent) string {
		return "You are the agent " + agent.Name + ", of the user " + user + ": use their names, never a wildcard (-), " +
			"where a request names a resource of yours or your user's.\n\n" +
			"You keep no memory between conversations: a later one sees only its instructions and what its tools can read. " +
			"When your user corrects you or asks how you will avoid a mistake, don't promise to do better next time, as a " +
			"later conversation won't know. If you are working on a repository's code, put the lesson where a later agent " +
			"will read it: the repository's docs for agents, in a pull request. Otherwise, suggest the wording your user " +
			"could add to your instructions."
	}
	require.Equal(t, preamble(agent)+"\n\nBe helpful.", service.aiService.messages(agent.Chat)[0].GetBlocks()[0].GetText())
	require.Equal(t, preamble(bare), service.aiService.messages(bare.Chat)[0].GetBlocks()[0].GetText())
}

func TestTurn_AMessageQueuedDuringAFailedTurnRunsTheNextTurn(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	failedGeneration := &fakeGeneration{err: status.Errorf(codes.Unavailable, "the model is down").Err(), started: make(chan struct{}), gate: make(chan struct{})}
	service.aiService.script(agent.Chat, failedGeneration, textGeneration("read both"))
	sendText(t, service, agent.Name, "first")
	<-failedGeneration.started

	sendText(t, service, agent.Name, "second")
	close(failedGeneration.gate)

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Len(t, deliveredMessages(t, service, agent.Name), 2)
	require.Len(t, service.aiService.generateMessageRequests(agent.Chat), 2)
}

func TestTurn_AReplayedMessageIsDeliveredOnce(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	service.aiService.setDefaultGeneration(textGeneration("noted"))
	messageAgentRequest := &agentservicepb.MessageAgentRequest{
		Name:      agent.Name,
		Message:   ai.NewUserMessage(ai.NewTextBlock("hello")),
		RequestId: uuid.MustNewV7().String(),
	}
	_, err := service.MessageAgent(ownerContext(t, agent.Name), messageAgentRequest)
	require.NoError(t, err)
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	replayedAgent, err := service.MessageAgent(ownerContext(t, agent.Name), messageAgentRequest)

	require.NoError(t, err)
	require.Equal(t, agentpb.Agent_STATE_IDLE, replayedAgent.State)
	require.Empty(t, replayedAgent.QueuedMessages)
	require.Len(t, deliveredMessages(t, service, agent.Name), 1)
	require.Len(t, service.aiService.generateMessageRequests(agent.Chat), 1)
}

func TestTurn_CallsPastTheToolRoundsAreRefused(t *testing.T) {
	healthServer, endpoint := newTestToolTarget(t)
	service := newTestReplica(t, newFakeAiService(), func(opts *Opts) {
		opts.ToolTargets = map[string]string{healthService: endpoint}
		opts.MaxToolRounds = 1
	})
	agent := createTestAgent(t, service, healthCheckGrant)
	service.aiService.script(agent.Chat,
		toolCallGeneration(newToolCall("call-1", healthCheckTool, map[string]any{"service": "a"})),
		toolCallGeneration(newToolCall("call-2", healthCheckTool, map[string]any{"service": "b"})),
		textGeneration("answered"),
	)

	sendText(t, service, agent.Name, "go")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, []string{"a"}, healthServer.checkedServices())
	refusal := toolResults(service.aiService.messages(agent.Chat))["call-2"].GetError()
	require.Equal(t, int32(codes.ResourceExhausted), refusal.GetCode())
	require.Contains(t, refusal.GetMessage(), "Answer now without calling tools")
}

func TestTurn_DeliveryNamesAMissingSenderAgent(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	service.aiService.script(agent.Chat, textGeneration("noted"))
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	missingAgent := agentRn.UserRn().AgentRn("missing").String()
	_, err = service.messageAgent(context.Background(), agent.Name, ai.NewUserMessage(ai.NewTextBlock("hello")), requester{principal: missingAgent}, uuid.MustNewV7().String(), false)
	require.NoError(t, err)

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	deliveredMessage := deliveredMessages(t, service, agent.Name)[0]
	require.Equal(t, []string{"[Message from agent " + missingAgent + "]", "hello"}, deliveredTexts(t, service, agent.Chat, deliveredMessage.Name))
}

// partialToolCallBlock returns a block streaming a partial tool call with the given arguments.
func partialToolCallBlock(id string, arguments map[string]any) *aipb.Block {
	toolCall := newToolCall(id, "tool", arguments)
	toolCall.Partial = true
	return &aipb.Block{Content: &aipb.Block_PartialToolCall{PartialToolCall: toolCall}}
}

func TestToolCallAnnouncer_WaitsForTheWholeTitle(t *testing.T) {
	for _, test := range []struct {
		name   string
		blocks []*aipb.Block
		// The index of the block completing the title.
		completeIndex int
	}{
		{
			name: "title first",
			blocks: []*aipb.Block{
				partialToolCallBlock("call-1", map[string]any{"tool_call_title": "Run"}),
				partialToolCallBlock("call-1", map[string]any{"tool_call_title": "Run the tests"}),
				partialToolCallBlock("call-1", map[string]any{"tool_call_title": "Run the tests", "command": "plz"}),
				partialToolCallBlock("call-1", map[string]any{"tool_call_title": "Run the tests", "command": "plz test"}),
			},
			completeIndex: 2,
		},
		{
			name: "title after another argument",
			blocks: []*aipb.Block{
				partialToolCallBlock("call-1", map[string]any{"command": "plz"}),
				partialToolCallBlock("call-1", map[string]any{"command": "plz test"}),
				partialToolCallBlock("call-1", map[string]any{"command": "plz test", "tool_call_title": "Run"}),
				partialToolCallBlock("call-1", map[string]any{"command": "plz test", "tool_call_title": "Run the tests"}),
				partialToolCallBlock("call-1", map[string]any{"command": "plz test", "tool_call_title": "Run the tests", "working_directory": "/"}),
			},
			completeIndex: 4,
		},
		{
			name: "title last, completed by the whole call",
			blocks: []*aipb.Block{
				partialToolCallBlock("call-1", map[string]any{"command": "plz test"}),
				partialToolCallBlock("call-1", map[string]any{"command": "plz test", "tool_call_title": "Run"}),
				ai.NewToolCallBlock(newToolCall("call-1", "tool", map[string]any{"command": "plz test", "tool_call_title": "Run the tests"})),
			},
			completeIndex: 2,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			announcer := newToolCallAnnouncer()
			for i, block := range test.blocks {
				toolCall := announcer.complete(block)
				if i != test.completeIndex {
					require.Nil(t, toolCall, "block %d", i)
					continue
				}
				require.NotNil(t, toolCall, "block %d", i)
				title, _ := pbjson.GetTitle(toolCall.GetArguments().AsMap())
				require.Equal(t, "Run the tests", title)
			}
		})
	}
}

func TestTurn_MessagesArriveBetweenToolRounds(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	toolCallGeneration := toolCallGeneration(newToolCall("call-1", listAgentsToolName, map[string]any{"tool_call_title": "List"}))
	toolCallGeneration.started = make(chan struct{})
	toolCallGeneration.gate = make(chan struct{})
	service.aiService.script(agent.Chat, toolCallGeneration, textGeneration("both read"))
	sendText(t, service, agent.Name, "first")
	<-toolCallGeneration.started

	// Queued while the first generation runs: hidden from it, delivered after its tool round.
	sendText(t, service, agent.Name, "second")
	close(toolCallGeneration.gate)

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	histories := service.aiService.generateMessageHistories(agent.Chat)
	require.Len(t, histories, 2)
	require.Equal(t, []aipb.Role{aipb.Role_ROLE_SYSTEM, aipb.Role_ROLE_USER}, roles(histories[0]))
	require.Equal(t, []aipb.Role{aipb.Role_ROLE_SYSTEM, aipb.Role_ROLE_USER, aipb.Role_ROLE_ASSISTANT, aipb.Role_ROLE_TOOL, aipb.Role_ROLE_USER}, roles(histories[1]))
	require.Equal(t, "second", histories[1][4].GetBlocks()[0].GetText())
}

func TestTurn_PromptCacheTTL(t *testing.T) {
	service := newTestService(t)
	service.aiService.setDefaultGeneration(textGeneration("done"))

	rootAgent := createTestAgent(t, service)
	sendText(t, service, rootAgent.Name, "hello")
	waitForIdle(t, service, rootAgent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	rootRequests := service.aiService.generateMessageRequests(rootAgent.Chat)
	require.Len(t, rootRequests, 1)
	require.Equal(t, time.Hour, rootRequests[0].GetConfiguration().GetPromptCacheTtl().AsDuration())

	rootAgentRn, err := agentpb.ParseAgentRn(rootAgent.Name)
	require.NoError(t, err)
	createSubAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: rootAgentRn.UserRn().String(),
		Agent: &agentpb.Agent{
			ParentAgent: rootAgent.Name,
			Spec:        &agentpb.AgentSpec{Model: testModel},
		},
	}
	subAgent, err := service.CreateAgent(context.Background(), createSubAgentRequest)
	require.NoError(t, err)
	sendText(t, service, subAgent.Name, "subtask")
	waitForIdle(t, service, subAgent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	subRequests := service.aiService.generateMessageRequests(subAgent.Chat)
	require.Len(t, subRequests, 1)
	require.Equal(t, 5*time.Minute, subRequests[0].GetConfiguration().GetPromptCacheTtl().AsDuration())
}

func TestTurn_RetriesUnfinishedToolCallWithoutPartialToolCalls(t *testing.T) {
	unfinishedErr := func(finishReason string) error {
		return status.Errorf(codes.Unavailable, "stream ended before tool call was complete (finish reason %q)", finishReason).
			WithErrorInfo(ai.ErrorInfoReasonToolCallUnfinished, "google-vertex", map[string]string{
				"model":         testModel,
				"tool_name":     "create_agents",
				"finish_reason": finishReason,
			}).Err()
	}

	t.Run("malformed function call retries once without partial tool calls and resets stream", func(t *testing.T) {
		service := newTestService(t)
		agent := createTestAgent(t, service)
		gate := make(chan struct{})
		service.aiService.script(
			agent.Chat,
			&fakeGeneration{
				deltas: []*aipb.Block{ai.NewTextBlock("partial")},
				err:    unfinishedErr("MALFORMED_FUNCTION_CALL"),
				gate:   gate,
			},
			textGeneration("recovered"),
		)

		streamAgentRequest := &agentservicepb.StreamAgentRequest{Name: agent.Name, IncludeTranscript: true}
		stream := openTestStream(t, service, streamAgentRequest)
		require.Equal(t, agentpb.Agent_STATE_IDLE, stream.next(t).GetSnapshot().GetState())

		sendText(t, service, agent.Name, "go")
		close(gate)

		responses := stream.until(t, isIdleSnapshot(agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED))
		resetIndex, messageIndex := -1, -1
		for i, response := range responses {
			if response.GetGenerationReset() != nil && resetIndex == -1 {
				resetIndex = i
			}
			if response.GetMessage().GetRole() == aipb.Role_ROLE_ASSISTANT {
				messageIndex = i
			}
		}
		require.NotEqual(t, -1, resetIndex)
		require.Greater(t, messageIndex, resetIndex)
		require.Equal(t, "recovered", responses[messageIndex].GetMessage().GetBlocks()[0].GetText())

		requests := service.aiService.generateMessageRequests(agent.Chat)
		require.Len(t, requests, 2)
		require.True(t, requests[0].GetConfiguration().GetStreamPartialToolCalls())
		require.False(t, requests[1].GetConfiguration().GetStreamPartialToolCalls())
	})

	t.Run("malformed response retries once without partial tool calls", func(t *testing.T) {
		service := newTestService(t)
		agent := createTestAgent(t, service)
		service.aiService.script(
			agent.Chat,
			&fakeGeneration{err: unfinishedErr("MALFORMED_RESPONSE")},
			textGeneration("recovered"),
		)

		sendText(t, service, agent.Name, "go")
		waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

		requests := service.aiService.generateMessageRequests(agent.Chat)
		require.Len(t, requests, 2)
		require.True(t, requests[0].GetConfiguration().GetStreamPartialToolCalls())
		require.False(t, requests[1].GetConfiguration().GetStreamPartialToolCalls())
	})

	t.Run("cut stream retries once without partial tool calls", func(t *testing.T) {
		service := newTestService(t)
		agent := createTestAgent(t, service)
		service.aiService.script(
			agent.Chat,
			&fakeGeneration{err: unfinishedErr("")},
			textGeneration("recovered"),
		)

		sendText(t, service, agent.Name, "go")
		waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

		requests := service.aiService.generateMessageRequests(agent.Chat)
		require.Len(t, requests, 2)
		require.True(t, requests[0].GetConfiguration().GetStreamPartialToolCalls())
		require.False(t, requests[1].GetConfiguration().GetStreamPartialToolCalls())
	})

	t.Run("retry failure fails the turn without looping", func(t *testing.T) {
		service := newTestService(t)
		agent := createTestAgent(t, service)
		service.aiService.script(
			agent.Chat,
			&fakeGeneration{err: unfinishedErr("MALFORMED_FUNCTION_CALL")},
			&fakeGeneration{err: status.Errorf(codes.Unavailable, "still unavailable").Err()},
		)

		sendText(t, service, agent.Name, "go")
		ended := waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_FAILED)
		require.Contains(t, ended.GetLatestTurn().GetError().GetMessage(), "still unavailable")

		requests := service.aiService.generateMessageRequests(agent.Chat)
		require.Len(t, requests, 2)
		require.True(t, requests[0].GetConfiguration().GetStreamPartialToolCalls())
		require.False(t, requests[1].GetConfiguration().GetStreamPartialToolCalls())
	})

	t.Run("max tokens is not retried", func(t *testing.T) {
		service := newTestService(t)
		agent := createTestAgent(t, service)
		service.aiService.script(
			agent.Chat,
			&fakeGeneration{err: unfinishedErr("MAX_TOKENS")},
			textGeneration("should not run"),
		)

		sendText(t, service, agent.Name, "go")
		waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_FAILED)

		requests := service.aiService.generateMessageRequests(agent.Chat)
		require.Len(t, requests, 1)
		require.True(t, requests[0].GetConfiguration().GetStreamPartialToolCalls())
	})
}

func TestTurn_NulBytesAreStrippedFromMessages(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	service.aiService.script(agent.Chat, textGeneration("hello back"))

	// A required field holding only NUL bytes is refused once they are stripped.
	toolResultMessage := ai.NewUserMessage(ai.NewToolResultBlock(ai.NewToolResult("\x00", "call-1", "output")))
	messageAgentRequest := &agentservicepb.MessageAgentRequest{Name: agent.Name, Message: toolResultMessage}
	_, err := service.MessageAgent(ownerContext(t, agent.Name), messageAgentRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "error: %v", err)

	sendText(t, service, agent.Name, "hel\x00lo")

	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	messages := deliveredMessages(t, service, agent.Name)
	require.Len(t, messages, 1)
	require.Equal(t, []string{"hello"}, deliveredTexts(t, service, agent.Chat, messages[0].Name))
}
