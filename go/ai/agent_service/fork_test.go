package agent_service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

func TestForkAgent_CompactsTranscriptIntoNewRootAgent(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "Debug flaky build",
			Spec:  &agentpb.AgentSpec{Model: testModel, Instructions: "You help debug builds."},
		},
	}
	source, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)

	service.aiService.script(source.Chat, textGeneration("Found the root cause in cache.go:42."))
	sendText(t, service, source.Name, "why is the build flaky?")
	waitForIdle(t, service, source.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	service.aiService.scriptTitles(user, textGeneration("Goal: fix flaky build.\nFinding: race in cache.go:42."))

	forkAgentRequest := &agentservicepb.ForkAgentRequest{
		Name: source.Name,
	}
	forked, err := service.ForkAgent(ownerContext(t, source.Name), forkAgentRequest)
	require.NoError(t, err)

	sourceRn, err := agentpb.ParseAgentRn(source.Name)
	require.NoError(t, err)

	require.NotEqual(t, source.Name, forked.Name)
	require.Empty(t, forked.ParentAgent)
	require.Equal(t, forked.Name, forked.RootAgent)
	require.Equal(t, "Fork of Debug flaky build", forked.Title)
	require.Equal(t, agentpb.Agent_STATE_IDLE, forked.State)
	forkedFrom, ok := agentpb.Annotations.ForkedFrom.Get(forked)
	require.True(t, ok)
	require.Equal(t, source.Name, forkedFrom)

	// Verify compaction request used REASONING_EFFORT_LOW in a scratch chat labelled purpose=fork.
	compactionRequests := service.aiService.titleRequestsOf(user)
	require.Len(t, compactionRequests, 1)
	require.Equal(t, testModel, compactionRequests[0].Model)
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_LOW, compactionRequests[0].GetConfiguration().GetReasoningEffort())
	require.Equal(t, map[string]string{
		agentpb.Labels.Agent.GetKey():   sourceRn.Agent,
		agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Fork,
	}, service.aiService.chat(compactionRequests[0].Parent).GetLabels())
	promptText := messageText(compactionRequests[0].Messages[0])
	require.Contains(t, promptText, "why is the build flaky?")
	require.Contains(t, promptText, "Found the root cause in cache.go:42.")

	// Verify the forked chat is seeded with its own instructions and the compacted handoff.
	forkedMessages := service.aiService.messages(forked.Chat)
	require.Len(t, forkedMessages, 2)
	require.Equal(t, aipb.Role_ROLE_SYSTEM, forkedMessages[0].Role)
	require.Contains(t, messageText(forkedMessages[0]), forked.Name)
	require.Equal(t, aipb.Role_ROLE_USER, forkedMessages[1].Role)
	require.Contains(t, messageText(forkedMessages[1]), "Goal: fix flaky build.")
	msgForkedFrom, ok := agentpb.Annotations.ForkedFrom.Get(forkedMessages[1])
	require.True(t, ok)
	require.Equal(t, source.Name, msgForkedFrom)
}

func TestForkAgent_WithInitialMessageRunsFirstTurn(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "Investigate auth",
			Spec:  &agentpb.AgentSpec{Model: testModel},
		},
	}
	source, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)

	service.aiService.script(source.Chat, textGeneration("Auth tokens expire after 15m."))
	sendText(t, service, source.Name, "how long do tokens last?")
	waitForIdle(t, service, source.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	service.aiService.scriptTitles(user, textGeneration("Tokens expire after 15m."))
	service.aiService.setDefaultGeneration(textGeneration("Yes, refresh tokens last 30d."))

	forkAgentRequest := &agentservicepb.ForkAgentRequest{
		Name:    source.Name,
		Title:   "Refresh token side question",
		Message: ai.NewUserMessage(ai.NewTextBlock("what about refresh tokens?")),
	}
	forked, err := service.ForkAgent(ownerContext(t, source.Name), forkAgentRequest)
	require.NoError(t, err)
	require.Equal(t, "Refresh token side question", forked.Title)

	waitForIdle(t, service, forked.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	forkedMessages := service.aiService.messages(forked.Chat)
	// instructions + fork-context + initial user message + assistant reply
	require.Len(t, forkedMessages, 4)
	require.Contains(t, messageText(forkedMessages[1]), "Tokens expire after 15m.")
	require.Contains(t, messageText(forkedMessages[2]), "what about refresh tokens?")
	require.Equal(t, "Yes, refresh tokens last 30d.", messageText(forkedMessages[3]))
}

func TestForkAgent_UpToMessageAndReplay(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Title: "Session", Spec: &agentpb.AgentSpec{Model: testModel}},
	}
	source, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)

	service.aiService.script(source.Chat, textGeneration("first answer"), textGeneration("second answer"))
	sendText(t, service, source.Name, "first question")
	waitForIdle(t, service, source.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	firstAnswer := service.aiService.messages(source.Chat)[2]

	sendText(t, service, source.Name, "second question")
	waitForIdle(t, service, source.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	// Unknown up_to_message returns NotFound.
	badCutoffRequest := &agentservicepb.ForkAgentRequest{
		Name:        source.Name,
		UpToMessage: source.Chat + "/messages/missing",
	}
	_, err = service.ForkAgent(ownerContext(t, source.Name), badCutoffRequest)
	require.True(t, status.HasCode(err, codes.NotFound), "expected NotFound, got %v", err)

	// Fork up to firstAnswer excludes the second turn.
	service.aiService.scriptTitles(user, textGeneration("Summary of turn 1."))
	requestID := uuid.MustNewV7().String()
	forkAgentRequest := &agentservicepb.ForkAgentRequest{
		Name:        source.Name,
		RequestId:   requestID,
		UpToMessage: firstAnswer.Name,
	}
	forked, err := service.ForkAgent(ownerContext(t, source.Name), forkAgentRequest)
	require.NoError(t, err)

	compactionRequests := service.aiService.titleRequestsOf(user)
	require.Len(t, compactionRequests, 1)
	promptText := messageText(compactionRequests[0].Messages[0])
	require.Contains(t, promptText, "first answer")
	require.NotContains(t, promptText, "second question")

	// Replay with same request_id returns the same agent without another compaction call.
	replayed, err := service.ForkAgent(ownerContext(t, source.Name), forkAgentRequest)
	require.NoError(t, err)
	require.Equal(t, forked.Name, replayed.Name)
	require.Len(t, service.aiService.titleRequestsOf(user), 1)
}

func TestForkAgent_EmptySourceAndModelOverridesAndErrors(t *testing.T) {
	service := newTestService(t)
	user := newTestUser(t)

	// Empty ad-hoc source skips compaction and accepts model/effort overrides.
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	}
	source, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)

	forkAgentRequest := &agentservicepb.ForkAgentRequest{
		Name:            source.Name,
		Model:           "providers/test/models/fast",
		ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
	}
	forked, err := service.ForkAgent(ownerContext(t, source.Name), forkAgentRequest)
	require.NoError(t, err)
	require.Equal(t, "providers/test/models/fast", forked.Spec.Model)
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, forked.Spec.ReasoningEffort)
	require.Empty(t, service.aiService.titleRequestsOf(user))
	require.Len(t, service.aiService.messages(forked.Chat), 1)

	// Compaction failure propagates.
	service.aiService.script(source.Chat, textGeneration("hello"))
	sendText(t, service, source.Name, "hi")
	waitForIdle(t, service, source.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	service.aiService.scriptTitles(user, &fakeGeneration{err: status.Errorf(codes.Unavailable, "model down").Err()})
	_, err = service.ForkAgent(ownerContext(t, source.Name), &agentservicepb.ForkAgentRequest{Name: source.Name})
	require.True(t, status.HasCode(err, codes.Unavailable), "expected Unavailable, got %v", err)

	// Empty summary returns Internal.
	service.aiService.scriptTitles(user, textGeneration("   "))
	_, err = service.ForkAgent(ownerContext(t, source.Name), &agentservicepb.ForkAgentRequest{Name: source.Name})
	require.True(t, status.HasCode(err, codes.Internal), "expected Internal, got %v", err)

	// Non-USER initial message returns InvalidArgument.
	_, err = service.ForkAgent(ownerContext(t, source.Name), &agentservicepb.ForkAgentRequest{
		Name:    source.Name,
		Message: ai.NewAssistantMessage(ai.NewTextBlock("nope")),
	})
	require.True(t, status.HasCode(err, codes.InvalidArgument), "expected InvalidArgument, got %v", err)

	// Deleted source agent returns FailedPrecondition.
	_, err = service.DeleteAgent(ownerContext(t, source.Name), &agentservicepb.DeleteAgentRequest{Name: source.Name})
	require.NoError(t, err)
	_, err = service.ForkAgent(ownerContext(t, source.Name), &agentservicepb.ForkAgentRequest{Name: source.Name})
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "expected FailedPrecondition, got %v", err)
}
