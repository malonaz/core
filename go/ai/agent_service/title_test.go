package agent_service

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// titling is what titling an agent did: its title and its chat's, and the title generations requested.
type titling struct {
	agentTitle string
	chatTitle  string
	requests   []titleRequest
}

// titleRequest is a title generation's request, with the labels of the chat it generated in.
type titleRequest struct {
	model           string
	reasoningEffort aipb.ReasoningEffort
	texts           []string
	chatLabels      map[string]string
}

// observeTitling returns what titling an agent did.
func observeTitling(t *testing.T, service *testReplica, name string) titling {
	t.Helper()
	agent := getAgent(t, service, name)
	agentRn, err := agentpb.ParseAgentRn(name)
	require.NoError(t, err)
	observed := titling{agentTitle: agent.Title, chatTitle: service.aiService.chat(agent.Chat).GetTitle()}
	for _, generateMessageRequest := range service.aiService.titleRequestsOf(agentRn.UserRn().String()) {
		var texts []string
		for _, message := range generateMessageRequest.Messages {
			texts = append(texts, messageText(message))
		}
		observed.requests = append(observed.requests, titleRequest{
			model:           generateMessageRequest.Model,
			reasoningEffort: generateMessageRequest.GetConfiguration().GetReasoningEffort(),
			texts:           texts,
			chatLabels:      service.aiService.chat(generateMessageRequest.Parent).GetLabels(),
		})
	}
	return observed
}

// expectedTitleRequest returns the title generation an agent's first message, text, requests.
func expectedTitleRequest(t *testing.T, name, text string) titleRequest {
	t.Helper()
	agentRn, err := agentpb.ParseAgentRn(name)
	require.NoError(t, err)
	return titleRequest{
		model:           testModel,
		reasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
		texts:           []string{titlePrompt + "\n\n" + text},
		chatLabels:      map[string]string{agentpb.Labels.Agent.GetKey(): agentRn.Agent, agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Title},
	}
}

// createUntitledAgent creates an ad-hoc root agent without a title under a fresh user.
func createUntitledAgent(t *testing.T, service *testReplica) *agentpb.Agent {
	t.Helper()
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: newTestUser(t),
		Agent:  &agentpb.Agent{Spec: &agentpb.AgentSpec{Model: testModel}},
	}
	agent, err := service.CreateAgent(context.Background(), createAgentRequest)
	require.NoError(t, err)
	return agent
}

func TestTitle_AnUntitledAgentIsTitledFromItsFirstMessage(t *testing.T) {
	service := newTestService(t)
	agent := createUntitledAgent(t, service)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	service.aiService.scriptTitles(agentRn.UserRn().String(), textGeneration("\"Fix the flaky build\"\n"))
	service.aiService.script(agent.Chat, textGeneration("on it"), textGeneration("done"))

	sendText(t, service, agent.Name, "the build is flaky, fix it")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Eventually(t, func() bool { return service.aiService.chat(agent.Chat).GetTitle() != "" }, waitTimeout, waitTick)
	// Later messages title nothing.
	sendText(t, service, agent.Name, "and the lint")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	require.Equal(t, titling{
		agentTitle: "Fix the flaky build",
		chatTitle:  "Fix the flaky build",
		requests:   []titleRequest{expectedTitleRequest(t, agent.Name, "the build is flaky, fix it")},
	}, observeTitling(t, service, agent.Name))
}

func TestTitle_ATitledAgentKeepsItsTitle(t *testing.T) {
	service := newTestService(t)
	agent := createTestAgent(t, service)
	service.aiService.script(agent.Chat, textGeneration("hello back"))

	sendText(t, service, agent.Name, "hello")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)

	require.Equal(t, titling{agentTitle: "test agent", chatTitle: "test agent"}, observeTitling(t, service, agent.Name))
}

func TestTitle_ARenameDuringTheGenerationWins(t *testing.T) {
	service := newTestService(t)
	agent := createUntitledAgent(t, service)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	generation := textGeneration("Generated title")
	generation.started = make(chan struct{})
	generation.gate = make(chan struct{})
	service.aiService.scriptTitles(agentRn.UserRn().String(), generation)
	toolbox, err := service.newToolbox(service.runCtx, agent)
	require.NoError(t, err)
	titled := make(chan error, 1)
	go func() { titled <- service.titleAgent(service.runCtx, toolbox, agent, "hello") }()
	<-generation.started

	updateAgentRequest := &agentservicepb.UpdateAgentRequest{
		Agent:      &agentpb.Agent{Name: agent.Name, Title: "renamed"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title"}},
	}
	_, err = service.UpdateAgent(ownerContext(t, agent.Name), updateAgentRequest)
	require.NoError(t, err)
	close(generation.gate)
	require.NoError(t, <-titled)

	require.Equal(t, titling{
		agentTitle: "renamed",
		requests:   []titleRequest{expectedTitleRequest(t, agent.Name, "hello")},
	}, observeTitling(t, service, agent.Name))
}

func TestTitle_AFailedGenerationLeavesTheTurnAlone(t *testing.T) {
	service := newTestService(t)
	agent := createUntitledAgent(t, service)
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	require.NoError(t, err)
	service.aiService.scriptTitles(agentRn.UserRn().String(), &fakeGeneration{err: status.Errorf(codes.Unavailable, "the model is down").Err()})
	service.aiService.script(agent.Chat, textGeneration("hello back"))

	sendText(t, service, agent.Name, "hello")
	waitForIdle(t, service, agent.Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Eventually(t, func() bool { return len(service.aiService.titleRequestsOf(agentRn.UserRn().String())) > 0 }, waitTimeout, waitTick)

	require.Equal(t, titling{
		requests: []titleRequest{expectedTitleRequest(t, agent.Name, "hello")},
	}, observeTitling(t, service, agent.Name))
	require.Equal(t, "hello back", lastText(service.aiService.messages(agent.Chat)[2]))
}

func TestCleanTitle(t *testing.T) {
	for _, test := range []struct {
		text  string
		title string
	}{
		{text: "Fix the build", title: "Fix the build"},
		{text: "  \"Fix the build\"\n", title: "Fix the build"},
		{text: "“Fix\nthe   build”", title: "Fix the build"},
		{text: "'", title: ""},
		{text: strings.Repeat("a", titleMaxLength+10), title: strings.Repeat("a", titleMaxLength)},
	} {
		require.Equal(t, test.title, cleanTitle(test.text), test.text)
	}
}
