package agent_service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	routingFastModel     = "providers/google-vertex/models/gemini-4-hydrogen"
	routingNeonModel     = "providers/google-vertex/models/gemini-4-neon"
	routingBalancedModel = "providers/anthropic/models/claude-fable-5.2"
	routingDeepModel     = "providers/anthropic/models/claude-opus-5.5"
	routingDeepBackup    = "providers/openai/models/gpt-6.3-astra"
	routingDecisionModel = "providers/google/models/gemini-decision-1"
)

func writeRoutingConfigFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "model_routing.jsonnet")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func defaultRoutingConfigJSON() string {
	return `{
		decision_model: "` + routingDecisionModel + `",
		decision_timeout: "5s",
		policies: {
			default: {
				downgrade_confidence_threshold: 0.80,
				levels: [
					{
						id: "quick",
						description: "Simple factual lookup, status check, short explanation, or quick one-step question.",
						candidates: [
							{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
							{ model: "` + routingBalancedModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
						],
					},
					{
						id: "standard",
						description: "Straightforward small-scope edit, formatting, simple query, draft, or clear small fix.",
						candidates: [
							{ model: "` + routingBalancedModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
							{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
						],
					},
					{
						id: "complex",
						description: "Multi-step implementation, debugging, architecture, ambiguous problem, or deep analysis.",
						candidates: [
							{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
							{ model: "` + routingDeepBackup + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
							{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
						],
					},
				],
			},
			quality: {
				downgrade_confidence_threshold: 0.90,
				high_stakes_threshold: 0.50,
				levels: [
					{
						id: "quick",
						description: "Simple factual lookup or status check.",
						candidates: [
							{ model: "` + routingNeonModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
							{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
						],
					},
					{
						id: "standard",
						description: "Routine small edit or straightforward task.",
						candidates: [
							{ model: "` + routingNeonModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
							{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
						],
					},
					{
						id: "complex",
						description: "Complex engineering, debugging, or architecture.",
						candidates: [
							{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
							{ model: "` + routingDeepBackup + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
						],
					},
				],
			},
			cost: {
				downgrade_confidence_threshold: 0.55,
				high_stakes_threshold: 0.50,
				levels: [
					{
						id: "quick",
						description: "Simple lookup or short answer.",
						candidates: [
							{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
						],
					},
					{
						id: "standard",
						description: "Routine task or small edit.",
						candidates: [
							{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
							{ model: "` + routingBalancedModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
						],
					},
					{
						id: "complex",
						description: "Complex engineering or architecture.",
						candidates: [
							{ model: "` + routingBalancedModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
							{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
						],
					},
				],
			},
		},
	}`
}

func scriptedRoutingAnswers(tierIDToProbability map[string]float64, highStakesProb float64) []*aipb.Answer {
	var topOption string
	var topProb float64
	for option, prob := range tierIDToProbability {
		if prob >= topProb {
			topOption = option
			topProb = prob
		}
	}
	return []*aipb.Answer{
		{
			QuestionId: "level",
			Kind: &aipb.Answer_Choice{
				Choice: &aipb.ChoiceAnswer{
					Option:        topOption,
					Probabilities: tierIDToProbability,
				},
			},
		},
		{
			QuestionId: "high_stakes",
			Kind: &aipb.Answer_Boolean{
				Boolean: &aipb.BooleanAnswer{
					Probability: highStakesProb,
				},
			},
		},
	}
}

func TestAutoModelRouting_ConfigValidation(t *testing.T) {
	t.Run("rejects duplicate level ids within policy", func(t *testing.T) {
		configuration := &agentpb.ModelRoutingConfiguration{
			DecisionModel: routingDecisionModel,
			Policies: map[string]*agentpb.ModelRoutingPolicy{
				"dup": {
					Levels: []*agentpb.ModelRoutingLevel{
						{Id: "fast", Description: "A", Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingFastModel}}},
						{Id: "fast", Description: "B", Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingDeepModel}}},
					},
				},
			},
		}
		require.Error(t, protovalidate.Validate(configuration))
	})

	t.Run("rejects policy with no levels", func(t *testing.T) {
		configuration := &agentpb.ModelRoutingConfiguration{
			DecisionModel: routingDecisionModel,
			Policies: map[string]*agentpb.ModelRoutingPolicy{
				"empty": {},
			},
		}
		require.Error(t, protovalidate.Validate(configuration))
	})
}

func TestAutoModelRouting_CreateValidation(t *testing.T) {
	ctx := context.Background()

	t.Run("refused when routing is not configured", func(t *testing.T) {
		service := newTestService(t)
		user := newTestUser(t)
		createAgentRequest := &agentservicepb.CreateAgentRequest{
			Parent: user,
			Agent: &agentpb.Agent{
				Spec: &agentpb.AgentSpec{Model: ai.AutoModel("default")},
			},
		}
		_, err := service.CreateAgent(ctx, createAgentRequest)
		require.True(t, status.HasCode(err, codes.FailedPrecondition), "got: %v", err)
	})

	t.Run("refused when definition fixes concrete model", func(t *testing.T) {
		configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
		service := newTestReplica(t, newFakeAiService(), func(opts *Opts) { opts.ModelRouting = configPath })
		user := newTestUser(t)
		userRn, err := agentpb.ParseUserRn(user)
		require.NoError(t, err)
		createDefinitionRequest := &agentservicepb.CreateDefinitionRequest{
			Parent: userRn.OrganizationRn().String(),
			Definition: &agentpb.Definition{
				Title: "Fixed",
				Spec:  &agentpb.AgentSpec{Model: routingFastModel},
			},
		}
		definition, err := service.CreateDefinition(ctx, createDefinitionRequest)
		require.NoError(t, err)

		createAgentRequest := &agentservicepb.CreateAgentRequest{
			Parent: user,
			Agent: &agentpb.Agent{
				Definition: definition.GetName(),
				Spec:       &agentpb.AgentSpec{Model: ai.AutoModel("default")},
			},
		}
		_, err = service.CreateAgent(ctx, createAgentRequest)
		require.True(t, status.HasCode(err, codes.FailedPrecondition), "got: %v", err)
	})

	t.Run("refused when auto policy does not exist", func(t *testing.T) {
		configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
		service := newTestReplica(t, newFakeAiService(), func(opts *Opts) { opts.ModelRouting = configPath })
		user := newTestUser(t)
		createAgentRequest := &agentservicepb.CreateAgentRequest{
			Parent: user,
			Agent: &agentpb.Agent{
				Spec: &agentpb.AgentSpec{Model: ai.AutoModel("unknown")},
			},
		}
		_, err := service.CreateAgent(ctx, createAgentRequest)
		require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)
	})
}

func TestAutoModelRouting_TiersAndBiases(t *testing.T) {
	testCases := []struct {
		name           string
		pinnedEffort   aipb.ReasoningEffort
		answers        []*aipb.Answer
		expectedRoute  *agentpb.ModelSelection
		expectedModel  string
		expectedEffort aipb.ReasoningEffort
	}{
		{
			name:    "quick tier on high-confidence lookup",
			answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.92, "standard": 0.06, "complex": 0.02}, 0.05),
			expectedRoute: &agentpb.ModelSelection{
				Policy:          "default",
				Level:           "quick",
				Model:           routingFastModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
				Reason:          "Matched quick level (92% confidence)",
			},
			expectedModel:  routingFastModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
		},
		{
			name:    "standard tier on cumulative confidence",
			answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.15, "standard": 0.72, "complex": 0.13}, 0.08),
			expectedRoute: &agentpb.ModelSelection{
				Policy:          "default",
				Level:           "standard",
				Model:           routingBalancedModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
				Reason:          "Matched standard level (87% confidence)",
			},
			expectedModel:  routingBalancedModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
		},
		{
			name:    "complex tier when uncertain lookup fails threshold",
			answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.65, "standard": 0.10, "complex": 0.25}, 0.10),
			expectedRoute: &agentpb.ModelSelection{
				Policy:          "default",
				Level:           "complex",
				Model:           routingDeepModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
				Reason:          "Escalated to complex level (25%)",
			},
			expectedModel:  routingDeepModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		},
		{
			name:    "high stakes overrides simple lookup to top tier",
			answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.95, "standard": 0.03, "complex": 0.02}, 0.55),
			expectedRoute: &agentpb.ModelSelection{
				Policy:          "default",
				Level:           "complex",
				Model:           routingDeepModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
				Reason:          "High-stakes task (55%)",
			},
			expectedModel:  routingDeepModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		},
		{
			name:    "sub-threshold high stakes does not escalate simple lookup",
			answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.95, "standard": 0.03, "complex": 0.02}, 0.45),
			expectedRoute: &agentpb.ModelSelection{
				Policy:          "default",
				Level:           "quick",
				Model:           routingFastModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
				Reason:          "Matched quick level (95% confidence)",
			},
			expectedModel:  routingFastModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
		},
		{
			name:         "preserves caller pinned reasoning effort",
			pinnedEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
			answers:      scriptedRoutingAnswers(map[string]float64{"quick": 0.94, "standard": 0.04, "complex": 0.02}, 0.02),
			expectedRoute: &agentpb.ModelSelection{
				Policy:          "default",
				Level:           "quick",
				Model:           routingFastModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
				Reason:          "Matched quick level (94% confidence)",
			},
			expectedModel:  routingFastModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
			aiService := newFakeAiService()
			aiService.defaultGeneration = textGeneration("done")
			aiService.scriptDecisions(&fakeDecision{answers: testCase.answers})
			service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
			user := newTestUser(t)

			createAgentRequest := &agentservicepb.CreateAgentRequest{
				Parent: user,
				Agent: &agentpb.Agent{
					Title: "Auto test",
					Spec: &agentpb.AgentSpec{
						Model:           ai.AutoModel("default"),
						ReasoningEffort: testCase.pinnedEffort,
					},
				},
			}
			agent, err := service.CreateAgent(ctx, createAgentRequest)
			require.NoError(t, err)
			require.Equal(t, ai.AutoModel("default"), agent.GetSpec().GetModel())
			require.Nil(t, agent.GetModelSelection())

			sendText(t, service, agent.GetName(), "check status")
			finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

			require.Equal(t, testCase.expectedModel, finished.GetSpec().GetModel())
			require.Equal(t, testCase.expectedEffort, finished.GetSpec().GetReasoningEffort())
			require.NotEmpty(t, finished.GetModelSelection().GetDecision())

			wantRoute := testCase.expectedRoute
			wantRoute.Decision = finished.GetModelSelection().GetDecision()
			require.Empty(t, cmp.Diff(wantRoute, finished.GetModelSelection(), protocmp.Transform()))

			aiService.mutex.Lock()
			require.Len(t, aiService.generateRequests, 1)
			require.Equal(t, testCase.expectedModel, aiService.generateRequests[0].GetModel())
			require.Equal(t, testCase.expectedEffort, aiService.generateRequests[0].GetConfiguration().GetReasoningEffort())
			aiService.mutex.Unlock()
		})
	}
}

func TestAutoModelRouting_PolicyBias(t *testing.T) {
	ctx := context.Background()
	user := newTestUser(t)
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("ok")
	// Same moderate-confidence classification (quick=0.62, standard=0.10, complex=0.28, high_stakes=0.10):
	// "quality" policy (threshold 0.90) escalates to complex (opus); "cost" policy (threshold 0.55) lands on quick (hydrogen).
	moderateAnswers := scriptedRoutingAnswers(map[string]float64{"quick": 0.62, "standard": 0.10, "complex": 0.28}, 0.10)
	aiService.scriptDecisions(
		&fakeDecision{answers: moderateAnswers},
		&fakeDecision{answers: moderateAnswers},
	)
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Title: "Engineer", Spec: &agentpb.AgentSpec{Model: ai.AutoModel("quality")}},
	}
	engineerAgent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)
	sendText(t, service, engineerAgent.GetName(), "summarize the payment webhook flow")
	finishedEngineer := waitForIdle(t, service, engineerAgent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, "quality", finishedEngineer.GetModelSelection().GetPolicy())
	require.Equal(t, "complex", finishedEngineer.GetModelSelection().GetLevel())
	require.Equal(t, routingDeepModel, finishedEngineer.GetSpec().GetModel())

	createAgentRequest2 := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Title: "Operator", Spec: &agentpb.AgentSpec{Model: ai.AutoModel("cost")}},
	}
	operatorAgent, err := service.CreateAgent(ctx, createAgentRequest2)
	require.NoError(t, err)
	sendText(t, service, operatorAgent.GetName(), "summarize the payment webhook flow")
	finishedOperator := waitForIdle(t, service, operatorAgent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, "cost", finishedOperator.GetModelSelection().GetPolicy())
	require.Equal(t, "quick", finishedOperator.GetModelSelection().GetLevel())
	require.Equal(t, routingFastModel, finishedOperator.GetSpec().GetModel())
}

func TestAutoModelRouting_CustomTwoTierPolicy(t *testing.T) {
	ctx := context.Background()
	user := newTestUser(t)
	configJSON := `{
		decision_model: "` + routingDecisionModel + `",
		policies: {
			"two-tier": {
				downgrade_confidence_threshold: 0.75,
				levels: [
					{
						id: "cheap",
						description: "Simple lookup.",
						candidates: [{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_LOW" }],
					},
					{
						id: "frontier",
						description: "Complex work.",
						candidates: [{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" }],
					},
				],
			},
		},
	}`
	configPath := writeRoutingConfigFile(t, configJSON)
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("ok")
	aiService.scriptDecisions(
		&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"cheap": 0.85, "frontier": 0.15}, 0.05)},
		&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"cheap": 0.40, "frontier": 0.60}, 0.05)},
	)
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Title: "Cheap", Spec: &agentpb.AgentSpec{Model: ai.AutoModel("two-tier")}},
	}
	cheapAgent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)
	sendText(t, service, cheapAgent.GetName(), "what time is it")
	finishedCheap := waitForIdle(t, service, cheapAgent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, "cheap", finishedCheap.GetModelSelection().GetLevel())
	require.Equal(t, routingFastModel, finishedCheap.GetSpec().GetModel())

	createAgentRequest2 := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Title: "Frontier", Spec: &agentpb.AgentSpec{Model: ai.AutoModel("two-tier")}},
	}
	frontierAgent, err := service.CreateAgent(ctx, createAgentRequest2)
	require.NoError(t, err)
	sendText(t, service, frontierAgent.GetName(), "design a distributed lock")
	finishedFrontier := waitForIdle(t, service, frontierAgent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, "frontier", finishedFrontier.GetModelSelection().GetLevel())
	require.Equal(t, routingDeepModel, finishedFrontier.GetSpec().GetModel())
}

func TestAutoModelRouting_WeightedCandidateSelection(t *testing.T) {
	complexLevel := &agentpb.ModelRoutingLevel{
		Id:          "complex",
		Description: "Complex work",
		Candidates: []*agentpb.ModelRoutingCandidate{
			{Model: routingDeepModel, ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH, Weight: 0.70},
			{Model: routingNeonModel, ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH, Weight: 0.30},
			{Model: routingFastModel, ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH, Weight: 0},
		},
	}
	router := newModelRouter(&agentpb.ModelRoutingConfiguration{
		DecisionModel: routingDecisionModel,
		Policies: map[string]*agentpb.ModelRoutingPolicy{
			"quality": {
				Levels: []*agentpb.ModelRoutingLevel{
					{Id: "quick", Description: "Simple lookup", Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingFastModel}}},
					{Id: "standard", Description: "Routine work", Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingNeonModel}}},
					complexLevel,
				},
			},
		},
	})

	// Deterministic across repeated calls for the same agent name.
	first, err := router.resolveLevels("quality", "organizations/hearth/users/eng/agents/a-1")
	require.NoError(t, err)
	second, err := router.resolveLevels("quality", "organizations/hearth/users/eng/agents/a-1")
	require.NoError(t, err)
	require.Equal(t, first.levels[2].candidate.GetModel(), second.levels[2].candidate.GetModel())

	// Distributes across weighted candidates (never picking the 0-weight fallback while weighted ones are healthy).
	sampleUserRn := &agentpb.UserRn{Organization: "hearth", User: "eng"}
	modelToCount := map[string]int{}
	for i := range 200 {
		resolved, err := router.resolveLevels("quality", sampleUserRn.AgentRn(fmt.Sprintf("sample-%d", i)).String())
		require.NoError(t, err)
		modelToCount[resolved.levels[2].candidate.GetModel()]++
	}
	require.Greater(t, modelToCount[routingDeepModel], 100)
	require.Greater(t, modelToCount[routingNeonModel], 30)
	require.Equal(t, 0, modelToCount[routingFastModel])
}

func TestAutoModelRouting_SingleCandidateSkipsDecision(t *testing.T) {
	ctx := context.Background()
	user := newTestUser(t)
	configJSON := `{
		decision_model: "` + routingDecisionModel + `",
		policies: {
			single: {
				levels: [
					{
						id: "only",
						description: "All tasks.",
						candidates: [{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_LOW" }],
					},
				],
			},
		},
	}`
	configPath := writeRoutingConfigFile(t, configJSON)
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("ok")
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "Support agent",
			Spec: &agentpb.AgentSpec{
				Model:           ai.AutoModel("single"),
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
			},
		},
	}
	agent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)

	sendText(t, service, agent.GetName(), "lookup ticket")
	finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

	require.Equal(t, 0, aiService.decisionCallCount())
	expectedRoute := &agentpb.ModelSelection{
		Policy:          "single",
		Level:           "only",
		Model:           routingFastModel,
		ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		Reason:          "Only one eligible model",
	}
	require.Empty(t, cmp.Diff(expectedRoute, finished.GetModelSelection(), protocmp.Transform()))
}

func TestAutoModelRouting_DecisionErrorFallsBackGracefully(t *testing.T) {
	ctx := context.Background()
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("recovered")
	aiService.scriptDecisions(&fakeDecision{err: status.Errorf(codes.Unavailable, "decision outage").Err()})
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "Fallback agent",
			Spec:  &agentpb.AgentSpec{Model: ai.AutoModel("default")},
		},
	}
	agent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)

	sendText(t, service, agent.GetName(), "refactor auth")
	finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

	expectedRoute := &agentpb.ModelSelection{
		Policy:          "default",
		Level:           "complex",
		Model:           routingDeepModel,
		ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		Reason:          "Router unavailable; using default level",
		Fallback:        true,
	}
	require.Empty(t, cmp.Diff(expectedRoute, finished.GetModelSelection(), protocmp.Transform()))
	require.Equal(t, routingDeepModel, finished.GetSpec().GetModel())
}

func TestAutoModelRouting_TitlesUntitledAgentAfterResolve(t *testing.T) {
	ctx := context.Background()
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("done")
	aiService.scriptDecisions(&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.95, "standard": 0.03, "complex": 0.02}, 0.01)})
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)
	aiService.scriptTitles(user, textGeneration("Check staging health"))

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Spec: &agentpb.AgentSpec{Model: ai.AutoModel("default")},
		},
	}
	agent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)

	sendText(t, service, agent.GetName(), "is staging healthy right now?")
	waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Eventually(t, func() bool {
		return getAgent(t, service, agent.GetName()).GetTitle() == "Check staging health"
	}, waitTimeout, waitTick)
}

func TestUpdateAgent_ModelOverride(t *testing.T) {
	ctx := context.Background()
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("reply")
	aiService.scriptDecisions(&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.95, "standard": 0.03, "complex": 0.02}, 0.01)})
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)
	userRn, err := agentpb.ParseUserRn(user)
	require.NoError(t, err)

	createDefinitionRequest := &agentservicepb.CreateDefinitionRequest{
		Parent:     userRn.OrganizationRn().String(),
		Definition: &agentpb.Definition{Title: "Open", Spec: &agentpb.AgentSpec{}},
	}
	openDefinition, err := service.CreateDefinition(ctx, createDefinitionRequest)
	require.NoError(t, err)

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title:      "Overridable",
			Definition: openDefinition.GetName(),
			Spec:       &agentpb.AgentSpec{Model: ai.AutoModel("default")},
		},
	}
	agent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)

	sendText(t, service, agent.GetName(), "quick check")
	firstTurn := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, routingFastModel, firstTurn.GetSpec().GetModel())

	updateAgentRequest := &agentservicepb.UpdateAgentRequest{
		Agent: &agentpb.Agent{
			Name: agent.GetName(),
			Spec: &agentpb.AgentSpec{
				Model:           routingDeepModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
			},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec.model", "spec.reasoning_effort"}},
	}
	updated, err := service.UpdateAgent(ctx, updateAgentRequest)
	require.NoError(t, err)
	require.Equal(t, routingDeepModel, updated.GetSpec().GetModel())
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, updated.GetSpec().GetReasoningEffort())
	require.Equal(t, routingFastModel, updated.GetModelSelection().GetModel())

	sendText(t, service, agent.GetName(), "now do the deep refactor")
	waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

	aiService.mutex.Lock()
	require.Len(t, aiService.generateRequests, 2)
	require.Equal(t, routingFastModel, aiService.generateRequests[0].GetModel())
	require.Equal(t, routingDeepModel, aiService.generateRequests[1].GetModel())
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, aiService.generateRequests[1].GetConfiguration().GetReasoningEffort())
	aiService.mutex.Unlock()

	clearModelRequest := &agentservicepb.UpdateAgentRequest{
		Agent:      &agentpb.Agent{Name: agent.GetName(), Spec: &agentpb.AgentSpec{}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec.model"}},
	}
	_, err = service.UpdateAgent(ctx, clearModelRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)

	autoModelRequest := &agentservicepb.UpdateAgentRequest{
		Agent:      &agentpb.Agent{Name: agent.GetName(), Spec: &agentpb.AgentSpec{Model: ai.AutoModel("default")}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec.model"}},
	}
	_, err = service.UpdateAgent(ctx, autoModelRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)

	createDefinitionRequest2 := &agentservicepb.CreateDefinitionRequest{
		Parent:     userRn.OrganizationRn().String(),
		Definition: &agentpb.Definition{Title: "Fixed", Spec: &agentpb.AgentSpec{Model: routingFastModel}},
	}
	fixedDefinition, err := service.CreateDefinition(ctx, createDefinitionRequest2)
	require.NoError(t, err)
	createAgentRequest2 := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Title: "Fixed", Definition: fixedDefinition.GetName()},
	}
	fixedAgent, err := service.CreateAgent(ctx, createAgentRequest2)
	require.NoError(t, err)
	overrideFixedRequest := &agentservicepb.UpdateAgentRequest{
		Agent:      &agentpb.Agent{Name: fixedAgent.GetName(), Spec: &agentpb.AgentSpec{Model: routingDeepModel}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec.model"}},
	}
	_, err = service.UpdateAgent(ctx, overrideFixedRequest)
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "got: %v", err)
}

func TestAutoModelRouting_CreateAgentsAutoSubAgent(t *testing.T) {
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("sub-agent done")
	aiService.scriptDecisions(&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.95, "standard": 0.03, "complex": 0.02}, 0.01)})
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)

	rootAgent := createTestAgentWithSpec(t, service, user, &agentpb.AgentSpec{
		Model:            routingDeepModel,
		ReasoningEffort:  aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		MaxSubAgentDepth: 2,
	})
	createAgentsCall := newToolCall("call-auto", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch auto sub-agent",
		"agents": []any{
			map[string]any{
				"title":        "Quick check",
				"task":         "check build status",
				"instructions": "Answer briefly.",
				"model":        ai.AutoModel("default"),
			},
		},
	})
	toolResult := callBuiltinTool(t, service, rootAgent, createAgentsCall)
	require.Nil(t, toolResult.GetError())

	children := listChildAgents(t, service, rootAgent)
	require.Len(t, children, 1)
	finished := waitForIdle(t, service, children[0].GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, routingFastModel, finished.GetSpec().GetModel())
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_LOW, finished.GetSpec().GetReasoningEffort())
	require.Equal(t, "quick", finished.GetModelSelection().GetLevel())
	require.Equal(t, "default", finished.GetModelSelection().GetPolicy())
}

func scriptedScoutAnswers(tierIDToProbability map[string]float64, highStakesProb, needsContextProb float64) []*aipb.Answer {
	answers := scriptedRoutingAnswers(tierIDToProbability, highStakesProb)
	return append(answers, &aipb.Answer{
		QuestionId: "needs_context",
		Kind: &aipb.Answer_Boolean{
			Boolean: &aipb.BooleanAnswer{
				Probability: needsContextProb,
			},
		},
	})
}

func TestAutoModelRouting_ScoutDeferredRouting(t *testing.T) {
	t.Run("scouts on cheapest tier then escalates after tool results", func(t *testing.T) {
		ctx := context.Background()
		configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
		aiService := newFakeAiService()
		aiService.scriptDecisions(
			// Round 0: bare ticket link triggers scout (needs_context = 0.90).
			&fakeDecision{answers: scriptedScoutAnswers(map[string]float64{"quick": 0.40, "standard": 0.30, "complex": 0.30}, 0.05, 0.90)},
			// Round 2: after tool results land, classifier sees complex work.
			&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.05, "standard": 0.15, "complex": 0.80}, 0.10)},
		)
		service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
		user := newTestUser(t)

		createAgentRequest := &agentservicepb.CreateAgentRequest{
			Parent: user,
			Agent: &agentpb.Agent{
				Title: "Ticket agent",
				Spec:  &agentpb.AgentSpec{Model: ai.AutoModel("default")},
			},
		}
		agent, err := service.CreateAgent(ctx, createAgentRequest)
		require.NoError(t, err)

		aiService.script(
			agent.GetChat(),
			toolCallGeneration(newToolCall("call-scout", listAgentsToolName, map[string]any{"tool_call_title": "Fetch context"})),
			textGeneration("finished complex ticket"),
		)

		sendText(t, service, agent.GetName(), "https://agents.gethearth.com/issues/ENG-342")
		finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

		require.Equal(t, routingDeepModel, finished.GetSpec().GetModel())
		require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, finished.GetSpec().GetReasoningEffort())
		expectedRoute := &agentpb.ModelSelection{
			Decision:        finished.GetModelSelection().GetDecision(),
			Policy:          "default",
			Level:           "complex",
			Model:           routingDeepModel,
			ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
			Reason:          "Escalated to complex level (80%)",
			Scouted:         true,
		}
		require.Empty(t, cmp.Diff(expectedRoute, finished.GetModelSelection(), protocmp.Transform()))

		aiService.mutex.Lock()
		defer aiService.mutex.Unlock()
		// Round 1 ran on the scout model (quick tier), round 2 ran on the locked model (complex tier).
		require.Len(t, aiService.generateRequests, 2)
		require.Equal(t, routingFastModel, aiService.generateRequests[0].GetModel())
		require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_LOW, aiService.generateRequests[0].GetConfiguration().GetReasoningEffort())
		require.Equal(t, routingDeepModel, aiService.generateRequests[1].GetModel())
		require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, aiService.generateRequests[1].GetConfiguration().GetReasoningEffort())

		// Round 0 asked needs_context; round 2 omitted it and included the fetched tool result.
		require.Len(t, aiService.decisionRequests, 2)
		require.Len(t, aiService.decisionRequests[0].GetDecision().GetQuestions(), 3)
		require.Len(t, aiService.decisionRequests[1].GetDecision().GetQuestions(), 2)
		round2Input := aiService.decisionRequests[1].GetDecision().GetInput()[0].GetText()
		require.Contains(t, round2Input, "ENG-342")
		require.Contains(t, round2Input, "Tool result (list_agents):")
	})

	t.Run("commits scout route when scout answers without calling tools", func(t *testing.T) {
		ctx := context.Background()
		configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
		aiService := newFakeAiService()
		aiService.defaultGeneration = textGeneration("Could you paste the ticket details?")
		aiService.scriptDecisions(
			&fakeDecision{answers: scriptedScoutAnswers(map[string]float64{"quick": 0.40, "standard": 0.30, "complex": 0.30}, 0.05, 0.85)},
		)
		service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
		user := newTestUser(t)

		createAgentRequest := &agentservicepb.CreateAgentRequest{
			Parent: user,
			Agent: &agentpb.Agent{
				Title: "Clarify agent",
				Spec:  &agentpb.AgentSpec{Model: ai.AutoModel("default")},
			},
		}
		agent, err := service.CreateAgent(ctx, createAgentRequest)
		require.NoError(t, err)

		sendText(t, service, agent.GetName(), "ENG-999")
		finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

		require.Equal(t, 1, aiService.decisionCallCount())
		require.Equal(t, routingFastModel, finished.GetSpec().GetModel())
		require.Equal(t, "quick", finished.GetModelSelection().GetLevel())
		require.True(t, finished.GetModelSelection().GetScouted())
	})

	t.Run("disables scout routing when needs_context_threshold is 1.0", func(t *testing.T) {
		ctx := context.Background()
		configJSON := `{
			decision_model: "` + routingDecisionModel + `",
			policies: {
				"no-scout": {
					needs_context_threshold: 1.0,
					levels: [
						{ id: "quick", description: "Simple", candidates: [{ model: "` + routingFastModel + `" }] },
						{ id: "complex", description: "Deep", candidates: [{ model: "` + routingDeepModel + `" }] },
					],
				},
			},
			}`
		configPath := writeRoutingConfigFile(t, configJSON)
		aiService := newFakeAiService()
		aiService.defaultGeneration = textGeneration("ok")
		aiService.scriptDecisions(
			&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.20, "complex": 0.80}, 0.05)},
		)
		service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
		user := newTestUser(t)

		createAgentRequest := &agentservicepb.CreateAgentRequest{
			Parent: user,
			Agent:  &agentpb.Agent{Title: "No scout", Spec: &agentpb.AgentSpec{Model: ai.AutoModel("no-scout")}},
		}
		agent, err := service.CreateAgent(ctx, createAgentRequest)
		require.NoError(t, err)
		sendText(t, service, agent.GetName(), "ENG-342")
		finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

		require.Equal(t, routingDeepModel, finished.GetSpec().GetModel())
		require.False(t, finished.GetModelSelection().GetScouted())
		aiService.mutex.Lock()
		require.Len(t, aiService.decisionRequests[0].GetDecision().GetQuestions(), 2)
		aiService.mutex.Unlock()
	})

	t.Run("skips scout when top level probability is already confident", func(t *testing.T) {
		ctx := context.Background()
		configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
		aiService := newFakeAiService()
		aiService.defaultGeneration = textGeneration("done")
		aiService.scriptDecisions(
			&fakeDecision{answers: scriptedScoutAnswers(map[string]float64{"quick": 0.02, "standard": 0.13, "complex": 0.85}, 0.10, 0.80)},
		)
		service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
		user := newTestUser(t)

		createAgentRequest := &agentservicepb.CreateAgentRequest{
			Parent: user,
			Agent: &agentpb.Agent{
				Title: "Confident top level",
				Spec:  &agentpb.AgentSpec{Model: ai.AutoModel("default")},
			},
		}
		agent, err := service.CreateAgent(ctx, createAgentRequest)
		require.NoError(t, err)

		sendText(t, service, agent.GetName(), "Work on ENG-1078: Add Go static analysis and convention analyzers to plz lint")
		finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

		expectedRoute := &agentpb.ModelSelection{
			Decision:        finished.GetModelSelection().GetDecision(),
			Policy:          "default",
			Level:           "complex",
			Model:           routingDeepModel,
			ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
			Reason:          "Escalated to complex level (85%)",
			Scouted:         false,
		}
		require.Empty(t, cmp.Diff(expectedRoute, finished.GetModelSelection(), protocmp.Transform()))
		require.Equal(t, 1, aiService.decisionCallCount())
		aiService.mutex.Lock()
		defer aiService.mutex.Unlock()
		require.Len(t, aiService.generateRequests, 1)
		require.Equal(t, routingDeepModel, aiService.generateRequests[0].GetModel())
	})
}

func TestAutoModelRouting_SubAgentInheritsAutoPolicy(t *testing.T) {
	ctx := context.Background()
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON())
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("child done")
	aiService.scriptDecisions(
		// Parent routes to complex (HIGH).
		&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.02, "standard": 0.08, "complex": 0.90}, 0.05)},
		// Turn-1 sub-agent routes on its own simple task to quick (LOW).
		&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.95, "standard": 0.03, "complex": 0.02}, 0.01)},
		// Turn-2 open-definition sub-agent routes on its own task to standard (MEDIUM).
		&fakeDecision{answers: scriptedRoutingAnswers(map[string]float64{"quick": 0.05, "standard": 0.90, "complex": 0.05}, 0.01)},
	)
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)
	openDefinition := createTestDefinition(t, service, user, &agentpb.AgentSpec{Instructions: "Review carefully."})

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "Auto parent",
			Spec: &agentpb.AgentSpec{
				Model:               ai.AutoModel("default"),
				SubAgentDefinitions: []string{openDefinition.Name},
				MaxSubAgentDepth:    2,
			},
		},
	}
	parent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)

	turn1Call := newToolCall("call-sub-1", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch quick sub-agent",
		"agents": []any{
			map[string]any{
				"title":        "Quick child",
				"task":         "check status",
				"instructions": "Answer briefly.",
			},
		},
	})
	turn2Call := newToolCall("call-sub-2", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch review sub-agent",
		"agents": []any{
			map[string]any{
				"title":      "Review child",
				"task":       "review this small PR",
				"definition": openDefinition.Name,
			},
		},
	})
	aiService.script(
		parent.GetChat(),
		toolCallGeneration(turn1Call),
		textGeneration("launched first child"),
		textGeneration("first child reported"),
		toolCallGeneration(turn2Call),
		textGeneration("launched second child"),
		textGeneration("second child reported"),
	)

	sendText(t, service, parent.GetName(), "architect a new distributed subsystem and delegate a quick check")
	finishedParent := waitForIdle(t, service, parent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, routingDeepModel, finishedParent.GetSpec().GetModel())
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, finishedParent.GetSpec().GetReasoningEffort())

	require.Eventually(t, func() bool { return len(listChildAgents(t, service, finishedParent)) == 1 }, waitTimeout, waitTick)
	child1 := waitForIdle(t, service, listChildAgents(t, service, finishedParent)[0].GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, routingFastModel, child1.GetSpec().GetModel())
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_LOW, child1.GetSpec().GetReasoningEffort())
	require.Equal(t, "default", child1.GetModelSelection().GetPolicy())
	require.Eventually(t, func() bool { return len(deliveredMessages(t, service, parent.GetName())) == 2 }, waitTimeout, waitTick)
	waitForIdle(t, service, parent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

	// Turn 2 (after parent's resolved model is persisted): open-definition sub-agent still routes via the auto policy.
	sendText(t, service, parent.GetName(), "now review this small PR")
	require.Eventually(t, func() bool { return len(listChildAgents(t, service, finishedParent)) == 2 }, waitTimeout, waitTick)
	var child2Name string
	for _, child := range listChildAgents(t, service, finishedParent) {
		if child.GetTitle() == "Review child" {
			child2Name = child.GetName()
		}
	}
	child2 := waitForIdle(t, service, child2Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, routingBalancedModel, child2.GetSpec().GetModel())
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM, child2.GetSpec().GetReasoningEffort())
	require.Equal(t, "default", child2.GetModelSelection().GetPolicy())
	require.Eventually(t, func() bool { return len(deliveredMessages(t, service, parent.GetName())) == 4 }, waitTimeout, waitTick)
	waitForIdle(t, service, parent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, 3, aiService.decisionCallCount())

	// Once a user overrides the parent's model via UpdateAgent, new sub-agents inherit that override instead of auto.
	updateAgentRequest := &agentservicepb.UpdateAgentRequest{
		Agent: &agentpb.Agent{
			Name: parent.GetName(),
			Spec: &agentpb.AgentSpec{
				Model:           routingBalancedModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
			},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec.model", "spec.reasoning_effort"}},
	}
	overriddenParent, err := service.UpdateAgent(ownerContext(t, parent.GetName()), updateAgentRequest)
	require.NoError(t, err)
	overrideCall := newToolCall("call-sub-3", createAgentsToolName, map[string]any{
		"tool_call_title": "Launch overridden sub-agent",
		"agents": []any{
			map[string]any{
				"title":        "Override child",
				"task":         "do work",
				"instructions": "Work.",
			},
		},
	})
	toolResult := callBuiltinTool(t, service, overriddenParent, overrideCall)
	require.Nil(t, toolResult.GetError(), toolResult.GetError().GetMessage())
	var child3Name string
	for _, child := range listChildAgents(t, service, overriddenParent) {
		if child.GetTitle() == "Override child" {
			child3Name = child.GetName()
		}
	}
	child3 := waitForIdle(t, service, child3Name, agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, routingBalancedModel, child3.GetSpec().GetModel())
	require.Equal(t, aipb.ReasoningEffort_REASONING_EFFORT_HIGH, child3.GetSpec().GetReasoningEffort())
	require.Nil(t, child3.GetModelSelection())
	require.Equal(t, 3, aiService.decisionCallCount())
}
