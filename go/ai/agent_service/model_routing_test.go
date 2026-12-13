package agent_service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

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

func defaultRoutingConfigJSON(ownerToRouting string) string {
	return `{
		decision_model: "` + routingDecisionModel + `",
		decision_timeout: "5s",
		default_policy: "default",
		policies: {
			default: {
				downgrade_confidence_threshold: 0.80,
				low: {
					candidates: [
						{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
						{ model: "` + routingBalancedModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
					],
				},
				medium: {
					candidates: [
						{ model: "` + routingBalancedModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
						{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
					],
				},
				high: {
					candidates: [
						{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
						{ model: "` + routingDeepBackup + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
						{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
					],
				},
			},
			quality: {
				downgrade_confidence_threshold: 0.90,
				high_stakes_threshold: 0.25,
				low_complexity_ceiling: 0.45,
				medium_complexity_ceiling: 1.00,
				low: {
					candidates: [
						{ model: "` + routingNeonModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
						{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
					],
				},
				medium: {
					candidates: [
						{ model: "` + routingNeonModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
						{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
					],
				},
				high: {
					candidates: [
						{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
						{ model: "` + routingDeepBackup + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
					],
				},
			},
			cost: {
				downgrade_confidence_threshold: 0.55,
				high_stakes_threshold: 0.50,
				low_complexity_ceiling: 0.75,
				medium_complexity_ceiling: 1.40,
				low: {
					candidates: [
						{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_LOW" },
					],
				},
				medium: {
					candidates: [
						{ model: "` + routingFastModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
						{ model: "` + routingBalancedModel + `", reasoning_effort: "REASONING_EFFORT_MEDIUM" },
					],
				},
				high: {
					candidates: [
						{ model: "` + routingBalancedModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
						{ model: "` + routingDeepModel + `", reasoning_effort: "REASONING_EFFORT_HIGH" },
					],
				},
			},
		},
		owner_to_routing: ` + ownerToRouting + `,
	}`
}

func scriptedRoutingAnswers(lookupProb, routineProb, engineeringProb, architectureProb, complexityScore, highStakesProb float64) []*aipb.Answer {
	return []*aipb.Answer{
		{
			QuestionId: "task_kind",
			Kind: &aipb.Answer_Choice{
				Choice: &aipb.ChoiceAnswer{
					Option: "lookup",
					Probabilities: map[string]float64{
						"lookup":       lookupProb,
						"routine":      routineProb,
						"engineering":  engineeringProb,
						"architecture": architectureProb,
					},
				},
			},
		},
		{
			QuestionId: "complexity",
			Kind: &aipb.Answer_Score{
				Score: &aipb.ScoreAnswer{
					Score: complexityScore,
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
	validPolicy := &agentpb.ModelRoutingPolicy{
		Low:    &agentpb.ModelRoutingCandidates{Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingFastModel}}},
		Medium: &agentpb.ModelRoutingCandidates{Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingBalancedModel}}},
		High:   &agentpb.ModelRoutingCandidates{Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingDeepModel}}},
	}

	t.Run("rejects missing default_policy", func(t *testing.T) {
		configuration := &agentpb.ModelRoutingConfiguration{
			DecisionModel: routingDecisionModel,
			DefaultPolicy: "missing",
			Policies:      map[string]*agentpb.ModelRoutingPolicy{"cost": validPolicy},
		}
		require.Error(t, protovalidate.Validate(configuration))
	})

	t.Run("rejects unknown owner policy", func(t *testing.T) {
		configuration := &agentpb.ModelRoutingConfiguration{
			DecisionModel: routingDecisionModel,
			DefaultPolicy: "cost",
			Policies:      map[string]*agentpb.ModelRoutingPolicy{"cost": validPolicy},
			OwnerToRouting: map[string]*agentpb.OwnerModelRouting{
				"organizations/hearth": {Policy: "nonexistent"},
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
				Spec: &agentpb.AgentSpec{Model: ai.AutoModel},
			},
		}
		_, err := service.CreateAgent(ctx, createAgentRequest)
		require.True(t, status.HasCode(err, codes.FailedPrecondition), "got: %v", err)
	})

	t.Run("refused when definition fixes concrete model", func(t *testing.T) {
		configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{}`))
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
				Spec:       &agentpb.AgentSpec{Model: ai.AutoModel},
			},
		}
		_, err = service.CreateAgent(ctx, createAgentRequest)
		require.True(t, status.HasCode(err, codes.FailedPrecondition), "got: %v", err)
	})

	t.Run("refused when owner has no eligible models", func(t *testing.T) {
		user := newTestUser(t)
		configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{ "`+user+`": { allowed_models: ["providers/other/models/unlisted"] } }`))
		service := newTestReplica(t, newFakeAiService(), func(opts *Opts) { opts.ModelRouting = configPath })
		createAgentRequest := &agentservicepb.CreateAgentRequest{
			Parent: user,
			Agent: &agentpb.Agent{
				Spec: &agentpb.AgentSpec{Model: ai.AutoModel},
			},
		}
		_, err := service.CreateAgent(ctx, createAgentRequest)
		require.True(t, status.HasCode(err, codes.PermissionDenied), "got: %v", err)
	})
}

func TestAutoModelRouting_TiersAndBiases(t *testing.T) {
	testCases := []struct {
		name              string
		pinnedEffort      aipb.ReasoningEffort
		answers           []*aipb.Answer
		expectedSelection *agentpb.ModelSelection
		expectedModel     string
		expectedEffort    aipb.ReasoningEffort
	}{
		{
			name:    "quick tier on high-confidence lookup",
			answers: scriptedRoutingAnswers(0.92, 0.06, 0.01, 0.01, 0.2, 0.05),
			expectedSelection: &agentpb.ModelSelection{
				Policy:          "default",
				Complexity:      agentpb.ModelSelection_COMPLEXITY_LOW,
				Model:           routingFastModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
				Reason:          "Quick lookup (92% confidence)",
			},
			expectedModel:  routingFastModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_LOW,
		},
		{
			name:    "standard tier on routine task",
			answers: scriptedRoutingAnswers(0.15, 0.72, 0.10, 0.03, 0.8, 0.08),
			expectedSelection: &agentpb.ModelSelection{
				Policy:          "default",
				Complexity:      agentpb.ModelSelection_COMPLEXITY_MEDIUM,
				Model:           routingBalancedModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
				Reason:          "Routine task (87% confidence)",
			},
			expectedModel:  routingBalancedModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
		},
		{
			name:    "complex tier when uncertain lookup fails threshold",
			answers: scriptedRoutingAnswers(0.65, 0.10, 0.20, 0.05, 0.9, 0.10),
			expectedSelection: &agentpb.ModelSelection{
				Policy:          "default",
				Complexity:      agentpb.ModelSelection_COMPLEXITY_HIGH,
				Model:           routingDeepModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
				Reason:          "Complex task (complexity 0.9/2)",
			},
			expectedModel:  routingDeepModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		},
		{
			name:    "high stakes overrides simple lookup to complex tier",
			answers: scriptedRoutingAnswers(0.95, 0.03, 0.01, 0.01, 0.1, 0.45),
			expectedSelection: &agentpb.ModelSelection{
				Policy:          "default",
				Complexity:      agentpb.ModelSelection_COMPLEXITY_HIGH,
				Model:           routingDeepModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
				Reason:          "High-stakes task (45%)",
			},
			expectedModel:  routingDeepModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		},
		{
			name:         "preserves caller pinned reasoning effort",
			pinnedEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
			answers:      scriptedRoutingAnswers(0.94, 0.04, 0.01, 0.01, 0.1, 0.02),
			expectedSelection: &agentpb.ModelSelection{
				Policy:          "default",
				Complexity:      agentpb.ModelSelection_COMPLEXITY_LOW,
				Model:           routingFastModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
				Reason:          "Quick lookup (94% confidence)",
			},
			expectedModel:  routingFastModel,
			expectedEffort: aipb.ReasoningEffort_REASONING_EFFORT_MEDIUM,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := context.Background()
			configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{}`))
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
						Model:           ai.AutoModel,
						ReasoningEffort: testCase.pinnedEffort,
					},
				},
			}
			agent, err := service.CreateAgent(ctx, createAgentRequest)
			require.NoError(t, err)
			require.Equal(t, ai.AutoModel, agent.GetSpec().GetModel())
			require.Nil(t, agent.GetModelSelection())

			sendText(t, service, agent.GetName(), "check status")
			finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

			require.Equal(t, testCase.expectedModel, finished.GetSpec().GetModel())
			require.Equal(t, testCase.expectedEffort, finished.GetSpec().GetReasoningEffort())
			require.NotEmpty(t, finished.GetModelSelection().GetDecision())

			wantSelection := testCase.expectedSelection
			wantSelection.Decision = finished.GetModelSelection().GetDecision()
			require.Empty(t, cmp.Diff(wantSelection, finished.GetModelSelection(), protocmp.Transform()))

			aiService.mutex.Lock()
			require.Len(t, aiService.generateRequests, 1)
			require.Equal(t, testCase.expectedModel, aiService.generateRequests[0].GetModel())
			require.Equal(t, testCase.expectedEffort, aiService.generateRequests[0].GetConfiguration().GetReasoningEffort())
			aiService.mutex.Unlock()
		})
	}
}

func TestAutoModelRouting_PerOwnerPolicyBias(t *testing.T) {
	ctx := context.Background()
	engineer := newTestUser(t)
	engineerRn, err := agentpb.ParseUserRn(engineer)
	require.NoError(t, err)
	otherUser := engineerRn.OrganizationRn().UserRn("operator").String()

	ownerToRouting := fmt.Sprintf(`{
		%q: { policy: "cost", allowed_models: [%q, %q, %q] },
		%q: { policy: "quality", allowed_models: [%q, %q, %q, %q] },
	}`,
		engineerRn.OrganizationRn().String(), routingFastModel, routingBalancedModel, routingDeepModel,
		engineer, routingFastModel, routingNeonModel, routingBalancedModel, routingDeepModel,
	)
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(ownerToRouting))
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("ok")
	// Same moderate-confidence classification (lookup=0.62, routine=0.10, complexity=0.70, high_stakes=0.10):
	// "quality" policy (threshold 0.90) escalates to deep (opus); "cost" policy (threshold 0.55) lands on fast (hydrogen).
	moderateAnswers := scriptedRoutingAnswers(0.62, 0.10, 0.20, 0.08, 0.70, 0.10)
	aiService.scriptDecisions(
		&fakeDecision{answers: moderateAnswers},
		&fakeDecision{answers: moderateAnswers},
	)
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })

	engineerAgent, err := service.CreateAgent(ctx, &agentservicepb.CreateAgentRequest{
		Parent: engineer,
		Agent:  &agentpb.Agent{Title: "Engineer", Spec: &agentpb.AgentSpec{Model: ai.AutoModel}},
	})
	require.NoError(t, err)
	sendText(t, service, engineerAgent.GetName(), "summarize the payment webhook flow")
	finishedEngineer := waitForIdle(t, service, engineerAgent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, "quality", finishedEngineer.GetModelSelection().GetPolicy())
	require.Equal(t, agentpb.ModelSelection_COMPLEXITY_HIGH, finishedEngineer.GetModelSelection().GetComplexity())
	require.Equal(t, routingDeepModel, finishedEngineer.GetSpec().GetModel())

	operatorAgent, err := service.CreateAgent(ctx, &agentservicepb.CreateAgentRequest{
		Parent: otherUser,
		Agent:  &agentpb.Agent{Title: "Operator", Spec: &agentpb.AgentSpec{Model: ai.AutoModel}},
	})
	require.NoError(t, err)
	sendText(t, service, operatorAgent.GetName(), "summarize the payment webhook flow")
	finishedOperator := waitForIdle(t, service, operatorAgent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, "cost", finishedOperator.GetModelSelection().GetPolicy())
	require.Equal(t, agentpb.ModelSelection_COMPLEXITY_LOW, finishedOperator.GetModelSelection().GetComplexity())
	require.Equal(t, routingFastModel, finishedOperator.GetSpec().GetModel())
}

func TestAutoModelRouting_WeightedCandidateSelection(t *testing.T) {
	router := newModelRouter(&agentpb.ModelRoutingConfiguration{
		DecisionModel: routingDecisionModel,
		DefaultPolicy: "quality",
		Policies: map[string]*agentpb.ModelRoutingPolicy{
			"quality": {
				Low:    &agentpb.ModelRoutingCandidates{Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingFastModel}}},
				Medium: &agentpb.ModelRoutingCandidates{Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingNeonModel}}},
				High: &agentpb.ModelRoutingCandidates{
					Candidates: []*agentpb.ModelRoutingCandidate{
						{Model: routingDeepModel, ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH, Weight: 0.70},
						{Model: routingNeonModel, ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH, Weight: 0.30},
						{Model: routingFastModel, ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH, Weight: 0},
					},
				},
			},
		},
	})
	owner := (&agentpb.OrganizationRn{Organization: "hearth"}).UserRn("eng")

	// Deterministic across repeated calls for the same agent name.
	first, err := router.resolveCandidates(owner, "organizations/hearth/users/eng/agents/a-1")
	require.NoError(t, err)
	second, err := router.resolveCandidates(owner, "organizations/hearth/users/eng/agents/a-1")
	require.NoError(t, err)
	require.Equal(t, first.high.GetModel(), second.high.GetModel())

	// Distributes across weighted candidates (never picking the 0-weight fallback while weighted ones are healthy).
	modelToCount := map[string]int{}
	for i := range 200 {
		candidates, err := router.resolveCandidates(owner, fmt.Sprintf("organizations/hearth/users/eng/agents/sample-%d", i))
		require.NoError(t, err)
		modelToCount[candidates.high.GetModel()]++
	}
	require.Greater(t, modelToCount[routingDeepModel], 100)
	require.Greater(t, modelToCount[routingNeonModel], 30)
	require.Equal(t, 0, modelToCount[routingFastModel])

	// When primary weighted provider is unhealthy, picks the healthy weighted candidate.
	router.recordFailure(routingDeepModel)
	candidates, err := router.resolveCandidates(owner, "organizations/hearth/users/eng/agents/a-1")
	require.NoError(t, err)
	require.Equal(t, routingNeonModel, candidates.high.GetModel())

	// When only the zero-weight fallback is allowed for the owner, falls back to it cleanly.
	restricted := router.pickCandidate(router.configuration.Policies["quality"].High, map[string]struct{}{routingFastModel: {}}, "k")
	require.Equal(t, routingFastModel, restricted.GetModel())
}

func TestAutoModelRouting_SingleCandidateSkipsDecision(t *testing.T) {
	ctx := context.Background()
	user := newTestUser(t)
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{ "`+user+`": { allowed_models: ["`+routingFastModel+`"] } }`))
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("ok")
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "Support agent",
			Spec: &agentpb.AgentSpec{
				Model:           ai.AutoModel,
				ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
			},
		},
	}
	agent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)

	sendText(t, service, agent.GetName(), "lookup ticket")
	finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

	require.Equal(t, 0, aiService.decisionCallCount())
	expectedSelection := &agentpb.ModelSelection{
		Policy:          "default",
		Complexity:      agentpb.ModelSelection_COMPLEXITY_MEDIUM,
		Model:           routingFastModel,
		ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		Reason:          "Only one eligible model",
	}
	require.Empty(t, cmp.Diff(expectedSelection, finished.GetModelSelection(), protocmp.Transform()))
}

func TestAutoModelRouting_DecisionErrorFallsBackGracefully(t *testing.T) {
	ctx := context.Background()
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{}`))
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("recovered")
	aiService.scriptDecisions(&fakeDecision{err: status.Errorf(codes.Unavailable, "decision outage").Err()})
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)

	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "Fallback agent",
			Spec:  &agentpb.AgentSpec{Model: ai.AutoModel},
		},
	}
	agent, err := service.CreateAgent(ctx, createAgentRequest)
	require.NoError(t, err)

	sendText(t, service, agent.GetName(), "refactor auth")
	finished := waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)

	expectedSelection := &agentpb.ModelSelection{
		Policy:          "default",
		Complexity:      agentpb.ModelSelection_COMPLEXITY_HIGH,
		Model:           routingDeepModel,
		ReasoningEffort: aipb.ReasoningEffort_REASONING_EFFORT_HIGH,
		Reason:          "Router unavailable; using default model",
		Fallback:        true,
	}
	require.Empty(t, cmp.Diff(expectedSelection, finished.GetModelSelection(), protocmp.Transform()))
	require.Equal(t, routingDeepModel, finished.GetSpec().GetModel())
}

func TestAutoModelRouting_ProviderHealthFailover(t *testing.T) {
	ctx := context.Background()
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{}`))
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("ok")
	aiService.scriptDecisions(
		&fakeDecision{answers: scriptedRoutingAnswers(0.05, 0.05, 0.40, 0.50, 1.8, 0.60)},
		&fakeDecision{answers: scriptedRoutingAnswers(0.05, 0.05, 0.40, 0.50, 1.8, 0.60)},
	)
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)

	firstAgent, err := service.CreateAgent(ctx, &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "First",
			Spec:  &agentpb.AgentSpec{Model: ai.AutoModel},
		},
	})
	require.NoError(t, err)
	aiService.mutex.Lock()
	aiService.chatToGenerations[firstAgent.GetChat()] = []*fakeGeneration{
		{err: status.Errorf(codes.Unavailable, "anthropic overloaded").Err()},
	}
	aiService.mutex.Unlock()
	sendText(t, service, firstAgent.GetName(), "debug outage")
	waitForIdle(t, service, firstAgent.GetName(), agentpb.Turn_OUTCOME_FAILED)

	secondAgent, err := service.CreateAgent(ctx, &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title: "Second",
			Spec:  &agentpb.AgentSpec{Model: ai.AutoModel},
		},
	})
	require.NoError(t, err)
	sendText(t, service, secondAgent.GetName(), "debug outage too")
	finished := waitForIdle(t, service, secondAgent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Equal(t, routingDeepBackup, finished.GetSpec().GetModel())
	require.Equal(t, routingDeepBackup, finished.GetModelSelection().GetModel())
}

func TestAutoModelRouting_TitlesUntitledAgentAfterResolve(t *testing.T) {
	ctx := context.Background()
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{}`))
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("done")
	aiService.scriptDecisions(&fakeDecision{answers: scriptedRoutingAnswers(0.95, 0.03, 0.01, 0.01, 0.1, 0.01)})
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)
	aiService.scriptTitles(user, textGeneration("Check staging health"))

	agent, err := service.CreateAgent(ctx, &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Spec: &agentpb.AgentSpec{Model: ai.AutoModel},
		},
	})
	require.NoError(t, err)

	sendText(t, service, agent.GetName(), "is staging healthy right now?")
	waitForIdle(t, service, agent.GetName(), agentpb.Turn_OUTCOME_SUCCEEDED)
	require.Eventually(t, func() bool {
		return getAgent(t, service, agent.GetName()).GetTitle() == "Check staging health"
	}, waitTimeout, waitTick)
}

func TestUpdateAgent_ModelOverride(t *testing.T) {
	ctx := context.Background()
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{}`))
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("reply")
	aiService.scriptDecisions(&fakeDecision{answers: scriptedRoutingAnswers(0.95, 0.03, 0.01, 0.01, 0.1, 0.01)})
	service := newTestReplica(t, aiService, func(opts *Opts) { opts.ModelRouting = configPath })
	user := newTestUser(t)
	userRn, err := agentpb.ParseUserRn(user)
	require.NoError(t, err)

	openDefinition, err := service.CreateDefinition(ctx, &agentservicepb.CreateDefinitionRequest{
		Parent:     userRn.OrganizationRn().String(),
		Definition: &agentpb.Definition{Title: "Open", Spec: &agentpb.AgentSpec{}},
	})
	require.NoError(t, err)

	agent, err := service.CreateAgent(ctx, &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent: &agentpb.Agent{
			Title:      "Overridable",
			Definition: openDefinition.GetName(),
			Spec:       &agentpb.AgentSpec{Model: ai.AutoModel},
		},
	})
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
		Agent:      &agentpb.Agent{Name: agent.GetName(), Spec: &agentpb.AgentSpec{Model: ai.AutoModel}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec.model"}},
	}
	_, err = service.UpdateAgent(ctx, autoModelRequest)
	require.True(t, status.HasCode(err, codes.InvalidArgument), "got: %v", err)

	fixedDefinition, err := service.CreateDefinition(ctx, &agentservicepb.CreateDefinitionRequest{
		Parent:     userRn.OrganizationRn().String(),
		Definition: &agentpb.Definition{Title: "Fixed", Spec: &agentpb.AgentSpec{Model: routingFastModel}},
	})
	require.NoError(t, err)
	fixedAgent, err := service.CreateAgent(ctx, &agentservicepb.CreateAgentRequest{
		Parent: user,
		Agent:  &agentpb.Agent{Title: "Fixed", Definition: fixedDefinition.GetName()},
	})
	require.NoError(t, err)
	overrideFixedRequest := &agentservicepb.UpdateAgentRequest{
		Agent:      &agentpb.Agent{Name: fixedAgent.GetName(), Spec: &agentpb.AgentSpec{Model: routingDeepModel}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"spec.model"}},
	}
	_, err = service.UpdateAgent(ctx, overrideFixedRequest)
	require.True(t, status.HasCode(err, codes.FailedPrecondition), "got: %v", err)
}

func TestModelRouter_ProviderHealthExpiry(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	router := newModelRouter(&agentpb.ModelRoutingConfiguration{
		DecisionModel: routingDecisionModel,
		DefaultPolicy: "default",
		Policies: map[string]*agentpb.ModelRoutingPolicy{
			"default": {
				Low:    &agentpb.ModelRoutingCandidates{Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingFastModel}}},
				Medium: &agentpb.ModelRoutingCandidates{Candidates: []*agentpb.ModelRoutingCandidate{{Model: routingBalancedModel}}},
				High: &agentpb.ModelRoutingCandidates{
					Candidates: []*agentpb.ModelRoutingCandidate{
						{Model: routingDeepModel},
						{Model: routingDeepBackup},
					},
				},
			},
		},
	})
	router.now = func() time.Time { return now }

	router.recordFailure(routingDeepModel)
	require.True(t, router.isUnhealthy(routingDeepModel))
	require.False(t, router.isUnhealthy(routingDeepBackup))

	now = now.Add(providerFailureWindow + time.Second)
	require.False(t, router.isUnhealthy(routingDeepModel))
}

func TestAutoModelRouting_CreateAgentsAutoSubAgent(t *testing.T) {
	configPath := writeRoutingConfigFile(t, defaultRoutingConfigJSON(`{}`))
	aiService := newFakeAiService()
	aiService.defaultGeneration = textGeneration("sub-agent done")
	aiService.scriptDecisions(&fakeDecision{answers: scriptedRoutingAnswers(0.95, 0.03, 0.01, 0.01, 0.1, 0.01)})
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
				"model":        ai.AutoModel,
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
	require.Equal(t, agentpb.ModelSelection_COMPLEXITY_LOW, finished.GetModelSelection().GetComplexity())
	require.Equal(t, "default", finished.GetModelSelection().GetPolicy())
}
