package agent_service

import (
	"cmp"
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"strings"
	"sync"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/codes"

	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/jsonnet"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/uuid"
)

const (
	defaultDecisionTimeout              = 5 * time.Second
	defaultDowngradeConfidenceThreshold = 0.80
	defaultHighStakesThreshold          = 0.30
	defaultLowComplexityCeiling         = 0.55
	defaultMediumComplexityCeiling      = 1.15
	providerFailureWindow               = 60 * time.Second
	routingInputMaxLength               = 8000
)

var decisionNamespace = aip.MustGetUUIDNamespace(&aipb.Decision{})

// loadModelRouting evaluates a model routing configuration, strictly, and validates it.
func loadModelRouting(path string) (*agentpb.ModelRoutingConfiguration, error) {
	bytes, err := jsonnet.EvaluateFile(path, jsonnet.WithEnvVariables())
	if err != nil {
		return nil, fmt.Errorf("evaluating configuration %s: %w", path, err)
	}
	configuration := &agentpb.ModelRoutingConfiguration{}
	if err := pbutil.JSONUnmarshalStrict(bytes, configuration); err != nil {
		return nil, fmt.Errorf("parsing configuration %s: %w", path, err)
	}
	if err := protovalidate.Validate(configuration); err != nil {
		return nil, fmt.Errorf("validating configuration %s: %w", path, err)
	}
	return configuration, nil
}

// modelRouter selects a model and reasoning effort for agents launched in auto mode.
type modelRouter struct {
	configuration *agentpb.ModelRoutingConfiguration
	now           func() time.Time

	healthMutex           sync.Mutex
	providerToLastFailure map[string]time.Time
}

func newModelRouter(configuration *agentpb.ModelRoutingConfiguration) *modelRouter {
	return &modelRouter{
		configuration:         configuration,
		now:                   time.Now,
		providerToLastFailure: map[string]time.Time{},
	}
}

func (r *modelRouter) decisionTimeout() time.Duration {
	if timeout := r.configuration.GetDecisionTimeout(); timeout != nil {
		return timeout.AsDuration()
	}
	return defaultDecisionTimeout
}

func policyDowngradeThreshold(policy *agentpb.ModelRoutingPolicy) float64 {
	if policy.DowngradeConfidenceThreshold != nil {
		return policy.GetDowngradeConfidenceThreshold()
	}
	return defaultDowngradeConfidenceThreshold
}

func policyHighStakesThreshold(policy *agentpb.ModelRoutingPolicy) float64 {
	if policy.HighStakesThreshold != nil {
		return policy.GetHighStakesThreshold()
	}
	return defaultHighStakesThreshold
}

func policyLowComplexityCeiling(policy *agentpb.ModelRoutingPolicy) float64 {
	if policy.LowComplexityCeiling != nil {
		return policy.GetLowComplexityCeiling()
	}
	return defaultLowComplexityCeiling
}

func policyMediumComplexityCeiling(policy *agentpb.ModelRoutingPolicy) float64 {
	if policy.MediumComplexityCeiling != nil {
		return policy.GetMediumComplexityCeiling()
	}
	return defaultMediumComplexityCeiling
}

// recordFailure marks the model's provider as temporarily degraded after a transient error.
func (r *modelRouter) recordFailure(model string) {
	if r == nil {
		return
	}
	provider := modelProvider(model)
	if provider == "" {
		return
	}
	r.healthMutex.Lock()
	r.providerToLastFailure[provider] = r.now()
	r.healthMutex.Unlock()
}

// recordSuccess clears any transient degradation mark for the model's provider.
func (r *modelRouter) recordSuccess(model string) {
	if r == nil {
		return
	}
	provider := modelProvider(model)
	if provider == "" {
		return
	}
	r.healthMutex.Lock()
	delete(r.providerToLastFailure, provider)
	r.healthMutex.Unlock()
}

func (r *modelRouter) isUnhealthy(model string) bool {
	provider := modelProvider(model)
	if provider == "" {
		return false
	}
	r.healthMutex.Lock()
	lastFailure, ok := r.providerToLastFailure[provider]
	r.healthMutex.Unlock()
	if !ok {
		return false
	}
	return r.now().Sub(lastFailure) < providerFailureWindow
}

func modelProvider(model string) string {
	modelRn, err := aipb.ParseModelRn(model)
	if err != nil {
		return ""
	}
	return modelRn.Provider
}

// resolveOwnerRouting resolves the effective policy and allowed models for an owner (user > org > default).
func (r *modelRouter) resolveOwnerRouting(owner *agentpb.UserRn) (string, *agentpb.ModelRoutingPolicy, map[string]struct{}) {
	ownerToRouting := r.configuration.GetOwnerToRouting()
	organizationRouting := ownerToRouting[owner.OrganizationRn().String()]
	userRouting := ownerToRouting[owner.String()]

	policyName := cmp.Or(userRouting.GetPolicy(), organizationRouting.GetPolicy(), r.configuration.GetDefaultPolicy())
	policy := r.configuration.GetPolicies()[policyName]

	var allowedModels []string
	switch {
	case len(userRouting.GetAllowedModels()) > 0:
		allowedModels = userRouting.GetAllowedModels()
	case len(organizationRouting.GetAllowedModels()) > 0:
		allowedModels = organizationRouting.GetAllowedModels()
	}
	if len(allowedModels) == 0 {
		return policyName, policy, nil
	}
	allowedModelSet := make(map[string]struct{}, len(allowedModels))
	for _, model := range allowedModels {
		allowedModelSet[model] = struct{}{}
	}
	return policyName, policy, allowedModelSet
}

func (r *modelRouter) pickCandidate(bucket *agentpb.ModelRoutingCandidates, allowedModelSet map[string]struct{}, selectionKey string) *agentpb.ModelRoutingCandidate {
	var allowed []*agentpb.ModelRoutingCandidate
	var healthy []*agentpb.ModelRoutingCandidate
	for _, candidate := range bucket.GetCandidates() {
		if allowedModelSet != nil {
			if _, ok := allowedModelSet[candidate.GetModel()]; !ok {
				continue
			}
		}
		allowed = append(allowed, candidate)
		if !r.isUnhealthy(candidate.GetModel()) {
			healthy = append(healthy, candidate)
		}
	}
	pool := healthy
	if len(pool) == 0 {
		pool = allowed
	}
	if len(pool) == 0 {
		return nil
	}
	return selectCandidate(pool, selectionKey)
}

// selectCandidate picks from pool by deterministic weighted sampling when any candidate has weight > 0, else list order.
func selectCandidate(pool []*agentpb.ModelRoutingCandidate, selectionKey string) *agentpb.ModelRoutingCandidate {
	var totalWeight float64
	var weighted []*agentpb.ModelRoutingCandidate
	for _, candidate := range pool {
		if candidate.GetWeight() > 0 {
			totalWeight += candidate.GetWeight()
			weighted = append(weighted, candidate)
		}
	}
	if len(weighted) == 0 {
		return pool[0]
	}
	if len(weighted) == 1 {
		return weighted[0]
	}
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(selectionKey))
	target := (float64(hasher.Sum64()) / float64(math.MaxUint64)) * totalWeight
	var cumulative float64
	for _, candidate := range weighted {
		cumulative += candidate.GetWeight()
		if target < cumulative {
			return candidate
		}
	}
	return weighted[len(weighted)-1]
}

type complexityCandidates struct {
	policyName string
	policy     *agentpb.ModelRoutingPolicy
	low        *agentpb.ModelRoutingCandidate
	medium     *agentpb.ModelRoutingCandidate
	high       *agentpb.ModelRoutingCandidate
}

// resolveCandidates resolves the best candidate per complexity level for the owner, falling back across levels when an
// owner's allowed models cover only a subset.
func (r *modelRouter) resolveCandidates(owner *agentpb.UserRn, selectionKey string) (complexityCandidates, error) {
	policyName, policy, allowedModelSet := r.resolveOwnerRouting(owner)
	if policy == nil {
		return complexityCandidates{}, status.Errorf(codes.Internal, "routing policy %q not found", policyName).Err()
	}
	low := r.pickCandidate(policy.GetLow(), allowedModelSet, selectionKey+"/low")
	medium := r.pickCandidate(policy.GetMedium(), allowedModelSet, selectionKey+"/medium")
	high := r.pickCandidate(policy.GetHigh(), allowedModelSet, selectionKey+"/high")
	// Missing lower buckets bias upward; a missing high bucket falls back downward.
	resolvedHigh := cmp.Or(high, medium, low)
	if resolvedHigh == nil {
		return complexityCandidates{}, status.Errorf(codes.PermissionDenied, "no auto-routable model is allowed for %s", owner.String()).Err()
	}
	resolvedMedium := cmp.Or(medium, resolvedHigh)
	resolvedLow := cmp.Or(low, resolvedMedium)
	return complexityCandidates{
		policyName: policyName,
		policy:     policy,
		low:        resolvedLow,
		medium:     resolvedMedium,
		high:       resolvedHigh,
	}, nil
}

func (r *modelRouter) hasEligibleCandidate(owner *agentpb.UserRn) bool {
	_, err := r.resolveCandidates(owner, "")
	return err == nil
}

func effectiveCandidate(candidate *agentpb.ModelRoutingCandidate, pinnedEffort aipb.ReasoningEffort) (string, aipb.ReasoningEffort) {
	effort := candidate.GetReasoningEffort()
	if pinnedEffort != aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED {
		effort = pinnedEffort
	}
	return candidate.GetModel(), effort
}

// resolveAutoModel classifies an auto-routed agent's opening message, persists the resolved model, reasoning effort,
// and model_selection under the turn's lease, and starts titling if the agent is untitled.
func (r *turnRunner) resolveAutoModel(ctx context.Context) error {
	if err := r.fence(ctx); err != nil {
		return err
	}
	selection, err := r.service.selectAgentModel(ctx, r.agent, r.last)
	if err != nil {
		return err
	}
	var updated *agentpb.Agent
	if err := r.transact(ctx, func(ctx context.Context, t *txn) error {
		agent, err := t.getAgent(ctx, r.agent.GetName())
		if err != nil {
			return err
		}
		// Respect an explicit model set concurrently (e.g. UpdateAgent) before routing finished.
		if agent.GetSpec().GetModel() == ai.AutoModel {
			if agent.Spec == nil {
				agent.Spec = &agentpb.AgentSpec{}
			}
			agent.Spec.Model = selection.GetModel()
			if agent.Spec.ReasoningEffort == aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED {
				agent.Spec.ReasoningEffort = selection.GetReasoningEffort()
			}
			agent.ModelSelection = selection
			if err := t.saveAgent(ctx, agent); err != nil {
				return err
			}
		}
		updated = agent
		return nil
	}); err != nil {
		return err
	}
	r.agent = updated
	r.startTitlingFromMessage(r.agent, r.last)
	return nil
}

// selectAgentModel classifies an auto-routed agent's opening message and picks a concrete model and reasoning effort.
func (s *Service) selectAgentModel(ctx context.Context, agent *agentpb.Agent, openingMessage *aipb.Message) (*agentpb.ModelSelection, error) {
	if s.modelRouter == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "auto model routing is not configured").Err()
	}
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	candidates, err := s.modelRouter.resolveCandidates(agentRn.UserRn(), agent.GetName())
	if err != nil {
		return nil, err
	}
	pinnedEffort := agent.GetSpec().GetReasoningEffort()
	lowModel, lowEffort := effectiveCandidate(candidates.low, pinnedEffort)
	mediumModel, mediumEffort := effectiveCandidate(candidates.medium, pinnedEffort)
	highModel, highEffort := effectiveCandidate(candidates.high, pinnedEffort)
	if lowModel == mediumModel && mediumModel == highModel && lowEffort == mediumEffort && mediumEffort == highEffort {
		return &agentpb.ModelSelection{
			Policy:          candidates.policyName,
			Complexity:      agentpb.ModelSelection_COMPLEXITY_MEDIUM,
			Model:           highModel,
			ReasoningEffort: highEffort,
			Reason:          "Only one eligible model",
		}, nil
	}

	inputText := routingInputText(openingMessage)
	if inputText == "" {
		return &agentpb.ModelSelection{
			Policy:          candidates.policyName,
			Complexity:      agentpb.ModelSelection_COMPLEXITY_HIGH,
			Model:           highModel,
			ReasoningEffort: highEffort,
			Reason:          "No text to classify; using default model",
			Fallback:        true,
		}, nil
	}

	decisionCtx, cancel := context.WithTimeout(ctx, s.modelRouter.decisionTimeout())
	defer cancel()
	createDecisionRequest := &aiservicepb.CreateDecisionRequest{
		Parent: (&aipb.OrganizationRn{Organization: agentRn.Organization}).UserRn(agentRn.User).String(),
		Decision: &aipb.Decision{
			Model: s.modelRouter.configuration.GetDecisionModel(),
			Labels: map[string]string{
				agentpb.Labels.Agent.GetKey():   agentRn.Agent,
				agentpb.Labels.Purpose.GetKey(): agentpb.Labels.Purpose.Route,
			},
			Input:     []*aipb.Block{ai.NewTextBlock(inputText)},
			Questions: routingQuestions(),
		},
		RequestId: uuid.NewV5(decisionNamespace, "agent-route/"+agent.GetName()).String(),
	}
	decision, err := s.aiServiceClient.CreateDecision(s.asService(decisionCtx), createDecisionRequest)
	if err != nil {
		s.log.Warn("routing agent model failed; falling back to high complexity", "agent", agent.GetName(), "error", err)
		return &agentpb.ModelSelection{
			Policy:          candidates.policyName,
			Complexity:      agentpb.ModelSelection_COMPLEXITY_HIGH,
			Model:           highModel,
			ReasoningEffort: highEffort,
			Reason:          "Router unavailable; using default model",
			Fallback:        true,
		}, nil
	}

	complexity, reason := classifyDecision(candidates.policy, decision)
	var chosen *agentpb.ModelRoutingCandidate
	switch complexity {
	case agentpb.ModelSelection_COMPLEXITY_LOW:
		chosen = candidates.low
	case agentpb.ModelSelection_COMPLEXITY_MEDIUM:
		chosen = candidates.medium
	default:
		complexity = agentpb.ModelSelection_COMPLEXITY_HIGH
		chosen = candidates.high
	}
	model, effort := effectiveCandidate(chosen, pinnedEffort)
	return &agentpb.ModelSelection{
		Decision:        decision.GetName(),
		Policy:          candidates.policyName,
		Complexity:      complexity,
		Model:           model,
		ReasoningEffort: effort,
		Reason:          reason,
	}, nil
}

func classifyDecision(policy *agentpb.ModelRoutingPolicy, decision *aipb.Decision) (agentpb.ModelSelection_Complexity, string) {
	questionIDToAnswer := make(map[string]*aipb.Answer, len(decision.GetAnswers()))
	for _, answer := range decision.GetAnswers() {
		questionIDToAnswer[answer.GetQuestionId()] = answer
	}
	taskKindAnswer := questionIDToAnswer["task_kind"]
	complexityAnswer := questionIDToAnswer["complexity"]
	highStakesAnswer := questionIDToAnswer["high_stakes"]
	if taskKindAnswer == nil || complexityAnswer == nil || highStakesAnswer == nil ||
		taskKindAnswer.GetRefusal() != nil || complexityAnswer.GetRefusal() != nil || highStakesAnswer.GetRefusal() != nil {
		return agentpb.ModelSelection_COMPLEXITY_HIGH, "Incomplete classification; using default model"
	}

	highStakesProbability := highStakesAnswer.GetBoolean().GetProbability()
	if highStakesProbability >= policyHighStakesThreshold(policy) {
		return agentpb.ModelSelection_COMPLEXITY_HIGH, fmt.Sprintf("High-stakes task (%d%%)", percent(highStakesProbability))
	}

	complexityScore := complexityAnswer.GetScore().GetScore()
	optionToProbability := taskKindAnswer.GetChoice().GetProbabilities()
	lookupProbability := optionToProbability["lookup"]
	simpleProbability := lookupProbability + optionToProbability["routine"]
	threshold := policyDowngradeThreshold(policy)

	if lookupProbability >= threshold && complexityScore <= policyLowComplexityCeiling(policy) {
		return agentpb.ModelSelection_COMPLEXITY_LOW, fmt.Sprintf("Quick lookup (%d%% confidence)", percent(lookupProbability))
	}
	if simpleProbability >= threshold && complexityScore <= policyMediumComplexityCeiling(policy) {
		return agentpb.ModelSelection_COMPLEXITY_MEDIUM, fmt.Sprintf("Routine task (%d%% confidence)", percent(simpleProbability))
	}
	return agentpb.ModelSelection_COMPLEXITY_HIGH, fmt.Sprintf("Complex task (complexity %.1f/2)", complexityScore)
}

func percent(probability float64) int {
	return int(math.Round(probability * 100))
}

func routingInputText(message *aipb.Message) string {
	var parts []string
	var images, documents int
	for _, block := range message.GetBlocks() {
		switch {
		case block.GetText() != "":
			parts = append(parts, block.GetText())
		case block.GetImage() != nil:
			images++
		case block.GetDocument() != nil:
			documents++
		}
	}
	if images > 0 {
		parts = append(parts, fmt.Sprintf("[%d attached image(s)]", images))
	}
	if documents > 0 {
		parts = append(parts, fmt.Sprintf("[%d attached document(s)]", documents))
	}
	text := strings.TrimSpace(strings.Join(parts, "\n"))
	if runes := []rune(text); len(runes) > routingInputMaxLength {
		text = string(runes[:routingInputMaxLength])
	}
	return text
}

func routingQuestions() []*aipb.Question {
	return []*aipb.Question{
		{
			Id:           "task_kind",
			Instructions: "Classify the kind of work this user request asks an AI agent to perform.",
			Kind: &aipb.Question_Choice{
				Choice: &aipb.ChoiceQuestion{
					Options: map[string]string{
						"lookup":       "Simple factual lookup, status check, short explanation, listing, or quick one-step question.",
						"routine":      "Straightforward small-scope edit, formatting, simple query, draft, or clear small fix.",
						"engineering":  "Multi-step implementation, debugging, code review, multi-file change, or deep data investigation.",
						"architecture": "Complex system design, cross-service refactor, ambiguous open-ended problem, or deep analysis.",
					},
				},
			},
		},
		{
			Id:           "complexity",
			Instructions: "Rate the reasoning depth and multi-step planning required to handle this request well.",
			Kind: &aipb.Question_Score{
				Score: &aipb.ScoreQuestion{
					Levels: []string{
						"Low: straightforward request with clear scope and minimal reasoning required.",
						"Medium: moderate reasoning or a few coordinated steps.",
						"High: deep reasoning, multi-step planning, subtlety, or ambiguity.",
					},
				},
			},
		},
		{
			Id:           "high_stakes",
			Instructions: "Does this request involve high-stakes work where subtle errors are costly?",
			Kind: &aipb.Question_Boolean{
				Boolean: &aipb.BooleanQuestion{
					TrueDescription:  "Production incident, security or authentication, billing or payments, database migration, destructive action, or irreversible decision.",
					FalseDescription: "Low-stakes work where mistakes are minor and easy to correct.",
				},
			},
		},
	}
}
