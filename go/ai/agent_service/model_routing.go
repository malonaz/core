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
	defaultNeedsContextThreshold        = 0.60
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

func policyNeedsContextThreshold(policy *agentpb.ModelRoutingPolicy) float64 {
	if policy.NeedsContextThreshold != nil {
		return policy.GetNeedsContextThreshold()
	}
	return defaultNeedsContextThreshold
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

func (r *modelRouter) pickCandidate(tier *agentpb.ModelRoutingTier, allowedModelSet map[string]struct{}, selectionKey string) *agentpb.ModelRoutingCandidate {
	var allowed []*agentpb.ModelRoutingCandidate
	var healthy []*agentpb.ModelRoutingCandidate
	for _, candidate := range tier.GetCandidates() {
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

type resolvedTier struct {
	id        string
	candidate *agentpb.ModelRoutingCandidate
}

type resolvedPolicyTiers struct {
	policyName string
	policy     *agentpb.ModelRoutingPolicy
	tiers      []resolvedTier
}

// resolveTiers resolves the best candidate per tier for the owner, falling back across tiers when an owner's allowed
// models cover only a subset of tiers.
func (r *modelRouter) resolveTiers(owner *agentpb.UserRn, selectionKey string) (resolvedPolicyTiers, error) {
	policyName, policy, allowedModelSet := r.resolveOwnerRouting(owner)
	if policy == nil {
		return resolvedPolicyTiers{}, status.Errorf(codes.Internal, "routing policy %q not found", policyName).Err()
	}
	policyTiers := policy.GetTiers()
	if len(policyTiers) == 0 {
		return resolvedPolicyTiers{}, status.Errorf(codes.Internal, "routing policy %q has no tiers", policyName).Err()
	}

	picked := make([]*agentpb.ModelRoutingCandidate, len(policyTiers))
	for i, tier := range policyTiers {
		picked[i] = r.pickCandidate(tier, allowedModelSet, selectionKey+"/"+tier.GetId())
	}

	// Missing lower tiers bias upward; a missing top tier falls back downward.
	topIndex := len(policyTiers) - 1
	resolvedTop := picked[topIndex]
	for i := topIndex - 1; resolvedTop == nil && i >= 0; i-- {
		resolvedTop = picked[i]
	}
	if resolvedTop == nil {
		return resolvedPolicyTiers{}, status.Errorf(codes.PermissionDenied, "no auto-routable model is allowed for %s", owner.String()).Err()
	}

	resolved := make([]resolvedTier, len(policyTiers))
	resolved[topIndex] = resolvedTier{id: policyTiers[topIndex].GetId(), candidate: resolvedTop}
	for i := topIndex - 1; i >= 0; i-- {
		candidate := picked[i]
		if candidate == nil {
			candidate = resolved[i+1].candidate
		}
		resolved[i] = resolvedTier{id: policyTiers[i].GetId(), candidate: candidate}
	}
	return resolvedPolicyTiers{
		policyName: policyName,
		policy:     policy,
		tiers:      resolved,
	}, nil
}

func (r *modelRouter) hasEligibleCandidate(owner *agentpb.UserRn) bool {
	_, err := r.resolveTiers(owner, "")
	return err == nil
}

func effectiveCandidate(candidate *agentpb.ModelRoutingCandidate, pinnedEffort aipb.ReasoningEffort) (string, aipb.ReasoningEffort) {
	effort := candidate.GetReasoningEffort()
	if pinnedEffort != aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED {
		effort = pinnedEffort
	}
	return candidate.GetModel(), effort
}

// resolveAutoModel classifies an auto-routed agent's opening message (or post-scout context) and either locks the
// resolved model under the turn's lease, or returns a non-nil scout route when the opening message needs a first tool
// round to fetch referenced context (e.g. a bare ticket or PR link).
func (r *turnRunner) resolveAutoModel(ctx context.Context) (*agentpb.ModelSelection, error) {
	if err := r.fence(ctx); err != nil {
		return nil, err
	}
	scouted := r.assistantMessage != nil
	var inputText string
	titleMessage := r.last
	if scouted {
		contextText, openingMessage := r.routingContextText(ctx)
		inputText = contextText
		if openingMessage != nil {
			titleMessage = openingMessage
		}
	} else {
		inputText = routingInputText(r.last)
	}
	route, deferForScout, err := r.service.routeAgentModel(ctx, r.agent, inputText, !scouted, scouted)
	if err != nil {
		return nil, err
	}
	if deferForScout {
		return route, nil
	}
	if err := r.commitModelSelection(ctx, route, titleMessage); err != nil {
		return nil, err
	}
	return nil, nil
}

// commitModelSelection persists the resolved model, reasoning effort, and model_selection under the turn's lease, and starts
// titling if the agent is untitled.
func (r *turnRunner) commitModelSelection(ctx context.Context, route *agentpb.ModelSelection, titleMessage *aipb.Message) error {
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
			agent.Spec.Model = route.GetModel()
			if agent.Spec.ReasoningEffort == aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED {
				agent.Spec.ReasoningEffort = route.GetReasoningEffort()
			}
			agent.ModelSelection = route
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
	r.startTitlingFromMessage(r.agent, titleMessage)
	return nil
}

// routingContextText reads the chat's non-system history after a scout round so final classification sees both the
// user's opening message and the fetched tool results. Falls back to r.last if listing messages fails.
func (r *turnRunner) routingContextText(ctx context.Context) (string, *aipb.Message) {
	listMessagesRequest := &aiservicepb.ListMessagesRequest{
		Parent:  r.agent.GetChat(),
		Filter:  ai.HistoryFilter,
		OrderBy: "create_time asc",
	}
	messages, err := aip.Paginate[*aipb.Message](ctx, listMessagesRequest, r.service.aiServiceClient.ListMessages)
	if err != nil {
		r.service.log.Warn("listing messages for post-scout routing; falling back to latest message", "agent", r.agent.GetName(), "error", err)
		return routingInputText(r.last), nil
	}
	var openingMessage *aipb.Message
	var parts []string
	for _, message := range messages {
		switch message.GetRole() {
		case aipb.Role_ROLE_SYSTEM:
			continue
		case aipb.Role_ROLE_USER:
			if openingMessage == nil {
				openingMessage = message
			}
			if text := routingInputText(message); text != "" {
				parts = append(parts, "User: "+text)
			}
		case aipb.Role_ROLE_ASSISTANT:
			for _, block := range message.GetBlocks() {
				switch {
				case block.GetText() != "":
					parts = append(parts, "Assistant: "+block.GetText())
				case block.GetToolCall() != nil:
					parts = append(parts, fmt.Sprintf("Tool call (%s)", block.GetToolCall().GetName()))
				}
			}
		case aipb.Role_ROLE_TOOL:
			for _, block := range message.GetBlocks() {
				if toolResult := block.GetToolResult(); toolResult != nil {
					if text := toolResultText(toolResult); text != "" {
						parts = append(parts, fmt.Sprintf("Tool result (%s): %s", toolResult.GetToolName(), text))
					}
				}
			}
		}
	}
	return truncateRunes(strings.TrimSpace(strings.Join(parts, "\n")), routingInputMaxLength), openingMessage
}

func toolResultText(toolResult *aipb.ToolResult) string {
	switch {
	case toolResult.GetContent() != "":
		return toolResult.GetContent()
	case toolResult.GetStructuredContent() != nil:
		if bytes, err := ai.JSONMarshal(toolResult.GetStructuredContent()); err == nil {
			return string(bytes)
		}
	case toolResult.GetError() != nil:
		return "error: " + toolResult.GetError().GetMessage()
	case toolResult.GetContentBlocks() != nil:
		var parts []string
		for _, block := range toolResult.GetContentBlocks().GetBlocks() {
			if block.GetText() != "" {
				parts = append(parts, block.GetText())
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

// routeAgentModel classifies an auto-routed agent's input and picks a concrete model and reasoning effort.
// When allowScout is true and the classifier determines external context must be fetched first, it returns the
// cheapest-tier scout route with deferForScout = true.
func (s *Service) routeAgentModel(ctx context.Context, agent *agentpb.Agent, inputText string, allowScout, scouted bool) (*agentpb.ModelSelection, bool, error) {
	if s.modelRouter == nil {
		return nil, false, status.Errorf(codes.FailedPrecondition, "auto model routing is not configured").Err()
	}
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, false, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	resolved, err := s.modelRouter.resolveTiers(agentRn.UserRn(), agent.GetName())
	if err != nil {
		return nil, false, err
	}
	pinnedEffort := agent.GetSpec().GetReasoningEffort()
	fallbackTier := resolved.tiers[len(resolved.tiers)-1]
	fallbackModel, fallbackEffort := effectiveCandidate(fallbackTier.candidate, pinnedEffort)

	allSame := true
	for _, tier := range resolved.tiers[:len(resolved.tiers)-1] {
		model, effort := effectiveCandidate(tier.candidate, pinnedEffort)
		if model != fallbackModel || effort != fallbackEffort {
			allSame = false
			break
		}
	}
	if allSame {
		return &agentpb.ModelSelection{
			Policy:          resolved.policyName,
			Tier:            fallbackTier.id,
			Model:           fallbackModel,
			ReasoningEffort: fallbackEffort,
			Reason:          "Only one eligible model",
			Scouted:         scouted,
		}, false, nil
	}

	if inputText == "" {
		return &agentpb.ModelSelection{
			Policy:          resolved.policyName,
			Tier:            fallbackTier.id,
			Model:           fallbackModel,
			ReasoningEffort: fallbackEffort,
			Reason:          "No text to classify; using default tier",
			Fallback:        true,
			Scouted:         scouted,
		}, false, nil
	}

	canScout := allowScout && policyNeedsContextThreshold(resolved.policy) < 1
	requestIDKey := "agent-route/" + agent.GetName()
	if scouted {
		requestIDKey = "agent-route-resolved/" + agent.GetName()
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
			Questions: routingQuestions(resolved.policy, canScout),
		},
		RequestId: uuid.NewV5(decisionNamespace, requestIDKey).String(),
	}
	decision, err := s.aiServiceClient.CreateDecision(s.asService(decisionCtx), createDecisionRequest)
	if err != nil {
		s.log.Warn("routing agent model failed; falling back to default tier", "agent", agent.GetName(), "tier", fallbackTier.id, "error", err)
		return &agentpb.ModelSelection{
			Policy:          resolved.policyName,
			Tier:            fallbackTier.id,
			Model:           fallbackModel,
			ReasoningEffort: fallbackEffort,
			Reason:          "Router unavailable; using default tier",
			Fallback:        true,
			Scouted:         scouted,
		}, false, nil
	}

	tierIndex, reason, deferForScout := classifyDecision(resolved.policy, decision, canScout)
	chosen := resolved.tiers[tierIndex]
	model, effort := effectiveCandidate(chosen.candidate, pinnedEffort)
	return &agentpb.ModelSelection{
		Decision:        decision.GetName(),
		Policy:          resolved.policyName,
		Tier:            chosen.id,
		Model:           model,
		ReasoningEffort: effort,
		Reason:          reason,
		Scouted:         scouted || deferForScout,
	}, deferForScout, nil
}

func classifyDecision(policy *agentpb.ModelRoutingPolicy, decision *aipb.Decision, canScout bool) (int, string, bool) {
	tiers := policy.GetTiers()
	topIndex := len(tiers) - 1

	questionIDToAnswer := make(map[string]*aipb.Answer, len(decision.GetAnswers()))
	for _, answer := range decision.GetAnswers() {
		questionIDToAnswer[answer.GetQuestionId()] = answer
	}
	tierAnswer := questionIDToAnswer["tier"]
	highStakesAnswer := questionIDToAnswer["high_stakes"]
	if tierAnswer == nil || highStakesAnswer == nil ||
		tierAnswer.GetRefusal() != nil || highStakesAnswer.GetRefusal() != nil ||
		tierAnswer.GetChoice() == nil || highStakesAnswer.GetBoolean() == nil {
		return topIndex, fmt.Sprintf("Incomplete classification; using %s tier", tiers[topIndex].GetId()), false
	}

	highStakesProbability := highStakesAnswer.GetBoolean().GetProbability()
	if highStakesProbability >= policyHighStakesThreshold(policy) {
		return topIndex, fmt.Sprintf("High-stakes task (%d%%)", percent(highStakesProbability)), false
	}

	if canScout {
		needsContextAnswer := questionIDToAnswer["needs_context"]
		if needsContextAnswer != nil && needsContextAnswer.GetRefusal() == nil && needsContextAnswer.GetBoolean() != nil {
			needsContextProbability := needsContextAnswer.GetBoolean().GetProbability()
			if needsContextProbability >= policyNeedsContextThreshold(policy) {
				return 0, fmt.Sprintf("Scouted on %s tier (%d%% needs context)", tiers[0].GetId(), percent(needsContextProbability)), true
			}
		}
	}

	optionToProbability := tierAnswer.GetChoice().GetProbabilities()
	threshold := policyDowngradeThreshold(policy)
	var cumulativeProbability float64
	for i := range topIndex {
		tierID := tiers[i].GetId()
		cumulativeProbability += optionToProbability[tierID]
		if cumulativeProbability >= threshold {
			return i, fmt.Sprintf("Matched %s tier (%d%% confidence)", tierID, percent(cumulativeProbability)), false
		}
	}
	topID := tiers[topIndex].GetId()
	return topIndex, fmt.Sprintf("Escalated to %s tier (%d%%)", topID, percent(optionToProbability[topID])), false
}

func percent(probability float64) int {
	return int(math.Round(probability * 100))
}

func truncateRunes(text string, maxLength int) string {
	if runes := []rune(text); len(runes) > maxLength {
		return string(runes[:maxLength])
	}
	return text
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
	return truncateRunes(strings.TrimSpace(strings.Join(parts, "\n")), routingInputMaxLength)
}

func routingQuestions(policy *agentpb.ModelRoutingPolicy, includeNeedsContext bool) []*aipb.Question {
	tierIDToDescription := make(map[string]string, len(policy.GetTiers()))
	for _, tier := range policy.GetTiers() {
		tierIDToDescription[tier.GetId()] = tier.GetDescription()
	}
	questions := []*aipb.Question{
		{
			Id:           "tier",
			Instructions: "Select the tier that best matches the work this user request asks an AI agent to perform.",
			Kind: &aipb.Question_Choice{
				Choice: &aipb.ChoiceQuestion{
					Options: tierIDToDescription,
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
	if includeNeedsContext {
		questions = append(questions, &aipb.Question{
			Id:           "needs_context",
			Instructions: "Does this request depend on an external reference (ticket key, issue/PR URL, link, or file) whose actual scope is not visible in the message?",
			Kind: &aipb.Question_Boolean{
				Boolean: &aipb.BooleanQuestion{
					TrueDescription:  "The message is primarily a bare ticket/issue/PR link, ID, or opaque pointer whose complexity can only be judged after fetching it.",
					FalseDescription: "The message itself describes the task clearly enough to judge its complexity.",
				},
			},
		})
	}
	return questions
}
