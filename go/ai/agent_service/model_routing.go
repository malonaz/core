package agent_service

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"strings"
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
	defaultHighStakesThreshold          = 0.50
	defaultNeedsContextThreshold        = 0.60
	// Skip scouting when the opening message is already confident it belongs at the top level.
	scoutSkipTopLevelThreshold = 0.65
	routingInputMaxLength      = 8000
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
}

func newModelRouter(configuration *agentpb.ModelRoutingConfiguration) *modelRouter {
	return &modelRouter{configuration: configuration}
}

func (r *modelRouter) decisionTimeout() time.Duration {
	if timeout := r.configuration.GetDecisionTimeout(); timeout != nil {
		return timeout.AsDuration()
	}
	return defaultDecisionTimeout
}

func optionalFloat64(value *float64, fallback float64) float64 {
	if value != nil {
		return *value
	}
	return fallback
}

// hasPolicy reports whether policyName exists in the routing configuration.
func (r *modelRouter) hasPolicy(policyName string) bool {
	_, ok := r.configuration.GetPolicies()[policyName]
	return ok
}

// selectCandidate picks from candidates by deterministic weighted sampling when any candidate has weight > 0, else list order.
func selectCandidate(candidates []*agentpb.ModelRoutingCandidate, selectionKey string) *agentpb.ModelRoutingCandidate {
	var totalWeight float64
	var weighted []*agentpb.ModelRoutingCandidate
	for _, candidate := range candidates {
		if candidate.GetWeight() > 0 {
			totalWeight += candidate.GetWeight()
			weighted = append(weighted, candidate)
		}
	}
	if len(weighted) == 0 {
		return candidates[0]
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

type resolvedLevel struct {
	id        string
	candidate *agentpb.ModelRoutingCandidate
}

type resolvedPolicyLevels struct {
	policyName string
	policy     *agentpb.ModelRoutingPolicy
	levels     []resolvedLevel
}

// resolveLevels selects a candidate per level for policyName.
func (r *modelRouter) resolveLevels(policyName, selectionKey string) (resolvedPolicyLevels, error) {
	policy := r.configuration.GetPolicies()[policyName]
	if policy == nil {
		return resolvedPolicyLevels{}, status.Errorf(codes.InvalidArgument, "unknown auto model routing policy %q", policyName).Err()
	}
	policyLevels := policy.GetLevels()
	if len(policyLevels) == 0 {
		return resolvedPolicyLevels{}, status.Errorf(codes.Internal, "routing policy %q has no levels", policyName).Err()
	}
	resolved := make([]resolvedLevel, len(policyLevels))
	for i, level := range policyLevels {
		candidates := level.GetCandidates()
		if len(candidates) == 0 {
			return resolvedPolicyLevels{}, status.Errorf(codes.Internal, "routing level %q in policy %q has no candidates", level.GetId(), policyName).Err()
		}
		resolved[i] = resolvedLevel{
			id:        level.GetId(),
			candidate: selectCandidate(candidates, selectionKey+"/"+level.GetId()),
		}
	}
	return resolvedPolicyLevels{
		policyName: policyName,
		policy:     policy,
		levels:     resolved,
	}, nil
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
		if ai.IsAutoModel(agent.GetSpec().GetModel()) {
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
	if r.toolbox != nil {
		r.toolbox.agent = updated
	}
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
// first-level scout route with deferForScout = true.
func (s *Service) routeAgentModel(ctx context.Context, agent *agentpb.Agent, inputText string, allowScout, scouted bool) (*agentpb.ModelSelection, bool, error) {
	if s.modelRouter == nil {
		return nil, false, status.Errorf(codes.FailedPrecondition, "auto model routing is not configured").Err()
	}
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, false, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	policyName, ok := ai.AutoModelPolicy(agent.GetSpec().GetModel())
	if !ok {
		return nil, false, status.Errorf(codes.InvalidArgument, "model %q is not an auto routing model", agent.GetSpec().GetModel()).Err()
	}
	resolved, err := s.modelRouter.resolveLevels(policyName, agent.GetName())
	if err != nil {
		return nil, false, err
	}
	pinnedEffort := agent.GetSpec().GetReasoningEffort()
	fallbackLevel := resolved.levels[len(resolved.levels)-1]
	fallbackModel, fallbackEffort := effectiveCandidate(fallbackLevel.candidate, pinnedEffort)

	allSame := true
	for _, level := range resolved.levels[:len(resolved.levels)-1] {
		model, effort := effectiveCandidate(level.candidate, pinnedEffort)
		if model != fallbackModel || effort != fallbackEffort {
			allSame = false
			break
		}
	}
	if allSame {
		return &agentpb.ModelSelection{
			Policy:          resolved.policyName,
			Level:           fallbackLevel.id,
			Model:           fallbackModel,
			ReasoningEffort: fallbackEffort,
			Reason:          "Only one eligible model",
			Scouted:         scouted,
		}, false, nil
	}

	if inputText == "" {
		return &agentpb.ModelSelection{
			Policy:          resolved.policyName,
			Level:           fallbackLevel.id,
			Model:           fallbackModel,
			ReasoningEffort: fallbackEffort,
			Reason:          "No text to classify; using default level",
			Fallback:        true,
			Scouted:         scouted,
		}, false, nil
	}

	canScout := allowScout && optionalFloat64(resolved.policy.NeedsContextThreshold, defaultNeedsContextThreshold) < 1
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
		s.log.Warn("routing agent model failed; falling back to default level", "agent", agent.GetName(), "level", fallbackLevel.id, "error", err)
		return &agentpb.ModelSelection{
			Policy:          resolved.policyName,
			Level:           fallbackLevel.id,
			Model:           fallbackModel,
			ReasoningEffort: fallbackEffort,
			Reason:          "Router unavailable; using default level",
			Fallback:        true,
			Scouted:         scouted,
		}, false, nil
	}

	levelIndex, reason, deferForScout := classifyDecision(resolved.policy, decision, canScout)
	chosen := resolved.levels[levelIndex]
	model, effort := effectiveCandidate(chosen.candidate, pinnedEffort)
	return &agentpb.ModelSelection{
		Decision:        decision.GetName(),
		Policy:          resolved.policyName,
		Level:           chosen.id,
		Model:           model,
		ReasoningEffort: effort,
		Reason:          reason,
		Scouted:         scouted || deferForScout,
	}, deferForScout, nil
}

func classifyDecision(policy *agentpb.ModelRoutingPolicy, decision *aipb.Decision, canScout bool) (int, string, bool) {
	levels := policy.GetLevels()
	topIndex := len(levels) - 1

	questionIDToAnswer := make(map[string]*aipb.Answer, len(decision.GetAnswers()))
	for _, answer := range decision.GetAnswers() {
		questionIDToAnswer[answer.GetQuestionId()] = answer
	}
	levelAnswer := questionIDToAnswer["level"]
	highStakesAnswer := questionIDToAnswer["high_stakes"]
	if levelAnswer == nil || highStakesAnswer == nil ||
		levelAnswer.GetRefusal() != nil || highStakesAnswer.GetRefusal() != nil ||
		levelAnswer.GetChoice() == nil || highStakesAnswer.GetBoolean() == nil {
		return topIndex, fmt.Sprintf("Incomplete classification; using %s level", levels[topIndex].GetId()), false
	}

	highStakesProbability := highStakesAnswer.GetBoolean().GetProbability()
	if highStakesProbability >= optionalFloat64(policy.HighStakesThreshold, defaultHighStakesThreshold) {
		return topIndex, fmt.Sprintf("High-stakes task (%d%%)", percent(highStakesProbability)), false
	}

	optionToProbability := levelAnswer.GetChoice().GetProbabilities()
	if canScout && optionToProbability[levels[topIndex].GetId()] < scoutSkipTopLevelThreshold {
		needsContextAnswer := questionIDToAnswer["needs_context"]
		if needsContextAnswer != nil && needsContextAnswer.GetRefusal() == nil && needsContextAnswer.GetBoolean() != nil {
			needsContextProbability := needsContextAnswer.GetBoolean().GetProbability()
			if needsContextProbability >= optionalFloat64(policy.NeedsContextThreshold, defaultNeedsContextThreshold) {
				return 0, fmt.Sprintf("Scouted on %s level (%d%% needs context)", levels[0].GetId(), percent(needsContextProbability)), true
			}
		}
	}

	threshold := optionalFloat64(policy.DowngradeConfidenceThreshold, defaultDowngradeConfidenceThreshold)
	var cumulativeProbability float64
	for i := range topIndex {
		levelID := levels[i].GetId()
		cumulativeProbability += optionToProbability[levelID]
		if cumulativeProbability >= threshold {
			return i, fmt.Sprintf("Matched %s level (%d%% confidence)", levelID, percent(cumulativeProbability)), false
		}
	}
	topID := levels[topIndex].GetId()
	return topIndex, fmt.Sprintf("Escalated to %s level (%d%%)", topID, percent(optionToProbability[topID])), false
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
	levelIDToDescription := make(map[string]string, len(policy.GetLevels()))
	for _, level := range policy.GetLevels() {
		levelIDToDescription[level.GetId()] = level.GetDescription()
	}
	questions := []*aipb.Question{
		{
			Id:           "level",
			Instructions: "Select the complexity level that best matches the work this user request asks an AI agent to perform.",
			Kind: &aipb.Question_Choice{
				Choice: &aipb.ChoiceQuestion{
					Options: levelIDToDescription,
				},
			},
		},
		{
			Id:           "high_stakes",
			Instructions: "Does the action requested in this message execute or modify high-stakes systems where subtle errors are costly?",
			Kind: &aipb.Question_Boolean{
				Boolean: &aipb.BooleanQuestion{
					TrueDescription:  "Implementing, modifying, debugging, triaging, or taking irreversible action on production incidents, security vulnerabilities or authentication, billing or payments, database migrations, or destructive operations.",
					FalseDescription: "Read-only lookups, explanations, summaries, or routine reversible tasks (such as tracker updates, assigning or commenting on issues, or status checks), even when they mention or reference high-stakes topics.",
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
