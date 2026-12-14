package agent_service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/ai/agent/model"
	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aiservicepb "github.com/malonaz/core/genproto/ai/ai_service/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

var agentNamespace = aip.MustGetUUIDNamespace(&agentpb.Agent{})

// CreateAgent creates an idle agent, from a definition or ad-hoc, with the chat holding its transcript.
func (s *Service) CreateAgent(ctx context.Context, request *agentservicepb.CreateAgentRequest) (*agentpb.Agent, error) {
	userRn, err := agentpb.ParseUserRn(request.Parent)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent: %v", err).Err()
	}
	// Before any check: a replay returns its agent whatever the request or the definition now says.
	if request.RequestId != "" {
		agentModel, err := s.agentPostgresStore.GetAgentByRequestID(ctx, userRn.Organization, userRn.User, request.RequestId)
		if err == nil {
			agent, err := agentModel.ToPb()
			if err != nil {
				return nil, status.Errorf(codes.Internal, "converting agent from model to pb: %v", err).Err()
			}
			return agent, nil
		}
		if !errors.Is(err, model.ErrAgentNotExist) {
			return nil, status.Errorf(codes.Internal, "getting agent by request id: %v", err).Err()
		}
	}
	if err := s.checkSpendLimit(ctx, userRn); err != nil {
		return nil, err
	}
	agentID := request.AgentId
	if agentID == "" {
		agentID = aip.NewSystemGeneratedBase32ResourceID()
	}
	requestID := request.RequestId
	if requestID == "" {
		requestID = uuid.MustNewV7().String()
	}
	agentRn := userRn.AgentRn(agentID)
	// Clients set only these fields: every other one is the service's.
	agent := &agentpb.Agent{
		Name:        agentRn.String(),
		Labels:      request.Agent.Labels,
		Annotations: request.Agent.Annotations,
		Title:       request.Agent.Title,
		Definition:  request.Agent.Definition,
		Spec:        request.Agent.Spec,
		ParentAgent: request.Agent.ParentAgent,
		State:       agentpb.Agent_STATE_IDLE,
	}

	var parentAgent *agentpb.Agent
	if agent.ParentAgent != "" {
		if parentAgent, err = s.getLiveParentAgent(ctx, agentRn, agent.ParentAgent); err != nil {
			return nil, err
		}
	}
	if agent.Definition != "" {
		if agent.Spec, err = s.definitionSpec(ctx, agentRn, agent.Definition, agent.Spec, parentAgent); err != nil {
			return nil, err
		}
	}
	if policyName, ok := ai.AutoModelPolicy(agent.Spec.GetModel()); ok {
		if s.modelRouter == nil {
			return nil, status.Errorf(codes.FailedPrecondition, "auto model routing is not configured").Err()
		}
		if !s.modelRouter.hasPolicy(policyName) {
			return nil, status.Errorf(codes.InvalidArgument, "unknown auto model routing policy %q", policyName).Err()
		}
	}
	if err := s.validateTools(agent.Spec); err != nil {
		return nil, err
	}
	if agent.Spec != nil {
		// The service bounds every tree's depth, and a sub-agent launches sub-agents one level less deep than its parent may.
		agent.Spec = proto.CloneOf(agent.Spec)
		depth := min(agent.Spec.GetMaxSubAgentDepth(), s.maxSubAgentDepth(userRn))
		if parentAgent != nil {
			depth = min(depth, parentAgent.GetSpec().GetMaxSubAgentDepth()-1)
		}
		agent.Spec.MaxSubAgentDepth = max(0, depth)
	}

	// The chat is created outside the transaction, which may be retried; its request id makes replays reuse it. Agent
	// ids match label values: lowercase letters, digits and hyphens.
	createChatRequest := &aiservicepb.CreateChatRequest{
		Parent:    (&aipb.OrganizationRn{Organization: userRn.Organization}).UserRn(userRn.User).String(),
		Chat:      &aipb.Chat{Title: agent.Title, Labels: map[string]string{agentpb.Labels.Agent.GetKey(): agentID}},
		RequestId: uuid.NewV5(agentNamespace, requestID).String(),
	}
	chat, err := s.aiServiceClient.CreateChat(s.asService(ctx), createChatRequest)
	if err != nil {
		return nil, status.FromError(err, "creating chat").Err()
	}
	agent.Chat = chat.Name

	var createdAgent *agentpb.Agent
	if err := s.transact(ctx, func(ctx context.Context, t *txn) error {
		var err error
		createdAgent, err = t.createAgent(ctx, requestID, proto.CloneOf(agent))
		return err
	}); err != nil {
		return nil, err
	}
	return createdAgent, nil
}

// createAgent inserts an agent. A replayed request id returns the agent it created, whose id may differ.
func (t *txn) createAgent(ctx context.Context, requestID string, agent *agentpb.Agent) (*agentpb.Agent, error) {
	agent.RootAgent = agent.Name
	if agent.ParentAgent != "" {
		// Locked, so a parent being deleted never gains a child.
		parentAgent, err := t.getAgent(ctx, agent.ParentAgent)
		if err != nil {
			return nil, err
		}
		if parentAgent.DeleteTime != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "parent agent %s is deleted", agent.ParentAgent).Err()
		}
		agent.RootAgent = parentAgent.RootAgent
	}
	agent.CreateTime = timestamppb.New(t.now)
	agent.UpdateTime = agent.CreateTime
	var err error
	if agent.Etag, err = aip.ComputeETag(agent); err != nil {
		return nil, status.Errorf(codes.Internal, "computing etag: %v", err).Err()
	}
	agentModel, err := model.AgentFromPb(agent)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting agent from pb to model: %v", err).Err()
	}
	agentModel, inserted, err := t.InsertAgent(ctx, requestID, agentModel)
	if err != nil {
		if errors.Is(err, model.ErrAgentAlreadyExists) {
			return nil, status.Errorf(codes.AlreadyExists, "agent %s already exists", agent.Name).Err()
		}
		return nil, fmt.Errorf("inserting agent: %w", err)
	}
	if agent, err = agentModel.ToPb(); err != nil {
		return nil, status.Errorf(codes.Internal, "converting agent from model to pb: %v", err).Err()
	}
	if inserted && agent.ParentAgent != "" {
		// Counted after the insert, so a replay is never refused, and under the parent's lock: siblings wait for it.
		childAgents, err := t.service.agentPostgresStore.ListChildAgents(ctx, agent.ParentAgent)
		if err != nil {
			return nil, fmt.Errorf("listing child agents: %w", err)
		}
		if maxSubAgents := t.service.opts.MaxSubAgents; len(childAgents) >= maxSubAgents {
			return nil, status.Errorf(codes.ResourceExhausted, "agent %s already has the %d live sub-agents an agent may have: give the task to one of them with message_agent",
				agent.ParentAgent, maxSubAgents).Err()
		}
		if err := t.checkRunningSubAgents(ctx, agent); err != nil {
			return nil, err
		}
	}
	if inserted {
		t.snapshots = append(t.snapshots, proto.CloneOf(agent))
	}
	return agent, nil
}

// checkRunningSubAgents refuses a new or woken sub-agent past its owner's cap on a session's sub-agents running at once
// (RUNNING or AWAITING), the agent itself not counted. It counts under the root's lock, taken after the agent's or its
// parent's (deletes lock deepest first): creates and wakes across the session wait for each other.
func (t *txn) checkRunningSubAgents(ctx context.Context, agent *agentpb.Agent) error {
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	if err != nil {
		return status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	maxRunningSubAgents, ok := t.service.maxRunningSubAgents(agentRn.UserRn())
	if !ok {
		return nil
	}
	if _, err := t.getAgent(ctx, agent.RootAgent); err != nil {
		return err
	}
	runningSubAgents, err := t.service.agentPostgresStore.CountRunningSessionSubAgents(ctx, agent.RootAgent)
	if err != nil {
		return fmt.Errorf("counting running session sub-agents: %w", err)
	}
	if runningSubAgents >= maxRunningSubAgents {
		return status.Errorf(codes.ResourceExhausted, "session %s already has the %d sub-agents it may run at once: wait for their reports, or give the task to an idle one with message_agent",
			agent.RootAgent, maxRunningSubAgents).Err()
	}
	return nil
}

// getLiveParentAgent reads the parent of a new agent, which must be a live agent of the same user.
func (s *Service) getLiveParentAgent(ctx context.Context, agentRn *agentpb.AgentRn, name string) (*agentpb.Agent, error) {
	parentAgentRn, err := agentpb.ParseAgentRn(name)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing parent_agent: %v", err).Err()
	}
	if parentAgentRn.Organization != agentRn.Organization || parentAgentRn.User != agentRn.User {
		return nil, status.Errorf(codes.InvalidArgument, "parent_agent %s belongs to another user", name).Err()
	}
	getAgentRequest := &agentservicepb.GetAgentRequest{Name: name}
	parentAgent, err := s.GetAgent(ctx, getAgentRequest)
	if err != nil {
		return nil, status.FromError(err, "getting parent agent").Err()
	}
	if parentAgent.DeleteTime != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "parent agent %s is deleted", name).Err()
	}
	return parentAgent, nil
}

// definitionSpec returns the spec an agent runs from a live definition of its organization, which a parent agent must
// allow: the definition's, with what it leaves open set as the launch's spec sets it.
func (s *Service) definitionSpec(ctx context.Context, agentRn *agentpb.AgentRn, name string, launch *agentpb.AgentSpec, parentAgent *agentpb.Agent) (*agentpb.AgentSpec, error) {
	definitionRn, err := agentpb.ParseDefinitionRn(name)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing definition: %v", err).Err()
	}
	if definitionRn.Organization != agentRn.Organization {
		return nil, status.Errorf(codes.InvalidArgument, "definition %s belongs to another organization", name).Err()
	}
	if fields := definitionOwnedFields(launch); len(fields) > 0 {
		return nil, status.Errorf(codes.InvalidArgument, "beside a definition, spec may set only model, reasoning_effort and instructions: %s are always the definition's",
			strings.Join(fields, ", ")).Err()
	}
	if parentAgent != nil && !slices.Contains(parentAgent.GetSpec().GetSubAgentDefinitions(), name) {
		return nil, status.Errorf(codes.FailedPrecondition, "parent agent %s may not launch sub-agents from definition %s", parentAgent.Name, name).Err()
	}
	getDefinitionRequest := &agentservicepb.GetDefinitionRequest{Name: name}
	definition, err := s.GetDefinition(ctx, getDefinitionRequest)
	if err != nil {
		return nil, status.FromError(err, "getting definition").Err()
	}
	if definition.DeleteTime != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "definition %s is deleted", name).Err()
	}
	spec, err := resolveSpec(definition, launch, "spec.")
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "%v", err).Err()
	}
	return spec, nil
}

// definitionOwnedFields returns the paths of the fields a launch's spec sets that are always its definition's.
func definitionOwnedFields(launch *agentpb.AgentSpec) []string {
	if launch == nil {
		return nil
	}
	owned := proto.CloneOf(launch)
	owned.Model, owned.ReasoningEffort, owned.Instructions = "", aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED, ""
	var fields []string
	owned.ProtoReflect().Range(func(field protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		fields = append(fields, "spec."+string(field.Name()))
		return true
	})
	slices.Sort(fields)
	return fields
}

// resolveSpec returns the spec an agent launched from a definition runs: the definition's, with the model and reasoning
// effort it leaves unset taken from the launch's spec and any launch instructions appended. The launch may repeat a value
// the definition fixes, never change it, and must set the model the definition leaves open. Errors name fields as
// fieldPrefix and the field's name.
func resolveSpec(definition *agentpb.Definition, launch *agentpb.AgentSpec, fieldPrefix string) (*agentpb.AgentSpec, error) {
	spec := proto.CloneOf(definition.GetSpec())
	if !fillOpen(&spec.Model, launch.GetModel()) {
		return nil, fmt.Errorf("definition %s fixes %smodel to %s: omit it", definition.GetName(), fieldPrefix, spec.GetModel())
	}
	if !fillOpen(&spec.ReasoningEffort, launch.GetReasoningEffort()) {
		return nil, fmt.Errorf("definition %s fixes %sreasoning_effort to %s: omit it", definition.GetName(), fieldPrefix, spec.GetReasoningEffort())
	}
	if spec.GetModel() == "" {
		return nil, fmt.Errorf("definition %s leaves the model open: set %smodel", definition.GetName(), fieldPrefix)
	}
	if extra := strings.TrimSpace(launch.GetInstructions()); extra != "" {
		if strings.TrimSpace(spec.GetInstructions()) == "" {
			spec.Instructions = extra
		} else {
			spec.Instructions = spec.GetInstructions() + "\n\n" + extra
		}
	}
	return spec, nil
}

// fillOpen sets a field its definition leaves unset to the launch's value. It reports false if the definition fixes it
// to another value than the launch's.
func fillOpen[T comparable](field *T, launched T) bool {
	var zero T
	switch {
	case *field == zero:
		*field = launched
	case launched != zero && launched != *field:
		return false
	}
	return true
}

// UpdateAgent updates an agent's labels, annotations, title, tool grants, model or reasoning effort. Spec changes take
// effect at its next turn.
func (s *Service) UpdateAgent(ctx context.Context, request *agentservicepb.UpdateAgentRequest) (*agentpb.Agent, error) {
	paths := request.GetUpdateMask().GetPaths()
	updatesPath := func(target string) bool {
		return slices.ContainsFunc(paths, func(path string) bool { return path == "*" || path == target })
	}
	if updatesPath("spec.tools") {
		if err := s.validateTools(request.GetAgent().GetSpec()); err != nil {
			return nil, err
		}
	}
	updatesModel := updatesPath("spec.model")
	updatesEffort := updatesPath("spec.reasoning_effort")
	if updatesModel || updatesEffort {
		if updatesModel {
			if model := request.GetAgent().GetSpec().GetModel(); model == "" || ai.IsAutoModel(model) {
				return nil, status.Errorf(codes.InvalidArgument, "spec.model must be a concrete model").Err()
			}
		}
		if err := s.validateDefinitionOverrides(ctx, request.GetAgent().GetName(), request.GetAgent().GetSpec(), updatesModel, updatesEffort); err != nil {
			return nil, err
		}
	}
	agent, err := s.AgentServiceServer.UpdateAgent(ctx, request)
	if err != nil {
		return nil, err
	}
	s.publishSnapshot(agent)
	return agent, nil
}

// validateDefinitionOverrides refuses updating spec.model or spec.reasoning_effort when the agent's definition fixes
// them to another value.
func (s *Service) validateDefinitionOverrides(ctx context.Context, agentName string, spec *agentpb.AgentSpec, updatesModel, updatesEffort bool) error {
	getAgentRequest := &agentservicepb.GetAgentRequest{Name: agentName}
	existing, err := s.GetAgent(ctx, getAgentRequest)
	if err != nil {
		return err
	}
	if existing.GetDefinition() == "" {
		return nil
	}
	getDefinitionRequest := &agentservicepb.GetDefinitionRequest{Name: existing.GetDefinition()}
	definition, err := s.GetDefinition(ctx, getDefinitionRequest)
	if err != nil {
		if status.HasCode(err, codes.NotFound) {
			return nil
		}
		return status.FromError(err, "getting definition").Err()
	}
	if updatesModel && definition.GetSpec().GetModel() != "" && !ai.IsAutoModel(definition.GetSpec().GetModel()) && definition.GetSpec().GetModel() != spec.GetModel() {
		return status.Errorf(codes.FailedPrecondition, "definition %s fixes spec.model to %s", definition.GetName(), definition.GetSpec().GetModel()).Err()
	}
	if updatesEffort && definition.GetSpec().GetReasoningEffort() != aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED && definition.GetSpec().GetReasoningEffort() != spec.GetReasoningEffort() {
		return status.Errorf(codes.FailedPrecondition, "definition %s fixes spec.reasoning_effort to %s", definition.GetName(), definition.GetSpec().GetReasoningEffort()).Err()
	}
	return nil
}

// ViewAgent records that the agent's owner viewed it, stamping last_view_time without advancing update_time.
func (s *Service) ViewAgent(ctx context.Context, request *agentservicepb.ViewAgentRequest) (*agentpb.Agent, error) {
	var agent *agentpb.Agent
	if err := s.transact(ctx, func(ctx context.Context, t *txn) error {
		var err error
		if agent, err = t.getLiveAgent(ctx, request.Name); err != nil {
			return err
		}
		agent.LastViewTime = timestamppb.New(t.now)
		return t.persistAgent(ctx, agent)
	}); err != nil {
		return nil, err
	}
	return agent, nil
}

// DeleteAgent soft-deletes an agent, cancelling its schedules and its running turn. With force, its live descendants
// go with it, in one transaction at one delete time, which UndeleteAgent restores as a unit. Its chat is kept.
func (s *Service) DeleteAgent(ctx context.Context, request *agentservicepb.DeleteAgentRequest) (*agentpb.Agent, error) {
	deleter, err := requesterOf(ctx)
	if err != nil {
		return nil, err
	}
	getAgentRequest := &agentservicepb.GetAgentRequest{Name: request.Name}
	agent, err := s.GetAgent(ctx, getAgentRequest)
	if err != nil {
		return nil, err
	}
	if agent.DeleteTime != nil {
		if request.AllowMissing {
			return agent, nil
		}
		return nil, status.Errorf(codes.NotFound, "agent %s already deleted", request.Name).Err()
	}
	if request.Etag != "" && request.Etag != agent.Etag {
		return nil, status.Errorf(codes.Aborted, "etag changed").Err()
	}
	// Deepest first, the agent last.
	names := []string{request.Name}
	if request.Force {
		treeAgents, err := s.agentPostgresStore.ListTreeAgents(ctx, agent.RootAgent)
		if err != nil {
			return nil, status.FromError(err, "listing tree agents").Err()
		}
		isLive := func(treeAgent *model.Agent) bool { return treeAgent.DeleteTime == nil }
		names = append(descendantAgents(treeAgents, request.Name, isLive), request.Name)
	}
	// Before the delete commits, so a failure deletes nothing: a retry cancels them again.
	for _, name := range names {
		if err := s.cancelSchedules(ctx, name); err != nil {
			return nil, status.FromError(err, "cancelling the schedules of agent %s", name).Err()
		}
	}

	var deletedAgent *agentpb.Agent
	var cancelledTurns []*cancelledTurn
	if err := s.transact(ctx, func(ctx context.Context, t *txn) error {
		cancelledTurns = nil
		for _, name := range names {
			// A descendant deleted since is skipped.
			allowMissing, etag := true, ""
			if name == request.Name {
				allowMissing, etag = request.AllowMissing, request.Etag
			}
			var turn *cancelledTurn
			var err error
			if deletedAgent, turn, err = t.deleteAgent(ctx, name, allowMissing, etag, names, deleter); err != nil {
				return err
			}
			if turn != nil {
				cancelledTurns = append(cancelledTurns, turn)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	for _, turn := range cancelledTurns {
		s.stopTurn(ctx, turn)
	}
	return deletedAgent, nil
}

// descendantAgents returns, deepest first, the descendants of an agent among its tree's agents that match, reached
// through matching agents only.
func descendantAgents(treeAgents []*model.Agent, name string, match func(*model.Agent) bool) []string {
	parentToChildren := map[string][]string{}
	for _, treeAgent := range treeAgents {
		if match(treeAgent) {
			treeAgentName := (&agentpb.AgentRn{Organization: treeAgent.OrganizationID, User: treeAgent.UserID, Agent: treeAgent.AgentID}).String()
			parentToChildren[treeAgent.ParentAgent] = append(parentToChildren[treeAgent.ParentAgent], treeAgentName)
		}
	}
	var names []string
	var visit func(parent string)
	visit = func(parent string) {
		for _, child := range parentToChildren[parent] {
			visit(child)
			names = append(names, child)
		}
	}
	visit(name)
	return names
}

// cancelledTurn is the turn of a deleted agent, which another live replica may still run.
type cancelledTurn struct {
	agent         string
	holderAddress string
}

// deleteAgent soft-deletes an agent, whose live children must all be deleted with it, ending its running turn
// CANCELLED by the deleter and dropping its lease. It returns the agent, and its cancelled turn if any.
func (t *txn) deleteAgent(ctx context.Context, name string, allowMissing bool, etag string, deletedWith []string, deleter requester) (*agentpb.Agent, *cancelledTurn, error) {
	agentRn, err := agentpb.ParseAgentRn(name)
	if err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "parsing agent name: %v", err).Err()
	}
	agent, err := t.getAgent(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	if agent.DeleteTime != nil {
		if allowMissing {
			return agent, nil, nil
		}
		return nil, nil, status.Errorf(codes.NotFound, "agent %s already deleted", name).Err()
	}
	if etag != "" && etag != agent.Etag {
		return nil, nil, status.Errorf(codes.Aborted, "etag changed").Err()
	}
	// Read under the agent's lock, which CreateAgent takes on a parent: no child can appear before we commit.
	childAgents, err := t.service.agentPostgresStore.ListChildAgents(ctx, name)
	if err != nil {
		return nil, nil, fmt.Errorf("listing child agents: %w", err)
	}
	for _, childAgent := range childAgents {
		childAgentName := (&agentpb.AgentRn{Organization: childAgent.OrganizationID, User: childAgent.UserID, Agent: childAgent.AgentID}).String()
		if !slices.Contains(deletedWith, childAgentName) {
			return nil, nil, status.Errorf(codes.FailedPrecondition, "agent %s has sub-agents: delete them first or set force", name).Err()
		}
	}
	var turn *cancelledTurn
	if agent.State != agentpb.Agent_STATE_IDLE {
		turn = &cancelledTurn{agent: name}
		lease, err := t.GetLease(ctx, agentRn.Organization, agentRn.User, agentRn.Agent)
		if err != nil {
			return nil, nil, fmt.Errorf("getting lease: %w", err)
		}
		if lease != nil && !lease.Expired && lease.Replica != t.service.replica {
			turn.holderAddress = lease.Address
		}
		if err := t.cancelTurn(ctx, agent, deleter); err != nil {
			return nil, nil, err
		}
	}
	agent.DeleteTime = timestamppb.New(t.now)
	if err := t.saveAgent(ctx, agent); err != nil {
		return nil, nil, err
	}
	return agent, turn, nil
}

// stopTurn stops a deleted agent's cancelled turn wherever it runs. Its lease is gone, so it stops without ending
// again: this only stops it sooner than its replica's next heartbeat would.
func (s *Service) stopTurn(ctx context.Context, turn *cancelledTurn) {
	if _, ok := s.turns.cancel(turn.agent, errTurnCancelled); ok || turn.holderAddress == "" {
		return
	}
	cancelAgentRequest := &agentservicepb.CancelAgentRequest{Name: turn.agent}
	peerClient, err := s.peerClient(ctx, turn.holderAddress)
	if err == nil {
		_, err = peerClient.CancelAgent(ctx, cancelAgentRequest)
	}
	if err != nil {
		s.log.WarnContext(ctx, "cancelling a deleted agent's turn on the replica running it", "agent", turn.agent, "address", turn.holderAddress, "error", err)
	}
}

// cancelTurn ends the running or awaiting turn of an agent locked by getAgent CANCELLED and drops its lease, whoever
// holds it: a replica still running the turn stops at its next write. The calls the turn awaited are resolved as
// cancelled by the canceller, results the next turn writes.
func (t *txn) cancelTurn(ctx context.Context, agent *agentpb.Agent, canceller requester) error {
	agentRn, err := agentpb.ParseAgentRn(agent.Name)
	if err != nil {
		return status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	if err := t.DeleteLease(ctx, agentRn.Organization, agentRn.User, agentRn.Agent); err != nil {
		return fmt.Errorf("deleting lease: %w", err)
	}
	agent.State = agentpb.Agent_STATE_IDLE
	if agent.LatestTurn == nil {
		agent.LatestTurn = &agentpb.Turn{StartTime: timestamppb.New(t.now)}
	}
	agent.LatestTurn.EndTime = timestamppb.New(t.now)
	agent.LatestTurn.Outcome = agentpb.Turn_OUTCOME_CANCELLED
	agent.LatestTurn.Error = nil
	resolveAwaitedToolCalls(agent, canceller, errAwaitedToolCallCancelled)
	return nil
}

// UndeleteAgent restores a deleted agent, whose parent must be live, with the descendants its forced delete removed:
// those sharing its delete time. Sub-agents deleted apart stay deleted, and cancelled schedules stay cancelled.
func (s *Service) UndeleteAgent(ctx context.Context, request *agentservicepb.UndeleteAgentRequest) (*agentpb.Agent, error) {
	getAgentRequest := &agentservicepb.GetAgentRequest{Name: request.Name}
	agent, err := s.GetAgent(ctx, getAgentRequest)
	if err != nil {
		return nil, err
	}
	if agent.DeleteTime == nil {
		return nil, status.Errorf(codes.AlreadyExists, "agent %s is not deleted", request.Name).Err()
	}
	treeAgents, err := s.agentPostgresStore.ListTreeAgents(ctx, agent.RootAgent)
	if err != nil {
		return nil, status.FromError(err, "listing tree agents").Err()
	}
	deleteTime := agent.DeleteTime.AsTime()
	deletedWith := func(treeAgent *model.Agent) bool {
		return treeAgent.DeleteTime != nil && treeAgent.DeleteTime.Equal(deleteTime)
	}
	descendants := descendantAgents(treeAgents, request.Name, deletedWith)

	var undeletedAgent *agentpb.Agent
	if err := s.transact(ctx, func(ctx context.Context, t *txn) error {
		// Children before their parents, as every transaction locks them.
		for _, name := range descendants {
			descendant, err := t.getAgent(ctx, name)
			if err != nil {
				return err
			}
			if !proto.Equal(descendant.DeleteTime, agent.DeleteTime) {
				continue
			}
			descendant.DeleteTime = nil
			if err := t.saveAgent(ctx, descendant); err != nil {
				return err
			}
		}
		lockedAgent, err := t.getAgent(ctx, request.Name)
		if err != nil {
			return err
		}
		if lockedAgent.DeleteTime == nil {
			return status.Errorf(codes.AlreadyExists, "agent %s is not deleted", request.Name).Err()
		}
		if !proto.Equal(lockedAgent.DeleteTime, agent.DeleteTime) || request.Etag != "" && request.Etag != lockedAgent.Etag {
			return status.Errorf(codes.Aborted, "etag changed").Err()
		}
		if lockedAgent.ParentAgent != "" {
			parentAgent, err := t.getAgent(ctx, lockedAgent.ParentAgent)
			if err != nil {
				return err
			}
			if parentAgent.DeleteTime != nil {
				return status.Errorf(codes.FailedPrecondition, "parent agent %s is deleted: undelete it first", lockedAgent.ParentAgent).Err()
			}
		}
		lockedAgent.DeleteTime = nil
		undeletedAgent = lockedAgent
		return t.saveAgent(ctx, lockedAgent)
	}); err != nil {
		return nil, err
	}
	return undeletedAgent, nil
}
