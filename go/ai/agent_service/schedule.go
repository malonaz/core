package agent_service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/anypb"

	agentservicepb "github.com/malonaz/core/genproto/ai/agent/agent_service/v1"
	agentpb "github.com/malonaz/core/genproto/ai/agent/v1"
	aipb "github.com/malonaz/core/genproto/ai/v1"
	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/aip"
	authentication "github.com/malonaz/core/go/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
)

// wakeNamespace derives the request ids of a run from its job: a run replayed or retried creates nothing twice.
//
//lint:ignore uuidns persisted legacy request_id namespace; changing breaks idempotency across deploys
var wakeNamespace = uuid.MustParse("7f550727-4cff-4528-b005-252e0434d446")

// WakeAgent runs one of an agent's schedules: it queues the run's message on the agent, or launches the run's
// sub-agent with its task. Only the scheduler's dispatcher calls it: any caller can set a job's metadata.
func (s *Service) WakeAgent(ctx context.Context, request *agentservicepb.WakeAgentRequest) (*agentpb.Agent, error) {
	if session, err := authentication.GetSession(ctx); err != nil || session.GetCaller().GetSubject() != s.opts.SchedulerDispatcherAccount {
		return nil, status.Errorf(codes.PermissionDenied, "WakeAgent runs only when the scheduler dispatcher calls").Err()
	}
	job, ok := scheduler.JobFromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "WakeAgent runs only as a scheduler job").Err()
	}
	requestID := func(part string) string { return uuid.NewV5(wakeNamespace, job+"/"+part).String() }
	agentRn, err := agentpb.ParseAgentRn(request.Name)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing agent name: %v", err).Err()
	}
	// A run acts as the service, as turns do.
	ctx = s.asService(ctx)
	if err := s.checkSpendLimit(ctx, agentRn.UserRn()); err != nil {
		return nil, err
	}

	switch wake := request.Wake.(type) {
	case *agentservicepb.WakeAgentRequest_Message:
		// Sent by the agent itself, which scheduled it.
		message := ai.NewUserMessage(ai.NewTextBlock(wake.Message))
		return s.messageAgent(ctx, request.Name, message, requester{principal: request.Name}, requestID("message"), false)
	case *agentservicepb.WakeAgentRequest_SubAgent:
		getAgentRequest := &agentservicepb.GetAgentRequest{Name: request.Name}
		agent, err := s.GetAgent(ctx, getAgentRequest)
		if err != nil {
			return nil, err
		}
		// Validated again at each run: the payload is only a request, whoever created it.
		subAgent, err := s.validateSubAgent(ctx, agent, wake.SubAgent)
		if err != nil {
			return nil, err
		}
		return s.launchSubAgent(ctx, agent, subAgent, wake.SubAgent.GetTask(), requestID("agent"), requestID("task"))
	default:
		return nil, status.Errorf(codes.InvalidArgument, "wake is required").Err()
	}
}

// LaunchAgent runs a schedule launching a fresh agent on each run: it creates the agent from the definition under its
// owner, titled as the definition, and sends it the run's task. Only the scheduler's dispatcher calls it: whoever writes such a schedule launches
// agents as their owner, so the schedule's writers are the trusted ones.
func (s *Service) LaunchAgent(ctx context.Context, request *agentservicepb.LaunchAgentRequest) (*agentpb.Agent, error) {
	if session, err := authentication.GetSession(ctx); err != nil || session.GetCaller().GetSubject() != s.opts.SchedulerDispatcherAccount {
		return nil, status.Errorf(codes.PermissionDenied, "LaunchAgent runs only when the scheduler dispatcher calls").Err()
	}
	job, ok := scheduler.JobFromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "LaunchAgent runs only as a scheduler job").Err()
	}
	requestID := func(part string) string { return uuid.NewV5(wakeNamespace, job+"/"+part).String() }
	// A run acts as the service, as turns do.
	ctx = s.asService(ctx)
	getDefinitionRequest := &agentservicepb.GetDefinitionRequest{Name: request.GetDefinition()}
	definition, err := s.GetDefinition(ctx, getDefinitionRequest)
	if err != nil {
		return nil, err
	}
	agent := &agentpb.Agent{Title: definition.GetTitle(), Definition: definition.GetName()}
	if request.GetModel() != "" || request.GetReasoningEffort() != aipb.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED {
		agent.Spec = &agentpb.AgentSpec{Model: request.GetModel(), ReasoningEffort: request.GetReasoningEffort()}
	}
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent:    request.GetParent(),
		Agent:     agent,
		RequestId: requestID("launch-agent"),
	}
	if err := protovalidate.Validate(createAgentRequest); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err).Err()
	}
	launched, err := s.CreateAgent(ctx, createAgentRequest)
	if err != nil {
		return nil, err
	}
	// Sent by the agent itself, as a schedule's message is: it is the schedule's, written for the agent.
	message := ai.NewUserMessage(ai.NewTextBlock(request.GetTask()))
	return s.messageAgent(ctx, launched.GetName(), message, requester{principal: launched.GetName()}, requestID("launch-task"), false)
}

// launchSubAgent creates a validated sub-agent of an agent and sends it its task, returning it.
func (s *Service) launchSubAgent(ctx context.Context, agent, subAgent *agentpb.Agent, task, agentRequestID, taskRequestID string) (*agentpb.Agent, error) {
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	createAgentRequest := &agentservicepb.CreateAgentRequest{
		Parent:    agentRn.UserRn().String(),
		Agent:     subAgent,
		RequestId: agentRequestID,
	}
	if err := protovalidate.Validate(createAgentRequest); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err).Err()
	}
	createdAgent, err := s.CreateAgent(ctx, createAgentRequest)
	if err != nil {
		return nil, err
	}
	message := ai.NewUserMessage(ai.NewTextBlock(task))
	// Sending the task starts it running: at the session's running cap it stays idle, and the run fails.
	return s.messageAgent(ctx, createdAgent.GetName(), message, requester{principal: agent.GetName()}, taskRequestID, true)
}

// agentScheduleFilter selects the schedules and jobs waking an agent, under its user.
func agentScheduleFilter(agentRn *agentpb.AgentRn) string {
	return fmt.Sprintf("labels.%q = %s", agentpb.Labels.Agent.GetKey(), aip.QuoteFilterValue(agentRn.Agent))
}

// pendingRunFilter selects an agent's pending runs: its one-offs, and its schedules' ticks, which carry their labels.
func pendingRunFilter(agentRn *agentpb.AgentRn) string {
	return agentScheduleFilter(agentRn) + " AND state = JOB_STATE_PENDING"
}

// pendingOneOffFilter selects an agent's pending one-off runs.
func pendingOneOffFilter(agentRn *agentpb.AgentRn) string {
	return pendingRunFilter(agentRn) + " AND NOT schedule:*"
}

// pendingOneOffSelfWakeFilter selects an agent's pending one-off self-wake runs (delay/time with a message).
func pendingOneOffSelfWakeFilter(agentRn *agentpb.AgentRn) string {
	return fmt.Sprintf("%s AND labels.%q = %s", pendingOneOffFilter(agentRn), agentpb.Labels.Wake.GetKey(), aip.QuoteFilterValue(agentpb.Labels.Wake.Self))
}

// hasPendingOneOffSelfWake reports whether an agent has a pending one-off self-wake job: a sub-agent paused between
// polling ticks defers reporting to its parent until a turn finishes with no pending self-wake.
func (s *Service) hasPendingOneOffSelfWake(ctx context.Context, agentName string) (bool, error) {
	agentRn, err := agentpb.ParseAgentRn(agentName)
	if err != nil {
		return false, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	listJobsRequest := &schedulerservicepb.ListJobsRequest{
		Parent:   agentRn.UserRn().String(),
		Filter:   pendingOneOffSelfWakeFilter(agentRn),
		PageSize: 1,
	}
	listJobsResponse, err := s.schedulerServiceClient.ListJobs(s.asService(ctx), listJobsRequest)
	if err != nil {
		return false, err
	}
	return len(listJobsResponse.GetJobs()) > 0, nil
}

// cancelSchedules deletes an agent's schedules and cancels its pending runs, one-offs and ticks alike, as the service.
// Idempotent.
func (s *Service) cancelSchedules(ctx context.Context, name string) error {
	agentRn, err := agentpb.ParseAgentRn(name)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "parsing agent name: %v", err).Err()
	}
	ctx = s.asService(ctx)
	parent := agentRn.UserRn().String()
	listSchedulesRequest := &schedulerservicepb.ListSchedulesRequest{Parent: parent, Filter: agentScheduleFilter(agentRn)}
	schedules, err := aip.Paginate[*schedulerpb.Schedule](ctx, listSchedulesRequest, s.schedulerServiceClient.ListSchedules)
	if err != nil {
		return status.FromError(err, "listing schedules").Err()
	}
	for _, schedule := range schedules {
		deleteScheduleRequest := &schedulerservicepb.DeleteScheduleRequest{Name: schedule.GetName(), AllowMissing: true}
		if _, err := s.schedulerServiceClient.DeleteSchedule(ctx, deleteScheduleRequest); err != nil {
			return status.FromError(err, "deleting schedule %s", schedule.GetName()).Err()
		}
	}
	listJobsRequest := &schedulerservicepb.ListJobsRequest{Parent: parent, Filter: pendingRunFilter(agentRn)}
	jobs, err := aip.Paginate[*schedulerpb.Job](ctx, listJobsRequest, s.schedulerServiceClient.ListJobs)
	if err != nil {
		return status.FromError(err, "listing jobs").Err()
	}
	for _, job := range jobs {
		cancelJobRequest := &schedulerservicepb.CancelJobRequest{Name: job.GetName()}
		// A run started since fails on the deleted agent by itself.
		if _, err := s.schedulerServiceClient.CancelJob(ctx, cancelJobRequest); err != nil && !status.HasCode(err, codes.FailedPrecondition, codes.NotFound) {
			return status.FromError(err, "cancelling job %s", job.GetName()).Err()
		}
	}
	return nil
}

// ================================= schedule =================================

const scheduleToolDescription = "Schedule yourself to be woken later: recurring with a `cron` and the user's `time_zone` " +
	"(e.g. `0 9 * * *` in `Europe/Paris` for 9am every day, their 9am), or once at a `time` or after a `delay`. " +
	"Each run either wakes you with a `message`, continuing this conversation with everything you know: for follow-ups " +
	"that need your context (when a sub-agent schedules a one-off `message` for itself, its turn ends silently without " +
	"waking its parent until a turn finishes with no pending self-wake); or launches a `sub_agent`, as create_agents does, with its task: for self-contained " +
	"recurring work, as each run starts from a fresh context and only its report reaches you. Write the message or task " +
	"for your future self: what to do, and for whom. Returns the schedule's name, for cancel_schedule. " +
	"The runs arrive by themselves: end your turn after scheduling."

func createSchedule(ctx context.Context, s *Service, agent *agentpb.Agent, toolCall *aipb.ToolCall, arguments *agentservicepb.ScheduleToolArguments) (*aipb.ToolResult, error) {
	// The service owns every agent's schedules, labeling each with its agent.
	ctx = s.asService(ctx)
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	wakeAgentRequest := &agentservicepb.WakeAgentRequest{Name: agent.GetName()}
	wake := agentpb.Labels.Wake.Self
	switch argumentsWake := arguments.Wake.(type) {
	case *agentservicepb.ScheduleToolArguments_Message:
		wakeAgentRequest.Wake = &agentservicepb.WakeAgentRequest_Message{Message: argumentsWake.Message}
	case *agentservicepb.ScheduleToolArguments_SubAgent:
		// Checked now, so a launch that would fail fails here rather than at every run.
		if _, err := s.validateSubAgent(ctx, agent, argumentsWake.SubAgent); err != nil {
			return nil, err
		}
		wakeAgentRequest.Wake = &agentservicepb.WakeAgentRequest_SubAgent{SubAgent: argumentsWake.SubAgent}
		wake = agentpb.Labels.Wake.SubAgent
	}
	schedules, jobs, err := s.listAgentSchedules(ctx, agentRn)
	if err != nil {
		return nil, err
	}
	if maxSchedules := s.opts.MaxSchedules; len(schedules)+len(jobs) >= maxSchedules {
		return nil, status.Errorf(codes.ResourceExhausted, "you already have the %d schedules an agent may have: cancel one with cancel_schedule first", maxSchedules).Err()
	}
	labels := map[string]string{agentpb.Labels.Agent.GetKey(): agentRn.Agent, agentpb.Labels.Wake.GetKey(): wake}
	parent := agentRn.UserRn().String()
	requestID := builtinRequestID(agent, toolCall)

	if cron := arguments.GetCron(); cron != "" {
		payload, err := anypb.New(wakeAgentRequest)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "packing payload: %v", err).Err()
		}
		createScheduleRequest := &schedulerservicepb.CreateScheduleRequest{
			Parent:    parent,
			Schedule:  &schedulerpb.Schedule{Payload: payload, Cron: cron, TimeZone: arguments.GetTimeZone(), Labels: labels},
			RequestId: requestID,
		}
		schedule, err := s.schedulerServiceClient.CreateSchedule(ctx, createScheduleRequest)
		if err != nil {
			return nil, err
		}
		content := fmt.Sprintf("Scheduled %s: recurring, next run at %s. End your turn now: each run arrives by itself.",
			schedule.GetName(), schedule.GetNextScheduleTime().AsTime().Format(time.RFC3339))
		return ai.NewToolResult(toolCall.GetName(), toolCall.GetId(), content), nil
	}

	scheduleTime := arguments.GetTime().AsTime()
	if arguments.GetDelay() != nil {
		scheduleTime = s.now().Add(arguments.GetDelay().AsDuration())
	}
	if !scheduleTime.After(s.now()) {
		return nil, status.Errorf(codes.InvalidArgument, "time %s is not in the future", scheduleTime.Format(time.RFC3339)).Err()
	}
	job, err := scheduler.CreateJob(ctx, s.schedulerServiceClient, parent, wakeAgentRequest,
		scheduler.WithScheduleTime(scheduleTime), scheduler.WithLabels(labels), scheduler.WithRequestID(requestID))
	if err != nil {
		return nil, err
	}
	content := fmt.Sprintf("Scheduled %s: once, at %s. End your turn now: the run arrives by itself.",
		job.GetName(), job.GetScheduleTime().AsTime().Format(time.RFC3339))
	return ai.NewToolResult(toolCall.GetName(), toolCall.GetId(), content), nil
}

// validateSubAgent validates the launch of a sub-agent by an agent, as create_agents does.
func (s *Service) validateSubAgent(ctx context.Context, agent *agentpb.Agent, arguments *agentservicepb.CreateAgentsToolArguments_SubAgent) (*agentpb.Agent, error) {
	if err := mayLaunchSubAgents(agent); err != nil {
		return nil, err
	}
	subAgent, err := s.newSubAgent(ctx, agent, arguments)
	if err == nil {
		err = s.validateTools(subAgent.GetSpec())
	}
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "sub_agent: %v", err).Err()
	}
	return subAgent, nil
}

// ============================== list_schedules ==============================

const listSchedulesToolDescription = "List your schedules: the recurring ones and the one-off runs still to come, " +
	"each with its name, when it runs and what it does."

func listSchedules(ctx context.Context, s *Service, agent *agentpb.Agent, toolCall *aipb.ToolCall, _ *agentservicepb.ListSchedulesToolArguments) (*aipb.ToolResult, error) {
	ctx = s.asService(ctx)
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	schedules, jobs, err := s.listAgentSchedules(ctx, agentRn)
	if err != nil {
		return nil, err
	}

	var lines []string
	for _, schedule := range schedules {
		when := fmt.Sprintf("recurring, cron %q in %s, paused", schedule.GetCron(), schedule.GetTimeZone())
		if schedule.GetNextScheduleTime() != nil {
			when = fmt.Sprintf("recurring, cron %q in %s, next run at %s", schedule.GetCron(), schedule.GetTimeZone(), schedule.GetNextScheduleTime().AsTime().Format(time.RFC3339))
		}
		lines = append(lines, fmt.Sprintf("- %s: %s; %s", schedule.GetName(), when, describeWake(schedule.GetPayload())))
	}
	for _, job := range jobs {
		lines = append(lines, fmt.Sprintf("- %s: once, at %s; %s", job.GetName(), job.GetScheduleTime().AsTime().Format(time.RFC3339), describeWake(job.GetPayload())))
	}
	if len(lines) == 0 {
		return ai.NewToolResult(toolCall.GetName(), toolCall.GetId(), "You have no schedules."), nil
	}
	return ai.NewToolResult(toolCall.GetName(), toolCall.GetId(), strings.Join(lines, "\n")), nil
}

// listAgentSchedules lists an agent's schedules and its pending one-off runs.
func (s *Service) listAgentSchedules(ctx context.Context, agentRn *agentpb.AgentRn) ([]*schedulerpb.Schedule, []*schedulerpb.Job, error) {
	parent := agentRn.UserRn().String()
	listSchedulesRequest := &schedulerservicepb.ListSchedulesRequest{Parent: parent, Filter: agentScheduleFilter(agentRn), OrderBy: "create_time"}
	schedules, err := aip.Paginate[*schedulerpb.Schedule](ctx, listSchedulesRequest, s.schedulerServiceClient.ListSchedules)
	if err != nil {
		return nil, nil, err
	}
	listJobsRequest := &schedulerservicepb.ListJobsRequest{Parent: parent, Filter: pendingOneOffFilter(agentRn), OrderBy: "schedule_time"}
	jobs, err := aip.Paginate[*schedulerpb.Job](ctx, listJobsRequest, s.schedulerServiceClient.ListJobs)
	if err != nil {
		return nil, nil, err
	}
	return schedules, jobs, nil
}

// describeWake describes what a run of a schedule does.
func describeWake(payload *anypb.Any) string {
	wakeAgentRequest := &agentservicepb.WakeAgentRequest{}
	if err := payload.UnmarshalTo(wakeAgentRequest); err != nil {
		return "unreadable payload"
	}
	if subAgent := wakeAgentRequest.GetSubAgent(); subAgent != nil {
		return fmt.Sprintf("launches sub-agent %q with task %q", subAgent.GetTitle(), subAgent.GetTask())
	}
	return fmt.Sprintf("wakes you with %q", wakeAgentRequest.GetMessage())
}

// ============================== cancel_schedule =============================

const cancelScheduleToolDescription = "Cancel one of your schedules by the name schedule or list_schedules gave: " +
	"a recurring schedule stops for good, a one-off run never happens."

func cancelSchedule(ctx context.Context, s *Service, agent *agentpb.Agent, toolCall *aipb.ToolCall, arguments *agentservicepb.CancelScheduleToolArguments) (*aipb.ToolResult, error) {
	ctx = s.asService(ctx)
	agentRn, err := agentpb.ParseAgentRn(agent.GetName())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "parsing agent name: %v", err).Err()
	}
	name := arguments.GetName()
	// Checked before reading it, so an agent learns nothing of other users' schedules.
	if !strings.HasPrefix(name, agentRn.UserRn().String()+"/") {
		return nil, notOwnScheduleError(name)
	}
	switch {
	case schedulerpb.MatchUserScheduleRn(name):
		getScheduleRequest := &schedulerservicepb.GetScheduleRequest{Name: name}
		schedule, err := s.schedulerServiceClient.GetSchedule(ctx, getScheduleRequest)
		if err != nil {
			return nil, err
		}
		if schedule.GetLabels()[agentpb.Labels.Agent.GetKey()] != agentRn.Agent {
			return nil, notOwnScheduleError(name)
		}
		deleteScheduleRequest := &schedulerservicepb.DeleteScheduleRequest{Name: name, Etag: schedule.GetEtag()}
		if _, err := s.schedulerServiceClient.DeleteSchedule(ctx, deleteScheduleRequest); err != nil {
			return nil, err
		}
	case schedulerpb.MatchUserJobRn(name):
		getJobRequest := &schedulerservicepb.GetJobRequest{Name: name}
		job, err := s.schedulerServiceClient.GetJob(ctx, getJobRequest)
		if err != nil {
			return nil, err
		}
		if job.GetLabels()[agentpb.Labels.Agent.GetKey()] != agentRn.Agent {
			return nil, notOwnScheduleError(name)
		}
		cancelJobRequest := &schedulerservicepb.CancelJobRequest{Name: name}
		if _, err := s.schedulerServiceClient.CancelJob(ctx, cancelJobRequest); err != nil {
			return nil, err
		}
	default:
		return nil, status.Errorf(codes.InvalidArgument, "%s is not a schedule's name: use one schedule or list_schedules gave", name).Err()
	}
	return ai.NewToolResult(toolCall.GetName(), toolCall.GetId(), fmt.Sprintf("Cancelled %s.", name)), nil
}

// notOwnScheduleError refuses a schedule or job that is not the agent's own: under its user and labeled with its id.
func notOwnScheduleError(name string) error {
	return status.Errorf(codes.PermissionDenied, "%s is not one of your schedules", name).Err()
}
