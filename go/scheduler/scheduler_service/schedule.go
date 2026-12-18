package scheduler_service

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/scheduler/model"
	pb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/scheduler/cron"
	"github.com/malonaz/core/go/scheduler/transition"
	"github.com/malonaz/core/go/uuid"
)

// defaultTimeZone is the zone a schedule's cron expression is evaluated in when none is given.
const defaultTimeZone = "UTC"

// CreateSchedule accepts only the producer-owned fields, routes the schedule
// to the queue its payload type selects in the service's namespace and sets its
// first tick.
func (s *Service) CreateSchedule(ctx context.Context, request *pb.CreateScheduleRequest) (*schedulerpb.Schedule, error) {
	declared := request.GetSchedule()
	queue, err := s.queueByRequestType(ctx, s.opts.Namespace, declared.GetPayload().GetTypeUrl())
	if err != nil {
		if errors.Is(err, model.ErrQueueNotExist) {
			return nil, status.Errorf(codes.InvalidArgument, "no queue accepts %s", declared.GetPayload().GetTypeUrl()).Err()
		}
		return nil, err
	}
	timeZone := declared.GetTimeZone()
	if timeZone == "" {
		timeZone = defaultTimeZone
	}
	expression, err := cron.Parse(declared.GetCron(), timeZone)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err).Err()
	}
	request.Schedule = &schedulerpb.Schedule{
		Labels:           declared.GetLabels(),
		Payload:          declared.GetPayload(),
		Queue:            queue.GetName(),
		Method:           scheduler.MethodPath(queue.GetService(), queue.GetMethod()),
		Cron:             declared.GetCron(),
		TimeZone:         timeZone,
		State:            schedulerpb.ScheduleState_SCHEDULE_STATE_ENABLED,
		Priority:         declared.GetPriority(),
		RunWindow:        declared.GetRunWindow(),
		NextScheduleTime: timestamppb.New(expression.Next(transition.Now())),
	}
	schedule, err := s.SchedulerServiceServer.CreateSchedule(ctx, request)
	if err != nil {
		return nil, err
	}
	return s.withLastJobState(ctx, schedule)
}

func (s *Service) GetSchedule(ctx context.Context, request *pb.GetScheduleRequest) (*schedulerpb.Schedule, error) {
	schedule, err := s.SchedulerServiceServer.GetSchedule(ctx, request)
	if err != nil {
		return nil, err
	}
	return s.withLastJobState(ctx, schedule)
}

func (s *Service) ListSchedules(ctx context.Context, request *pb.ListSchedulesRequest) (*pb.ListSchedulesResponse, error) {
	listSchedulesResponse, err := s.SchedulerServiceServer.ListSchedules(ctx, request)
	if err != nil {
		return nil, err
	}
	if err := s.attachLastJobStates(ctx, listSchedulesResponse.GetSchedules()); err != nil {
		return nil, err
	}
	return listSchedulesResponse, nil
}

func (s *Service) BatchGetSchedules(ctx context.Context, request *pb.BatchGetSchedulesRequest) (*pb.BatchGetSchedulesResponse, error) {
	batchGetSchedulesResponse, err := s.SchedulerServiceServer.BatchGetSchedules(ctx, request)
	if err != nil {
		return nil, err
	}
	if err := s.attachLastJobStates(ctx, batchGetSchedulesResponse.GetSchedules()); err != nil {
		return nil, err
	}
	return batchGetSchedulesResponse, nil
}

var updateScheduleRequestParser = aip.MustNewUpdateRequestParser[*pb.UpdateScheduleRequest, *schedulerpb.Schedule]()

// recurrencePaths are the update paths that move the next tick.
var recurrencePaths = []string{"cron", "time_zone"}

// UpdateSchedule patches the schedule under its row lock rather than through
// the generated read-patch-write, so that a recurrence change and the
// `next_schedule_time` it implies land in one write.
func (s *Service) UpdateSchedule(ctx context.Context, request *pb.UpdateScheduleRequest) (*schedulerpb.Schedule, error) {
	parsedRequest, err := updateScheduleRequestParser.Parse(request)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing request: %v", err).Err()
	}
	recurrenceChanged := slices.ContainsFunc(request.GetUpdateMask().GetPaths(), func(path string) bool { return slices.Contains(recurrencePaths, path) })
	now := transition.Now()
	return s.transitionSchedule(ctx, request.GetSchedule().GetName(), request.GetSchedule().GetEtag(), func(schedule *schedulerpb.Schedule) (bool, error) {
		payloadType := schedule.GetPayload().GetTypeUrl()
		parsedRequest.ApplyFieldMask(schedule, request.GetSchedule())
		// The payload's type resolved the schedule's queue at creation: another type would need another queue.
		if schedule.GetPayload().GetTypeUrl() != payloadType {
			return false, status.Errorf(codes.FailedPrecondition, "the payload's type is %s and cannot change: create another schedule", payloadType).Err()
		}
		if schedule.GetTimeZone() == "" {
			schedule.TimeZone = defaultTimeZone
		}
		if err := protovalidate.Validate(schedule); err != nil {
			return false, status.Errorf(codes.InvalidArgument, "validating patched resource: %v", err).Err()
		}
		expression, err := cron.Parse(schedule.GetCron(), schedule.GetTimeZone())
		if err != nil {
			return false, status.Errorf(codes.InvalidArgument, "%v", err).Err()
		}
		if recurrenceChanged && schedule.GetState() == schedulerpb.ScheduleState_SCHEDULE_STATE_ENABLED {
			schedule.NextScheduleTime = timestamppb.New(expression.Next(now))
		}
		return true, nil
	})
}

// PauseSchedule stops ticks; the jobs already created are untouched.
func (s *Service) PauseSchedule(ctx context.Context, request *pb.PauseScheduleRequest) (*schedulerpb.Schedule, error) {
	return s.setScheduleState(ctx, request.GetName(), request.GetEtag(), schedulerpb.ScheduleState_SCHEDULE_STATE_PAUSED)
}

// ResumeSchedule restarts ticks from the first occurrence after now.
func (s *Service) ResumeSchedule(ctx context.Context, request *pb.ResumeScheduleRequest) (*schedulerpb.Schedule, error) {
	return s.setScheduleState(ctx, request.GetName(), request.GetEtag(), schedulerpb.ScheduleState_SCHEDULE_STATE_ENABLED)
}

// scheduleRunRequestIDNamespace scopes a run's request id to its schedule, so
// one id sent to two schedules runs both.
//
//lint:ignore uuidns persisted legacy request_id namespace; changing breaks idempotency across deploys
var scheduleRunRequestIDNamespace = uuid.MustParse("3a1d766a-f665-4b72-a639-56c83ae4bf3e")

// RunSchedule creates the job a tick would, due now, in the service's namespace,
// leaving the recurrence alone.
func (s *Service) RunSchedule(ctx context.Context, request *pb.RunScheduleRequest) (*schedulerpb.Job, error) {
	getScheduleRequest := &pb.GetScheduleRequest{Name: request.GetName()}
	schedule, err := s.GetSchedule(ctx, getScheduleRequest)
	if err != nil {
		return nil, err
	}
	createJobRequest, err := newScheduleJobRequest(schedule)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "building job request: %v", err).Err()
	}
	if runWindow := schedule.GetRunWindow(); runWindow != nil {
		createJobRequest.Job.ExpireTime = timestamppb.New(transition.Now().Add(runWindow.AsDuration()))
	}
	if request.GetRequestId() != "" {
		createJobRequest.RequestId = uuid.NewV5(scheduleRunRequestIDNamespace, schedule.GetName()+"/"+request.GetRequestId()).String()
	}
	return s.createJob(ctx, createJobRequest, schedule.GetName())
}

// setScheduleState moves the schedule to state under its row lock; a schedule
// already in that state is returned untouched.
func (s *Service) setScheduleState(ctx context.Context, name, etag string, state schedulerpb.ScheduleState) (*schedulerpb.Schedule, error) {
	now := transition.Now()
	return s.transitionSchedule(ctx, name, etag, func(schedule *schedulerpb.Schedule) (bool, error) {
		if schedule.GetState() == state {
			return false, nil
		}
		schedule.State = state
		schedule.NextScheduleTime = nil
		if state == schedulerpb.ScheduleState_SCHEDULE_STATE_ENABLED {
			expression, err := cron.Parse(schedule.GetCron(), schedule.GetTimeZone())
			if err != nil {
				return false, err
			}
			schedule.NextScheduleTime = timestamppb.New(expression.Next(now))
		}
		return true, nil
	})
}

// transitionSchedule applies fn to the named schedule's proto form under a
// row lock, restamping it when fn reports a change, and translates store and
// precondition errors to gRPC statuses. An empty etag skips the check.
func (s *Service) transitionSchedule(ctx context.Context, name, etag string, fn func(*schedulerpb.Schedule) (bool, error)) (*schedulerpb.Schedule, error) {
	_, _, scheduleID, err := model.ParseScheduleName(name)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}
	now := transition.Now()
	scheduleModel, err := s.schedulerPostgresStore.TransitionSchedule(ctx, scheduleID, func(scheduleModel *model.Schedule) (bool, error) {
		if etag != "" && scheduleModel.Etag != etag {
			return false, model.ErrScheduleETagChanged
		}
		return mutateSchedule(scheduleModel, now, fn)
	})
	if err != nil {
		switch {
		case errors.Is(err, model.ErrScheduleNotExist):
			return nil, status.Errorf(codes.NotFound, "schedule does not exist").Err()
		case errors.Is(err, model.ErrScheduleETagChanged):
			return nil, status.Errorf(codes.Aborted, "ETag changed").Err()
		case status.HasCode(err, codes.InvalidArgument, codes.FailedPrecondition):
			return nil, err
		}
		return nil, status.FromError(err, "transitioning schedule").Err()
	}
	schedule, err := scheduleModel.ToPb()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting schedule from model to pb: %v", err).Err()
	}
	return s.withLastJobState(ctx, schedule)
}

func (s *Service) withLastJobState(ctx context.Context, schedule *schedulerpb.Schedule) (*schedulerpb.Schedule, error) {
	if err := s.attachLastJobStates(ctx, []*schedulerpb.Schedule{schedule}); err != nil {
		return nil, err
	}
	return schedule, nil
}

// attachLastJobStates fills every schedule's last_job_state from one query;
// a purged job leaves it unset.
func (s *Service) attachLastJobStates(ctx context.Context, schedules []*schedulerpb.Schedule) error {
	scheduleToJobID := make(map[*schedulerpb.Schedule]string, len(schedules))
	for _, schedule := range schedules {
		if schedule.GetLastJob() == "" {
			continue
		}
		_, _, jobID, err := model.ParseJobName(schedule.GetLastJob())
		if err != nil {
			return status.Errorf(codes.Internal, "parsing last job name: %v", err).Err()
		}
		scheduleToJobID[schedule] = jobID
	}
	if len(scheduleToJobID) == 0 {
		return nil
	}
	jobStates, err := s.schedulerPostgresStore.ListJobStates(ctx, slices.Collect(maps.Values(scheduleToJobID)))
	if err != nil {
		return status.FromError(err, "listing last job states").Err()
	}
	jobIDToState := make(map[string]schedulerpb.JobState, len(jobStates))
	for _, jobState := range jobStates {
		jobIDToState[jobState.JobID] = schedulerpb.JobState(jobState.State)
	}
	for schedule, jobID := range scheduleToJobID {
		schedule.LastJobState = jobIDToState[jobID]
	}
	return nil
}

// mutateSchedule applies fn to the schedule's proto form and, when fn reports
// a change, restamps update_time and etag and writes the result back into the model.
func mutateSchedule(scheduleModel *model.Schedule, now time.Time, fn func(*schedulerpb.Schedule) (bool, error)) (bool, error) {
	schedule, err := scheduleModel.ToPb()
	if err != nil {
		return false, err
	}
	changed, err := fn(schedule)
	if err != nil || !changed {
		return false, err
	}
	schedule.UpdateTime = timestamppb.New(now)
	if schedule.Etag, err = aip.ComputeETag(schedule); err != nil {
		return false, err
	}
	mutated, err := model.ScheduleFromPb(schedule)
	if err != nil {
		return false, err
	}
	*scheduleModel = *mutated
	return true, nil
}
