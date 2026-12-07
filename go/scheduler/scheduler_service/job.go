package scheduler_service

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/scheduler/model"
	"github.com/malonaz/core/gengo/scheduler/store"
	policypb "github.com/malonaz/core/genproto/scheduler/policy/v1"
	pb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/scheduler/transition"
	"github.com/malonaz/core/go/uuid"
)

// statePreconditionError refuses a transition from the job's current state.
type statePreconditionError struct {
	name  string
	state schedulerpb.JobState
}

func (e *statePreconditionError) Error() string {
	return fmt.Sprintf("job %s is %s", e.name, e.state)
}

// uniqueKeyCreateAttempts bounds the passes a keyed create makes when the
// key's unstarted job keeps being claimed between the lookup and the insert.
const uniqueKeyCreateAttempts = 3

// CreateJob accepts only the producer-owned fields and routes the job to the
// queue its payload type selects in the service's namespace. A keyed job
// coalesces onto the key's job not yet started when there is one.
func (s *Service) CreateJob(ctx context.Context, request *pb.CreateJobRequest) (*schedulerpb.Job, error) {
	return s.createJob(ctx, request, "")
}

// createJob is CreateJob with the scheduler-owned `schedule` stamped: only the
// tick names one, so a producer can never claim a job was scheduled.
func (s *Service) createJob(ctx context.Context, request *pb.CreateJobRequest, schedule string) (*schedulerpb.Job, error) {
	job := request.GetJob()
	queue, err := s.queueByRequestType(ctx, s.opts.Namespace, job.GetPayload().GetTypeUrl())
	if err != nil {
		if errors.Is(err, model.ErrQueueNotExist) {
			return nil, status.Errorf(codes.FailedPrecondition, "no queue accepts %s", job.GetPayload().GetTypeUrl()).Err()
		}
		return nil, err
	}
	request.Job = &schedulerpb.Job{
		Labels:       job.GetLabels(),
		Payload:      job.GetPayload(),
		Queue:        queue.GetName(),
		Method:       scheduler.MethodPath(queue.GetService(), queue.GetMethod()),
		Namespace:    queue.GetNamespace(),
		Priority:     job.GetPriority(),
		UniqueKey:    job.GetUniqueKey(),
		ScheduleTime: job.GetScheduleTime(),
		ExpireTime:   job.GetExpireTime(),
		DependsOn:    job.GetDependsOn(),
		Schedule:     schedule,
		State:        schedulerpb.JobState_JOB_STATE_PENDING,
	}
	if len(job.GetDependsOn()) > 0 {
		if job.GetUniqueKey() != "" {
			return nil, status.Errorf(codes.InvalidArgument, "unique_key cannot be combined with depends_on").Err()
		}
		return s.createJobWithDependencies(ctx, request)
	}
	uniqueKey := job.GetUniqueKey()
	for attempt := 1; ; attempt++ {
		if uniqueKey != "" {
			unstarted, err := s.unstartedJobByUniqueKey(ctx, uniqueKey)
			if err != nil {
				return nil, err
			}
			if unstarted != nil {
				return unstarted, nil
			}
		}
		created, err := s.SchedulerServiceServer.CreateJob(ctx, request)
		if err == nil {
			return created, nil
		}
		// A keyed insert conflicts when an unstarted job appeared since the lookup: pick it up on the next pass.
		if uniqueKey == "" || !status.HasCode(err, codes.AlreadyExists) || attempt == uniqueKeyCreateAttempts {
			return nil, err
		}
	}
}

// createJobWithDependencies inserts a job declaring depends_on, locking its
// dependencies FOR SHARE so its initial state (WAITING or PENDING) never races
// with a dependency reaching a terminal state.
func (s *Service) createJobWithDependencies(ctx context.Context, request *pb.CreateJobRequest) (*schedulerpb.Job, error) {
	depNames, err := parseBatchJobNames("", request.Job.GetDependsOn())
	if err != nil {
		return nil, err
	}
	if resourcename.ContainsWildcard(request.Parent) {
		return nil, status.Errorf(codes.InvalidArgument, "parent cannot contain wildcard").Err()
	}
	if request.RequestId == "" {
		request.RequestId = uuid.MustNewV7().String()
	}
	jobID := request.JobId
	if jobID == "" {
		jobID = aip.NewSystemGeneratedBase32ResourceID()
	}
	jobRn, err := schedulerpb.NewJobRn(request.Parent, jobID)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid parent name %q: %v", request.Parent, err).Err()
	}
	now := transition.Now()
	request.Job.Name = jobRn.String()
	request.Job.CreateTime = timestamppb.New(now)
	request.Job.UpdateTime = request.Job.CreateTime
	if request.ValidateOnly {
		unmet, err := s.schedulerPostgresStore.CountUnmetDependencies(ctx, depNames)
		if err != nil {
			if errors.Is(err, model.ErrJobNotExist) {
				return nil, status.Errorf(codes.NotFound, "dependency %v", err).Err()
			}
			return nil, status.FromError(err, "checking dependencies").Err()
		}
		if unmet > 0 {
			request.Job.State = schedulerpb.JobState_JOB_STATE_WAITING
		} else {
			request.Job.State = schedulerpb.JobState_JOB_STATE_PENDING
		}
		if request.Job.Etag, err = aip.ComputeETag(request.Job); err != nil {
			return nil, status.Errorf(codes.Internal, "computing etag: %v", err).Err()
		}
		return request.Job, nil
	}
	jobModel, err := model.JobFromPb(request.Job)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting job from pb to model: %v", err).Err()
	}
	inserted, err := s.schedulerPostgresStore.InsertJobWithDependencies(ctx, request.RequestId, jobModel, depNames, func(job *model.Job, unmetDependencies int) error {
		return transition.Mutate(job, now, func(jobPb *schedulerpb.Job) error {
			if unmetDependencies > 0 {
				jobPb.State = schedulerpb.JobState_JOB_STATE_WAITING
			} else {
				jobPb.State = schedulerpb.JobState_JOB_STATE_PENDING
			}
			return nil
		})
	})
	if err != nil {
		switch {
		case errors.Is(err, model.ErrJobNotExist):
			return nil, status.Errorf(codes.NotFound, "dependency %v", err).Err()
		case errors.Is(err, model.ErrJobAlreadyExists):
			return nil, status.Errorf(codes.AlreadyExists, "job already exists").Err()
		}
		return nil, status.FromError(err, "inserting job with dependencies").Err()
	}
	created, err := inserted.ToPb()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting job from model to pb: %v", err).Err()
	}
	return created, nil
}

// queueByRequestType returns the namespace's queue routing payloads of the type URL,
// or model.ErrQueueNotExist when none does; every other failure is a gRPC status.
func (s *Service) queueByRequestType(ctx context.Context, namespace, requestType string) (*schedulerpb.Queue, error) {
	if requestType == "" {
		return nil, status.Errorf(codes.InvalidArgument, "payload.type_url must be set").Err()
	}
	queueModel, err := s.schedulerPostgresStore.GetQueueByRequestType(ctx, namespace, requestType)
	if err != nil {
		if errors.Is(err, model.ErrQueueNotExist) {
			return nil, err
		}
		return nil, status.FromError(err, "getting queue by request type").Err()
	}
	queue, err := queueModel.ToPb()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting queue from model to pb: %v", err).Err()
	}
	return queue, nil
}

// unstartedJobByUniqueKey returns the key's job not yet started, or nil.
func (s *Service) unstartedJobByUniqueKey(ctx context.Context, uniqueKey string) (*schedulerpb.Job, error) {
	jobModel, err := s.schedulerPostgresStore.GetUnstartedJobByUniqueKey(ctx, uniqueKey)
	if err != nil {
		if errors.Is(err, model.ErrJobNotExist) {
			return nil, nil
		}
		return nil, status.FromError(err, "looking up unique key").Err()
	}
	job, err := jobModel.ToPb()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting job from model to pb: %v", err).Err()
	}
	return job, nil
}

// pendingOnlyPaths are the update paths that only make sense before the first claim.
var pendingOnlyPaths = []string{"schedule_time", "priority"}

// UpdateJob only lets the scheduling fields change while the job is PENDING;
// the etag pins that check against a concurrent claim.
func (s *Service) UpdateJob(ctx context.Context, request *pb.UpdateJobRequest) (*schedulerpb.Job, error) {
	if slices.ContainsFunc(request.GetUpdateMask().GetPaths(), func(path string) bool { return slices.Contains(pendingOnlyPaths, path) }) {
		getJobRequest := &pb.GetJobRequest{Name: request.GetJob().GetName()}
		job, err := s.GetJob(ctx, getJobRequest)
		if err != nil {
			return nil, err
		}
		if job.GetState() != schedulerpb.JobState_JOB_STATE_PENDING && job.GetState() != schedulerpb.JobState_JOB_STATE_WAITING {
			return nil, status.Errorf(codes.FailedPrecondition, "%s can only be updated on a PENDING or WAITING job, job is %s", strings.Join(pendingOnlyPaths, " and "), job.GetState()).Err()
		}
		if slices.Contains(request.GetUpdateMask().GetPaths(), "schedule_time") && job.GetExpireTime() != nil && !request.GetJob().GetScheduleTime().AsTime().Before(job.GetExpireTime().AsTime()) {
			return nil, status.Errorf(codes.InvalidArgument, "schedule_time must be before expire_time %s", job.GetExpireTime().AsTime().Format(time.RFC3339)).Err()
		}
		if request.GetJob().GetEtag() == "" {
			request.Job.Etag = job.GetEtag()
		}
	}
	updated, err := s.SchedulerServiceServer.UpdateJob(ctx, request)
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// DeleteJob refuses to delete a RUNNING job; cancel it first. Deletion and
// unblocking any dependents happen in one transaction.
func (s *Service) DeleteJob(ctx context.Context, request *pb.DeleteJobRequest) (*emptypb.Empty, error) {
	names, err := parseBatchJobNames("", []string{request.GetName()})
	if err != nil {
		return nil, err
	}
	err = s.schedulerPostgresStore.DeleteJobsByName(ctx, names, request.GetAllowMissing(), func(jobModel *store.LockedJob) error {
		if request.GetEtag() != "" && jobModel.Etag != request.GetEtag() {
			return status.Errorf(codes.Aborted, "etag mismatch: expected %q, got %q", request.GetEtag(), jobModel.Etag).Err()
		}
		if schedulerpb.JobState(jobModel.State) == schedulerpb.JobState_JOB_STATE_RUNNING {
			return status.Errorf(codes.FailedPrecondition, "job is running; cancel it before deleting it").Err()
		}
		return nil
	})
	if err != nil {
		return nil, jobTransitionError(err)
	}
	return &emptypb.Empty{}, nil
}

// RetryJob retries a FAILED or CANCELLED job; see retry. A keyed job whose key
// already has a job not yet started is refused: that job is the retry.
func (s *Service) RetryJob(ctx context.Context, request *pb.RetryJobRequest) (*schedulerpb.Job, error) {
	return s.transitionJob(ctx, request.GetName(), retry)
}

// BatchRetryJobs retries every job as RetryJob does, in one transaction.
func (s *Service) BatchRetryJobs(ctx context.Context, request *pb.BatchRetryJobsRequest) (*pb.BatchRetryJobsResponse, error) {
	jobs, err := s.transitionJobsByName(ctx, request.GetParent(), request.GetNames(), retry)
	if err != nil {
		return nil, err
	}
	return &pb.BatchRetryJobsResponse{Jobs: jobs}, nil
}

// transitionJobsByName applies fn to every named job in one transaction, and
// returns them in the order of names.
func (s *Service) transitionJobsByName(ctx context.Context, parent string, names []string, fn jobTransition) ([]*schedulerpb.Job, error) {
	parsedNames, err := parseBatchJobNames(parent, names)
	if err != nil {
		return nil, err
	}
	now := transition.Now()
	jobModels, err := s.schedulerPostgresStore.TransitionJobsByName(ctx, parsedNames, fn.apply(now))
	if err != nil {
		return nil, jobTransitionError(err)
	}
	nameToJob := make(map[string]*schedulerpb.Job, len(jobModels))
	for _, jobModel := range jobModels {
		job, err := jobModel.ToPb()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "converting job from model to pb: %v", err).Err()
		}
		nameToJob[job.GetName()] = job
	}
	jobs := make([]*schedulerpb.Job, len(names))
	for i, name := range names {
		jobs[i] = nameToJob[name]
	}
	return jobs, nil
}

// retry returns a FAILED or CANCELLED job to PENDING for one more, manual,
// attempt, keeping its history. The expiry is dropped: a retry asks for the job
// to run regardless.
func retry(job *schedulerpb.Job, _ *policypb.QueuePolicy) error {
	switch job.GetState() {
	case schedulerpb.JobState_JOB_STATE_FAILED, schedulerpb.JobState_JOB_STATE_CANCELLED:
	default:
		return &statePreconditionError{name: job.GetName(), state: job.GetState()}
	}
	job.State = schedulerpb.JobState_JOB_STATE_PENDING
	job.ScheduleTime = nil
	job.StartTime = nil
	job.CompleteTime = nil
	job.LockTime = nil
	job.ExpireTime = nil
	job.PurgeTime = nil
	job.Error = nil
	job.Progress = nil
	aip.SetLabel(job, schedulerpb.Labels.Retried.GetKey(), schedulerpb.Labels.Retried.True)
	return nil
}

// BatchDeleteJobs deletes every job in one transaction, refusing them all when
// any is RUNNING.
func (s *Service) BatchDeleteJobs(ctx context.Context, request *pb.BatchDeleteJobsRequest) (*emptypb.Empty, error) {
	names, err := parseBatchJobNames(request.GetParent(), request.GetNames())
	if err != nil {
		return nil, err
	}
	err = s.schedulerPostgresStore.DeleteJobsByName(ctx, names, request.GetAllowMissing(), func(jobModel *store.LockedJob) error {
		if schedulerpb.JobState(jobModel.State) != schedulerpb.JobState_JOB_STATE_RUNNING {
			return nil
		}
		job, err := jobModel.ToPb()
		if err != nil {
			return err
		}
		return &statePreconditionError{name: job.GetName(), state: job.GetState()}
	})
	if err != nil {
		return nil, jobTransitionError(err)
	}
	return &emptypb.Empty{}, nil
}

// parseBatchJobNames parses the names of a batch request, each a direct child
// of parent when it is set.
func parseBatchJobNames(parent string, names []string) (store.JobNames, error) {
	parsed := store.JobNames{
		OrganizationIDs: make([]string, len(names)),
		UserIDs:         make([]string, len(names)),
		JobIDs:          make([]string, len(names)),
	}
	for i, name := range names {
		if resourcename.ContainsWildcard(name) {
			return parsed, status.Errorf(codes.InvalidArgument, "name cannot contain wildcard").Err()
		}
		if parent != "" && path.Dir(path.Dir(name)) != parent {
			return parsed, status.Errorf(codes.InvalidArgument, "name %q is not a direct child of parent %q", name, parent).Err()
		}
		var err error
		if parsed.OrganizationIDs[i], parsed.UserIDs[i], parsed.JobIDs[i], err = model.ParseJobName(name); err != nil {
			return parsed, status.Errorf(codes.InvalidArgument, "parsing name %s: %v", name, err).Err()
		}
	}
	return parsed, nil
}

// CancelJob moves a PENDING or RUNNING job to CANCELLED; the dispatcher running
// it notices on its next lease renewal and cancels the handler call.
func (s *Service) CancelJob(ctx context.Context, request *pb.CancelJobRequest) (*schedulerpb.Job, error) {
	return s.transitionJob(ctx, request.GetName(), s.cancel(transition.Now()))
}

// BatchCancelJobs cancels every job as CancelJob does, in one transaction.
func (s *Service) BatchCancelJobs(ctx context.Context, request *pb.BatchCancelJobsRequest) (*pb.BatchCancelJobsResponse, error) {
	jobs, err := s.transitionJobsByName(ctx, request.GetParent(), request.GetNames(), s.cancel(transition.Now()))
	if err != nil {
		return nil, err
	}
	return &pb.BatchCancelJobsResponse{Jobs: jobs}, nil
}

// cancel moves a PENDING or RUNNING job to CANCELLED at now, recording the
// attempt a RUNNING job had in flight.
func (s *Service) cancel(now time.Time) jobTransition {
	return func(job *schedulerpb.Job, policy *policypb.QueuePolicy) error {
		if transition.IsTerminal(job.GetState()) {
			return &statePreconditionError{name: job.GetName(), state: job.GetState()}
		}
		cancelled := grpcstatus.New(codes.Canceled, "cancelled by client")
		if job.GetState() == schedulerpb.JobState_JOB_STATE_RUNNING {
			transition.RecordAttempt(job, now, cancelled.Err(), nil)
		}
		job.State = schedulerpb.JobState_JOB_STATE_CANCELLED
		job.CompleteTime = timestamppb.New(now)
		job.LockTime = nil
		job.PurgeTime = transition.PurgeTime(now, policy, s.opts.Retention)
		job.Error = cancelled.Proto()
		transition.Observe(job, job.State)
		return nil
	}
}

// WaitJob re-reads the job until it is terminal or the timeout elapses and
// returns it either way: timing out is the caller's to detect from `state`.
// It re-reads when the job is notified done, or every poll interval should
// the notification be lost. The timeout is silently capped so a client cannot
// pin a server goroutine.
func (s *Service) WaitJob(ctx context.Context, request *pb.WaitJobRequest) (*schedulerpb.Job, error) {
	timeout := s.opts.WaitJobMaxTimeout
	if request.GetTimeout() != nil && request.GetTimeout().AsDuration() < timeout {
		timeout = request.GetTimeout().AsDuration()
	}
	deadline := time.Now().Add(timeout)
	_, _, jobID, err := model.ParseJobName(request.GetName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}
	// Registered before the first read, so a transition after it is not missed.
	waiter, removeWaiter := s.addWaiter(jobID)
	defer removeWaiter()
	getJobRequest := &pb.GetJobRequest{Name: request.GetName()}
	for {
		job, err := s.GetJob(ctx, getJobRequest)
		if err != nil {
			return nil, err
		}
		remaining := time.Until(deadline)
		if transition.IsTerminal(job.GetState()) || remaining <= 0 {
			return job, nil
		}
		select {
		case <-ctx.Done():
			return nil, status.FromError(ctx.Err(), "waiting for job").Err()
		case <-waiter:
		case <-time.After(min(s.opts.WaitJobPollInterval, remaining)):
		}
	}
}

// ReportJobProgress records a RUNNING job's latest progress.
func (s *Service) ReportJobProgress(ctx context.Context, request *pb.ReportJobProgressRequest) (*schedulerpb.Job, error) {
	return s.transitionJob(ctx, request.GetName(), func(job *schedulerpb.Job, _ *policypb.QueuePolicy) error {
		if job.GetState() != schedulerpb.JobState_JOB_STATE_RUNNING {
			return &statePreconditionError{name: job.GetName(), state: job.GetState()}
		}
		job.Progress = request.GetProgress()
		return nil
	})
}

// jobTransition mutates a locked job, given its queue's policy (nil when the
// queue is gone).
type jobTransition func(job *schedulerpb.Job, policy *policypb.QueuePolicy) error

// apply returns the store transition running the mutation at now.
func (fn jobTransition) apply(now time.Time) func(*store.LockedJob) error {
	return func(job *store.LockedJob) error {
		policy, err := job.Policy()
		if err != nil {
			return err
		}
		return transition.Mutate(&job.Job, now, func(jobPb *schedulerpb.Job) error { return fn(jobPb, policy) })
	}
}

// transitionJob applies fn to the named job under a row lock, translating
// store and precondition errors to gRPC statuses.
func (s *Service) transitionJob(ctx context.Context, name string, fn jobTransition) (*schedulerpb.Job, error) {
	_, _, jobID, err := model.ParseJobName(name)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "parsing name: %v", err).Err()
	}
	now := transition.Now()
	jobModel, err := s.schedulerPostgresStore.TransitionJob(ctx, jobID, fn.apply(now))
	if err != nil {
		return nil, jobTransitionError(err)
	}
	job, err := jobModel.ToPb()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "converting job from model to pb: %v", err).Err()
	}
	return job, nil
}

// jobTransitionError translates store and precondition errors to gRPC statuses.
func jobTransitionError(err error) error {
	var preconditionErr *statePreconditionError
	switch {
	case errors.Is(err, model.ErrJobNotExist):
		return status.Errorf(codes.NotFound, "%v", err).Err()
	case errors.As(err, &preconditionErr):
		return status.Errorf(codes.FailedPrecondition, "%v", preconditionErr).Err()
	case store.IsUniqueKeyConflict(err):
		return status.Errorf(codes.AlreadyExists, "unique key already has a job not yet started").Err()
	}
	return status.FromError(err, "transitioning job").Err()
}
