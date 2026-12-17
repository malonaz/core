package scheduler_service

import (
	"context"
	"time"

	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/gengo/scheduler/store"
	policypb "github.com/malonaz/core/genproto/scheduler/policy/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler/transition"
)

// reapBatchSize bounds the jobs one reaper pass transitions.
const reapBatchSize = 100

// reap recovers jobs no worker will ever complete: those whose lease lapsed,
// and those that expired before starting. It also refreshes the backlog gauges.
func (s *Service) reap(ctx context.Context) error {
	if err := s.reapLapsedLeases(ctx); err != nil {
		return err
	}
	if err := s.reapExpiredJobs(ctx); err != nil {
		return err
	}
	return s.observeBacklog(ctx)
}

// reapLapsedLeases returns RUNNING jobs whose lease lapsed to PENDING: their
// worker died without recording an outcome.
func (s *Service) reapLapsedLeases(ctx context.Context) error {
	now := transition.Now()
	reaped, err := s.schedulerPostgresStore.TransitionJobs(ctx,
		"state = $1 AND lock_time < $2",
		"ORDER BY lock_time",
		reapBatchSize,
		[]any{int16(schedulerpb.JobState_JOB_STATE_RUNNING), now},
		func(job *store.LockedJob) error {
			return transition.Mutate(&job.Job, now, func(job *schedulerpb.Job) error {
				transition.RecordAttempt(job, now, status.ErrorProto(&statuspb.Status{Code: int32(codes.Unavailable), Message: "lease lapsed"}), nil)
				job.State = schedulerpb.JobState_JOB_STATE_PENDING
				job.LockTime = nil
				return nil
			})
		},
	)
	if err != nil {
		return err
	}
	for _, job := range reaped {
		s.log.WarnContext(ctx, "reaped job with lapsed lease", "job", job.JobID, "queue", job.Queue, "method", job.Method, "attempt", job.AttemptCount)
		reapedCounter.WithLabelValues(job.Queue, job.Method).Inc()
	}
	return nil
}

// reapExpiredJobs fails PENDING jobs that were not started by their expiry.
func (s *Service) reapExpiredJobs(ctx context.Context) error {
	now := transition.Now()
	expired, err := s.schedulerPostgresStore.TransitionJobs(ctx,
		"state = $1 AND expire_time <= $2",
		"ORDER BY expire_time",
		reapBatchSize,
		[]any{int16(schedulerpb.JobState_JOB_STATE_PENDING), now},
		jobTransition(func(job *schedulerpb.Job, policy *policypb.QueuePolicy) error {
			job.State = schedulerpb.JobState_JOB_STATE_FAILED
			job.CompleteTime = timestamppb.New(now)
			job.PurgeTime = transition.PurgeTime(now, policy, s.opts.Retention)
			job.Error = &statuspb.Status{Code: int32(codes.DeadlineExceeded), Message: "expired before starting"}
			transition.Observe(job, job.State)
			return nil
		}).apply(now),
	)
	if err != nil {
		return err
	}
	for _, job := range expired {
		s.log.InfoContext(ctx, "failed job that expired before starting", "job", job.JobID, "queue", job.Queue, "method", job.Method)
	}
	return nil
}

// observeBacklog refreshes the per-queue backlog gauges.
func (s *Service) observeBacklog(ctx context.Context) error {
	now := transition.Now()
	stats, err := s.schedulerPostgresStore.ListQueueStats(ctx, nil, now)
	if err != nil {
		return err
	}
	observeQueueStats(stats, now)
	return nil
}

// rollUpLateness is how long after an hour ends its jobs may still commit: until then, the hour is
// rolled up again.
const rollUpLateness = 5 * time.Minute

// rollUp keeps the hourly stats ComputeQueueStats reads past a day. Each pass
// rebuilds, from the jobs, every hour from QueueRollUpStart to now: a first
// pass backfills every job kept, and an idle stretch costs nothing. Rebuilding
// makes a pass idempotent, so any replica may run it and the next redoes one
// that failed. A job retried after its hour is final stays counted there, and
// counts again where it completes again.
func (s *Service) rollUp(ctx context.Context) error {
	now := transition.Now()
	// Hours before the cutoff are purged, so never rolled up.
	cutoff := time.Unix(0, 0).UTC()
	if s.opts.QueueStatsRetention > 0 {
		cutoff = now.Add(-s.opts.QueueStatsRetention).Truncate(time.Hour)
		if err := s.schedulerPostgresStore.PurgeQueueHourStats(ctx, cutoff); err != nil {
			return err
		}
	}
	// An hour is rebuilt until a pass has run after its jobs stopped landing; then it is final.
	reopen := now.Add(-rollUpLateness - s.opts.RollUpInterval).Truncate(time.Hour)
	start, err := s.schedulerPostgresStore.QueueRollUpStart(ctx, cutoff, reopen)
	if err != nil || start == nil {
		return err
	}
	for hour := *start; hour.Before(now); hour = hour.Add(time.Hour) {
		if err := s.schedulerPostgresStore.RollUpQueueHour(ctx, hour, func(measures []*store.JobMeasure) []*store.QueueHourStats {
			return queueHourStatsOf(hour, measures)
		}); err != nil {
			return err
		}
	}
	return nil
}

// sweep deletes terminal jobs past their retention.
func (s *Service) sweep(ctx context.Context) error {
	deleted, err := s.schedulerPostgresStore.PurgeJobs(ctx, transition.Now())
	if err != nil {
		return err
	}
	if deleted > 0 {
		s.log.InfoContext(ctx, "swept expired jobs", "count", deleted)
	}
	return nil
}
