package sat

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	processorpb "github.com/malonaz/core/genproto/test/scheduler/processor/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
)

func TestBlockingJobs_UnblocksOnTerminalStates(t *testing.T) {
	t.Run("succeeded", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.SleepRequest{
			Key:      "dep-succeeded",
			Duration: durationpb.New(500 * time.Millisecond),
		})
		require.NoError(t, err)
		waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

		child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "after-success"},
			scheduler.WithBlockingJobs(parent.GetName()))
		require.NoError(t, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, child.GetState())
		require.Equal(t, []string{parent.GetName()}, child.GetBlockingJobs())

		waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		done := waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.Equal(t, []string{parent.GetName()}, done.GetBlockingJobs())
	})

	t.Run("failed", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.FlakyRequest{
			Key:      "dep-failed",
			Failures: 1,
			Code:     int32(codes.FailedPrecondition),
		}, scheduler.WithScheduleTime(time.Now().Add(400*time.Millisecond)))
		require.NoError(t, err)

		child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "after-fail"},
			scheduler.WithBlockingJobs(parent.GetName()))
		require.NoError(t, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, child.GetState())

		waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_FAILED)
		waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	})

	t.Run("cancelled", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.SleepRequest{
			Key:      "dep-cancelled",
			Duration: durationpb.New(5 * time.Second),
		})
		require.NoError(t, err)
		waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

		child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "after-cancel"},
			scheduler.WithBlockingJobs(parent.GetName()))
		require.NoError(t, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, child.GetState())

		cancelJobRequest := &schedulerservicepb.CancelJobRequest{Name: parent.GetName()}
		_, err = schedulerServiceClient.CancelJob(ctx, cancelJobRequest)
		require.NoError(t, err)

		waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	})
}

func TestBlockingJobs_AlreadyTerminalStartsPending(t *testing.T) {
	parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "already-done"})
	require.NoError(t, err)
	waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)

	child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "runs-now"},
		scheduler.WithBlockingJobs(parent.GetName()))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, child.GetState())
	waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
}

func TestBlockingJobs_MultipleDependenciesFanIn(t *testing.T) {
	parent1, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.SleepRequest{
		Key:      "dep-fanin-1",
		Duration: durationpb.New(5 * time.Second),
	})
	require.NoError(t, err)
	parent2, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.SleepRequest{
		Key:      "dep-fanin-2",
		Duration: durationpb.New(5 * time.Second),
	})
	require.NoError(t, err)
	waitForState(t, parent1.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)
	waitForState(t, parent2.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

	child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "fan-in"},
		scheduler.WithBlockingJobs(parent1.GetName(), parent2.GetName()))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, child.GetState())

	// Completing only parent1 leaves child WAITING.
	_, err = schedulerServiceClient.CancelJob(ctx, &schedulerservicepb.CancelJobRequest{Name: parent1.GetName()})
	require.NoError(t, err)
	time.Sleep(3 * pollInterval)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, getJob(t, child.GetName()).GetState())

	// Completing parent2 unblocks child.
	_, err = schedulerServiceClient.CancelJob(ctx, &schedulerservicepb.CancelJobRequest{Name: parent2.GetName()})
	require.NoError(t, err)
	waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
}

func TestBlockingJobs_CancelWaitingJobUnblocksDownstream(t *testing.T) {
	a, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.SleepRequest{
		Key:      "dep-chain",
		Duration: durationpb.New(5 * time.Second),
	})
	require.NoError(t, err)
	waitForState(t, a.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

	b, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "middle"},
		scheduler.WithBlockingJobs(a.GetName()))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, b.GetState())

	c, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "leaf"},
		scheduler.WithBlockingJobs(b.GetName()))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, c.GetState())

	cancelJobRequest := &schedulerservicepb.CancelJobRequest{Name: b.GetName()}
	cancelled, err := schedulerServiceClient.CancelJob(ctx, cancelJobRequest)
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_CANCELLED, cancelled.GetState())

	// Cancelling B unblocks C; cancelling A later must not resurrect B.
	waitForState(t, c.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	_, err = schedulerServiceClient.CancelJob(ctx, &schedulerservicepb.CancelJobRequest{Name: a.GetName()})
	require.NoError(t, err)
	time.Sleep(2 * pollInterval)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_CANCELLED, getJob(t, b.GetName()).GetState())
}

func TestBlockingJobs_ValidationAndIdempotency(t *testing.T) {
	t.Run("missing dependency returns NotFound", func(t *testing.T) {
		_, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "missing"},
			scheduler.WithBlockingJobs("jobs/does-not-exist"))
		require.True(t, status.HasCode(err, codes.NotFound), "got %v", err)
	})

	t.Run("unique_key with blocking_jobs returns InvalidArgument", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "uk-parent"})
		require.NoError(t, err)
		_, err = scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "uk-child"},
			scheduler.WithBlockingJobs(parent.GetName()),
			scheduler.WithUniqueKey("dep-uk-test"))
		require.True(t, status.HasCode(err, codes.InvalidArgument), "got %v", err)
	})

	t.Run("request_id replay returns same job", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.SleepRequest{
			Key:      "dep-replay",
			Duration: durationpb.New(5 * time.Second),
		})
		require.NoError(t, err)
		waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

		requestID := uuid.MustNewV7().String()
		first, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "replay"},
			scheduler.WithBlockingJobs(parent.GetName()),
			scheduler.WithRequestID(requestID))
		require.NoError(t, err)
		second, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "replay"},
			scheduler.WithBlockingJobs(parent.GetName()),
			scheduler.WithRequestID(requestID))
		require.NoError(t, err)
		require.Equal(t, first.GetName(), second.GetName())

		_, err = schedulerServiceClient.CancelJob(ctx, &schedulerservicepb.CancelJobRequest{Name: parent.GetName()})
		require.NoError(t, err)
		waitForState(t, first.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	})
}

func TestBlockingJobs_ConcurrentCompletionNeverLosesWakeup(t *testing.T) {
	const pairs = 10
	children := make([]string, pairs)
	var wg sync.WaitGroup
	for i := range pairs {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "race-parent"})
		require.NoError(t, err)
		wg.Add(1)
		go func(idx int, parentName string) {
			defer wg.Done()
			child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "race-child"},
				scheduler.WithBlockingJobs(parentName))
			require.NoError(t, err)
			children[idx] = child.GetName()
		}(i, parent.GetName())
	}
	wg.Wait()
	for _, name := range children {
		waitForState(t, name, schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	}
}

func TestBlockingJobs_DeleteJobUnblocksDependentsAtomically(t *testing.T) {
	parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "delete-parent"},
		scheduler.WithScheduleTime(time.Now().Add(time.Hour)))
	require.NoError(t, err)

	child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "after-delete"},
		scheduler.WithBlockingJobs(parent.GetName()))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, child.GetState())

	// Wrong etag is rejected with Aborted and leaves the parent intact.
	_, err = schedulerServiceClient.DeleteJob(ctx, &schedulerservicepb.DeleteJobRequest{
		Name: parent.GetName(),
		Etag: "wrong-etag",
	})
	require.True(t, status.HasCode(err, codes.Aborted), "got %v", err)

	_, err = schedulerServiceClient.DeleteJob(ctx, &schedulerservicepb.DeleteJobRequest{
		Name: parent.GetName(),
		Etag: parent.GetEtag(),
	})
	require.NoError(t, err)
	waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
}

func TestBlockingJobs_UnblockingRefreshesETag(t *testing.T) {
	parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "etag-parent"},
		scheduler.WithScheduleTime(time.Now().Add(time.Hour)))
	require.NoError(t, err)

	child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "etag-child"},
		scheduler.WithBlockingJobs(parent.GetName()),
		scheduler.WithScheduleTime(time.Now().Add(time.Hour)))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, child.GetState())
	waitingEtag := child.GetEtag()

	_, err = schedulerServiceClient.CancelJob(ctx, &schedulerservicepb.CancelJobRequest{Name: parent.GetName()})
	require.NoError(t, err)

	pending := waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_PENDING)
	require.NotEqual(t, waitingEtag, pending.GetEtag())
	expectedEtag, err := aip.ComputeETag(pending)
	require.NoError(t, err)
	require.Equal(t, expectedEtag, pending.GetEtag())

	// Stale WAITING etag is rejected once the job moved to PENDING.
	_, err = schedulerServiceClient.UpdateJob(ctx, &schedulerservicepb.UpdateJobRequest{
		Job:        &schedulerpb.Job{Name: child.GetName(), Priority: 5, Etag: waitingEtag},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"priority"}},
	})
	require.True(t, status.HasCode(err, codes.Aborted), "got %v", err)
}

func TestBlockingJobs_ConcurrentCompleteAndCancelNeverDeadlocks(t *testing.T) {
	const pairs = 15
	var wg sync.WaitGroup
	for range pairs {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "deadlock-parent"},
			scheduler.WithScheduleTime(time.Now().Add(time.Hour)))
		require.NoError(t, err)
		child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "deadlock-child"},
			scheduler.WithBlockingJobs(parent.GetName()),
			scheduler.WithScheduleTime(time.Now().Add(time.Hour)))
		require.NoError(t, err)

		start := make(chan struct{})
		wg.Add(2)
		go func(name string) {
			defer wg.Done()
			<-start
			_, err := schedulerServiceClient.CancelJob(ctx, &schedulerservicepb.CancelJobRequest{Name: name})
			require.NoError(t, err)
		}(parent.GetName())
		go func(name string) {
			defer wg.Done()
			<-start
			_, err := schedulerServiceClient.CancelJob(ctx, &schedulerservicepb.CancelJobRequest{Name: name})
			require.NoError(t, err)
		}(child.GetName())
		close(start)
	}
	wg.Wait()
}

func TestBlockingJobs_WaitingJobExpiresAndUnblocksDownstream(t *testing.T) {
	parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "expire-parent"},
		scheduler.WithScheduleTime(time.Now().Add(time.Hour)))
	require.NoError(t, err)

	middle, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "expire-middle"},
		scheduler.WithBlockingJobs(parent.GetName()),
		scheduler.WithExpireTime(time.Now().Add(300*time.Millisecond)))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, middle.GetState())

	leaf, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "expire-leaf"},
		scheduler.WithBlockingJobs(middle.GetName()))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, leaf.GetState())

	failed := waitForState(t, middle.GetName(), schedulerpb.JobState_JOB_STATE_FAILED)
	require.Equal(t, int32(codes.DeadlineExceeded), failed.GetError().GetCode())
	waitForState(t, leaf.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
}

func TestBlockingJobs_ValidateOnlyAndCrossParentCollision(t *testing.T) {
	t.Run("validate_only checks dependencies and reports initial state", func(t *testing.T) {
		payload, err := anypb.New(&processorpb.EchoRequest{Value: "validate-only"})
		require.NoError(t, err)

		_, err = schedulerServiceClient.CreateJob(ctx, &schedulerservicepb.CreateJobRequest{
			Job:          &schedulerpb.Job{Payload: payload, BlockingJobs: []string{"jobs/does-not-exist"}},
			ValidateOnly: true,
		})
		require.True(t, status.HasCode(err, codes.NotFound), "got %v", err)

		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "vo-parent"},
			scheduler.WithScheduleTime(time.Now().Add(time.Hour)))
		require.NoError(t, err)

		validated, err := schedulerServiceClient.CreateJob(ctx, &schedulerservicepb.CreateJobRequest{
			Job:          &schedulerpb.Job{Payload: payload, BlockingJobs: []string{parent.GetName()}},
			ValidateOnly: true,
		})
		require.NoError(t, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, validated.GetState())
	})

	t.Run("cross-parent job_id collision returns AlreadyExists", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "collision-parent"},
			scheduler.WithScheduleTime(time.Now().Add(time.Hour)))
		require.NoError(t, err)
		payload, err := anypb.New(&processorpb.EchoRequest{Value: "collision-child"})
		require.NoError(t, err)

		sharedID := "dep-collision-" + uuid.MustNewV7().String()[:8]
		_, err = schedulerServiceClient.CreateJob(ctx, &schedulerservicepb.CreateJobRequest{
			Parent: "organizations/org-a",
			JobId:  sharedID,
			Job:    &schedulerpb.Job{Payload: payload, BlockingJobs: []string{parent.GetName()}, ScheduleTime: timestamppb.New(time.Now().Add(time.Hour))},
		})
		require.NoError(t, err)

		_, err = schedulerServiceClient.CreateJob(ctx, &schedulerservicepb.CreateJobRequest{
			Parent: "organizations/org-b",
			JobId:  sharedID,
			Job:    &schedulerpb.Job{Payload: payload, BlockingJobs: []string{parent.GetName()}, ScheduleTime: timestamppb.New(time.Now().Add(time.Hour))},
		})
		require.True(t, status.HasCode(err, codes.AlreadyExists), "got %v", err)
	})
}
