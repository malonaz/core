package sat

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	processorpb "github.com/malonaz/core/genproto/test/scheduler/processor/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
)

func TestDependsOn_UnblocksOnTerminalStates(t *testing.T) {
	t.Run("succeeded", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.SleepRequest{
			Key:      "dep-succeeded",
			Duration: durationpb.New(500 * time.Millisecond),
		})
		require.NoError(t, err)
		waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

		child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "after-success"},
			scheduler.WithDependsOn(parent.GetName()))
		require.NoError(t, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, child.GetState())
		require.Equal(t, []string{parent.GetName()}, child.GetDependsOn())

		waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		done := waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.Equal(t, []string{parent.GetName()}, done.GetDependsOn())
	})

	t.Run("failed", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.FlakyRequest{
			Key:      "dep-failed",
			Failures: 1,
			Code:     int32(codes.FailedPrecondition),
		}, scheduler.WithScheduleTime(time.Now().Add(400*time.Millisecond)))
		require.NoError(t, err)

		child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "after-fail"},
			scheduler.WithDependsOn(parent.GetName()))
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
			scheduler.WithDependsOn(parent.GetName()))
		require.NoError(t, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, child.GetState())

		cancelJobRequest := &schedulerservicepb.CancelJobRequest{Name: parent.GetName()}
		_, err = schedulerServiceClient.CancelJob(ctx, cancelJobRequest)
		require.NoError(t, err)

		waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	})
}

func TestDependsOn_AlreadyTerminalStartsPending(t *testing.T) {
	parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "already-done"})
	require.NoError(t, err)
	waitForState(t, parent.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)

	child, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "runs-now"},
		scheduler.WithDependsOn(parent.GetName()))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, child.GetState())
	waitForState(t, child.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
}

func TestDependsOn_MultipleDependenciesFanIn(t *testing.T) {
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
		scheduler.WithDependsOn(parent1.GetName(), parent2.GetName()))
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

func TestDependsOn_CancelWaitingJobUnblocksDownstream(t *testing.T) {
	a, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.SleepRequest{
		Key:      "dep-chain",
		Duration: durationpb.New(5 * time.Second),
	})
	require.NoError(t, err)
	waitForState(t, a.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

	b, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "middle"},
		scheduler.WithDependsOn(a.GetName()))
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_WAITING, b.GetState())

	c, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "leaf"},
		scheduler.WithDependsOn(b.GetName()))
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

func TestDependsOn_ValidationAndIdempotency(t *testing.T) {
	t.Run("missing dependency returns NotFound", func(t *testing.T) {
		_, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "missing"},
			scheduler.WithDependsOn("jobs/does-not-exist"))
		require.True(t, status.HasCode(err, codes.NotFound), "got %v", err)
	})

	t.Run("unique_key with depends_on returns InvalidArgument", func(t *testing.T) {
		parent, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "uk-parent"})
		require.NoError(t, err)
		_, err = scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "uk-child"},
			scheduler.WithDependsOn(parent.GetName()),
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
			scheduler.WithDependsOn(parent.GetName()),
			scheduler.WithRequestID(requestID))
		require.NoError(t, err)
		second, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", &processorpb.EchoRequest{Value: "replay"},
			scheduler.WithDependsOn(parent.GetName()),
			scheduler.WithRequestID(requestID))
		require.NoError(t, err)
		require.Equal(t, first.GetName(), second.GetName())

		_, err = schedulerServiceClient.CancelJob(ctx, &schedulerservicepb.CancelJobRequest{Name: parent.GetName()})
		require.NoError(t, err)
		waitForState(t, first.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	})
}

func TestDependsOn_ConcurrentCompletionNeverLosesWakeup(t *testing.T) {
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
				scheduler.WithDependsOn(parentName))
			require.NoError(t, err)
			children[idx] = child.GetName()
		}(i, parent.GetName())
	}
	wg.Wait()
	for _, name := range children {
		waitForState(t, name, schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	}
}
