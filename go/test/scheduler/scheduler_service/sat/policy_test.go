package sat

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	policypb "github.com/malonaz/core/genproto/scheduler/policy/v1"
	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	processorpb "github.com/malonaz/core/genproto/test/scheduler/processor/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
)

// countRunning returns how many of the labelled jobs are RUNNING right now.
func countRunning(t *testing.T, run string) int {
	t.Helper()
	listJobsRequest := &schedulerservicepb.ListJobsRequest{Filter: fmt.Sprintf(`labels.run = "%s" AND state = JOB_STATE_RUNNING`, run)}
	jobs, err := aip.Paginate[*schedulerpb.Job](ctx, listJobsRequest, schedulerServiceClient.ListJobs)
	require.NoError(t, err)
	return len(jobs)
}

func TestProcess_MaxConcurrency(t *testing.T) {
	t.Parallel()
	// Six 4s sleeps on a queue capped at 2: across both replicas, never more
	// than 2 run at once, and every one completes.
	run := uuid.MustNewV7().String()
	labels := scheduler.WithLabels(map[string]string{"run": run})
	const count = 6
	names := make([]string, count)
	for i := range names {
		limitedRequest := &processorpb.LimitedRequest{Key: fmt.Sprintf("%s-%d", run, i), Duration: durationpb.New(4 * time.Second)}
		names[i] = createJob(t, limitedRequest, labels).GetName()
	}

	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		require.LessOrEqual(t, countRunning(t, run), limitedConcurrency)
		stats := getQueue(t, limitedQueue).GetStats()
		if stats.GetDueCount()+stats.GetRunningCount() == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, name := range names {
		require.Equal(t, schedulerpb.JobState_JOB_STATE_SUCCEEDED, waitForTerminal(t, name).GetState())
	}
}

func TestProcess_UnlimitedConcurrency(t *testing.T) {
	t.Parallel()
	// The same sleeps on an uncapped queue run side by side.
	run := uuid.MustNewV7().String()
	labels := scheduler.WithLabels(map[string]string{"run": run})
	const count = 6
	names := make([]string, count)
	for i := range names {
		sleepRequest := &processorpb.SleepRequest{Key: fmt.Sprintf("%s-%d", run, i), Duration: durationpb.New(2 * time.Second)}
		names[i] = createJob(t, sleepRequest, labels).GetName()
	}
	require.Eventually(t, func() bool { return countRunning(t, run) > limitedConcurrency }, waitTimeout, 20*time.Millisecond)
	for _, name := range names {
		require.Equal(t, schedulerpb.JobState_JOB_STATE_SUCCEEDED, waitForTerminal(t, name).GetState())
	}
}

func TestProcess_NonRetryableCodeFailsAtOnce(t *testing.T) {
	t.Parallel()
	key := uuid.MustNewV7().String()
	flakyRequest := &processorpb.FlakyRequest{Key: key, Failures: 1, Code: int32(codes.InvalidArgument)}
	created := createJob(t, flakyRequest)

	job := waitForTerminal(t, created.GetName())
	require.Equal(t, schedulerpb.JobState_JOB_STATE_FAILED, job.GetState())
	require.Equal(t, int32(1), job.GetAttemptCount(), "attempts left are not spent on a non-retryable error")
	require.Equal(t, int32(codes.InvalidArgument), job.GetError().GetCode())
	require.Len(t, job.GetMetadata().GetAttempts(), 1)
	time.Sleep(4 * flakyBackoffInitial)
	require.Len(t, testProcessor.calls(key), 1)
}

func TestProcess_RetryInfoOverridesBackoff(t *testing.T) {
	t.Parallel()
	key := uuid.MustNewV7().String()
	retryDelay := 1500 * time.Millisecond
	flakyRequest := &processorpb.FlakyRequest{Key: key, Failures: 1, Code: int32(codes.Unavailable), RetryDelay: durationpb.New(retryDelay)}
	created := createJob(t, flakyRequest)

	job := waitForTerminal(t, created.GetName())
	require.Equal(t, schedulerpb.JobState_JOB_STATE_SUCCEEDED, job.GetState())
	require.Equal(t, int32(2), job.GetAttemptCount())
	calls := testProcessor.calls(key)
	require.Len(t, calls, 2)
	// The handler's delay applies instead of the queue's 300ms backoff.
	require.GreaterOrEqual(t, calls[1].time.Sub(calls[0].time), retryDelay)
	attempts := job.GetMetadata().GetAttempts()
	require.Len(t, attempts, 2)
	require.Equal(t, retryDelay, attempts[0].GetRetryDelay().AsDuration())
	require.Nil(t, attempts[1].GetRetryDelay())
}

func TestUpdateQueue_PolicyAppliesToNextJob(t *testing.T) {
	t.Parallel()
	// The tunable queue is this test's alone: its policy is declared with one attempt.
	queue := getQueue(t, tunableQueue)

	key := uuid.MustNewV7().String()
	tunableRequest := &processorpb.TunableRequest{Key: key, Failures: 1, Code: int32(codes.Unavailable)}
	first := createJob(t, tunableRequest)
	job := waitForTerminal(t, first.GetName())
	require.Equal(t, schedulerpb.JobState_JOB_STATE_FAILED, job.GetState())
	require.Equal(t, int32(1), job.GetAttemptCount())

	// Raising max_attempts takes effect without a restart.
	updateQueueRequest := &schedulerservicepb.UpdateQueueRequest{
		Queue:      &schedulerpb.Queue{Name: queue.GetName(), Policy: &policypb.QueuePolicy{MaxAttempts: 2}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"policy.max_attempts"}},
	}
	updated, err := schedulerServiceClient.UpdateQueue(ctx, updateQueueRequest)
	require.NoError(t, err)
	require.Equal(t, int32(2), updated.GetPolicy().GetMaxAttempts())
	require.Equal(t, 200*time.Millisecond, updated.GetPolicy().GetRetryBackoff().GetInitial().AsDuration(), "the rest of the policy is kept")

	key = uuid.MustNewV7().String()
	tunableRequest2 := &processorpb.TunableRequest{Key: key, Failures: 1, Code: int32(codes.Unavailable)}
	second := createJob(t, tunableRequest2)
	job = waitForTerminal(t, second.GetName())
	require.Equal(t, schedulerpb.JobState_JOB_STATE_SUCCEEDED, job.GetState())
	require.Equal(t, int32(2), job.GetAttemptCount())
}

func TestUpdateQueue_PolicyOverride(t *testing.T) {
	// Not parallel: it lifts the limited queue's cap, which
	// TestProcess_MaxConcurrency checks once the parallel tests run.
	queue := getQueue(t, limitedQueue)
	setOverride := func(policyOverride *schedulerpb.QueuePolicyOverride) (*schedulerpb.Queue, error) {
		updateQueueRequest := &schedulerservicepb.UpdateQueueRequest{
			Queue:      &schedulerpb.Queue{Name: queue.GetName(), PolicyOverride: policyOverride},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"policy_override"}},
		}
		return schedulerServiceClient.UpdateQueue(ctx, updateQueueRequest)
	}
	override := func(maxConcurrency int32, ttl time.Duration) *schedulerpb.QueuePolicyOverride {
		policy := proto.CloneOf(queue.GetPolicy())
		policy.MaxConcurrency = maxConcurrency
		return schedulerpb.QueuePolicyOverride_builder{Policy: policy, Ttl: durationpb.New(ttl)}.Build()
	}
	t.Cleanup(func() { _, _ = setOverride(nil) })

	t.Run("only a temporary change of max_concurrency", func(t *testing.T) {
		_, err := setOverride(schedulerpb.QueuePolicyOverride_builder{Policy: queue.GetPolicy()}.Build())
		grpcrequire.Error(t, codes.InvalidArgument, err)

		attempts := override(4, time.Hour)
		attempts.GetPolicy().MaxAttempts++
		_, err = setOverride(attempts)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("the ttl becomes an expire_time", func(t *testing.T) {
		before := time.Now()
		updated, err := setOverride(override(4, time.Hour))
		require.NoError(t, err)
		require.False(t, updated.GetPolicyOverride().HasTtl())
		require.WithinDuration(t, before.Add(time.Hour), updated.GetPolicyOverride().GetExpireTime().AsTime(), time.Minute)
		grpcrequire.Equal(t, queue.GetPolicy(), updated.GetPolicy())
	})

	t.Run("the override lifts the cap", func(t *testing.T) {
		_, err := setOverride(override(4, time.Hour))
		require.NoError(t, err)
		run := uuid.MustNewV7().String()
		labels := scheduler.WithLabels(map[string]string{"run": run})
		names := make([]string, 4)
		for i := range names {
			limitedRequest := &processorpb.LimitedRequest{Key: fmt.Sprintf("%s-%d", run, i), Duration: durationpb.New(2 * time.Second)}
			names[i] = createJob(t, limitedRequest, labels).GetName()
		}
		require.Eventually(t, func() bool { return countRunning(t, run) > limitedConcurrency }, waitTimeout, 20*time.Millisecond)
		for _, name := range names {
			require.Equal(t, schedulerpb.JobState_JOB_STATE_SUCCEEDED, waitForTerminal(t, name).GetState())
		}
	})

	t.Run("an expired override is omitted", func(t *testing.T) {
		_, err := setOverride(override(4, time.Second))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return getQueue(t, queue.GetName()).GetPolicyOverride() == nil }, waitTimeout, 100*time.Millisecond)
	})

	t.Run("clearing it", func(t *testing.T) {
		_, err := setOverride(override(4, time.Hour))
		require.NoError(t, err)
		cleared, err := setOverride(nil)
		require.NoError(t, err)
		require.Nil(t, cleared.GetPolicyOverride())
	})
}
