package sat

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	codepb "google.golang.org/genproto/googleapis/rpc/code"
	intervalpb "google.golang.org/genproto/googleapis/type/interval"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	policypb "github.com/malonaz/core/genproto/scheduler/policy/v1"
	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	processorpb "github.com/malonaz/core/genproto/test/scheduler/processor/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

func newPolicy() *policypb.QueuePolicy {
	return &policypb.QueuePolicy{AttemptTimeout: durationpb.New(5 * time.Second), MaxAttempts: 1}
}

// requireDefaultBackoff checks a policy holds the sat's default retry backoff.
func requireDefaultBackoff(t *testing.T, policy *policypb.QueuePolicy) {
	t.Helper()
	require.Equal(t, defaultBackoffInitial, policy.GetRetryBackoff().GetInitial().AsDuration())
	require.Equal(t, defaultBackoffMax, policy.GetRetryBackoff().GetMax().AsDuration())
	require.Equal(t, defaultBackoffMultiplier, policy.GetRetryBackoff().GetMultiplier())
}

func TestQueue_Discovered(t *testing.T) {
	t.Parallel()
	// The dispatcher declared one queue per annotated processor method, with
	// the method's types and policy; Unrouted has none.
	queue := getQueue(t, echoQueue)
	require.Equal(t, processorService, queue.GetService())
	require.Equal(t, "Echo", queue.GetMethod())
	require.Equal(t, processorURL, queue.GetEndpoint())
	echoRequest := &processorpb.EchoRequest{}
	require.Equal(t, typeURL(echoRequest), queue.GetRequestType())
	require.Equal(t, typeURL(&processorpb.EchoResponse{}), queue.GetResponseType())
	require.Equal(t, schedulerpb.QueueState_QUEUE_STATE_RUNNING, queue.GetState())
	require.Equal(t, 5*time.Second, queue.GetPolicy().GetAttemptTimeout().AsDuration())
	require.Equal(t, int32(1), queue.GetPolicy().GetMaxAttempts())
	// Echo declares no backoff: the dispatcher's default.
	requireDefaultBackoff(t, queue.GetPolicy())

	flaky := getQueue(t, flakyQueue)
	require.Equal(t, flakyBackoffInitial, flaky.GetPolicy().GetRetryBackoff().GetInitial().AsDuration())
	require.Equal(t, int32(flakyMaxAttempts), flaky.GetPolicy().GetMaxAttempts())

	listQueuesRequest := &schedulerservicepb.ListQueuesRequest{Filter: fmt.Sprintf("service = %q AND method = %q", processorService, "Unrouted")}
	listQueuesResponse, err := schedulerServiceClient.ListQueues(ctx, listQueuesRequest)
	require.NoError(t, err)
	require.Empty(t, listQueuesResponse.GetQueues())
}

func TestQueue_CRUD(t *testing.T) {
	t.Parallel()
	created := declareQueue(t, deadURL, newPolicy())
	require.Regexp(t, `^queues/[a-z0-9]+$`, created.GetName())
	require.NotEmpty(t, created.GetEtag())
	require.Equal(t, schedulerpb.QueueState_QUEUE_STATE_RUNNING, created.GetState())
	require.Equal(t, created.GetCreateTime().AsTime(), created.GetUpdateTime().AsTime())
	require.Equal(t, deadURL, created.GetEndpoint())

	// Defaults are applied server-side and echoed back.
	policy := created.GetPolicy()
	require.Equal(t, 5*time.Second, policy.GetAttemptTimeout().AsDuration())
	require.Equal(t, int32(1), policy.GetMaxAttempts())
	requireDefaultBackoff(t, policy)
	require.ElementsMatch(t, []codepb.Code{
		codepb.Code_UNAVAILABLE, codepb.Code_INTERNAL, codepb.Code_UNKNOWN,
		codepb.Code_DEADLINE_EXCEEDED, codepb.Code_RESOURCE_EXHAUSTED, codepb.Code_ABORTED,
	}, policy.GetRetryableCodes())
	grpcrequire.Equal(t, &schedulerpb.QueueStats{}, created.GetStats())

	grpcrequire.Equal(t, created, getQueue(t, created.GetName()))

	batchGetQueuesRequest := &schedulerservicepb.BatchGetQueuesRequest{Names: []string{created.GetName(), echoQueue}}
	batchGetQueuesResponse, err := schedulerServiceClient.BatchGetQueues(ctx, batchGetQueuesRequest)
	require.NoError(t, err)
	require.Len(t, batchGetQueuesResponse.GetQueues(), 2)
	grpcrequire.Equal(t, created, batchGetQueuesResponse.GetQueues()[0])

	listQueuesRequest := &schedulerservicepb.ListQueuesRequest{Filter: fmt.Sprintf(`create_time >= "%s" AND state = QUEUE_STATE_RUNNING`, created.GetCreateTime().AsTime().Format(time.RFC3339Nano))}
	queues, err := aip.Paginate[*schedulerpb.Queue](ctx, listQueuesRequest, schedulerServiceClient.ListQueues)
	require.NoError(t, err)
	index := slices.IndexFunc(queues, func(queue *schedulerpb.Queue) bool { return queue.GetName() == created.GetName() })
	require.GreaterOrEqual(t, index, 0)
	grpcrequire.Equal(t, created, queues[index])

	// A sub-path update rewrites just that field of the policy.
	updateQueueRequest := &schedulerservicepb.UpdateQueueRequest{
		Queue:      &schedulerpb.Queue{Name: created.GetName(), Policy: &policypb.QueuePolicy{MaxAttempts: 4}, Etag: created.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"policy.max_attempts"}},
	}
	updated, err := schedulerServiceClient.UpdateQueue(ctx, updateQueueRequest)
	require.NoError(t, err)
	require.Equal(t, int32(4), updated.GetPolicy().GetMaxAttempts())
	require.NotEqual(t, created.GetEtag(), updated.GetEtag())
	grpcrequire.Equal(t, created, updated, protocmp.IgnoreFields(&schedulerpb.Queue{}, "etag", "update_time"), protocmp.IgnoreFields(&policypb.QueuePolicy{}, "max_attempts"))

	// The stale etag is refused.
	_, err = schedulerServiceClient.UpdateQueue(ctx, updateQueueRequest)
	grpcrequire.Error(t, codes.Aborted, err)

	// The endpoint moves.
	updateQueueRequest = &schedulerservicepb.UpdateQueueRequest{
		Queue:      &schedulerpb.Queue{Name: created.GetName(), Endpoint: bareURL},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"endpoint"}},
	}
	updated, err = schedulerServiceClient.UpdateQueue(ctx, updateQueueRequest)
	require.NoError(t, err)
	require.Equal(t, bareURL, updated.GetEndpoint())

	// What identifies the queue, and output-only fields, are not updatable.
	for _, path := range []string{"service", "method", "request_type", "state"} {
		updateQueueRequest = &schedulerservicepb.UpdateQueueRequest{
			Queue:      &schedulerpb.Queue{Name: created.GetName(), Service: "x.v1.X", Method: "X", RequestType: "type.googleapis.com/x.v1.XRequest", State: schedulerpb.QueueState_QUEUE_STATE_PAUSED},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{path}},
		}
		_, err = schedulerServiceClient.UpdateQueue(ctx, updateQueueRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	}

	deleteQueueRequest := &schedulerservicepb.DeleteQueueRequest{Name: created.GetName(), Etag: created.GetEtag()}
	_, err = schedulerServiceClient.DeleteQueue(ctx, deleteQueueRequest)
	grpcrequire.Error(t, codes.Aborted, err)
	deleteQueueRequest.Etag = ""
	_, err = schedulerServiceClient.DeleteQueue(ctx, deleteQueueRequest)
	require.NoError(t, err)
	getQueueRequest := &schedulerservicepb.GetQueueRequest{Name: created.GetName()}
	_, err = schedulerServiceClient.GetQueue(ctx, getQueueRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

func TestQueue_Validation(t *testing.T) {
	t.Parallel()
	create := func(queue *schedulerpb.Queue) error {
		createQueueRequest := &schedulerservicepb.CreateQueueRequest{Queue: queue}
		_, err := schedulerServiceClient.CreateQueue(ctx, createQueueRequest)
		return err
	}
	method := "Method" + uuid.MustNewV7().String()[:8]
	t.Run("missing policy", func(t *testing.T) {
		queue := fakeQueue(method, deadURL, nil)
		grpcrequire.Error(t, codes.InvalidArgument, create(queue))
	})
	t.Run("zero attempt timeout", func(t *testing.T) {
		grpcrequire.Error(t, codes.InvalidArgument, create(fakeQueue(method, deadURL, &policypb.QueuePolicy{MaxAttempts: 1})))
	})
	t.Run("malformed identity", func(t *testing.T) {
		for _, mutate := range []func(*schedulerpb.Queue){
			func(queue *schedulerpb.Queue) { queue.Service = "" },
			func(queue *schedulerpb.Queue) { queue.Service = "no-dots" },
			func(queue *schedulerpb.Queue) { queue.Method = "" },
			func(queue *schedulerpb.Queue) { queue.Method = "/slash" },
			func(queue *schedulerpb.Queue) { queue.Endpoint = "" },
			func(queue *schedulerpb.Queue) { queue.RequestType = "EchoRequest" },
			func(queue *schedulerpb.Queue) { queue.ResponseType = "" },
		} {
			queue := fakeQueue(method, deadURL, newPolicy())
			mutate(queue)
			grpcrequire.Error(t, codes.InvalidArgument, create(queue))
		}
	})
	t.Run("non-positive retention duration", func(t *testing.T) {
		for _, retention := range []time.Duration{0, -time.Hour} {
			policy := newPolicy()
			policy.Retention = &policypb.QueuePolicy_RetentionDuration{RetentionDuration: durationpb.New(retention)}
			grpcrequire.Error(t, codes.InvalidArgument, create(fakeQueue(method, deadURL, policy)))
		}
	})
	t.Run("retain forever set to false", func(t *testing.T) {
		policy := newPolicy()
		policy.Retention = &policypb.QueuePolicy_RetainForever{RetainForever: false}
		grpcrequire.Error(t, codes.InvalidArgument, create(fakeQueue(method, deadURL, policy)))
	})
	t.Run("bad retryable code", func(t *testing.T) {
		policy := newPolicy()
		policy.RetryableCodes = []codepb.Code{codepb.Code_OK}
		grpcrequire.Error(t, codes.InvalidArgument, create(fakeQueue(method, deadURL, policy)))
	})
	t.Run("duplicate method or request type", func(t *testing.T) {
		existing := declareQueue(t, deadURL, newPolicy())
		duplicate := fakeQueue(existing.GetMethod(), deadURL, newPolicy())
		duplicate.RequestType += "Other"
		grpcrequire.Error(t, codes.AlreadyExists, create(duplicate))
		duplicate = fakeQueue(existing.GetMethod()+"Other", deadURL, newPolicy())
		duplicate.RequestType = existing.GetRequestType()
		grpcrequire.Error(t, codes.AlreadyExists, create(duplicate))
	})
	t.Run("invalid update", func(t *testing.T) {
		queue := declareQueue(t, deadURL, newPolicy())
		updateQueueRequest := &schedulerservicepb.UpdateQueueRequest{
			Queue:      &schedulerpb.Queue{Name: queue.GetName(), Policy: &policypb.QueuePolicy{}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"policy.max_attempts"}},
		}
		_, err := schedulerServiceClient.UpdateQueue(ctx, updateQueueRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		updateQueueRequest.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"policy.no_such_field"}}
		_, err = schedulerServiceClient.UpdateQueue(ctx, updateQueueRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}

func TestQueue_Stats(t *testing.T) {
	t.Parallel()
	// The endpoint is dead, so every attempt fails Unavailable; the long backoff
	// parks a failed attempt in the future as a retry.
	policy := newPolicy()
	policy.MaxAttempts = 2
	policy.RetryBackoff = &policypb.RetryBackoff{Initial: durationpb.New(time.Hour), Max: durationpb.New(time.Hour), Multiplier: 1}
	queue := declareQueue(t, deadURL, policy)
	grpcrequire.Equal(t, &schedulerpb.QueueStats{}, getQueue(t, queue.GetName()).GetStats())
	create := func(job *schedulerpb.Job) *schedulerpb.Job {
		// No Go type exists for the fake request: the payload is built by hand.
		job.Payload = &anypb.Any{TypeUrl: queue.GetRequestType()}
		createJobRequest := &schedulerservicepb.CreateJobRequest{Job: job}
		created, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
		require.NoError(t, err)
		return created
	}

	// Each attempt fails and is parked an hour out as a policy retry.
	awaitingRetry := func(job *schedulerpb.Job) bool {
		return job.GetState() == schedulerpb.JobState_JOB_STATE_PENDING && job.GetAttemptCount() == 1
	}
	retrying := waitForJob(t, create(&schedulerpb.Job{}).GetName(), awaitingRetry)
	manual := waitForJob(t, create(&schedulerpb.Job{}).GetName(), awaitingRetry)
	cancelJob(t, manual.GetName())
	pauseQueueRequest := &schedulerservicepb.PauseQueueRequest{Name: queue.GetName()}
	_, err := schedulerServiceClient.PauseQueue(ctx, pauseQueueRequest)
	require.NoError(t, err)
	// Paused, nothing is claimed: the manual retry stays due, not retrying.
	retryJobRequest := &schedulerservicepb.RetryJobRequest{Name: manual.GetName()}
	_, err = schedulerServiceClient.RetryJob(ctx, retryJobRequest)
	require.NoError(t, err)
	due := create(&schedulerpb.Job{})
	scheduled := create(&schedulerpb.Job{ScheduleTime: timestamppb.New(farFuture)})
	// The reaper fails it once it expires.
	expired := create(&schedulerpb.Job{ExpireTime: timestamppb.New(time.Now().Add(time.Second))})
	waitForState(t, expired.GetName(), schedulerpb.JobState_JOB_STATE_FAILED)

	grpcrequire.Equal(t, &schedulerpb.QueueStats{
		DueCount:       2,
		ScheduledCount: 2,
		RetryingCount:  1,
		FailedCount:    1,
		OldestDueTime:  manual.GetCreateTime(),
	}, getQueue(t, queue.GetName()).GetStats())

	// Terminal jobs other than FAILED are not counted.
	for _, job := range []*schedulerpb.Job{retrying, manual, due, scheduled} {
		cancelJob(t, job.GetName())
	}
	grpcrequire.Equal(t, &schedulerpb.QueueStats{FailedCount: 1}, getQueue(t, queue.GetName()).GetStats())
}

func TestComputeQueueStats(t *testing.T) {
	t.Parallel()
	// The endpoint is dead and the policy allows one attempt: every job that
	// starts fails after it.
	queue := declareQueue(t, deadURL, newPolicy())
	startTime := time.Now().Add(-time.Minute)
	create := func(job *schedulerpb.Job) *schedulerpb.Job {
		// No Go type exists for the fake request: the payload is built by hand.
		job.Payload = &anypb.Any{TypeUrl: queue.GetRequestType()}
		createJobRequest := &schedulerservicepb.CreateJobRequest{Job: job}
		created, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
		require.NoError(t, err)
		return created
	}
	failed := []*schedulerpb.Job{create(&schedulerpb.Job{}), create(&schedulerpb.Job{})}
	cancelled := create(&schedulerpb.Job{ScheduleTime: timestamppb.New(farFuture)})
	cancelJob(t, cancelled.GetName())
	for _, job := range failed {
		waitForState(t, job.GetName(), schedulerpb.JobState_JOB_STATE_FAILED)
	}
	interval := &intervalpb.Interval{StartTime: timestamppb.New(startTime), EndTime: timestamppb.New(time.Now().Add(time.Minute))}
	compute := func(t *testing.T, request *schedulerservicepb.ComputeQueueStatsRequest) *schedulerservicepb.ComputeQueueStatsResponse {
		t.Helper()
		response, err := schedulerServiceClient.ComputeQueueStats(ctx, request)
		require.NoError(t, err)
		return response
	}

	t.Run("totals", func(t *testing.T) {
		t.Parallel()
		computeQueueStatsRequest := &schedulerservicepb.ComputeQueueStatsRequest{Name: queue.GetName(), Interval: interval}
		response := compute(t, computeQueueStatsRequest)
		totals := response.GetTotals()
		require.Equal(t, int64(0), totals.GetSucceededCount())
		require.Equal(t, int64(2), totals.GetFailedCount())
		require.Equal(t, int64(1), totals.GetCancelledCount())
		// The cancelled job never started.
		require.Equal(t, int64(2), totals.GetAttemptCount())
		require.NotNil(t, totals.GetWaitDuration())
		require.NotNil(t, totals.GetRunDuration())
		require.LessOrEqual(t, totals.GetRunDuration().GetP50().AsDuration(), totals.GetRunDuration().GetMax().AsDuration())
		require.Empty(t, response.GetBuckets())
	})

	t.Run("buckets add up to the totals", func(t *testing.T) {
		t.Parallel()
		computeQueueStatsRequest := &schedulerservicepb.ComputeQueueStatsRequest{Name: queue.GetName(), Interval: interval, Step: durationpb.New(time.Minute)}
		response := compute(t, computeQueueStatsRequest)
		require.Equal(t, int64(2), response.GetTotals().GetFailedCount())
		require.NotEmpty(t, response.GetBuckets())
		var failedCount, cancelledCount int64
		for i, bucket := range response.GetBuckets() {
			start, end := bucket.GetInterval().GetStartTime().AsTime(), bucket.GetInterval().GetEndTime().AsTime()
			require.Equal(t, time.Minute, end.Sub(start))
			require.Zero(t, start.UnixNano()%int64(time.Minute), "buckets align to the epoch")
			if i > 0 {
				require.True(t, start.After(response.GetBuckets()[i-1].GetInterval().GetStartTime().AsTime()))
			}
			failedCount += bucket.GetSnapshot().GetFailedCount()
			cancelledCount += bucket.GetSnapshot().GetCancelledCount()
		}
		require.Equal(t, int64(2), failedCount)
		require.Equal(t, int64(1), cancelledCount)
	})

	t.Run("past a day reads the hourly roll-ups", func(t *testing.T) {
		t.Parallel()
		computeQueueStatsRequest := &schedulerservicepb.ComputeQueueStatsRequest{Name: queue.GetName(), Interval: interval}
		exact := compute(t, computeQueueStatsRequest).GetTotals()
		week := &schedulerservicepb.ComputeQueueStatsRequest{
			Name:     queue.GetName(),
			Interval: &intervalpb.Interval{StartTime: timestamppb.New(startTime.Add(-7 * 24 * time.Hour)), EndTime: interval.GetEndTime()},
			Step:     durationpb.New(time.Hour),
		}
		var response *schedulerservicepb.ComputeQueueStatsResponse
		require.Eventually(t, func() bool {
			response = compute(t, week)
			return response.GetTotals().GetFailedCount() == exact.GetFailedCount()
		}, waitTimeout, 50*time.Millisecond, "the roll-up never caught up")
		rolledUp := response.GetTotals()
		require.Equal(t, exact.GetCancelledCount(), rolledUp.GetCancelledCount())
		require.Equal(t, exact.GetAttemptCount(), rolledUp.GetAttemptCount())
		// Maxima are exact; percentiles, both by nearest rank, within the histogram's 10% from a
		// millisecond on, and in its first bucket below (a notified claim waits well under one).
		requirePercentile := func(exact, rolledUp *durationpb.Duration) {
			if exact.AsDuration() < time.Millisecond {
				require.Less(t, rolledUp.AsDuration(), time.Millisecond)
				return
			}
			require.InEpsilon(t, exact.AsDuration().Seconds(), rolledUp.AsDuration().Seconds(), 0.1)
		}
		for _, durations := range [][2]*schedulerpb.DurationDistribution{
			{exact.GetWaitDuration(), rolledUp.GetWaitDuration()},
			{exact.GetRunDuration(), rolledUp.GetRunDuration()},
		} {
			exactDuration, rolledUpDuration := durations[0], durations[1]
			require.Equal(t, exactDuration.GetMax().AsDuration(), rolledUpDuration.GetMax().AsDuration())
			requirePercentile(exactDuration.GetP50(), rolledUpDuration.GetP50())
			requirePercentile(exactDuration.GetP95(), rolledUpDuration.GetP95())
		}
		// The interval widens to the whole hours the roll-ups hold.
		require.True(t, response.GetInterval().GetStartTime().AsTime().Equal(week.GetInterval().GetStartTime().AsTime().Truncate(time.Hour)))
		var failedCount int64
		for _, bucket := range response.GetBuckets() {
			start, end := bucket.GetInterval().GetStartTime().AsTime(), bucket.GetInterval().GetEndTime().AsTime()
			require.Equal(t, time.Hour, end.Sub(start))
			require.True(t, start.Equal(start.Truncate(time.Hour)))
			failedCount += bucket.GetSnapshot().GetFailedCount()
		}
		require.Equal(t, exact.GetFailedCount(), failedCount)

		week.Step = durationpb.New(30 * time.Minute)
		_, err := schedulerServiceClient.ComputeQueueStats(ctx, week)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("past a day, a queue without jobs", func(t *testing.T) {
		t.Parallel()
		idle := declareQueue(t, deadURL, newPolicy())
		computeQueueStatsRequest := &schedulerservicepb.ComputeQueueStatsRequest{
			Name:     idle.GetName(),
			Interval: &intervalpb.Interval{StartTime: timestamppb.New(startTime.Add(-7 * 24 * time.Hour)), EndTime: interval.GetEndTime()},
			Step:     durationpb.New(time.Hour),
		}
		response := compute(t, computeQueueStatsRequest)
		grpcrequire.Equal(t, &schedulerpb.QueueStatsSnapshot{}, response.GetTotals())
		require.Empty(t, response.GetBuckets())
	})

	t.Run("past a day, every queue", func(t *testing.T) {
		t.Parallel()
		week := &schedulerservicepb.ComputeQueueStatsRequest{
			Name:     "queues/-",
			Interval: &intervalpb.Interval{StartTime: timestamppb.New(startTime.Add(-7 * 24 * time.Hour)), EndTime: interval.GetEndTime()},
		}
		require.Eventually(t, func() bool {
			totals := compute(t, week).GetTotals()
			return totals.GetFailedCount() >= 2 && totals.GetCancelledCount() >= 1
		}, waitTimeout, 50*time.Millisecond, "the roll-up never caught up")
	})

	t.Run("every queue", func(t *testing.T) {
		t.Parallel()
		computeQueueStatsRequest := &schedulerservicepb.ComputeQueueStatsRequest{Name: "queues/-", Interval: interval}
		response := compute(t, computeQueueStatsRequest)
		require.GreaterOrEqual(t, response.GetTotals().GetFailedCount(), int64(2))
		require.GreaterOrEqual(t, response.GetTotals().GetCancelledCount(), int64(1))
	})

	t.Run("invalid", func(t *testing.T) {
		t.Parallel()
		computeQueueStatsRequest := &schedulerservicepb.ComputeQueueStatsRequest{Name: queue.GetName(), Step: durationpb.New(time.Minute)}
		_, err := schedulerServiceClient.ComputeQueueStats(ctx, computeQueueStatsRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		computeQueueStatsRequest.Interval = &intervalpb.Interval{StartTime: timestamppb.New(startTime.Add(-48 * time.Hour)), EndTime: timestamppb.New(startTime)}
		_, err = schedulerServiceClient.ComputeQueueStats(ctx, computeQueueStatsRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		computeQueueStatsRequest = &schedulerservicepb.ComputeQueueStatsRequest{Name: "queues/does-not-exist"}
		_, err = schedulerServiceClient.ComputeQueueStats(ctx, computeQueueStatsRequest)
		grpcrequire.Error(t, codes.NotFound, err)
	})
}

func TestQueueHourStats_Purged(t *testing.T) {
	t.Parallel()
	postgresClient, err := satEnvironment.GetPostgresClient(ctx, "scheduler")
	require.NoError(t, err)
	queue := (&schedulerpb.QueueRn{Queue: strings.ReplaceAll(uuid.MustNewV7().String(), "-", "")}).String()
	// Past the default year of retention.
	_, err = postgresClient.Exec(ctx, `INSERT INTO scheduler.queue_hour_stats (queue, hour, succeeded_count, failed_count, cancelled_count, attempt_count)
VALUES ($1, $2, 1, 0, 0, 1)`, queue, time.Now().UTC().Add(-2*365*24*time.Hour).Truncate(time.Hour))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var count int
		require.NoError(t, postgresClient.QueryRow(ctx, "SELECT count(*) FROM scheduler.queue_hour_stats WHERE queue = $1", queue).Scan(&count))
		return count == 0
	}, waitTimeout, 50*time.Millisecond)
}

func TestQueue_DeleteWithJobs(t *testing.T) {
	t.Parallel()
	queue := declareQueue(t, deadURL, newPolicy())
	// No Go type exists for the fake request: the payload is built by hand.
	createJobRequest := &schedulerservicepb.CreateJobRequest{Job: &schedulerpb.Job{
		Payload:      &anypb.Any{TypeUrl: queue.GetRequestType()},
		ScheduleTime: timestamppb.New(farFuture),
	}}
	pending, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
	require.NoError(t, err)
	require.Equal(t, queue.GetName(), pending.GetQueue())

	deleteQueueRequest := &schedulerservicepb.DeleteQueueRequest{Name: queue.GetName()}
	_, err = schedulerServiceClient.DeleteQueue(ctx, deleteQueueRequest)
	grpcrequire.Error(t, codes.FailedPrecondition, err)

	// Terminal jobs do not hold the queue.
	cancelJob(t, pending.GetName())
	_, err = schedulerServiceClient.DeleteQueue(ctx, deleteQueueRequest)
	require.NoError(t, err)
	_, err = schedulerServiceClient.DeleteQueue(ctx, deleteQueueRequest)
	grpcrequire.Error(t, codes.NotFound, err)
	deleteQueueRequest.AllowMissing = true
	_, err = schedulerServiceClient.DeleteQueue(ctx, deleteQueueRequest)
	require.NoError(t, err)
	// The job outlives its queue and still reads.
	require.Equal(t, schedulerpb.JobState_JOB_STATE_CANCELLED, getJob(t, pending.GetName()).GetState())
}

func TestQueue_PauseResume(t *testing.T) {
	t.Parallel()
	queue := getQueue(t, pausableQueue)
	key := uuid.MustNewV7().String()
	pausableRequest := &processorpb.PausableRequest{Key: key, Duration: durationpb.New(2 * time.Second)}
	running := createJob(t, pausableRequest)
	waitForState(t, running.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

	pauseQueueRequest := &schedulerservicepb.PauseQueueRequest{Name: queue.GetName(), Etag: "stale"}
	_, err := schedulerServiceClient.PauseQueue(ctx, pauseQueueRequest)
	grpcrequire.Error(t, codes.Aborted, err)
	pauseQueueRequest.Etag = queue.GetEtag()
	paused, err := schedulerServiceClient.PauseQueue(ctx, pauseQueueRequest)
	require.NoError(t, err)
	require.Equal(t, schedulerpb.QueueState_QUEUE_STATE_PAUSED, paused.GetState())
	require.NotEqual(t, queue.GetEtag(), paused.GetEtag())
	require.True(t, paused.GetUpdateTime().AsTime().After(queue.GetUpdateTime().AsTime()))

	// Pausing again is a no-op that returns the queue unchanged.
	pauseQueueRequest.Etag = ""
	pausedAgain, err := schedulerServiceClient.PauseQueue(ctx, pauseQueueRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, paused, pausedAgain, protocmp.IgnoreFields(&schedulerpb.Queue{}, "stats"))

	// New jobs are accepted and stay PENDING; the running one finishes.
	keys := make([]string, 3)
	jobs := make([]*schedulerpb.Job, 3)
	for i := range jobs {
		keys[i] = fmt.Sprintf("%s-%d", key, i)
		pausableRequest2 := &processorpb.PausableRequest{Key: keys[i]}
		jobs[i] = createJob(t, pausableRequest2)
	}
	finished := waitForTerminal(t, running.GetName())
	require.Equal(t, schedulerpb.JobState_JOB_STATE_SUCCEEDED, finished.GetState())
	time.Sleep(5 * pollInterval)
	for i, job := range jobs {
		require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, getJob(t, job.GetName()).GetState())
		require.Empty(t, testProcessor.calls(keys[i]))
	}
	require.Equal(t, int32(3), getQueue(t, queue.GetName()).GetStats().GetDueCount())

	resumeQueueRequest := &schedulerservicepb.ResumeQueueRequest{Name: queue.GetName(), Etag: "stale"}
	_, err = schedulerServiceClient.ResumeQueue(ctx, resumeQueueRequest)
	grpcrequire.Error(t, codes.Aborted, err)
	resumeQueueRequest.Etag = ""
	resumed, err := schedulerServiceClient.ResumeQueue(ctx, resumeQueueRequest)
	require.NoError(t, err)
	require.Equal(t, schedulerpb.QueueState_QUEUE_STATE_RUNNING, resumed.GetState())
	resumedAgain, err := schedulerServiceClient.ResumeQueue(ctx, resumeQueueRequest)
	require.NoError(t, err)
	grpcrequire.Equal(t, resumed, resumedAgain, protocmp.IgnoreFields(&schedulerpb.Queue{}, "stats"))
	for i, job := range jobs {
		waitForState(t, job.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.Len(t, testProcessor.calls(keys[i]), 1)
	}

	pauseQueueRequest2 := &schedulerservicepb.PauseQueueRequest{Name: "queues/does-not-exist"}
	_, err = schedulerServiceClient.PauseQueue(ctx, pauseQueueRequest2)
	grpcrequire.Error(t, codes.NotFound, err)
}
