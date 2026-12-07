package sat

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	processorpb "github.com/malonaz/core/genproto/test/scheduler/processor/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/prometheus"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
)

// otherPool is the pool of the replicas TestPool boots: the processor's
// methods again, on the same endpoint and database, in queues of their own.
const otherPool = "other"

var otherPoolArgs = []string{"--scheduler-service.pool", otherPool, "--scheduler-dispatcher.pool", otherPool}

// Sequential, like the discovery tests: its replicas claim jobs like any other.
func TestPool(t *testing.T) {
	// Registered before the replicas, so it runs once they stopped.
	t.Cleanup(func() { deletePoolQueues(t, otherPool) })
	replica, port, output, err := startReplica(t, otherPoolArgs, processorURL)
	require.NoError(t, err, output.String())
	poolClient := newSchedulerServiceClient(t, port)

	// The replica converged a queue of its own for the method the default pool serves too.
	poolEchoQueue := queueOfPool(t, otherPool, "Echo")
	require.NotEqual(t, echoQueue, poolEchoQueue.GetName())
	require.Equal(t, processorURL, poolEchoQueue.GetEndpoint())
	require.Empty(t, getQueue(t, echoQueue).GetPool())

	// A job is routed within its scheduler service's pool and run by that pool's dispatcher.
	pooled, err := scheduler.CreateJob(ctx, poolClient, "", &processorpb.EchoRequest{Value: uuid.MustNewV7().String()})
	require.NoError(t, err)
	require.Equal(t, otherPool, pooled.GetPool())
	require.Equal(t, poolEchoQueue.GetName(), pooled.GetQueue())
	ran := waitForState(t, pooled.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	require.Equal(t, replica.Name(), ran.GetMetadata().GetAttempts()[0].GetWorker())

	unpooled := createJob(t, &processorpb.EchoRequest{Value: uuid.MustNewV7().String()})
	require.Empty(t, unpooled.GetPool())
	require.Equal(t, echoQueue, unpooled.GetQueue())
	ran = waitForState(t, unpooled.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	require.NotEqual(t, replica.Name(), ran.GetMetadata().GetAttempts()[0].GetWorker())

	// A schedule's jobs go to its pool, whichever scheduler service runs it.
	createScheduleRequest := &schedulerservicepb.CreateScheduleRequest{Schedule: newSchedule(t, rareCron)}
	schedule, err := poolClient.CreateSchedule(ctx, createScheduleRequest)
	require.NoError(t, err)
	t.Cleanup(func() {
		deleteScheduleRequest := &schedulerservicepb.DeleteScheduleRequest{Name: schedule.GetName(), AllowMissing: true}
		_, err := schedulerServiceClient.DeleteSchedule(ctx, deleteScheduleRequest)
		require.NoError(t, err)
	})
	require.Equal(t, otherPool, schedule.GetPool())
	require.Equal(t, poolEchoQueue.GetName(), schedule.GetQueue())
	runScheduleRequest := &schedulerservicepb.RunScheduleRequest{Name: schedule.GetName()}
	scheduled, err := schedulerServiceClient.RunSchedule(ctx, runScheduleRequest)
	require.NoError(t, err)
	require.Equal(t, otherPool, scheduled.GetPool())
	require.Equal(t, poolEchoQueue.GetName(), scheduled.GetQueue())
	waitForState(t, scheduled.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)

	// The default pool's dispatchers never claim the pool's jobs: one due once
	// its replica stopped waits for the next.
	due := time.Now().Add(3 * time.Second)
	waiting, err := scheduler.CreateJob(ctx, poolClient, "", &processorpb.EchoRequest{Value: uuid.MustNewV7().String()}, scheduler.WithScheduleTime(due))
	require.NoError(t, err)
	replica.Stop()
	time.Sleep(time.Until(due) + 10*pollInterval)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, getJob(t, waiting.GetName()).GetState())

	next, _, output, err := startReplica(t, otherPoolArgs, processorURL)
	require.NoError(t, err, output.String())
	ran = waitForState(t, waiting.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	require.Equal(t, next.Name(), ran.GetMetadata().GetAttempts()[0].GetWorker())
}

// queueOfPool returns the pool's queue of the processor method.
func queueOfPool(t *testing.T, pool, method string) *schedulerpb.Queue {
	t.Helper()
	listQueuesRequest := &schedulerservicepb.ListQueuesRequest{Filter: fmt.Sprintf("pool = %q AND service = %q AND method = %q", pool, processorService, method)}
	listQueuesResponse, err := schedulerServiceClient.ListQueues(ctx, listQueuesRequest)
	require.NoError(t, err)
	require.Len(t, listQueuesResponse.GetQueues(), 1)
	return listQueuesResponse.GetQueues()[0]
}

// deletePoolQueues deletes every queue of the pool once idle.
func deletePoolQueues(t *testing.T, pool string) {
	t.Helper()
	listQueuesRequest := &schedulerservicepb.ListQueuesRequest{Filter: fmt.Sprintf("pool = %q", pool)}
	queues, err := aip.Paginate[*schedulerpb.Queue](ctx, listQueuesRequest, schedulerServiceClient.ListQueues)
	require.NoError(t, err)
	for _, queue := range queues {
		deleteQueueOnceIdle(t, queue.GetName())
	}
}

// newSchedulerServiceClient dials the scheduler service on the port.
func newSchedulerServiceClient(t *testing.T, port int) schedulerservicepb.SchedulerServiceClient {
	t.Helper()
	grpcOpts := &grpc.ClientOpts{Host: schedulerServiceHost, Port: port, DisableTLS: true}
	connection, err := grpc.NewConnection(grpcOpts, nil, &prometheus.Opts{})
	require.NoError(t, err)
	require.NoError(t, connection.Connect(ctx))
	t.Cleanup(func() { connection.Close() })
	return schedulerservicepb.NewSchedulerServiceClient(connection.Get())
}
