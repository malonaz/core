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

// otherNamespace is the namespace of the replicas TestNamespace boots: the processor's
// methods again, on the same endpoint and database, in queues of their own.
const otherNamespace = "other"

var otherNamespaceArgs = []string{"--scheduler-service.namespace", otherNamespace, "--scheduler-dispatcher.namespace", otherNamespace}

// Sequential, like the discovery tests: its replicas claim jobs like any other.
func TestNamespace(t *testing.T) {
	// Registered before the replicas, so it runs once they stopped.
	t.Cleanup(func() { deleteNamespaceQueues(t, otherNamespace) })
	replica, port, output, err := startReplica(t, otherNamespaceArgs, processorURL)
	require.NoError(t, err, output.String())
	namespaceClient := newSchedulerServiceClient(t, port)

	// The replica converged a queue of its own for the method the default namespace serves too.
	namespaceEchoQueue := queueOfNamespace(t, otherNamespace, "Echo")
	require.NotEqual(t, echoQueue, namespaceEchoQueue.GetName())
	require.Equal(t, processorURL, namespaceEchoQueue.GetEndpoint())
	require.Empty(t, getQueue(t, echoQueue).GetNamespace())

	// A job is routed within its scheduler service's namespace and run by that namespace's dispatcher.
	echoRequest := &processorpb.EchoRequest{Value: uuid.MustNewV7().String()}
	namespaced, err := scheduler.CreateJob(ctx, namespaceClient, "", echoRequest)
	require.NoError(t, err)
	require.Equal(t, otherNamespace, namespaced.GetNamespace())
	require.Equal(t, namespaceEchoQueue.GetName(), namespaced.GetQueue())
	ran := waitForState(t, namespaced.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	require.Equal(t, replica.Name(), ran.GetMetadata().GetAttempts()[0].GetWorker())

	echoRequest2 := &processorpb.EchoRequest{Value: uuid.MustNewV7().String()}
	defaulted := createJob(t, echoRequest2)
	require.Empty(t, defaulted.GetNamespace())
	require.Equal(t, echoQueue, defaulted.GetQueue())
	ran = waitForState(t, defaulted.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	require.NotEqual(t, replica.Name(), ran.GetMetadata().GetAttempts()[0].GetWorker())

	// A schedule is routed within its scheduler service's namespace too.
	createScheduleRequest := &schedulerservicepb.CreateScheduleRequest{Schedule: newSchedule(t, rareCron)}
	schedule, err := namespaceClient.CreateSchedule(ctx, createScheduleRequest)
	require.NoError(t, err)
	t.Cleanup(func() {
		deleteScheduleRequest := &schedulerservicepb.DeleteScheduleRequest{Name: schedule.GetName(), AllowMissing: true}
		_, err := schedulerServiceClient.DeleteSchedule(ctx, deleteScheduleRequest)
		require.NoError(t, err)
	})
	require.Equal(t, namespaceEchoQueue.GetName(), schedule.GetQueue())
	runScheduleRequest := &schedulerservicepb.RunScheduleRequest{Name: schedule.GetName()}
	scheduled, err := namespaceClient.RunSchedule(ctx, runScheduleRequest)
	require.NoError(t, err)
	require.Equal(t, otherNamespace, scheduled.GetNamespace())
	require.Equal(t, namespaceEchoQueue.GetName(), scheduled.GetQueue())
	waitForState(t, scheduled.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)

	// The default namespace's dispatchers never claim the namespace's jobs: one due once
	// its replica stopped waits for the next.
	due := time.Now().Add(3 * time.Second)
	echoRequest3 := &processorpb.EchoRequest{Value: uuid.MustNewV7().String()}
	waiting, err := scheduler.CreateJob(ctx, namespaceClient, "", echoRequest3, scheduler.WithScheduleTime(due))
	require.NoError(t, err)
	replica.Stop()
	time.Sleep(time.Until(due) + 10*pollInterval)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, getJob(t, waiting.GetName()).GetState())

	next, _, output, err := startReplica(t, otherNamespaceArgs, processorURL)
	require.NoError(t, err, output.String())
	ran = waitForState(t, waiting.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	require.Equal(t, next.Name(), ran.GetMetadata().GetAttempts()[0].GetWorker())
}

// queueOfNamespace returns the namespace's queue of the processor method.
func queueOfNamespace(t *testing.T, namespace, method string) *schedulerpb.Queue {
	t.Helper()
	listQueuesRequest := &schedulerservicepb.ListQueuesRequest{Filter: fmt.Sprintf("namespace = %q AND service = %q AND method = %q", namespace, processorService, method)}
	listQueuesResponse, err := schedulerServiceClient.ListQueues(ctx, listQueuesRequest)
	require.NoError(t, err)
	require.Len(t, listQueuesResponse.GetQueues(), 1)
	return listQueuesResponse.GetQueues()[0]
}

// deleteNamespaceQueues deletes every queue of the namespace once idle.
func deleteNamespaceQueues(t *testing.T, namespace string) {
	t.Helper()
	listQueuesRequest := &schedulerservicepb.ListQueuesRequest{Filter: fmt.Sprintf("namespace = %q", namespace)}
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
