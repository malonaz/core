package sat

import (
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.einride.tech/aip/resourcename"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerservicepb "github.com/malonaz/core/genproto/scheduler/scheduler_service/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	processorpb "github.com/malonaz/core/genproto/test/scheduler/processor/v1"
	"github.com/malonaz/core/go/aip"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/scheduler"
	"github.com/malonaz/core/go/uuid"
)

// farFuture keeps a job PENDING for the whole test. Postgres stores microseconds.
var farFuture = time.Now().Add(24 * time.Hour).Truncate(time.Microsecond)

func TestCreateJob_PopulatesServerFields(t *testing.T) {
	t.Parallel()
	echoRequest := &processorpb.EchoRequest{Value: uuid.MustNewV7().String()}
	job := createJob(t, echoRequest,
		scheduler.WithScheduleTime(farFuture),
		scheduler.WithLabels(map[string]string{"team": "core"}),
	)
	require.Regexp(t, `^jobs/[a-z0-9]+$`, job.GetName())
	require.NotEmpty(t, job.GetEtag())
	require.NotNil(t, job.GetCreateTime())
	require.Equal(t, job.GetCreateTime().AsTime(), job.GetUpdateTime().AsTime())
	require.Equal(t, echoQueue, job.GetQueue())
	require.Equal(t, processorPath+"Echo", job.GetMethod())
	require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, job.GetState())
	require.Equal(t, map[string]string{"team": "core"}, job.GetLabels())
	require.True(t, farFuture.Equal(job.GetScheduleTime().AsTime()))
	require.Zero(t, job.GetAttemptCount())

	grpcrequire.Equal(t, job, getJob(t, job.GetName()))
}

func TestCreateJob_IgnoresOutputOnlyFields(t *testing.T) {
	t.Parallel()
	echoRequest := &processorpb.EchoRequest{Value: "x"}
	createJobRequest := newCreateJobRequest(t, "", echoRequest, scheduler.WithScheduleTime(farFuture))
	createJobRequest.Job.State = schedulerpb.JobState_JOB_STATE_SUCCEEDED
	createJobRequest.Job.AttemptCount = 7
	createJobRequest.Job.Method = "forged"
	createJobRequest.Job.StartTime = timestamppb.Now()
	job, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
	require.NoError(t, err)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, job.GetState())
	require.Zero(t, job.GetAttemptCount())
	require.Equal(t, processorPath+"Echo", job.GetMethod())
	require.Nil(t, job.GetStartTime())
}

func TestCreateJob_Validation(t *testing.T) {
	t.Parallel()
	t.Run("missing payload", func(t *testing.T) {
		t.Parallel()
		createJobRequest := &schedulerservicepb.CreateJobRequest{Job: &schedulerpb.Job{}}
		_, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
	t.Run("queue is output only", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "x"}
		createJobRequest := newCreateJobRequest(t, "", echoRequest, scheduler.WithScheduleTime(farFuture))
		createJobRequest.Job.Queue = sleepQueue
		job, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
		require.NoError(t, err)
		require.Equal(t, echoQueue, job.GetQueue())
		cancelJob(t, job.GetName())
	})
	t.Run("payload no queue routes", func(t *testing.T) {
		t.Parallel()
		unroutedRequest := &processorpb.UnroutedRequest{}
		_, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", unroutedRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
	})
	t.Run("bad label value", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "x"}
		_, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", echoRequest,
			scheduler.WithLabels(map[string]string{"k": "Not Valid!"}))
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
	t.Run("bad request id", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "x"}
		createJobRequest := newCreateJobRequest(t, "", echoRequest)
		createJobRequest.RequestId = "not-a-uuid"
		_, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
	t.Run("validate only", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "x"}
		createJobRequest := newCreateJobRequest(t, "", echoRequest)
		createJobRequest.ValidateOnly = true
		job, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
		require.NoError(t, err)
		getJobRequest := &schedulerservicepb.GetJobRequest{Name: job.GetName()}
		_, err = schedulerServiceClient.GetJob(ctx, getJobRequest)
		grpcrequire.Error(t, codes.NotFound, err)
	})
}

func TestCreateJob_Idempotent(t *testing.T) {
	t.Parallel()
	requestID := uuid.MustNewV7().String()
	create := func(t *testing.T) *schedulerpb.Job {
		t.Helper()
		echoRequest := &processorpb.EchoRequest{Value: "idempotent"}
		job, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", echoRequest, scheduler.WithScheduleTime(farFuture), scheduler.WithRequestID(requestID))
		require.NoError(t, err)
		return job
	}
	first := create(t)
	second := create(t)
	grpcrequire.Equal(t, first, second)

	// The same request id with an explicit, different job id still resolves to the first job.
	echoRequest := &processorpb.EchoRequest{Value: "idempotent"}
	createJobRequest := newCreateJobRequest(t, "", echoRequest, scheduler.WithScheduleTime(farFuture), scheduler.WithRequestID(requestID))
	createJobRequest.JobId = "other-" + uuid.MustNewV7().String()
	third, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
	require.NoError(t, err)
	require.Equal(t, first.GetName(), third.GetName())

	// A job id collision with a fresh request id is a conflict.
	echoRequest2 := &processorpb.EchoRequest{Value: "idempotent"}
	createJobRequest = newCreateJobRequest(t, "", echoRequest2, scheduler.WithScheduleTime(farFuture))
	createJobRequest.JobId = first.GetName()[len("jobs/"):]
	_, err = schedulerServiceClient.CreateJob(ctx, createJobRequest)
	grpcrequire.Error(t, codes.AlreadyExists, err)
}

func TestGetJob_NotFound(t *testing.T) {
	t.Parallel()
	getJobRequest := &schedulerservicepb.GetJobRequest{Name: "jobs/does-not-exist"}
	_, err := schedulerServiceClient.GetJob(ctx, getJobRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

func TestBatchGetJobs(t *testing.T) {
	t.Parallel()
	echoRequest := &processorpb.EchoRequest{Value: "batch-1"}
	first := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
	echoRequest2 := &processorpb.EchoRequest{Value: "batch-2"}
	second := createJob(t, echoRequest2, scheduler.WithScheduleTime(farFuture))

	batchGetJobsRequest := &schedulerservicepb.BatchGetJobsRequest{Names: []string{first.GetName(), second.GetName()}}
	batchGetJobsResponse, err := schedulerServiceClient.BatchGetJobs(ctx, batchGetJobsRequest)
	require.NoError(t, err)
	require.Len(t, batchGetJobsResponse.GetJobs(), 2)
	grpcrequire.Equal(t, first, batchGetJobsResponse.GetJobs()[0])
	grpcrequire.Equal(t, second, batchGetJobsResponse.GetJobs()[1])

	batchGetJobsRequest.Names = append(batchGetJobsRequest.Names, "jobs/does-not-exist")
	_, err = schedulerServiceClient.BatchGetJobs(ctx, batchGetJobsRequest)
	grpcrequire.Error(t, codes.NotFound, err)
}

func TestUpdateJob(t *testing.T) {
	t.Parallel()

	t.Run("labels and etag", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "update"}
		job := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))

		updateJobRequest := &schedulerservicepb.UpdateJobRequest{
			Job:        &schedulerpb.Job{Name: job.GetName(), Labels: map[string]string{"owner": "sat"}, Etag: job.GetEtag()},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
		}
		updated, err := schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"owner": "sat"}, updated.GetLabels())
		require.NotEqual(t, job.GetEtag(), updated.GetEtag())
		require.True(t, updated.GetUpdateTime().AsTime().After(job.GetUpdateTime().AsTime()))
		grpcrequire.Equal(t, job, updated, protocmp.IgnoreFields(&schedulerpb.Job{}, "labels", "etag", "update_time"))

		// The stale etag is refused.
		_, err = schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		grpcrequire.Error(t, codes.Aborted, err)
	})

	t.Run("output only fields are not updatable", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "update"}
		job := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		updateJobRequest := &schedulerservicepb.UpdateJobRequest{
			Job:        &schedulerpb.Job{Name: job.GetName(), State: schedulerpb.JobState_JOB_STATE_SUCCEEDED},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
		}
		_, err := schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("queue is immutable", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "update"}
		job := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		updateJobRequest := &schedulerservicepb.UpdateJobRequest{
			Job:        &schedulerpb.Job{Name: job.GetName(), Queue: sleepQueue},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"queue"}},
		}
		_, err := schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("reschedule pending job", func(t *testing.T) {
		t.Parallel()
		value := uuid.MustNewV7().String()
		echoRequest := &processorpb.EchoRequest{Value: value}
		job := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		updateJobRequest := &schedulerservicepb.UpdateJobRequest{
			Job:        &schedulerpb.Job{Name: job.GetName(), ScheduleTime: timestamppb.Now()},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"schedule_time"}},
		}
		_, err := schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		require.NoError(t, err)
		// Pulling the schedule in gets the job run.
		waitForState(t, job.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.Len(t, testProcessor.calls(value), 1)

		// Once terminal, the schedule is frozen.
		_, err = schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
	})
}

func TestDeleteJob(t *testing.T) {
	t.Parallel()

	t.Run("pending", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "delete"}
		job := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		deleteJobRequest := &schedulerservicepb.DeleteJobRequest{Name: job.GetName(), Etag: "stale"}
		_, err := schedulerServiceClient.DeleteJob(ctx, deleteJobRequest)
		grpcrequire.Error(t, codes.Aborted, err)
		deleteJobRequest2 := &schedulerservicepb.DeleteJobRequest{Name: job.GetName()}
		_, err = schedulerServiceClient.DeleteJob(ctx, deleteJobRequest2)
		require.NoError(t, err)
		getJobRequest := &schedulerservicepb.GetJobRequest{Name: job.GetName()}
		_, err = schedulerServiceClient.GetJob(ctx, getJobRequest)
		grpcrequire.Error(t, codes.NotFound, err)
	})

	t.Run("missing", func(t *testing.T) {
		t.Parallel()
		deleteJobRequest := &schedulerservicepb.DeleteJobRequest{Name: "jobs/does-not-exist"}
		_, err := schedulerServiceClient.DeleteJob(ctx, deleteJobRequest)
		grpcrequire.Error(t, codes.NotFound, err)
		deleteJobRequest2 := &schedulerservicepb.DeleteJobRequest{Name: "jobs/does-not-exist", AllowMissing: true}
		_, err = schedulerServiceClient.DeleteJob(ctx, deleteJobRequest2)
		require.NoError(t, err)
	})

	t.Run("running", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		sleepRequest := &processorpb.SleepRequest{Key: key, Duration: durationpb.New(sleepTimeout)}
		job := createJob(t, sleepRequest)
		waitForState(t, job.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)
		deleteJobRequest := &schedulerservicepb.DeleteJobRequest{Name: job.GetName()}
		_, err := schedulerServiceClient.DeleteJob(ctx, deleteJobRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
		cancelJobRequest := &schedulerservicepb.CancelJobRequest{Name: job.GetName()}
		_, err = schedulerServiceClient.CancelJob(ctx, cancelJobRequest)
		require.NoError(t, err)
		deleteJobRequest2 := &schedulerservicepb.DeleteJobRequest{Name: job.GetName()}
		_, err = schedulerServiceClient.DeleteJob(ctx, deleteJobRequest2)
		require.NoError(t, err)
	})
}

func TestBatchDeleteJobs(t *testing.T) {
	t.Parallel()

	t.Run("deletes every job", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "batch-delete"}
		first := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		echoRequest2 := &processorpb.EchoRequest{Value: "batch-delete"}
		second := createJob(t, echoRequest2, scheduler.WithScheduleTime(farFuture))
		batchDeleteJobsRequest := &schedulerservicepb.BatchDeleteJobsRequest{Names: []string{first.GetName(), second.GetName()}}
		_, err := schedulerServiceClient.BatchDeleteJobs(ctx, batchDeleteJobsRequest)
		require.NoError(t, err)
		for _, name := range []string{first.GetName(), second.GetName()} {
			getJobRequest := &schedulerservicepb.GetJobRequest{Name: name}
			_, err = schedulerServiceClient.GetJob(ctx, getJobRequest)
			grpcrequire.Error(t, codes.NotFound, err)
		}
	})

	t.Run("missing deletes nothing", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "batch-delete"}
		job := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		names := []string{job.GetName(), "jobs/does-not-exist"}
		batchDeleteJobsRequest := &schedulerservicepb.BatchDeleteJobsRequest{Names: names}
		_, err := schedulerServiceClient.BatchDeleteJobs(ctx, batchDeleteJobsRequest)
		grpcrequire.Error(t, codes.NotFound, err)
		require.ErrorContains(t, err, "does-not-exist")
		getJobRequest := &schedulerservicepb.GetJobRequest{Name: job.GetName()}
		_, err = schedulerServiceClient.GetJob(ctx, getJobRequest)
		require.NoError(t, err)
		batchDeleteJobsRequest2 := &schedulerservicepb.BatchDeleteJobsRequest{Names: names, AllowMissing: true}
		_, err = schedulerServiceClient.BatchDeleteJobs(ctx, batchDeleteJobsRequest2)
		require.NoError(t, err)
		getJobRequest2 := &schedulerservicepb.GetJobRequest{Name: job.GetName()}
		_, err = schedulerServiceClient.GetJob(ctx, getJobRequest2)
		grpcrequire.Error(t, codes.NotFound, err)
	})

	t.Run("running deletes nothing", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		sleepRequest := &processorpb.SleepRequest{Key: key, Duration: durationpb.New(sleepTimeout)}
		running := createJob(t, sleepRequest)
		echoRequest := &processorpb.EchoRequest{Value: key}
		pending := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		waitForState(t, running.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)
		batchDeleteJobsRequest := &schedulerservicepb.BatchDeleteJobsRequest{Names: []string{running.GetName(), pending.GetName()}}
		_, err := schedulerServiceClient.BatchDeleteJobs(ctx, batchDeleteJobsRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
		require.ErrorContains(t, err, running.GetName())
		getJobRequest := &schedulerservicepb.GetJobRequest{Name: pending.GetName()}
		_, err = schedulerServiceClient.GetJob(ctx, getJobRequest)
		require.NoError(t, err)
		cancelJob(t, running.GetName())
	})

	t.Run("name under another parent", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "batch-delete"}
		job := createJobUnder(t, "organizations/batch-delete", echoRequest, scheduler.WithScheduleTime(farFuture))
		batchDeleteJobsRequest := &schedulerservicepb.BatchDeleteJobsRequest{Names: []string{(&schedulerpb.OrganizationJobRn{Organization: "other", Job: path.Base(job.GetName())}).String()}}
		_, err := schedulerServiceClient.BatchDeleteJobs(ctx, batchDeleteJobsRequest)
		grpcrequire.Error(t, codes.NotFound, err)
		batchDeleteJobsRequest2 := &schedulerservicepb.BatchDeleteJobsRequest{Parent: "organizations/other", Names: []string{job.GetName()}}
		_, err = schedulerServiceClient.BatchDeleteJobs(ctx, batchDeleteJobsRequest2)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}

func TestBatchRetryJobs(t *testing.T) {
	t.Parallel()

	t.Run("retries every job in order", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "batch-retry"}
		first := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		echoRequest2 := &processorpb.EchoRequest{Value: "batch-retry"}
		second := createJob(t, echoRequest2, scheduler.WithScheduleTime(farFuture))
		cancelJob(t, first.GetName())
		cancelJob(t, second.GetName())
		batchRetryJobsRequest := &schedulerservicepb.BatchRetryJobsRequest{Names: []string{second.GetName(), first.GetName()}}
		response, err := schedulerServiceClient.BatchRetryJobs(ctx, batchRetryJobsRequest)
		require.NoError(t, err)
		require.Len(t, response.GetJobs(), 2)
		require.Equal(t, second.GetName(), response.GetJobs()[0].GetName())
		require.Equal(t, first.GetName(), response.GetJobs()[1].GetName())
		for _, job := range response.GetJobs() {
			require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, job.GetState())
		}
	})

	t.Run("ineligible retries nothing", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "batch-retry"}
		cancelled := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		echoRequest2 := &processorpb.EchoRequest{Value: "batch-retry"}
		pending := createJob(t, echoRequest2, scheduler.WithScheduleTime(farFuture))
		cancelJob(t, cancelled.GetName())
		batchRetryJobsRequest := &schedulerservicepb.BatchRetryJobsRequest{Names: []string{cancelled.GetName(), pending.GetName()}}
		_, err := schedulerServiceClient.BatchRetryJobs(ctx, batchRetryJobsRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
		getJobRequest := &schedulerservicepb.GetJobRequest{Name: cancelled.GetName()}
		job, err := schedulerServiceClient.GetJob(ctx, getJobRequest)
		require.NoError(t, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_CANCELLED, job.GetState())
		batchRetryJobsRequest2 := &schedulerservicepb.BatchRetryJobsRequest{Names: []string{cancelled.GetName(), "jobs/does-not-exist"}}
		_, err = schedulerServiceClient.BatchRetryJobs(ctx, batchRetryJobsRequest2)
		grpcrequire.Error(t, codes.NotFound, err)
		cancelJob(t, pending.GetName())
	})
}

func TestBatchCancelJobs(t *testing.T) {
	t.Parallel()

	t.Run("cancels every job in order", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "batch-cancel"}
		first := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		echoRequest2 := &processorpb.EchoRequest{Value: "batch-cancel"}
		second := createJob(t, echoRequest2, scheduler.WithScheduleTime(farFuture))
		batchCancelJobsRequest := &schedulerservicepb.BatchCancelJobsRequest{Names: []string{second.GetName(), first.GetName()}}
		response, err := schedulerServiceClient.BatchCancelJobs(ctx, batchCancelJobsRequest)
		require.NoError(t, err)
		require.Len(t, response.GetJobs(), 2)
		require.Equal(t, second.GetName(), response.GetJobs()[0].GetName())
		require.Equal(t, first.GetName(), response.GetJobs()[1].GetName())
		for _, job := range response.GetJobs() {
			require.Equal(t, schedulerpb.JobState_JOB_STATE_CANCELLED, job.GetState())
			require.Equal(t, codes.Canceled, codes.Code(job.GetError().GetCode()))
			require.NotNil(t, job.GetCompleteTime())
			require.NotNil(t, job.GetPurgeTime())
		}
	})

	t.Run("a terminal job cancels nothing", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "batch-cancel"}
		cancelled := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture))
		echoRequest2 := &processorpb.EchoRequest{Value: "batch-cancel"}
		pending := createJob(t, echoRequest2, scheduler.WithScheduleTime(farFuture))
		cancelJob(t, cancelled.GetName())
		batchCancelJobsRequest := &schedulerservicepb.BatchCancelJobsRequest{Names: []string{pending.GetName(), cancelled.GetName()}}
		_, err := schedulerServiceClient.BatchCancelJobs(ctx, batchCancelJobsRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, getJob(t, pending.GetName()).GetState())
		batchCancelJobsRequest.Names = []string{pending.GetName(), "jobs/does-not-exist"}
		_, err = schedulerServiceClient.BatchCancelJobs(ctx, batchCancelJobsRequest)
		grpcrequire.Error(t, codes.NotFound, err)
		cancelJob(t, pending.GetName())
	})
}

func TestListJobs(t *testing.T) {
	t.Parallel()
	// Every job in this test carries a unique label so it can be told apart from the rest of the suite.
	run := uuid.MustNewV7().String()
	labels := func(extra map[string]string) map[string]string {
		labels := map[string]string{"run": run}
		for key, value := range extra {
			labels[key] = value
		}
		return labels
	}
	list := func(t *testing.T, filter, orderBy string) []*schedulerpb.Job {
		t.Helper()
		listJobsRequest := &schedulerservicepb.ListJobsRequest{
			Filter:  fmt.Sprintf(`labels.run = "%s"`, run),
			OrderBy: orderBy,
		}
		if filter != "" {
			listJobsRequest.Filter += " AND " + filter
		}
		jobs, err := aip.Paginate[*schedulerpb.Job](ctx, listJobsRequest, schedulerServiceClient.ListJobs)
		require.NoError(t, err)
		return jobs
	}

	// Two that will complete, one that stays pending far in the future, one pending soon.
	echoRequest := &processorpb.EchoRequest{Value: run + "-1"}
	done1 := createJob(t, echoRequest, scheduler.WithLabels(labels(map[string]string{"kind": "done"})))
	echoRequest2 := &processorpb.EchoRequest{Value: run + "-2"}
	done2 := createJob(t, echoRequest2, scheduler.WithLabels(labels(map[string]string{"kind": "done"})))
	echoRequest3 := &processorpb.EchoRequest{Value: run + "-3"}
	later := createJob(t, echoRequest3, scheduler.WithLabels(labels(nil)), scheduler.WithScheduleTime(farFuture))
	echoRequest4 := &processorpb.EchoRequest{Value: run + "-4"}
	sooner := createJob(t, echoRequest4, scheduler.WithLabels(labels(nil)), scheduler.WithScheduleTime(farFuture.Add(-time.Hour)))
	waitForState(t, done1.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	waitForState(t, done2.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)

	names := func(jobs []*schedulerpb.Job) []string {
		names := make([]string, len(jobs))
		for i, job := range jobs {
			names[i] = job.GetName()
		}
		return names
	}

	t.Run("default ordering is create_time desc", func(t *testing.T) {
		require.Equal(t, []string{sooner.GetName(), later.GetName(), done2.GetName(), done1.GetName()}, names(list(t, "", "")))
	})
	t.Run("filter on state", func(t *testing.T) {
		require.ElementsMatch(t, []string{done1.GetName(), done2.GetName()}, names(list(t, "state = JOB_STATE_SUCCEEDED", "")))
		require.ElementsMatch(t, []string{later.GetName(), sooner.GetName()}, names(list(t, "state = JOB_STATE_PENDING", "")))
		require.Empty(t, list(t, "state = JOB_STATE_FAILED", ""))
	})
	t.Run("filter on labels", func(t *testing.T) {
		require.ElementsMatch(t, []string{done1.GetName(), done2.GetName()}, names(list(t, `labels.kind = "done"`, "")))
		require.ElementsMatch(t, []string{later.GetName(), sooner.GetName()}, names(list(t, "NOT labels.kind:*", "")))
	})
	t.Run("filter on queue and method", func(t *testing.T) {
		require.Len(t, list(t, fmt.Sprintf(`queue = "%s"`, echoQueue), ""), 4)
		require.Empty(t, list(t, fmt.Sprintf(`queue = "%s"`, sleepQueue), ""))
		require.Len(t, list(t, fmt.Sprintf(`method = "%sEcho"`, processorPath), ""), 4)
		require.Empty(t, list(t, fmt.Sprintf(`method = "%sSleep"`, processorPath), ""))
	})
	t.Run("filter on presence and time", func(t *testing.T) {
		require.ElementsMatch(t, []string{done1.GetName(), done2.GetName()}, names(list(t, "complete_time:*", "")))
		require.ElementsMatch(t, []string{later.GetName(), sooner.GetName()}, names(list(t, "NOT complete_time:*", "")))
		require.ElementsMatch(t, []string{later.GetName(), sooner.GetName()}, names(list(t, fmt.Sprintf(`schedule_time > "%s"`, time.Now().UTC().Format(time.RFC3339)), "")))
		require.ElementsMatch(t, []string{done1.GetName(), done2.GetName()}, names(list(t, "attempt_count > 0", "")))
	})
	t.Run("order by schedule_time", func(t *testing.T) {
		require.Equal(t, []string{sooner.GetName(), later.GetName()}, names(list(t, "state = JOB_STATE_PENDING", "schedule_time asc")))
		require.Equal(t, []string{later.GetName(), sooner.GetName()}, names(list(t, "state = JOB_STATE_PENDING", "schedule_time desc")))
	})
	t.Run("pagination", func(t *testing.T) {
		listJobsRequest := &schedulerservicepb.ListJobsRequest{Filter: fmt.Sprintf(`labels.run = "%s"`, run), OrderBy: "create_time asc", PageSize: 3}
		firstPage, err := schedulerServiceClient.ListJobs(ctx, listJobsRequest)
		require.NoError(t, err)
		require.Len(t, firstPage.GetJobs(), 3)
		require.NotEmpty(t, firstPage.GetNextPageToken())
		listJobsRequest.PageToken = firstPage.GetNextPageToken()
		secondPage, err := schedulerServiceClient.ListJobs(ctx, listJobsRequest)
		require.NoError(t, err)
		require.Len(t, secondPage.GetJobs(), 1)
		require.Empty(t, secondPage.GetNextPageToken())
		require.Equal(t, []string{done1.GetName(), done2.GetName(), later.GetName(), sooner.GetName()}, names(append(firstPage.GetJobs(), secondPage.GetJobs()...)))
	})
	t.Run("invalid filter", func(t *testing.T) {
		listJobsRequest := &schedulerservicepb.ListJobsRequest{Filter: "no_such_field = 1"}
		_, err := schedulerServiceClient.ListJobs(ctx, listJobsRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}

func TestJob_Parents(t *testing.T) {
	t.Parallel()
	run := uuid.MustNewV7().String()
	organization := (&schedulerpb.OrganizationRn{Organization: "org-" + run}).String()
	user := (&schedulerpb.UserRn{Organization: "org-" + run, User: "user-" + run}).String()
	otherOrganization := (&schedulerpb.OrganizationRn{Organization: "other-" + run}).String()
	labels := scheduler.WithLabels(map[string]string{"run": run})
	filter := fmt.Sprintf(`labels.run = "%s"`, run)

	names := func(jobs []*schedulerpb.Job) []string {
		names := make([]string, len(jobs))
		for i, job := range jobs {
			names[i] = job.GetName()
		}
		return names
	}
	list := func(t *testing.T, parent string) []string {
		t.Helper()
		listJobsRequest := &schedulerservicepb.ListJobsRequest{Parent: parent, Filter: filter}
		jobs, err := aip.Paginate[*schedulerpb.Job](ctx, listJobsRequest, schedulerServiceClient.ListJobs)
		require.NoError(t, err)
		return names(jobs)
	}

	echoRequest := &processorpb.EchoRequest{Value: run + "-system"}
	systemJob := createJob(t, echoRequest, labels, scheduler.WithScheduleTime(farFuture))
	echoRequest2 := &processorpb.EchoRequest{Value: run + "-org"}
	organizationJob := createJobUnder(t, organization, echoRequest2, labels, scheduler.WithScheduleTime(farFuture))
	echoRequest3 := &processorpb.EchoRequest{Value: run + "-user"}
	userJob := createJobUnder(t, user, echoRequest3, labels, scheduler.WithScheduleTime(farFuture))
	echoRequest4 := &processorpb.EchoRequest{Value: run + "-other"}
	otherOrganizationJob := createJobUnder(t, otherOrganization, echoRequest4, labels, scheduler.WithScheduleTime(farFuture))

	t.Run("names follow the parent", func(t *testing.T) {
		require.Regexp(t, `^jobs/[a-z0-9]+$`, systemJob.GetName())
		require.True(t, resourcename.HasParent(organizationJob.GetName(), organization), organizationJob.GetName())
		require.True(t, resourcename.HasParent(userJob.GetName(), user), userJob.GetName())
		for _, job := range []*schedulerpb.Job{systemJob, organizationJob, userJob} {
			grpcrequire.Equal(t, job, getJob(t, job.GetName()))
		}
	})

	t.Run("list scopes to the parent", func(t *testing.T) {
		require.Equal(t, []string{systemJob.GetName()}, list(t, ""))
		require.Equal(t, []string{organizationJob.GetName()}, list(t, organization))
		require.Equal(t, []string{userJob.GetName()}, list(t, user))
		require.ElementsMatch(t, []string{organizationJob.GetName(), otherOrganizationJob.GetName()}, list(t, "organizations/-"))
		require.Equal(t, []string{userJob.GetName()}, list(t, "organizations/-/users/-"))
		require.Empty(t, list(t, (&schedulerpb.UserRn{Organization: "other-" + run, User: aip.Wildcard}).String()))
	})

	t.Run("invalid parent", func(t *testing.T) {
		listJobsRequest := &schedulerservicepb.ListJobsRequest{Parent: "teams/x"}
		_, err := schedulerServiceClient.ListJobs(ctx, listJobsRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		echoRequest := &processorpb.EchoRequest{Value: "x"}
		_, err = scheduler.CreateJob(ctx, schedulerServiceClient, "teams/x", echoRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		echoRequest2 := &processorpb.EchoRequest{Value: "x"}
		_, err = scheduler.CreateJob(ctx, schedulerServiceClient, "organizations/-", echoRequest2)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("batch get", func(t *testing.T) {
		batchGetJobsRequest := &schedulerservicepb.BatchGetJobsRequest{Names: []string{systemJob.GetName(), organizationJob.GetName(), userJob.GetName()}}
		batchGetJobsResponse, err := schedulerServiceClient.BatchGetJobs(ctx, batchGetJobsRequest)
		require.NoError(t, err)
		require.Equal(t, batchGetJobsRequest.GetNames(), names(batchGetJobsResponse.GetJobs()))

		batchGetJobsRequest = &schedulerservicepb.BatchGetJobsRequest{Parent: organization, Names: []string{organizationJob.GetName()}}
		batchGetJobsResponse, err = schedulerServiceClient.BatchGetJobs(ctx, batchGetJobsRequest)
		require.NoError(t, err)
		require.Equal(t, batchGetJobsRequest.GetNames(), names(batchGetJobsResponse.GetJobs()))

		// A user's job is not a direct child of its organization.
		batchGetJobsRequest.Names = []string{userJob.GetName()}
		_, err = schedulerServiceClient.BatchGetJobs(ctx, batchGetJobsRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
		batchGetJobsRequest.Names = []string{otherOrganizationJob.GetName()}
		_, err = schedulerServiceClient.BatchGetJobs(ctx, batchGetJobsRequest)
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("processor receives the parented name", func(t *testing.T) {
		value := run + "-header"
		echoRequest := &processorpb.EchoRequest{Value: value}
		job := createJobUnder(t, user, echoRequest)
		waitForState(t, job.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		calls := testProcessor.calls(value)
		require.Len(t, calls, 1)
		require.Equal(t, job.GetName(), calls[0].job)
	})
}

func TestCreateJob_Priority(t *testing.T) {
	t.Parallel()
	t.Run("validation", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "x"}
		_, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", echoRequest, scheduler.WithPriority(101))
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})

	t.Run("update only while pending", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "priority"}
		job := createJob(t, echoRequest, scheduler.WithScheduleTime(farFuture), scheduler.WithPriority(5))
		require.Equal(t, int32(5), job.GetPriority())
		updateJobRequest := &schedulerservicepb.UpdateJobRequest{
			Job:        &schedulerpb.Job{Name: job.GetName(), Priority: -5},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"priority"}},
		}
		updated, err := schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		require.NoError(t, err)
		require.Equal(t, int32(-5), updated.GetPriority())

		cancelJob(t, job.GetName())
		_, err = schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		grpcrequire.Error(t, codes.FailedPrecondition, err)
	})
}

// Not parallel: it saturates the worker pool, which would stall every other
// test's jobs. Sequential tests run before the parallel ones start.
func TestProcess_PriorityOrder(t *testing.T) {
	// Hold every slot so that exactly one job can be claimed when one is released.
	run := uuid.MustNewV7().String()
	fillers := make([]*schedulerpb.Job, replicaCount*maxParallelJobs)
	for i := range fillers {
		sleepRequest := &processorpb.SleepRequest{Key: fmt.Sprintf("%s-filler-%d", run, i), Duration: durationpb.New(sleepTimeout)}
		fillers[i] = createJob(t, sleepRequest)
	}
	for _, filler := range fillers {
		waitForState(t, filler.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)
	}
	echoRequest := &processorpb.EchoRequest{Value: run + "-low"}
	low := createJob(t, echoRequest, scheduler.WithPriority(-10))
	sleepRequest2 := &processorpb.SleepRequest{Key: run + "-high", Duration: durationpb.New(sleepTimeout)}
	high := createJob(t, sleepRequest2, scheduler.WithPriority(10))
	defer func() {
		for _, filler := range fillers[1:] {
			cancelJob(t, filler.GetName())
		}
	}()

	cancelJob(t, fillers[0].GetName())
	waitForState(t, high.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)
	require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, getJob(t, low.GetName()).GetState(), "the older, lower priority job waits")
	cancelJob(t, high.GetName())
	waitForState(t, low.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
}

func TestCreateJob_UniqueKey(t *testing.T) {
	t.Parallel()

	t.Run("pending jobs coalesce", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		echoRequest := &processorpb.EchoRequest{Value: key}
		first := createJob(t, echoRequest, scheduler.WithUniqueKey(key), scheduler.WithScheduleTime(farFuture))
		require.Equal(t, key, first.GetUniqueKey())
		echoRequest2 := &processorpb.EchoRequest{Value: key + "-ignored"}
		second := createJob(t, echoRequest2, scheduler.WithUniqueKey(key))
		grpcrequire.Equal(t, first, second)

		// A single run happens, with the first job's payload.
		updateJobRequest := &schedulerservicepb.UpdateJobRequest{
			Job:        &schedulerpb.Job{Name: first.GetName(), ScheduleTime: timestamppb.Now()},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"schedule_time"}},
		}
		_, err := schedulerServiceClient.UpdateJob(ctx, updateJobRequest)
		require.NoError(t, err)
		waitForState(t, first.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.Len(t, testProcessor.calls(key), 1)
		require.Empty(t, testProcessor.calls(key+"-ignored"))

		// Once terminal, the key is free again.
		echoRequest3 := &processorpb.EchoRequest{Value: key}
		third := createJob(t, echoRequest3, scheduler.WithUniqueKey(key), scheduler.WithScheduleTime(farFuture))
		require.NotEqual(t, first.GetName(), third.GetName())
	})

	t.Run("running job gets one trailing run", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		sleepRequest := &processorpb.SleepRequest{Key: key, Duration: durationpb.New(sleepTimeout)}
		running := createJob(t, sleepRequest, scheduler.WithUniqueKey(key))
		waitForState(t, running.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)

		echoRequest := &processorpb.EchoRequest{Value: key + "-trailing"}
		trailing := createJob(t, echoRequest, scheduler.WithUniqueKey(key))
		require.NotEqual(t, running.GetName(), trailing.GetName())
		require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, trailing.GetState())
		echoRequest2 := &processorpb.EchoRequest{Value: key + "-coalesced"}
		coalesced := createJob(t, echoRequest2, scheduler.WithUniqueKey(key))
		require.Equal(t, trailing.GetName(), coalesced.GetName())

		// The trailing run waits for the running one.
		time.Sleep(5 * pollInterval)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, getJob(t, trailing.GetName()).GetState())
		cancelJob(t, running.GetName())
		waitForState(t, trailing.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.Len(t, testProcessor.calls(key+"-trailing"), 1)
		require.Empty(t, testProcessor.calls(key+"-coalesced"))
	})

	t.Run("trailing run does not hold up other jobs", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		sleepRequest := &processorpb.SleepRequest{Key: key, Duration: durationpb.New(sleepTimeout)}
		running := createJob(t, sleepRequest, scheduler.WithUniqueKey(key))
		waitForState(t, running.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)
		echoRequest := &processorpb.EchoRequest{Value: key + "-trailing"}
		trailing := createJob(t, echoRequest, scheduler.WithUniqueKey(key))

		// Claimed beside the waiting trailing run, an unrelated job still runs.
		echoRequest2 := &processorpb.EchoRequest{Value: key + "-unrelated"}
		unrelated := createJob(t, echoRequest2)
		waitForState(t, unrelated.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_RUNNING, getJob(t, running.GetName()).GetState())
		require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, getJob(t, trailing.GetName()).GetState())
		cancelJob(t, running.GetName())
		waitForState(t, trailing.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
	})

	t.Run("started job retries before its trailing run", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		deadlineRequest := &processorpb.DeadlineRequest{Key: key, Duration: durationpb.New(sleepTimeout)}
		started := createJob(t, deadlineRequest, scheduler.WithUniqueKey(key))
		waitForState(t, started.GetName(), schedulerpb.JobState_JOB_STATE_RUNNING)
		echoRequest := &processorpb.EchoRequest{Value: key + "-trailing"}
		trailing := createJob(t, echoRequest, scheduler.WithUniqueKey(key))

		// Every attempt times out and is retried; the trailing run waits through the backoff.
		job := waitForTerminal(t, started.GetName())
		require.Equal(t, schedulerpb.JobState_JOB_STATE_FAILED, job.GetState())
		require.Equal(t, int32(deadlineMaxAttempts), job.GetAttemptCount())
		waitForState(t, trailing.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		calls := testProcessor.calls(key + "-trailing")
		require.Len(t, calls, 1)
		require.True(t, calls[0].time.After(job.GetCompleteTime().AsTime()), "the trailing run starts once the started job is terminal")
	})

	t.Run("job awaiting a retry gets a trailing run", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		flakyRequest := &processorpb.FlakyRequest{Key: key, Failures: 1, Code: int32(codes.Unavailable), RetryDelay: durationpb.New(2 * time.Second)}
		started := createJob(t, flakyRequest, scheduler.WithUniqueKey(key))
		waitForJob(t, started.GetName(), func(job *schedulerpb.Job) bool {
			return job.GetState() == schedulerpb.JobState_JOB_STATE_PENDING && job.GetAttemptCount() == 1
		})

		// The retry holds the started slot, so the create queues a trailing run rather than coalescing onto it.
		echoRequest := &processorpb.EchoRequest{Value: key + "-trailing"}
		trailing := createJob(t, echoRequest, scheduler.WithUniqueKey(key))
		require.NotEqual(t, started.GetName(), trailing.GetName())
		job := waitForTerminal(t, started.GetName())
		require.Equal(t, schedulerpb.JobState_JOB_STATE_SUCCEEDED, job.GetState())
		require.Equal(t, int32(2), job.GetAttemptCount())
		waitForState(t, trailing.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.True(t, testProcessor.calls(key + "-trailing")[0].time.After(job.GetCompleteTime().AsTime()))
	})

	t.Run("lapsed lease keeps the started slot", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		echoRequest := &processorpb.EchoRequest{Value: key}
		lapsed := createJob(t, echoRequest, scheduler.WithUniqueKey(key), scheduler.WithScheduleTime(farFuture))

		// A job stuck RUNNING with an expired lease is what a crashed worker leaves behind.
		postgresClient, err := satEnvironment.GetPostgresClient(ctx, "scheduler")
		require.NoError(t, err)
		_, err = postgresClient.Exec(ctx,
			"UPDATE scheduler.job SET state = $2, schedule_time = NULL, start_time = $3, lock_time = $3, attempt_count = 1 WHERE job_id = $1",
			lapsed.GetName()[len("jobs/"):], int16(schedulerpb.JobState_JOB_STATE_RUNNING), time.Now().UTC().Add(-time.Hour))
		require.NoError(t, err)
		echoRequest2 := &processorpb.EchoRequest{Value: key + "-trailing"}
		trailing := createJob(t, echoRequest2, scheduler.WithUniqueKey(key))

		// Reaped back to PENDING, the job runs again before its trailing run.
		job := waitForTerminal(t, lapsed.GetName())
		require.Equal(t, schedulerpb.JobState_JOB_STATE_SUCCEEDED, job.GetState())
		require.Equal(t, int32(2), job.GetAttemptCount())
		require.Equal(t, "lease lapsed", job.GetMetadata().GetAttempts()[0].GetError().GetMessage())
		waitForState(t, trailing.GetName(), schedulerpb.JobState_JOB_STATE_SUCCEEDED)
		require.True(t, testProcessor.calls(key + "-trailing")[0].time.After(job.GetCompleteTime().AsTime()))
	})

	t.Run("retry conflicts with a pending job", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		echoRequest := &processorpb.EchoRequest{Value: key}
		cancelled := createJob(t, echoRequest, scheduler.WithUniqueKey(key), scheduler.WithScheduleTime(farFuture))
		cancelJob(t, cancelled.GetName())
		echoRequest2 := &processorpb.EchoRequest{Value: key}
		pending := createJob(t, echoRequest2, scheduler.WithUniqueKey(key), scheduler.WithScheduleTime(farFuture))

		retryJobRequest := &schedulerservicepb.RetryJobRequest{Name: cancelled.GetName()}
		_, err := schedulerServiceClient.RetryJob(ctx, retryJobRequest)
		grpcrequire.Error(t, codes.AlreadyExists, err)
		cancelJob(t, pending.GetName())
		retryJobRequest2 := &schedulerservicepb.RetryJobRequest{Name: cancelled.GetName()}
		retried, err := schedulerServiceClient.RetryJob(ctx, retryJobRequest2)
		require.NoError(t, err)
		require.Equal(t, schedulerpb.JobState_JOB_STATE_PENDING, retried.GetState())
	})

	t.Run("request id is independent", func(t *testing.T) {
		t.Parallel()
		key := uuid.MustNewV7().String()
		echoRequest := &processorpb.EchoRequest{Value: key}
		createJobRequest := newCreateJobRequest(t, "", echoRequest, scheduler.WithUniqueKey(key), scheduler.WithScheduleTime(farFuture))
		first, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
		require.NoError(t, err)
		cancelJob(t, first.GetName())

		// Replaying the request returns the (now cancelled) job rather than creating a new one under the free key.
		replayed, err := schedulerServiceClient.CreateJob(ctx, createJobRequest)
		require.NoError(t, err)
		require.Equal(t, first.GetName(), replayed.GetName())
		require.Equal(t, schedulerpb.JobState_JOB_STATE_CANCELLED, replayed.GetState())
	})

	t.Run("validation", func(t *testing.T) {
		t.Parallel()
		echoRequest := &processorpb.EchoRequest{Value: "x"}
		_, err := scheduler.CreateJob(ctx, schedulerServiceClient, "", echoRequest, scheduler.WithUniqueKey(strings.Repeat("k", 257)))
		grpcrequire.Error(t, codes.InvalidArgument, err)
	})
}
