package store

import (
	"context"
	"fmt"
	"time"

	v5 "github.com/jackc/pgx/v5"

	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/postgres"
)

// claimAdvisoryLockKey serializes claim transactions across scheduler
// instances, making every queue's max_concurrency exact rather than eventual.
// "schedule" in ASCII; any constant shared by every instance would do.
const claimAdvisoryLockKey int64 = 0x7363_6865_6475_6c65

// ClaimedJob is a job selected by the claim scan, carrying its queue's
// endpoint, response type and policy as of the claim. All are zero when the
// queue row is gone.
type ClaimedJob struct {
	LockedJob
	QueueEndpoint     *string `db:"queue_endpoint"`
	QueueResponseType *string `db:"queue_response_type"`
}

// jobClaimCandidatesQuery picks the due PENDING jobs fitting under their queue's
// remaining concurrency, in claim order. Only the dispatcher's namespace's queues on
// its endpoints are claimed from, PAUSED ones skipped; jobs whose queue is gone are
// claimed so the worker can fail them. A keyed job waits while another job of
// its key has started: claiming it would violate job_unique_key_live_idx. Each
// queue yields its first jobs off job_claim_idx, the queues listed by a loose
// index scan, so a claim never reads the backlog.
const jobClaimCandidatesQuery = `
WITH RECURSIVE pending_queue AS (
    (SELECT queue FROM scheduler.job WHERE state = $1 ORDER BY queue LIMIT 1)
    UNION ALL
    SELECT (SELECT job.queue FROM scheduler.job WHERE job.state = $1 AND job.queue > pending_queue.queue ORDER BY job.queue LIMIT 1)
    FROM pending_queue WHERE pending_queue.queue IS NOT NULL
), running AS (
    SELECT queue, count(*) AS count FROM scheduler.job WHERE state = $2 GROUP BY queue
), claimable AS (
    SELECT pending_queue.queue,
        COALESCE(NULLIF((` + queuePolicyColumn + `->>'max_concurrency')::int, 0) - COALESCE(running.count, 0), $5) AS slots
    FROM pending_queue
    LEFT JOIN scheduler.queue ON 'queues/' || queue.queue_id = pending_queue.queue
    LEFT JOIN running ON running.queue = pending_queue.queue
    WHERE pending_queue.queue IS NOT NULL
        AND (queue.queue_id IS NULL OR (queue.state = $4 AND queue.namespace = $7 AND queue.endpoint = ANY($6)))
)
SELECT candidate.job_id FROM claimable
CROSS JOIN LATERAL (
    SELECT job.job_id, job.priority, COALESCE(job.schedule_time, job.create_time) AS due_time, job.create_time
    FROM scheduler.job
    WHERE job.queue = claimable.queue AND job.state = $1
        AND COALESCE(job.schedule_time, job.create_time) <= $3
        AND (job.expire_time IS NULL OR job.expire_time > $3)
        AND NOT EXISTS (
            SELECT 1 FROM scheduler.job sibling
            WHERE sibling.unique_key = job.unique_key AND sibling.job_id <> job.job_id
                AND sibling.state IN ($1, $2) AND sibling.start_time IS NOT NULL
        )
    ORDER BY job.priority DESC, COALESCE(job.schedule_time, job.create_time), job.create_time
    LIMIT GREATEST(claimable.slots, 0)
) candidate
ORDER BY candidate.priority DESC, candidate.due_time, candidate.create_time
LIMIT $5`

var jobClaimLockQuery = "SELECT " + postgres.QualifyColumns(JobPostgresColumns, "job") + `, queue.endpoint AS queue_endpoint, queue.response_type AS queue_response_type, ` + queuePolicyColumn + ` AS queue_policy
FROM scheduler.job LEFT JOIN scheduler.queue ON 'queues/' || queue.queue_id = job.queue
WHERE job.job_id = ANY($1) AND job.state = $2
ORDER BY array_position($1, job.job_id)
FOR UPDATE OF job SKIP LOCKED`

// ClaimJobs moves up to limit due PENDING jobs of the namespace's queues on the
// endpoints to RUNNING through transition, honouring each queue's state and
// max_concurrency, and returns them with their queue's endpoint, response type
// and policy. Instances claim one at a time under an advisory lock so the
// concurrency limits hold exactly across replicas.
func (s *Store) ClaimJobs(ctx context.Context, now time.Time, namespace string, endpoints []string, limit int, transition func(*ClaimedJob) error) ([]*ClaimedJob, error) {
	var jobs []*ClaimedJob
	transactionFN := func(tx postgres.Tx) error {
		jobs = nil
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", claimAdvisoryLockKey); err != nil {
			return fmt.Errorf("taking claim lock: %w", err)
		}
		rows, err := tx.Query(ctx, jobClaimCandidatesQuery,
			int16(schedulerpb.JobState_JOB_STATE_PENDING), int16(schedulerpb.JobState_JOB_STATE_RUNNING), now, int16(schedulerpb.QueueState_QUEUE_STATE_RUNNING), limit, endpoints, namespace)
		if err != nil {
			return fmt.Errorf("selecting claim candidates: %w", err)
		}
		jobIDs, err := v5.CollectRows(rows, v5.RowTo[string])
		if err != nil {
			return fmt.Errorf("collecting claim candidates: %w", err)
		}
		if len(jobIDs) == 0 {
			return nil
		}
		rows, err = tx.Query(ctx, jobClaimLockQuery, jobIDs, int16(schedulerpb.JobState_JOB_STATE_PENDING))
		if err != nil {
			return fmt.Errorf("locking jobs: %w", err)
		}
		jobs, err = v5.CollectRows(rows, v5.RowToAddrOfStructByNameLax[ClaimedJob])
		if err != nil {
			return fmt.Errorf("collecting jobs: %w", err)
		}
		batch := &v5.Batch{}
		for _, job := range jobs {
			if err := transition(job); err != nil {
				return err
			}
			params := append(postgres.GetParams(&job.Job, jobTransitionColumns...), job.JobID)
			batch.Queue(jobTransitionQuery, params...)
		}
		return tx.SendBatch(ctx, batch).Close()
	}
	if err := s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN); err != nil {
		return nil, err
	}
	return jobs, nil
}
