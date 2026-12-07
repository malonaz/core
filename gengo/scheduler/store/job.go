package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgerrcode"
	v5 "github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/malonaz/core/gengo/scheduler/model"
	policypb "github.com/malonaz/core/genproto/scheduler/policy/v1"
	schedulerpb "github.com/malonaz/core/genproto/scheduler/v1"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/postgres"
)

// ErrJobNotRunning is returned by UpdateRunningJob when the job left RUNNING
// under the worker's feet (cancelled, or reaped after its lease lapsed).
var ErrJobNotRunning = errors.New("job is not running")

// jobUniqueKeyLiveIndex allows one live job not yet started and one started
// (RUNNING, or PENDING a retry) per unique key; see the job migrations.
const jobUniqueKeyLiveIndex = "job_unique_key_live_idx"

// IsUniqueKeyConflict reports whether err is a violation of the unique key
// index, i.e. a transition that would give a key a second job not yet started,
// or a second started one.
func IsUniqueKeyConflict(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgerrcode.UniqueViolation && pgErr.ConstraintName == jobUniqueKeyLiveIndex
}

// LockedJob is a job locked for a transition, carrying its queue's policy as
// of the lock.
type LockedJob struct {
	model.Job
	QueuePolicy []byte `db:"queue_policy"`
}

// Policy decodes the job's queue policy, nil when the queue row is gone.
func (j *LockedJob) Policy() (*policypb.QueuePolicy, error) {
	if j.QueuePolicy == nil {
		return nil, nil
	}
	policy := &policypb.QueuePolicy{}
	if err := pbutil.JSONUnmarshal(j.QueuePolicy, policy); err != nil {
		return nil, fmt.Errorf("unmarshaling queue policy: %w", err)
	}
	return policy, nil
}

// queuePolicyColumn is the policy a queue's jobs run under: its unexpired
// override's, else the declared one.
const queuePolicyColumn = `(CASE WHEN queue.policy_override IS NOT NULL
    AND COALESCE((queue.policy_override->>'expire_time')::timestamptz > now(), TRUE)
    THEN queue.policy_override->'policy' ELSE queue.policy END)`

// jobQueuePolicyColumn selects a locked job's queue policy; a subquery rather
// than a join, so callers' unqualified where clauses stay unambiguous.
const jobQueuePolicyColumn = "(SELECT " + queuePolicyColumn + " FROM scheduler.queue WHERE 'queues/' || queue.queue_id = job.queue) AS queue_policy"

var (
	// job_id identifies the row; every other column is written by a transition.
	jobTransitionColumns = postgres.GetDBColumns(model.Job{}, postgres.ExceptColumns("job_id"))
	jobTransitionQuery   = updateQuery("scheduler.job", jobTransitionColumns) + fmt.Sprintf(" WHERE job_id = $%d", len(jobTransitionColumns)+1)
	jobSelectForUpdate   = postgres.SelectQuery("SELECT %s, "+jobQueuePolicyColumn+" FROM scheduler.job WHERE #where# #order_by# LIMIT #limit# FOR UPDATE #locking#", JobPostgresColumns)
)

func updateQuery(table string, columns []string) string {
	assignments := make([]string, len(columns))
	for i, column := range columns {
		assignments[i] = fmt.Sprintf("%s = $%d", column, i+1)
	}
	return "UPDATE " + table + " SET " + strings.Join(assignments, ", ")
}

// TransitionJobs locks up to limit jobs matching whereClause, applies
// transition to each and persists them, all in one transaction. SKIP LOCKED
// lets concurrent workers claim disjoint sets without contending. Rows are
// selected in orderBy order (e.g. "ORDER BY schedule_time NULLS FIRST").
func (s *Store) TransitionJobs(ctx context.Context, whereClause, orderBy string, limit int, params []any, transition func(*LockedJob) error) ([]*LockedJob, error) {
	return s.transitionJobs(ctx, whereClause, orderBy, limit, true, params, transition)
}

func (s *Store) transitionJobs(ctx context.Context, whereClause, orderBy string, limit int, skipLocked bool, params []any, transition func(*LockedJob) error) ([]*LockedJob, error) {
	locking := ""
	if skipLocked {
		locking = "SKIP LOCKED"
	}
	query := strings.NewReplacer(
		"#where#", whereClause,
		"#order_by#", orderBy,
		"#limit#", fmt.Sprint(limit),
		"#locking#", locking,
	).Replace(jobSelectForUpdate)

	var jobs []*LockedJob
	transactionFN := func(tx postgres.Tx) error {
		var err error
		if jobs, err = lockJobs(ctx, tx, query, params...); err != nil {
			return err
		}
		return writeJobs(ctx, tx, jobs, transition)
	}
	if err := s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN); err != nil {
		return nil, err
	}
	return jobs, nil
}

func lockJobs(ctx context.Context, tx postgres.Tx, query string, params ...any) ([]*LockedJob, error) {
	rows, err := tx.Query(ctx, query, params...)
	if err != nil {
		return nil, fmt.Errorf("selecting jobs: %w", err)
	}
	jobs, err := v5.CollectRows(rows, v5.RowToAddrOfStructByNameLax[LockedJob])
	if err != nil {
		return nil, fmt.Errorf("collecting rows: %w", err)
	}
	return jobs, nil
}

func writeJobs(ctx context.Context, tx postgres.Tx, jobs []*LockedJob, transition func(*LockedJob) error) error {
	if len(jobs) == 0 {
		return nil
	}
	var completedJobIDs, cancelledWaitingJobIDs []string
	batch := &v5.Batch{}
	for _, job := range jobs {
		previousState := job.State
		if err := transition(job); err != nil {
			return err
		}
		params := append(postgres.GetParams(&job.Job, jobTransitionColumns...), job.JobID)
		batch.Queue(jobTransitionQuery, params...)
		if isTerminalState(job.State) {
			if !isTerminalState(previousState) {
				completedJobIDs = append(completedJobIDs, job.JobID)
			}
			if schedulerpb.JobState(previousState) == schedulerpb.JobState_JOB_STATE_WAITING {
				cancelledWaitingJobIDs = append(cancelledWaitingJobIDs, job.JobID)
			}
		}
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return err
	}
	if len(cancelledWaitingJobIDs) > 0 {
		if _, err := tx.Exec(ctx, "DELETE FROM scheduler.job_dependency WHERE job_id = ANY($1)", cancelledWaitingJobIDs); err != nil {
			return fmt.Errorf("cleaning up cancelled job dependencies: %w", err)
		}
	}
	return unblockDependents(ctx, tx, completedJobIDs)
}

// TransitionJob locks one job and applies transition to it. The transition
// may return an error to refuse the change (e.g. a state precondition). The
// row is waited for, not skipped: a lease renewal holding it must not turn a
// cancel into NotFound.
func (s *Store) TransitionJob(ctx context.Context, jobID string, transition func(*LockedJob) error) (*LockedJob, error) {
	jobs, err := s.transitionJobs(ctx, "job_id = $1", "", 1, false, []any{jobID}, transition)
	if err != nil {
		return nil, err
	}
	if len(jobs) == 0 {
		return nil, model.ErrJobNotExist
	}
	return jobs[0], nil
}

// jobsByNameForUpdate locks the jobs named by parallel organization, user and
// job id arrays ("" for no parent segment). Locking in job_id order makes
// concurrent batches over overlapping jobs queue instead of deadlocking.
var jobsByNameForUpdate = postgres.SelectQuery(`SELECT %s, `+jobQueuePolicyColumn+` FROM scheduler.job
JOIN unnest($1::text[], $2::text[], $3::text[]) AS name(organization, usr, job)
ON job_id = name.job AND organization_id IS NOT DISTINCT FROM NULLIF(name.organization, '') AND user_id IS NOT DISTINCT FROM NULLIF(name.usr, '')
ORDER BY job_id FOR UPDATE OF job`, JobPostgresColumns)

// JobNames holds parsed job names as parallel arrays, as BatchGetJobs takes them.
type JobNames struct {
	OrganizationIDs, UserIDs, JobIDs []string
}

func (n JobNames) lock(ctx context.Context, tx postgres.Tx) ([]*LockedJob, error) {
	return lockJobs(ctx, tx, jobsByNameForUpdate, n.OrganizationIDs, n.UserIDs, n.JobIDs)
}

// missing names the requested jobs absent from the locked ones, so a batch
// failure says which job it was.
func (n JobNames) missing(jobs []*LockedJob) error {
	found := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		found[job.JobID] = true
	}
	var missing []string
	for _, jobID := range n.JobIDs {
		if !found[jobID] {
			missing = append(missing, jobID)
		}
	}
	return fmt.Errorf("%w: %s", model.ErrJobNotExist, strings.Join(missing, ", "))
}

// TransitionJobsByName locks the jobs, waiting on held rows, and applies
// transition to each in one transaction: every job transitions or none does.
// Returns model.ErrJobNotExist when any job is missing.
func (s *Store) TransitionJobsByName(ctx context.Context, names JobNames, transition func(*LockedJob) error) ([]*LockedJob, error) {
	var jobs []*LockedJob
	transactionFN := func(tx postgres.Tx) error {
		var err error
		if jobs, err = names.lock(ctx, tx); err != nil {
			return err
		}
		if len(jobs) != len(names.JobIDs) {
			return names.missing(jobs)
		}
		return writeJobs(ctx, tx, jobs, transition)
	}
	if err := s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN); err != nil {
		return nil, err
	}
	return jobs, nil
}

// DeleteJobsByName locks the jobs and deletes them in one transaction once
// check accepts each: every job is deleted or none is. Returns
// model.ErrJobNotExist when any job is missing, unless allowMissing.
func (s *Store) DeleteJobsByName(ctx context.Context, names JobNames, allowMissing bool, check func(*LockedJob) error) error {
	transactionFN := func(tx postgres.Tx) error {
		jobs, err := names.lock(ctx, tx)
		if err != nil {
			return err
		}
		if !allowMissing && len(jobs) != len(names.JobIDs) {
			return names.missing(jobs)
		}
		jobIDs := make([]string, len(jobs))
		var nonTerminalJobIDs []string
		for i, job := range jobs {
			if err := check(job); err != nil {
				return err
			}
			jobIDs[i] = job.JobID
			if !isTerminalState(job.State) {
				nonTerminalJobIDs = append(nonTerminalJobIDs, job.JobID)
			}
		}
		if _, err := tx.Exec(ctx, "DELETE FROM scheduler.job WHERE job_id = ANY($1)", jobIDs); err != nil {
			return fmt.Errorf("deleting jobs: %w", err)
		}
		return unblockDependents(ctx, tx, nonTerminalJobIDs)
	}
	return s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN)
}

// UpdateRunningJob writes the given columns of a job the caller believes to be
// RUNNING and returns the fresh row. It is the worker's write path: the state
// predicate makes a cancelled or reaped job's late writes no-ops, surfaced as
// ErrJobNotRunning. Terminal transitions also unblock dependent jobs in the
// same transaction.
func (s *Store) UpdateRunningJob(ctx context.Context, job *model.Job, columns ...string) (*model.Job, error) {
	params := append(postgres.GetParams(job, columns...), job.JobID, int16(schedulerpb.JobState_JOB_STATE_RUNNING))
	query := updateQuery("scheduler.job", columns) + fmt.Sprintf(" WHERE job_id = $%d AND state = $%d RETURNING ", len(columns)+1, len(columns)+2) +
		postgres.SelectQuery("%s", JobPostgresColumns)
	if !isTerminalState(job.State) {
		rows, err := s.client.Query(ctx, query, params...)
		if err != nil {
			return nil, fmt.Errorf("updating running job: %w", err)
		}
		row, err := v5.CollectOneRow(rows, v5.RowToAddrOfStructByNameLax[model.Job])
		if err != nil {
			if errors.Is(err, v5.ErrNoRows) {
				return nil, ErrJobNotRunning
			}
			return nil, fmt.Errorf("collecting row: %w", err)
		}
		return row, nil
	}

	var row *model.Job
	transactionFN := func(tx postgres.Tx) error {
		rows, err := tx.Query(ctx, query, params...)
		if err != nil {
			return fmt.Errorf("updating running job: %w", err)
		}
		row, err = v5.CollectOneRow(rows, v5.RowToAddrOfStructByNameLax[model.Job])
		if err != nil {
			if errors.Is(err, v5.ErrNoRows) {
				return ErrJobNotRunning
			}
			return fmt.Errorf("collecting row: %w", err)
		}
		return unblockDependents(ctx, tx, []string{row.JobID})
	}
	if err := s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN); err != nil {
		return nil, err
	}
	return row, nil
}

var jobGetUnstartedByUniqueKeyQuery = postgres.SelectQuery("SELECT %s FROM scheduler.job WHERE unique_key = $1 AND state = $2 AND start_time IS NULL", JobPostgresColumns)

// GetUnstartedJobByUniqueKey returns the PENDING job holding the unique key
// that has not started, the one a keyed create coalesces onto. Returns
// model.ErrJobNotExist when there is none.
func (s *Store) GetUnstartedJobByUniqueKey(ctx context.Context, uniqueKey string) (*model.Job, error) {
	rows, err := s.client.Query(ctx, jobGetUnstartedByUniqueKeyQuery, uniqueKey, int16(schedulerpb.JobState_JOB_STATE_PENDING))
	if err != nil {
		return nil, fmt.Errorf("getting unstarted job by unique key: %w", err)
	}
	job, err := v5.CollectOneRow(rows, v5.RowToAddrOfStructByNameLax[model.Job])
	if err != nil {
		if errors.Is(err, v5.ErrNoRows) {
			return nil, model.ErrJobNotExist
		}
		return nil, fmt.Errorf("collecting row: %w", err)
	}
	return job, nil
}

// PurgeJobs deletes jobs whose retention lapsed before now.
func (s *Store) PurgeJobs(ctx context.Context, now time.Time) (int64, error) {
	tag, err := s.client.Exec(ctx, "DELETE FROM scheduler.job WHERE purge_time < $1", now)
	if err != nil {
		return 0, fmt.Errorf("purging jobs: %w", err)
	}
	return tag.RowsAffected(), nil
}

// JobState is a job's state, by its ID.
type JobState struct {
	JobID string `db:"job_id"`
	State int16  `db:"state"`
}

// ListJobStates returns the state of every job among jobIDs that still exists.
func (s *Store) ListJobStates(ctx context.Context, jobIDs []string) ([]*JobState, error) {
	rows, err := s.client.Query(ctx, "SELECT job_id, state FROM scheduler.job WHERE job_id = ANY($1)", jobIDs)
	if err != nil {
		return nil, fmt.Errorf("listing job states: %w", err)
	}
	states, err := v5.CollectRows(rows, v5.RowToAddrOfStructByName[JobState])
	if err != nil {
		return nil, fmt.Errorf("collecting rows: %w", err)
	}
	return states, nil
}

type jobWithDependencies struct {
	RequestID         string `db:"request_id"`
	UnmetDependencies int32  `db:"unmet_dependencies"`
	model.Job
}

var (
	jobWithDependenciesColumns = postgres.GetDBColumns(jobWithDependencies{})
	jobsByNameForShare         = `SELECT job.job_id, job.state FROM scheduler.job
JOIN unnest($1::text[], $2::text[], $3::text[]) AS dep(organization, usr, job)
ON job.job_id = dep.job
	AND job.organization_id IS NOT DISTINCT FROM NULLIF(dep.organization, '')
	AND job.user_id IS NOT DISTINCT FROM NULLIF(dep.usr, '')
ORDER BY job.job_id
FOR SHARE OF job`
)

// InsertJobWithDependencies locks the dependency rows FOR SHARE in job_id order
// (serializing with concurrent terminal transitions), counts non-terminal
// dependencies, calls finalize to stamp the initial state and etag, and inserts
// the job and its job_dependency edges in one transaction. Replays with the
// same requestID return the existing job.
func (s *Store) InsertJobWithDependencies(ctx context.Context, requestID string, job *model.Job, dependsOn JobNames, finalize func(job *model.Job, unmetDependencies int) error) (*model.Job, error) {
	var inserted *model.Job
	transactionFN := func(tx postgres.Tx) error {
		inserted = nil
		rows, err := tx.Query(ctx, jobsByNameForShare, dependsOn.OrganizationIDs, dependsOn.UserIDs, dependsOn.JobIDs)
		if err != nil {
			return fmt.Errorf("locking dependency jobs: %w", err)
		}
		deps, err := v5.CollectRows(rows, v5.RowToAddrOfStructByName[JobState])
		if err != nil {
			return fmt.Errorf("collecting dependency job states: %w", err)
		}
		if len(deps) != len(dependsOn.JobIDs) {
			found := make(map[string]bool, len(deps))
			for _, dep := range deps {
				found[dep.JobID] = true
			}
			var missing []string
			for _, jobID := range dependsOn.JobIDs {
				if !found[jobID] {
					missing = append(missing, jobID)
				}
			}
			return fmt.Errorf("%w: %s", model.ErrJobNotExist, strings.Join(missing, ", "))
		}

		var unmetJobIDs []string
		for _, dep := range deps {
			if !isTerminalState(dep.State) {
				unmetJobIDs = append(unmetJobIDs, dep.JobID)
			}
		}

		if err := finalize(job, len(unmetJobIDs)); err != nil {
			return err
		}

		row := &jobWithDependencies{
			RequestID:         requestID,
			UnmetDependencies: int32(len(unmetJobIDs)),
			Job:               *job,
		}
		query, params := postgres.BatchInsertQuery(jobInsertPostgresQuery, []*jobWithDependencies{row}, jobWithDependenciesColumns...)
		query += jobInsertReturningClause
		insertRows, err := tx.Query(ctx, query, params...)
		if err != nil {
			return err
		}
		upserted, err := v5.CollectRows(insertRows, v5.RowToAddrOfStructByNameLax[JobWithRequestID])
		if err != nil {
			return err
		}
		ordered, err := orderJobsByRequestID([]string{requestID}, upserted)
		if err != nil {
			return err
		}
		inserted = ordered[0]

		if len(unmetJobIDs) > 0 && schedulerpb.JobState(inserted.State) == schedulerpb.JobState_JOB_STATE_WAITING {
			if _, err := tx.Exec(ctx,
				"INSERT INTO scheduler.job_dependency (depends_on_job_id, job_id) SELECT unnest($1::text[]), $2 ON CONFLICT DO NOTHING",
				unmetJobIDs, inserted.JobID,
			); err != nil {
				return fmt.Errorf("inserting job dependencies: %w", err)
			}
		}
		return nil
	}

	if err := s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, transactionFN); err != nil {
		if postgres.IsUniqueViolation(err) {
			rows, lookupErr := s.client.Query(ctx, jobGetByRequestIDsQuery, []string{requestID})
			if lookupErr != nil {
				return nil, lookupErr
			}
			existing, lookupErr := v5.CollectRows(rows, v5.RowToAddrOfStructByNameLax[JobWithRequestID])
			if lookupErr != nil {
				return nil, lookupErr
			}
			if len(existing) == 1 {
				return &existing[0].Job, nil
			}
		}
		return nil, err
	}
	return inserted, nil
}

func isTerminalState(state int16) bool {
	switch schedulerpb.JobState(state) {
	case schedulerpb.JobState_JOB_STATE_SUCCEEDED, schedulerpb.JobState_JOB_STATE_FAILED, schedulerpb.JobState_JOB_STATE_CANCELLED:
		return true
	}
	return false
}

const unblockDependentsQuery = `
WITH resolved AS (
    DELETE FROM scheduler.job_dependency
    WHERE depends_on_job_id = ANY($1)
    RETURNING job_id
), counts AS (
    SELECT job_id, count(*)::int AS resolved_count
    FROM resolved
    GROUP BY job_id
), ordered AS (
    SELECT job.job_id, counts.resolved_count
    FROM scheduler.job
    JOIN counts ON counts.job_id = job.job_id
    ORDER BY job.job_id
    FOR UPDATE OF job
)
UPDATE scheduler.job
SET unmet_dependencies = unmet_dependencies - ordered.resolved_count,
    state = CASE WHEN unmet_dependencies - ordered.resolved_count = 0 AND state = $2 THEN $3 ELSE state END,
    update_time = CASE WHEN unmet_dependencies - ordered.resolved_count = 0 AND state = $2 THEN now() AT TIME ZONE 'UTC' ELSE update_time END
FROM ordered
WHERE scheduler.job.job_id = ordered.job_id`

// unblockDependents removes dependency edges for completedJobIDs, decrements
// each dependent's unmet_dependencies, and moves any reaching 0 from WAITING to
// PENDING (firing job_notify).
func unblockDependents(ctx context.Context, tx postgres.Tx, completedJobIDs []string) error {
	if len(completedJobIDs) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, unblockDependentsQuery, completedJobIDs, int16(schedulerpb.JobState_JOB_STATE_WAITING), int16(schedulerpb.JobState_JOB_STATE_PENDING)); err != nil {
		return fmt.Errorf("unblocking dependent jobs: %w", err)
	}
	return nil
}

// UnblockDependents unblocks any jobs waiting on completedJobIDs.
func (s *Store) UnblockDependents(ctx context.Context, completedJobIDs ...string) error {
	if len(completedJobIDs) == 0 {
		return nil
	}
	return s.client.ExecuteTransaction(ctx, postgres.ReadCommitted, func(tx postgres.Tx) error {
		return unblockDependents(ctx, tx, completedJobIDs)
	})
}
