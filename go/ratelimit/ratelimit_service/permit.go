package ratelimit_service

import (
	"context"
	"errors"
	"time"

	v5 "github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	"github.com/malonaz/core/go/grpc/status"
)

// bucketLockNamespace keeps the buckets' advisory locks apart from any other in the database.
// "rate" in ASCII; any constant shared by every instance would do.
const bucketLockNamespace int32 = 0x7261_7465

// lockBucketsQuery serializes the calls sharing a bucket, whether or not it has a row yet, so that
// the statement after it decides on buckets no one else is writing. Locks are taken in one order
// by every call, so two calls sharing two buckets cannot deadlock.
const lockBucketsQuery = `
SELECT pg_advisory_xact_lock($1, lock_id)
FROM (SELECT hashtext(key) AS lock_id FROM unnest($2::text[]) AS key ORDER BY lock_id) AS lock`

// acquirePermitsQuery takes a permit from every windowed Postgres bucket or from none, by GCRA on
// the database clock.
const acquirePermitsQuery = `
WITH permit AS (
    SELECT request.position, request.key, request.period,
        GREATEST(bucket.replenish_time, now()) + request.interval AS replenish_time
    FROM unnest($1::text[], $2::interval[], $3::interval[]) WITH ORDINALITY AS request (key, interval, period, position)
    LEFT JOIN ratelimit.bucket USING (key)
), exhausted AS (
    SELECT position, key, replenish_time - period AS retry_time FROM permit WHERE replenish_time - period > now()
), acquired AS (
    INSERT INTO ratelimit.bucket (key, replenish_time)
    SELECT key, replenish_time FROM permit WHERE NOT EXISTS (SELECT 1 FROM exhausted)
    ON CONFLICT (key) DO UPDATE SET replenish_time = EXCLUDED.replenish_time
)
SELECT key, retry_time, now() FROM exhausted ORDER BY position`

// acquirePermanentPermitsQuery atomically increments all permanent buckets if none is at or above
// its cap, returning every key's authoritative count and whether it was exhausted.
const acquirePermanentPermitsQuery = `
WITH check_state AS (
    SELECT request.position, request.key, request.permits,
        COALESCE(permanent_bucket.count, 0) AS current_count
    FROM unnest($1::text[], $2::bigint[]) WITH ORDINALITY AS request (key, permits, position)
    LEFT JOIN ratelimit.permanent_bucket USING (key)
), exhausted AS (
    SELECT position, key FROM check_state WHERE current_count >= permits
), acquired AS (
    INSERT INTO ratelimit.permanent_bucket (key, count)
    SELECT key, 1 FROM check_state WHERE NOT EXISTS (SELECT 1 FROM exhausted)
    ON CONFLICT (key) DO UPDATE SET count = ratelimit.permanent_bucket.count + 1
    RETURNING key, count
)
SELECT
    check_state.key,
    COALESCE(acquired.count, check_state.current_count) AS count,
    (exhausted.key IS NOT NULL) AS exhausted
FROM check_state
LEFT JOIN exhausted USING (key)
LEFT JOIN acquired USING (key)
ORDER BY check_state.position`

// acquireMixedPermitsQuery checks and commits both persistent windowed buckets and permanent
// buckets all-or-nothing in a single statement.
const acquireMixedPermitsQuery = `
WITH windowed_permit AS (
    SELECT request.position, request.key, request.period,
        GREATEST(bucket.replenish_time, now()) + request.interval AS replenish_time
    FROM unnest($1::text[], $2::interval[], $3::interval[]) WITH ORDINALITY AS request (key, interval, period, position)
    LEFT JOIN ratelimit.bucket USING (key)
), windowed_exhausted AS (
    SELECT key, replenish_time - period AS retry_time FROM windowed_permit WHERE replenish_time - period > now()
), permanent_state AS (
    SELECT request.position, request.key, request.permits,
        COALESCE(permanent_bucket.count, 0) AS current_count
    FROM unnest($4::text[], $5::bigint[]) WITH ORDINALITY AS request (key, permits, position)
    LEFT JOIN ratelimit.permanent_bucket USING (key)
), permanent_exhausted AS (
    SELECT key FROM permanent_state WHERE current_count >= permits
), any_exhausted AS (
    SELECT key FROM windowed_exhausted
    UNION ALL
    SELECT key FROM permanent_exhausted
), windowed_acquired AS (
    INSERT INTO ratelimit.bucket (key, replenish_time)
    SELECT key, replenish_time FROM windowed_permit WHERE NOT EXISTS (SELECT 1 FROM any_exhausted)
    ON CONFLICT (key) DO UPDATE SET replenish_time = EXCLUDED.replenish_time
), permanent_acquired AS (
    INSERT INTO ratelimit.permanent_bucket (key, count)
    SELECT key, 1 FROM permanent_state WHERE NOT EXISTS (SELECT 1 FROM any_exhausted)
    ON CONFLICT (key) DO UPDATE SET count = ratelimit.permanent_bucket.count + 1
    RETURNING key, count
)
SELECT
    key,
    false AS is_permanent,
    0::bigint AS count,
    true AS exhausted,
    retry_time,
    now() AS now
FROM windowed_exhausted
UNION ALL
SELECT
    permanent_state.key,
    true AS is_permanent,
    COALESCE(permanent_acquired.count, permanent_state.current_count) AS count,
    (permanent_exhausted.key IS NOT NULL) AS exhausted,
    NULL::timestamptz AS retry_time,
    now() AS now
FROM permanent_state
LEFT JOIN permanent_exhausted USING (key)
LEFT JOIN permanent_acquired USING (key)`

// refundPermanentBucketsQuery decrements existing permanent buckets by 1 (floored at 0) and
// returns the updated counts so the leader's cache stays coherent.
const refundPermanentBucketsQuery = `
UPDATE ratelimit.permanent_bucket
SET count = GREATEST(count - 1, 0)
WHERE key = ANY($1::text[])
RETURNING key, count`

const resetWindowedBucketsQuery = `DELETE FROM ratelimit.bucket WHERE key = ANY($1::text[])`
const resetPermanentBucketsQuery = `DELETE FROM ratelimit.permanent_bucket WHERE key = ANY($1::text[])`
const preloadPermanentBucketsQuery = `SELECT key, count FROM ratelimit.permanent_bucket`

// purgeBucketsQuery deletes the windowed Postgres buckets that are full again. Permanent buckets
// are never purged.
const purgeBucketsQuery = `
DELETE FROM ratelimit.bucket
WHERE key IN (SELECT key FROM ratelimit.bucket WHERE replenish_time <= now() FOR UPDATE SKIP LOCKED)`

type exhaustedBucket struct {
	Key       string    `db:"key"`
	RetryTime time.Time `db:"retry_time"`
	Now       time.Time `db:"now"`
}

type permanentBucketRow struct {
	Key       string `db:"key"`
	Count     int64  `db:"count"`
	Exhausted bool   `db:"exhausted"`
}

type mixedPermitRow struct {
	Key         string     `db:"key"`
	IsPermanent bool       `db:"is_permanent"`
	Count       int64      `db:"count"`
	Exhausted   bool       `db:"exhausted"`
	RetryTime   *time.Time `db:"retry_time"`
	Now         time.Time  `db:"now"`
}

type permanentCountRow struct {
	Key   string `db:"key"`
	Count int64  `db:"count"`
}

func mapPostgresError(err error, message string) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromError(err, message).Err()
	}
	return status.Errorf(codes.Internal, "%s: %v", message, err).Err()
}

// AcquirePermits takes a permit from every bucket and concurrency slot, or from none.
func (s *Service) AcquirePermits(ctx context.Context, request *pb.AcquirePermitsRequest) (*pb.AcquirePermitsResponse, error) {
	var memoryBuckets, postgresWindowedBuckets, permanentBuckets []*pb.Bucket
	for _, bucket := range request.GetBuckets() {
		switch {
		case bucket.GetLimit().GetPeriod() == nil:
			permanentBuckets = append(permanentBuckets, bucket)
		case bucket.GetLimit().GetPersistent():
			postgresWindowedBuckets = append(postgresWindowedBuckets, bucket)
		default:
			memoryBuckets = append(memoryBuckets, bucket)
		}
	}
	concurrencySlots := request.GetConcurrencySlots()
	now := time.Now()

	// Fast path: purely in-memory windowed and/or concurrency limits touch no Postgres connection.
	if len(postgresWindowedBuckets) == 0 && len(permanentBuckets) == 0 {
		acquired, leaseID, exhaustedKeyToRetryDelay := s.memory.acquireWindowedAndConcurrency(now, memoryBuckets, concurrencySlots)
		if acquired {
			return &pb.AcquirePermitsResponse{Acquired: true, LeaseId: leaseID}, nil
		}
		return buildRefusalResponse(request, exhaustedKeyToRetryDelay, nil), nil
	}

	// Fast reject from memory/permanent cache before paying a DB round-trip.
	checkResult := s.memory.checkReadOnly(now, memoryBuckets, permanentBuckets, concurrencySlots)
	if checkResult.hasExhausted() {
		return buildRefusalResponse(request, checkResult.exhaustedKeyToRetryDelay, checkResult.permanentlyExhaustedSet), nil
	}

	exhaustedKeyToRetryDelay, permanentlyExhaustedSet, err := s.acquirePostgresBuckets(ctx, postgresWindowedBuckets, permanentBuckets)
	if err != nil {
		return nil, mapPostgresError(err, "acquiring permits")
	}
	if len(exhaustedKeyToRetryDelay) > 0 || len(permanentlyExhaustedSet) > 0 {
		return buildRefusalResponse(request, exhaustedKeyToRetryDelay, permanentlyExhaustedSet), nil
	}

	var leaseID string
	if len(memoryBuckets) > 0 || len(concurrencySlots) > 0 {
		var acquired bool
		acquired, leaseID, exhaustedKeyToRetryDelay = s.memory.acquireWindowedAndConcurrency(time.Now(), memoryBuckets, concurrencySlots)
		if !acquired {
			// A concurrent call exhausted an in-memory bucket while Postgres ran: roll back permanent increments.
			if len(permanentBuckets) > 0 {
				permanentKeys := make([]string, len(permanentBuckets))
				for i, bucket := range permanentBuckets {
					permanentKeys[i] = bucket.GetKey()
				}
				if refundErr := s.refundPermanentKeys(context.WithoutCancel(ctx), permanentKeys); refundErr != nil {
					s.log.WarnContext(ctx, "refunding permanent permits after in-memory race", "error", refundErr)
				}
			}
			return buildRefusalResponse(request, exhaustedKeyToRetryDelay, nil), nil
		}
	}

	return &pb.AcquirePermitsResponse{Acquired: true, LeaseId: leaseID}, nil
}

func (s *Service) acquirePostgresBuckets(
	ctx context.Context,
	windowedBuckets []*pb.Bucket,
	permanentBuckets []*pb.Bucket,
) (map[string]time.Duration, map[string]struct{}, error) {
	lockKeys := make([]string, 0, len(windowedBuckets)+len(permanentBuckets))
	for _, bucket := range windowedBuckets {
		lockKeys = append(lockKeys, bucket.GetKey())
	}
	for _, bucket := range permanentBuckets {
		lockKeys = append(lockKeys, bucket.GetKey())
	}

	exhaustedKeyToRetryDelay := map[string]time.Duration{}
	permanentlyExhaustedSet := map[string]struct{}{}

	batch := &v5.Batch{}
	batch.Queue(lockBucketsQuery, bucketLockNamespace, lockKeys)

	switch {
	case len(permanentBuckets) == 0:
		keys, intervals, periods := extractWindowedArgs(windowedBuckets)
		batch.Queue(acquirePermitsQuery, keys, intervals, periods)
		results := s.ratelimitPostgresClient.SendBatch(ctx, batch)
		_, lockErr := results.Exec()
		rows, _ := results.Query()
		exhaustedBuckets, queryErr := v5.CollectRows(rows, v5.RowToStructByName[exhaustedBucket])
		if err := errors.Join(lockErr, queryErr, results.Close()); err != nil {
			return nil, nil, err
		}
		for _, exhausted := range exhaustedBuckets {
			exhaustedKeyToRetryDelay[exhausted.Key] = exhausted.RetryTime.Sub(exhausted.Now)
		}

	case len(windowedBuckets) == 0:
		keys, permits := extractPermanentArgs(permanentBuckets)
		batch.Queue(acquirePermanentPermitsQuery, keys, permits)
		results := s.ratelimitPostgresClient.SendBatch(ctx, batch)
		_, lockErr := results.Exec()
		rows, _ := results.Query()
		permanentRows, queryErr := v5.CollectRows(rows, v5.RowToStructByName[permanentBucketRow])
		if err := errors.Join(lockErr, queryErr, results.Close()); err != nil {
			return nil, nil, err
		}
		keyToCount := make(map[string]int64, len(permanentRows))
		for _, row := range permanentRows {
			keyToCount[row.Key] = row.Count
			if row.Exhausted {
				permanentlyExhaustedSet[row.Key] = struct{}{}
			}
		}
		s.memory.setPermanentCounts(keyToCount)

	default:
		windowedKeys, intervals, periods := extractWindowedArgs(windowedBuckets)
		permanentKeys, permits := extractPermanentArgs(permanentBuckets)
		batch.Queue(acquireMixedPermitsQuery, windowedKeys, intervals, periods, permanentKeys, permits)
		results := s.ratelimitPostgresClient.SendBatch(ctx, batch)
		_, lockErr := results.Exec()
		rows, _ := results.Query()
		mixedRows, queryErr := v5.CollectRows(rows, v5.RowToStructByName[mixedPermitRow])
		if err := errors.Join(lockErr, queryErr, results.Close()); err != nil {
			return nil, nil, err
		}
		keyToCount := make(map[string]int64, len(permanentBuckets))
		for _, row := range mixedRows {
			if row.IsPermanent {
				keyToCount[row.Key] = row.Count
				if row.Exhausted {
					permanentlyExhaustedSet[row.Key] = struct{}{}
				}
				continue
			}
			if row.Exhausted && row.RetryTime != nil {
				exhaustedKeyToRetryDelay[row.Key] = row.RetryTime.Sub(row.Now)
			}
		}
		s.memory.setPermanentCounts(keyToCount)
	}

	return exhaustedKeyToRetryDelay, permanentlyExhaustedSet, nil
}

func extractWindowedArgs(buckets []*pb.Bucket) ([]string, []time.Duration, []time.Duration) {
	keys := make([]string, len(buckets))
	intervals := make([]time.Duration, len(buckets))
	periods := make([]time.Duration, len(buckets))
	for i, bucket := range buckets {
		keys[i] = bucket.GetKey()
		periods[i] = bucket.GetLimit().GetPeriod().AsDuration()
		intervals[i] = periods[i] / time.Duration(bucket.GetLimit().GetPermits())
	}
	return keys, intervals, periods
}

func extractPermanentArgs(buckets []*pb.Bucket) ([]string, []int64) {
	keys := make([]string, len(buckets))
	permits := make([]int64, len(buckets))
	for i, bucket := range buckets {
		keys[i] = bucket.GetKey()
		permits[i] = int64(bucket.GetLimit().GetPermits())
	}
	return keys, permits
}

// buildRefusalResponse orders exhausted keys as requested (buckets then concurrency slots) and
// omits retry_delay when a permanent bucket was exhausted.
func buildRefusalResponse(
	request *pb.AcquirePermitsRequest,
	exhaustedKeyToRetryDelay map[string]time.Duration,
	permanentlyExhaustedSet map[string]struct{},
) *pb.AcquirePermitsResponse {
	acquirePermitsResponse := &pb.AcquirePermitsResponse{}
	var retryDelay time.Duration
	for _, bucket := range request.GetBuckets() {
		key := bucket.GetKey()
		if _, ok := permanentlyExhaustedSet[key]; ok {
			acquirePermitsResponse.ExhaustedKeys = append(acquirePermitsResponse.ExhaustedKeys, key)
			acquirePermitsResponse.PermanentlyExhaustedKeys = append(acquirePermitsResponse.PermanentlyExhaustedKeys, key)
			continue
		}
		if delay, ok := exhaustedKeyToRetryDelay[key]; ok {
			acquirePermitsResponse.ExhaustedKeys = append(acquirePermitsResponse.ExhaustedKeys, key)
			retryDelay = max(retryDelay, delay)
		}
	}
	for _, slot := range request.GetConcurrencySlots() {
		key := slot.GetKey()
		if delay, ok := exhaustedKeyToRetryDelay[key]; ok {
			acquirePermitsResponse.ExhaustedKeys = append(acquirePermitsResponse.ExhaustedKeys, key)
			retryDelay = max(retryDelay, delay)
		}
	}
	if len(acquirePermitsResponse.PermanentlyExhaustedKeys) == 0 && retryDelay > 0 {
		acquirePermitsResponse.RetryDelay = durationpb.New(retryDelay)
	}
	return acquirePermitsResponse
}

// ReleasePermits frees in-memory concurrency slots held by a lease.
func (s *Service) ReleasePermits(_ context.Context, request *pb.ReleasePermitsRequest) (*pb.ReleasePermitsResponse, error) {
	s.memory.releaseLease(request.GetLeaseId())
	return &pb.ReleasePermitsResponse{}, nil
}

// RefundPermits decrements permanent bucket counters (floored at zero) and updates the cache.
func (s *Service) RefundPermits(ctx context.Context, request *pb.RefundPermitsRequest) (*pb.RefundPermitsResponse, error) {
	if err := s.refundPermanentKeys(ctx, request.GetKeys()); err != nil {
		return nil, mapPostgresError(err, "refunding permits")
	}
	return &pb.RefundPermitsResponse{}, nil
}

func (s *Service) refundPermanentKeys(ctx context.Context, keys []string) error {
	batch := &v5.Batch{}
	batch.Queue(lockBucketsQuery, bucketLockNamespace, keys)
	batch.Queue(refundPermanentBucketsQuery, keys)
	results := s.ratelimitPostgresClient.SendBatch(ctx, batch)
	_, lockErr := results.Exec()
	rows, _ := results.Query()
	updatedRows, queryErr := v5.CollectRows(rows, v5.RowToStructByName[permanentCountRow])
	if err := errors.Join(lockErr, queryErr, results.Close()); err != nil {
		return err
	}
	keyToCount := make(map[string]int64, len(updatedRows))
	for _, row := range updatedRows {
		keyToCount[row.Key] = row.Count
	}
	s.memory.setPermanentCounts(keyToCount)
	return nil
}

// ResetBuckets clears the named buckets across in-memory state and Postgres.
func (s *Service) ResetBuckets(ctx context.Context, request *pb.ResetBucketsRequest) (*pb.ResetBucketsResponse, error) {
	keys := request.GetKeys()
	batch := &v5.Batch{}
	batch.Queue(lockBucketsQuery, bucketLockNamespace, keys)
	batch.Queue(resetWindowedBucketsQuery, keys)
	batch.Queue(resetPermanentBucketsQuery, keys)
	results := s.ratelimitPostgresClient.SendBatch(ctx, batch)
	_, lockErr := results.Exec()
	_, windowedErr := results.Exec()
	_, permanentErr := results.Exec()
	if err := errors.Join(lockErr, windowedErr, permanentErr, results.Close()); err != nil {
		return nil, mapPostgresError(err, "resetting buckets")
	}
	s.memory.resetKeys(keys)
	return &pb.ResetBucketsResponse{}, nil
}

func (s *Service) preloadPermanentBuckets(ctx context.Context) error {
	rows, err := s.ratelimitPostgresClient.Query(ctx, preloadPermanentBucketsQuery)
	if err != nil {
		return err
	}
	permanentRows, err := v5.CollectRows(rows, v5.RowToStructByName[permanentCountRow])
	if err != nil {
		return err
	}
	keyToCount := make(map[string]int64, len(permanentRows))
	for _, row := range permanentRows {
		keyToCount[row.Key] = row.Count
	}
	s.memory.replaceAllPermanentCounts(keyToCount)
	return nil
}

// purgeBuckets deletes replenished buckets from memory and Postgres, and expired concurrency leases.
func (s *Service) purgeBuckets(ctx context.Context) error {
	s.memory.purgeExpired(time.Now())
	if !s.leader.Load() {
		return nil
	}
	_, err := s.ratelimitPostgresClient.Exec(ctx, purgeBucketsQuery)
	return err
}
