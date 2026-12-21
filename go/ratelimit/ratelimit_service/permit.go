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

// acquirePermitsQuery takes a permit from every bucket or from none, by the generic cell rate
// algorithm, on the database's clock so that replicas need not agree on the time. A bucket is the
// time it is full again: a permit moves it one interval on, and the bucket has one only while that
// stays within a period of now. It returns the buckets that have none, and when each will.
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

// purgeBucketsQuery deletes the buckets that are full again: they count nothing a missing bucket
// would not. One a call or another replica's purge holds is left to the next pass.
const purgeBucketsQuery = `
DELETE FROM ratelimit.bucket
WHERE key IN (SELECT key FROM ratelimit.bucket WHERE replenish_time <= now() FOR UPDATE SKIP LOCKED)`

// exhaustedBucket is a bucket with no permit, and when it has one again by the database's clock.
type exhaustedBucket struct {
	Key       string    `db:"key"`
	RetryTime time.Time `db:"retry_time"`
	Now       time.Time `db:"now"`
}

// AcquirePermits takes a permit from every bucket, or from none.
func (s *Service) AcquirePermits(ctx context.Context, request *pb.AcquirePermitsRequest) (*pb.AcquirePermitsResponse, error) {
	buckets := request.GetBuckets()
	keys := make([]string, len(buckets))
	intervals := make([]time.Duration, len(buckets))
	periods := make([]time.Duration, len(buckets))
	for i, bucket := range buckets {
		keys[i] = bucket.GetKey()
		periods[i] = bucket.GetLimit().GetPeriod().AsDuration()
		intervals[i] = periods[i] / time.Duration(bucket.GetLimit().GetPermits())
	}

	// One round trip: a batch runs in a transaction of its own, which holds the locks to its end.
	batch := &v5.Batch{}
	batch.Queue(lockBucketsQuery, bucketLockNamespace, keys)
	batch.Queue(acquirePermitsQuery, keys, intervals, periods)
	results := s.ratelimitPostgresClient.SendBatch(ctx, batch)
	_, lockErr := results.Exec()
	rows, _ := results.Query()
	exhaustedBuckets, queryErr := v5.CollectRows(rows, v5.RowToStructByName[exhaustedBucket])
	if err := errors.Join(lockErr, queryErr, results.Close()); err != nil {
		return nil, status.Errorf(codes.Internal, "acquiring permits: %v", err).Err()
	}
	if len(exhaustedBuckets) == 0 {
		return &pb.AcquirePermitsResponse{Acquired: true}, nil
	}

	acquirePermitsResponse := &pb.AcquirePermitsResponse{ExhaustedKeys: make([]string, len(exhaustedBuckets))}
	var retryDelay time.Duration
	for i, exhaustedBucket := range exhaustedBuckets {
		acquirePermitsResponse.ExhaustedKeys[i] = exhaustedBucket.Key
		retryDelay = max(retryDelay, exhaustedBucket.RetryTime.Sub(exhaustedBucket.Now))
	}
	acquirePermitsResponse.RetryDelay = durationpb.New(retryDelay)
	return acquirePermitsResponse, nil
}

// purgeBuckets deletes the buckets that are full again.
func (s *Service) purgeBuckets(ctx context.Context) error {
	_, err := s.ratelimitPostgresClient.Exec(ctx, purgeBucketsQuery)
	return err
}
