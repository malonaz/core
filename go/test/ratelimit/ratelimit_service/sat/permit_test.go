package sat

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestAcquirePermits_RefusesOverTheLimit(t *testing.T) {
	t.Parallel()
	// 3 per hour: a permit every 20 minutes once the bucket is empty.
	bucket := newBucket(newKey(), 3, time.Hour)
	for range 3 {
		acquirePermitsResponse := acquirePermits(t, 0, bucket)
		require.True(t, acquirePermitsResponse.GetAcquired())
		require.Nil(t, acquirePermitsResponse.GetRetryDelay())
		require.Empty(t, acquirePermitsResponse.GetExhaustedKeys())
	}
	acquirePermitsResponse := acquirePermits(t, 0, bucket)
	require.False(t, acquirePermitsResponse.GetAcquired())
	require.Equal(t, []string{bucket.GetKey()}, acquirePermitsResponse.GetExhaustedKeys())
	retryDelay := acquirePermitsResponse.GetRetryDelay().AsDuration()
	require.Greater(t, retryDelay, 19*time.Minute)
	require.LessOrEqual(t, retryDelay, 20*time.Minute)

	// A refusal takes nothing: the delay only runs down.
	acquirePermitsResponse = acquirePermits(t, 0, bucket)
	require.False(t, acquirePermitsResponse.GetAcquired())
	require.LessOrEqual(t, acquirePermitsResponse.GetRetryDelay().AsDuration(), retryDelay)
}

func TestAcquirePermits_KeysCountApart(t *testing.T) {
	t.Parallel()
	bucket := newBucket(newKey(), 1, time.Hour)
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.False(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.True(t, acquirePermits(t, 0, newBucket(newKey(), 1, time.Hour)).GetAcquired())
}

func TestAcquirePermits_RegainsPermits(t *testing.T) {
	t.Parallel()
	// 2 per 2 seconds: an empty bucket regains one permit every second.
	bucket := newBucket(newKey(), 2, 2*time.Second)
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	acquirePermitsResponse := acquirePermits(t, 0, bucket)
	require.False(t, acquirePermitsResponse.GetAcquired())

	time.Sleep(acquirePermitsResponse.GetRetryDelay().AsDuration())
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired(), "the delay a refusal names is enough")
	require.False(t, acquirePermits(t, 0, bucket).GetAcquired(), "one interval regains one permit")
}

func TestAcquirePermits_EveryBucketOrNone(t *testing.T) {
	t.Parallel()
	// A call held to 1 per minute and 3 per day.
	minuteBucket, dayBucket := newBucket(newKey(), 1, time.Minute), newBucket(newKey(), 3, 24*time.Hour)
	require.True(t, acquirePermits(t, 0, minuteBucket, dayBucket).GetAcquired())

	for range 5 {
		acquirePermitsResponse := acquirePermits(t, 0, minuteBucket, dayBucket)
		require.False(t, acquirePermitsResponse.GetAcquired())
		require.Equal(t, []string{minuteBucket.GetKey()}, acquirePermitsResponse.GetExhaustedKeys())
		require.LessOrEqual(t, acquirePermitsResponse.GetRetryDelay().AsDuration(), time.Minute)
	}
	// The calls the minute refused spent nothing of the day: it has its other two permits.
	require.True(t, acquirePermits(t, 0, dayBucket).GetAcquired())
	require.True(t, acquirePermits(t, 0, dayBucket).GetAcquired())
	require.False(t, acquirePermits(t, 0, dayBucket).GetAcquired())
}

func TestAcquirePermits_NamesEveryExhaustedBucket(t *testing.T) {
	t.Parallel()
	hourBucket, dayBucket, openBucket := newBucket(newKey(), 1, time.Hour), newBucket(newKey(), 1, 24*time.Hour), newBucket(newKey(), 100, time.Hour)
	require.True(t, acquirePermits(t, 0, hourBucket, dayBucket, openBucket).GetAcquired())

	// In the request's order, with the delay of the bucket that takes longest.
	acquirePermitsResponse := acquirePermits(t, 0, dayBucket, openBucket, hourBucket)
	require.False(t, acquirePermitsResponse.GetAcquired())
	require.Equal(t, []string{dayBucket.GetKey(), hourBucket.GetKey()}, acquirePermitsResponse.GetExhaustedKeys())
	retryDelay := acquirePermitsResponse.GetRetryDelay().AsDuration()
	require.Greater(t, retryDelay, 23*time.Hour)
	require.LessOrEqual(t, retryDelay, 24*time.Hour)
}

func TestAcquirePermits_ReplicasShareBuckets(t *testing.T) {
	t.Parallel()
	bucket := newPersistentBucket(newKey(), 4, time.Hour)
	for i := range 4 {
		require.True(t, acquirePermits(t, i%len(rateLimitServiceClients), bucket).GetAcquired())
	}
	for replica := range rateLimitServiceClients {
		require.False(t, acquirePermits(t, replica, bucket).GetAcquired())
	}
}

func TestAcquirePermits_ConcurrentCallsNeverExceedTheLimit(t *testing.T) {
	t.Parallel()
	// Calls over both replicas naming the same two persistent buckets in either order: the tighter
	// one grants exactly its permits, and no two calls deadlock.
	const permits, calls = 10, 100
	tightBucket, looseBucket := newPersistentBucket(newKey(), permits, time.Hour), newPersistentBucket(newKey(), 2*permits, time.Hour)
	var acquiredCount atomic.Int32
	var waitGroup sync.WaitGroup
	for i := range calls {
		waitGroup.Go(func() {
			buckets := []*pb.Bucket{tightBucket, looseBucket}
			if i%2 == 0 {
				buckets = []*pb.Bucket{looseBucket, tightBucket}
			}
			if acquirePermits(t, i%len(rateLimitServiceClients), buckets...).GetAcquired() {
				acquiredCount.Add(1)
			}
		})
	}
	waitGroup.Wait()
	require.Equal(t, int32(permits), acquiredCount.Load())
	// The refused calls spent nothing of the looser bucket: it has its other permits.
	for range permits {
		require.True(t, acquirePermits(t, 0, looseBucket).GetAcquired())
	}
	require.False(t, acquirePermits(t, 0, looseBucket).GetAcquired())
}

func TestAcquirePermits_InMemoryWritesNoDBRow(t *testing.T) {
	t.Parallel()
	bucket := newBucket(newKey(), 2, time.Hour)
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.False(t, acquirePermits(t, 0, bucket).GetAcquired())

	postgresClient, err := satEnvironment.GetPostgresClient(ctx, "ratelimit")
	require.NoError(t, err)
	var exists bool
	require.NoError(t, postgresClient.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM ratelimit.bucket WHERE key = $1)", bucket.GetKey()).Scan(&exists))
	require.False(t, exists)
}

func TestAcquirePermits_PurgesFullBuckets(t *testing.T) {
	t.Parallel()
	// The persistent bucket is full again a second after its one permit is taken.
	bucket := newPersistentBucket(newKey(), 1, time.Second)
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())

	postgresClient, err := satEnvironment.GetPostgresClient(ctx, "ratelimit")
	require.NoError(t, err)
	hasBucket := func() bool {
		var exists bool
		require.NoError(t, postgresClient.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM ratelimit.bucket WHERE key = $1)", bucket.GetKey()).Scan(&exists))
		return exists
	}
	require.True(t, hasBucket())
	require.Eventually(t, func() bool { return !hasBucket() }, waitTimeout, purgeInterval)
}

func TestAcquirePermits_PermanentRefundAndReset(t *testing.T) {
	t.Parallel()
	key := newKey()
	bucket := newPermanentBucket(key, 2)
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())

	// Third attempt is permanently exhausted with no retry delay.
	refused := acquirePermits(t, 0, bucket)
	require.False(t, refused.GetAcquired())
	require.Equal(t, []string{key}, refused.GetExhaustedKeys())
	require.Equal(t, []string{key}, refused.GetPermanentlyExhaustedKeys())
	require.Nil(t, refused.GetRetryDelay())

	// Refunding frees one permit.
	refundPermitsRequest := &pb.RefundPermitsRequest{Keys: []string{key}}
	_, err := rateLimitServiceClients[0].RefundPermits(withAPIKey(apiKeySAT), refundPermitsRequest)
	require.NoError(t, err)
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.False(t, acquirePermits(t, 0, bucket).GetAcquired())

	// Resetting clears the counter completely.
	resetBucketsRequest := &pb.ResetBucketsRequest{Keys: []string{key}}
	_, err = rateLimitServiceClients[0].ResetBuckets(withAPIKey(apiKeySAT), resetBucketsRequest)
	require.NoError(t, err)
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.True(t, acquirePermits(t, 0, bucket).GetAcquired())
	require.False(t, acquirePermits(t, 0, bucket).GetAcquired())
}

func TestAcquirePermits_MixedPersistentAndPermanentAllOrNothing(t *testing.T) {
	t.Parallel()
	windowedBucket := newPersistentBucket(newKey(), 1, time.Hour)
	permanentBucket := newPermanentBucket(newKey(), 2)
	require.True(t, acquirePermits(t, 0, windowedBucket, permanentBucket).GetAcquired())

	// Second call is blocked by windowedBucket and must spend nothing of permanentBucket.
	refused := acquirePermits(t, 0, windowedBucket, permanentBucket)
	require.False(t, refused.GetAcquired())
	require.Equal(t, []string{windowedBucket.GetKey()}, refused.GetExhaustedKeys())
	require.Empty(t, refused.GetPermanentlyExhaustedKeys())

	// permanentBucket still has its second permit.
	require.True(t, acquirePermits(t, 0, permanentBucket).GetAcquired())
	require.False(t, acquirePermits(t, 0, permanentBucket).GetAcquired())
}

func TestAcquirePermits_ConcurrencySlotsAndRelease(t *testing.T) {
	t.Parallel()
	slotKey := newKey()
	slot := &pb.ConcurrencySlot{
		Key:           slotKey,
		MaxConcurrent: 2,
		LeaseDuration: durationpb.New(2 * time.Second),
	}
	acquire := func() *pb.AcquirePermitsResponse {
		acquirePermitsRequest := &pb.AcquirePermitsRequest{ConcurrencySlots: []*pb.ConcurrencySlot{slot}}
		acquirePermitsResponse, err := rateLimitServiceClients[0].AcquirePermits(withAPIKey(apiKeySAT), acquirePermitsRequest)
		require.NoError(t, err)
		return acquirePermitsResponse
	}

	first := acquire()
	require.True(t, first.GetAcquired())
	require.NotEmpty(t, first.GetLeaseId())
	second := acquire()
	require.True(t, second.GetAcquired())
	require.NotEmpty(t, second.GetLeaseId())

	third := acquire()
	require.False(t, third.GetAcquired())
	require.Equal(t, []string{slotKey}, third.GetExhaustedKeys())

	// Releasing first lease frees a slot immediately.
	releasePermitsRequest := &pb.ReleasePermitsRequest{LeaseId: first.GetLeaseId()}
	_, err := rateLimitServiceClients[0].ReleasePermits(withAPIKey(apiKeySAT), releasePermitsRequest)
	require.NoError(t, err)
	fourth := acquire()
	require.True(t, fourth.GetAcquired())

	// Releasing twice is idempotent.
	_, err = rateLimitServiceClients[0].ReleasePermits(withAPIKey(apiKeySAT), releasePermitsRequest)
	require.NoError(t, err)

	// Letting both remaining leases expire frees slots automatically.
	time.Sleep(2200 * time.Millisecond)
	fifth := acquire()
	require.True(t, fifth.GetAcquired())
}

func TestAcquirePermits_Validation(t *testing.T) {
	t.Parallel()
	key := newKey()
	var elevenBuckets []*pb.Bucket
	for i := range 11 {
		elevenBuckets = append(elevenBuckets, newBucket(fmt.Sprintf("%s-%d", key, i), 1, time.Hour))
	}
	for name, buckets := range map[string][]*pb.Bucket{
		"no buckets":         nil,
		"over 10 buckets":    elevenBuckets,
		"a key twice":        {newBucket(key, 1, time.Minute), newBucket(key, 10, time.Hour)},
		"no key":             {newBucket("", 1, time.Hour)},
		"key over 256 bytes": {newBucket(string(make([]byte, 257)), 1, time.Hour)},
		"no limit":           {{Key: key}},
		"no permits":         {newBucket(key, 0, time.Hour)},
		"permits over 1e6":   {newBucket(key, 1_000_001, time.Hour)},
		"period under 1s":    {newBucket(key, 1, 999*time.Millisecond)},
	} {
		t.Run(name, func(t *testing.T) {
			acquirePermitsRequest := &pb.AcquirePermitsRequest{Buckets: buckets}
			_, err := rateLimitServiceClients[0].AcquirePermits(withAPIKey(apiKeySAT), acquirePermitsRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}
}
