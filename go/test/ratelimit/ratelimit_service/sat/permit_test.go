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
	ratelimitpb "github.com/malonaz/core/genproto/ratelimit/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func TestAcquirePermits_RefusesOverTheLimit(t *testing.T) {
	t.Parallel()
	// 3 per hour: a permit every 20 minutes once the bucket is empty.
	bucket := newBucket(newKey(), 3, time.Hour)
	for range 3 {
		acquirePermitsResponse := acquirePermits(t, bucket)
		require.True(t, acquirePermitsResponse.GetAcquired())
		require.Nil(t, acquirePermitsResponse.GetRetryDelay())
		require.Empty(t, acquirePermitsResponse.GetExhaustedKeys())
	}
	acquirePermitsResponse := acquirePermits(t, bucket)
	require.False(t, acquirePermitsResponse.GetAcquired())
	require.Equal(t, []string{bucket.GetKey()}, acquirePermitsResponse.GetExhaustedKeys())
	retryDelay := acquirePermitsResponse.GetRetryDelay().AsDuration()
	require.Greater(t, retryDelay, 19*time.Minute)
	require.LessOrEqual(t, retryDelay, 20*time.Minute)

	// A refusal takes nothing: the delay only runs down.
	acquirePermitsResponse = acquirePermits(t, bucket)
	require.False(t, acquirePermitsResponse.GetAcquired())
	require.LessOrEqual(t, acquirePermitsResponse.GetRetryDelay().AsDuration(), retryDelay)
}

func TestAcquirePermits_KeysCountApart(t *testing.T) {
	t.Parallel()
	bucket := newBucket(newKey(), 1, time.Hour)
	require.True(t, acquirePermits(t, bucket).GetAcquired())
	require.False(t, acquirePermits(t, bucket).GetAcquired())
	require.True(t, acquirePermits(t, newBucket(newKey(), 1, time.Hour)).GetAcquired())
}

func TestAcquirePermits_RegainsPermits(t *testing.T) {
	t.Parallel()
	// 2 per 2 seconds: an empty bucket regains one permit every second.
	bucket := newBucket(newKey(), 2, 2*time.Second)
	require.True(t, acquirePermits(t, bucket).GetAcquired())
	require.True(t, acquirePermits(t, bucket).GetAcquired())
	acquirePermitsResponse := acquirePermits(t, bucket)
	require.False(t, acquirePermitsResponse.GetAcquired())

	time.Sleep(acquirePermitsResponse.GetRetryDelay().AsDuration())
	require.True(t, acquirePermits(t, bucket).GetAcquired(), "the delay a refusal names is enough")
	require.False(t, acquirePermits(t, bucket).GetAcquired(), "one interval regains one permit")
}

func TestAcquirePermits_EveryBucketOrNone(t *testing.T) {
	t.Parallel()
	// A call held to 1 per minute and 3 per day.
	minuteBucket, dayBucket := newBucket(newKey(), 1, time.Minute), newBucket(newKey(), 3, 24*time.Hour)
	require.True(t, acquirePermits(t, minuteBucket, dayBucket).GetAcquired())

	for range 5 {
		acquirePermitsResponse := acquirePermits(t, minuteBucket, dayBucket)
		require.False(t, acquirePermitsResponse.GetAcquired())
		require.Equal(t, []string{minuteBucket.GetKey()}, acquirePermitsResponse.GetExhaustedKeys())
		require.LessOrEqual(t, acquirePermitsResponse.GetRetryDelay().AsDuration(), time.Minute)
	}
	// The calls the minute refused spent nothing of the day: it has its other two permits.
	require.True(t, acquirePermits(t, dayBucket).GetAcquired())
	require.True(t, acquirePermits(t, dayBucket).GetAcquired())
	require.False(t, acquirePermits(t, dayBucket).GetAcquired())
}

func TestAcquirePermits_NamesEveryExhaustedBucket(t *testing.T) {
	t.Parallel()
	hourBucket, dayBucket, openBucket := newBucket(newKey(), 1, time.Hour), newBucket(newKey(), 1, 24*time.Hour), newBucket(newKey(), 100, time.Hour)
	require.True(t, acquirePermits(t, hourBucket, dayBucket, openBucket).GetAcquired())

	// In the request's order, with the delay of the bucket that takes longest.
	acquirePermitsResponse := acquirePermits(t, dayBucket, openBucket, hourBucket)
	require.False(t, acquirePermitsResponse.GetAcquired())
	require.Equal(t, []string{dayBucket.GetKey(), hourBucket.GetKey()}, acquirePermitsResponse.GetExhaustedKeys())
	retryDelay := acquirePermitsResponse.GetRetryDelay().AsDuration()
	require.Greater(t, retryDelay, 23*time.Hour)
	require.LessOrEqual(t, retryDelay, 24*time.Hour)
}

func TestAcquirePermits_ConcurrentCallsNeverExceedTheLimit(t *testing.T) {
	t.Parallel()
	const permits, calls = 10, 100
	tightBucket, looseBucket := newBucket(newKey(), permits, time.Hour), newBucket(newKey(), 2*permits, time.Hour)
	var acquiredCount atomic.Int32
	var waitGroup sync.WaitGroup
	for i := range calls {
		waitGroup.Go(func() {
			buckets := []*pb.Bucket{tightBucket, looseBucket}
			if i%2 == 0 {
				buckets = []*pb.Bucket{looseBucket, tightBucket}
			}
			if acquirePermits(t, buckets...).GetAcquired() {
				acquiredCount.Add(1)
			}
		})
	}
	waitGroup.Wait()
	require.Equal(t, int32(permits), acquiredCount.Load())
	// The refused calls spent nothing of the looser bucket: it has its other permits.
	for range permits {
		require.True(t, acquirePermits(t, looseBucket).GetAcquired())
	}
	require.False(t, acquirePermits(t, looseBucket).GetAcquired())
}

func TestAcquirePermits_ResetBuckets(t *testing.T) {
	t.Parallel()
	key := newKey()
	bucket := newBucket(key, 1, time.Hour)
	require.True(t, acquirePermits(t, bucket).GetAcquired())
	require.False(t, acquirePermits(t, bucket).GetAcquired())

	resetBucketsRequest := &pb.ResetBucketsRequest{Keys: []string{key}}
	_, err := rateLimitServiceClient.ResetBuckets(withAPIKey(apiKeySAT), resetBucketsRequest)
	require.NoError(t, err)
	require.True(t, acquirePermits(t, bucket).GetAcquired())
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
		acquirePermitsResponse, err := rateLimitServiceClient.AcquirePermits(withAPIKey(apiKeySAT), acquirePermitsRequest)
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
	_, err := rateLimitServiceClient.ReleasePermits(withAPIKey(apiKeySAT), releasePermitsRequest)
	require.NoError(t, err)
	fourth := acquire()
	require.True(t, fourth.GetAcquired())

	// Releasing twice is idempotent.
	_, err = rateLimitServiceClient.ReleasePermits(withAPIKey(apiKeySAT), releasePermitsRequest)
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
		"no period":          {{Key: key, Limit: &ratelimitpb.Limit{Permits: 1}}},
		"period under 1s":    {newBucket(key, 1, 999*time.Millisecond)},
	} {
		t.Run(name, func(t *testing.T) {
			acquirePermitsRequest := &pb.AcquirePermitsRequest{Buckets: buckets}
			_, err := rateLimitServiceClient.AcquirePermits(withAPIKey(apiKeySAT), acquirePermitsRequest)
			grpcrequire.Error(t, codes.InvalidArgument, err)
		})
	}
}
