package ratelimit_service

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	ratelimitpb "github.com/malonaz/core/genproto/ratelimit/v1"
)

func TestMemoryStore_ConcurrentMultiKeyNoDeadlock(t *testing.T) {
	store := newMemoryStore()
	const permits, calls = 10, 200
	bucketA := &pb.Bucket{Key: "alpha", Limit: &ratelimitpb.Limit{Permits: permits, Period: durationpb.New(time.Hour)}}
	bucketB := &pb.Bucket{Key: "beta", Limit: &ratelimitpb.Limit{Permits: 2 * permits, Period: durationpb.New(time.Hour)}}

	var acquired atomic.Int32
	var waitGroup sync.WaitGroup
	now := time.Now()
	for i := range calls {
		waitGroup.Go(func() {
			buckets := []*pb.Bucket{bucketA, bucketB}
			if i%2 == 0 {
				buckets = []*pb.Bucket{bucketB, bucketA}
			}
			ok, _ := store.acquire(now, buckets)
			if ok {
				acquired.Add(1)
			}
		})
	}
	waitGroup.Wait()
	require.Equal(t, int32(permits), acquired.Load())

	// Refused calls spent nothing of bucketB.
	for range permits {
		ok, _ := store.acquire(now, []*pb.Bucket{bucketB})
		require.True(t, ok)
	}
	ok, _ := store.acquire(now, []*pb.Bucket{bucketB})
	require.False(t, ok)
}

func TestMemoryStore_PurgesFullBucketsOnly(t *testing.T) {
	store := newMemoryStore()
	now := time.Now()
	fullBucket := &pb.Bucket{Key: "full", Limit: &ratelimitpb.Limit{Permits: 1, Period: durationpb.New(5 * time.Second)}}
	spentBucket := &pb.Bucket{Key: "spent", Limit: &ratelimitpb.Limit{Permits: 1, Period: durationpb.New(time.Hour)}}
	ok, _ := store.acquire(now, []*pb.Bucket{fullBucket, spentBucket})
	require.True(t, ok)

	store.purgeExpired(now.Add(5 * time.Second))
	require.Equal(t, map[string]time.Time{"spent": now.Add(time.Hour)}, store.keyToReplenishTime)
}
