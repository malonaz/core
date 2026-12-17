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
			ok, _, _ := store.acquire(now, buckets, nil)
			if ok {
				acquired.Add(1)
			}
		})
	}
	waitGroup.Wait()
	require.Equal(t, int32(permits), acquired.Load())

	// Refused calls spent nothing of bucketB.
	for range permits {
		ok, _, _ := store.acquire(now, []*pb.Bucket{bucketB}, nil)
		require.True(t, ok)
	}
	ok, _, _ := store.acquire(now, []*pb.Bucket{bucketB}, nil)
	require.False(t, ok)
}

func TestMemoryStore_ConcurrencyResetAndPurge(t *testing.T) {
	store := newMemoryStore()
	now := time.Now()
	slot := &pb.ConcurrencySlot{
		Key:           "slot-1",
		MaxConcurrent: 1,
		LeaseDuration: durationpb.New(5 * time.Second),
	}
	ok, leaseID, _ := store.acquire(now, nil, []*pb.ConcurrencySlot{slot})
	require.True(t, ok)
	require.NotEmpty(t, leaseID)

	ok, _, exhausted := store.acquire(now.Add(time.Second), nil, []*pb.ConcurrencySlot{slot})
	require.False(t, ok)
	require.Contains(t, exhausted, "slot-1")

	store.purgeExpired(now.Add(6 * time.Second))
	ok, leaseID2, _ := store.acquire(now.Add(6*time.Second), nil, []*pb.ConcurrencySlot{slot})
	require.True(t, ok)
	require.NotEmpty(t, leaseID2)

	store.releaseLease(leaseID2)
	ok, _, _ = store.acquire(now.Add(6*time.Second), nil, []*pb.ConcurrencySlot{slot})
	require.True(t, ok)

	store.resetKeys([]string{"slot-1"})
	ok, _, _ = store.acquire(now.Add(6*time.Second), nil, []*pb.ConcurrencySlot{slot})
	require.True(t, ok)
}
