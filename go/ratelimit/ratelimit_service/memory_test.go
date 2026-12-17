package ratelimit_service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	ratelimitpb "github.com/malonaz/core/genproto/ratelimit/v1"
	"github.com/malonaz/core/go/grpc/status"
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
			ok, _, _ := store.acquireWindowedAndConcurrency(now, buckets, nil)
			if ok {
				acquired.Add(1)
			}
		})
	}
	waitGroup.Wait()
	require.Equal(t, int32(permits), acquired.Load())

	// Refused calls spent nothing of bucketB.
	for range permits {
		ok, _, _ := store.acquireWindowedAndConcurrency(now, []*pb.Bucket{bucketB}, nil)
		require.True(t, ok)
	}
	ok, _, _ := store.acquireWindowedAndConcurrency(now, []*pb.Bucket{bucketB}, nil)
	require.False(t, ok)
}

func TestMemoryStore_ConcurrencyAndPurge(t *testing.T) {
	store := newMemoryStore()
	now := time.Now()
	slot := &pb.ConcurrencySlot{
		Key:           "slot-1",
		MaxConcurrent: 1,
		LeaseDuration: durationpb.New(5 * time.Second),
	}
	ok, leaseID, _ := store.acquireWindowedAndConcurrency(now, nil, []*pb.ConcurrencySlot{slot})
	require.True(t, ok)
	require.NotEmpty(t, leaseID)

	ok, _, exhausted := store.acquireWindowedAndConcurrency(now.Add(time.Second), nil, []*pb.ConcurrencySlot{slot})
	require.False(t, ok)
	require.Contains(t, exhausted, "slot-1")

	store.purgeExpired(now.Add(6 * time.Second))
	ok, leaseID2, _ := store.acquireWindowedAndConcurrency(now.Add(6*time.Second), nil, []*pb.ConcurrencySlot{slot})
	require.True(t, ok)
	require.NotEmpty(t, leaseID2)

	store.releaseLease(leaseID2)
	ok, _, _ = store.acquireWindowedAndConcurrency(now.Add(6*time.Second), nil, []*pb.ConcurrencySlot{slot})
	require.True(t, ok)
}

func TestMemoryStore_PermanentCacheFastReject(t *testing.T) {
	store := newMemoryStore()
	store.setPermanentCounts(map[string]int64{"quotes/org-1": 5})

	bucket := &pb.Bucket{Key: "quotes/org-1", Limit: &ratelimitpb.Limit{Permits: 5}}
	check := store.checkReadOnly(time.Now(), nil, []*pb.Bucket{bucket}, nil)
	require.True(t, check.hasExhausted())
	require.Contains(t, check.permanentlyExhaustedSet, "quotes/org-1")

	// Raising limit above cached count lets request proceed to Postgres.
	raisedBucket := &pb.Bucket{Key: "quotes/org-1", Limit: &ratelimitpb.Limit{Permits: 10}}
	check = store.checkReadOnly(time.Now(), nil, []*pb.Bucket{raisedBucket}, nil)
	require.False(t, check.hasExhausted())

	store.resetKeys([]string{"quotes/org-1"})
	check = store.checkReadOnly(time.Now(), nil, []*pb.Bucket{bucket}, nil)
	require.False(t, check.hasExhausted())
}

func TestMapPostgresError(t *testing.T) {
	require.True(t, status.HasCode(mapPostgresError(context.DeadlineExceeded, "acquiring permits"), codes.DeadlineExceeded))
	require.True(t, status.HasCode(mapPostgresError(context.Canceled, "acquiring permits"), codes.Canceled))
	require.True(t, status.HasCode(mapPostgresError(errors.New("connection refused"), "acquiring permits"), codes.Internal))
}
