package ratelimit_service

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
)

// AcquirePermits takes a permit from every bucket and concurrency slot in memory, or from none.
func (s *Service) AcquirePermits(_ context.Context, request *pb.AcquirePermitsRequest) (*pb.AcquirePermitsResponse, error) {
	acquired, leaseID, exhaustedKeyToRetryDelay := s.memory.acquire(time.Now(), request.GetBuckets(), request.GetConcurrencySlots())
	if acquired {
		return &pb.AcquirePermitsResponse{Acquired: true, LeaseId: leaseID}, nil
	}
	return buildRefusalResponse(request, exhaustedKeyToRetryDelay), nil
}

// buildRefusalResponse orders exhausted keys as requested (buckets then concurrency slots).
func buildRefusalResponse(
	request *pb.AcquirePermitsRequest,
	exhaustedKeyToRetryDelay map[string]time.Duration,
) *pb.AcquirePermitsResponse {
	acquirePermitsResponse := &pb.AcquirePermitsResponse{}
	var retryDelay time.Duration
	for _, bucket := range request.GetBuckets() {
		key := bucket.GetKey()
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
	if retryDelay > 0 {
		acquirePermitsResponse.RetryDelay = durationpb.New(retryDelay)
	}
	return acquirePermitsResponse
}

// ReleasePermits frees in-memory concurrency slots held by a lease.
func (s *Service) ReleasePermits(_ context.Context, request *pb.ReleasePermitsRequest) (*pb.ReleasePermitsResponse, error) {
	s.memory.releaseLease(request.GetLeaseId())
	return &pb.ReleasePermitsResponse{}, nil
}

// ResetBuckets clears the named buckets and concurrency slots from memory.
func (s *Service) ResetBuckets(_ context.Context, request *pb.ResetBucketsRequest) (*pb.ResetBucketsResponse, error) {
	s.memory.resetKeys(request.GetKeys())
	return &pb.ResetBucketsResponse{}, nil
}

// purgeBuckets deletes replenished buckets and expired concurrency leases from memory.
func (s *Service) purgeBuckets(_ context.Context) error {
	s.memory.purgeExpired(time.Now())
	return nil
}
