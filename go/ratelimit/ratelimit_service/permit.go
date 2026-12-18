package ratelimit_service

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
)

// AcquirePermits takes a permit from every bucket in memory, or from none.
func (s *Service) AcquirePermits(_ context.Context, request *pb.AcquirePermitsRequest) (*pb.AcquirePermitsResponse, error) {
	acquired, exhaustedKeyToRetryDelay := s.memory.acquire(time.Now(), request.GetBuckets())
	if acquired {
		return &pb.AcquirePermitsResponse{Acquired: true}, nil
	}
	acquirePermitsResponse := &pb.AcquirePermitsResponse{}
	var retryDelay time.Duration
	for _, bucket := range request.GetBuckets() {
		key := bucket.GetKey()
		if delay, ok := exhaustedKeyToRetryDelay[key]; ok {
			acquirePermitsResponse.ExhaustedKeys = append(acquirePermitsResponse.ExhaustedKeys, key)
			retryDelay = max(retryDelay, delay)
		}
	}
	if retryDelay > 0 {
		acquirePermitsResponse.RetryDelay = durationpb.New(retryDelay)
	}
	return acquirePermitsResponse, nil
}

// ResetBuckets clears the named buckets from memory.
func (s *Service) ResetBuckets(_ context.Context, request *pb.ResetBucketsRequest) (*pb.ResetBucketsResponse, error) {
	s.memory.resetKeys(request.GetKeys())
	return &pb.ResetBucketsResponse{}, nil
}

// purgeBuckets deletes replenished buckets from memory.
func (s *Service) purgeBuckets(_ context.Context) error {
	s.memory.purgeExpired(time.Now())
	return nil
}
