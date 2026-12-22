package ratelimit_service

import (
	"sync"
	"time"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
)

// memoryStore holds in-memory windowed GCRA buckets guarded by a single mutex.
type memoryStore struct {
	mutex              sync.Mutex
	keyToReplenishTime map[string]time.Time
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		keyToReplenishTime: map[string]time.Time{},
	}
}

// acquire atomically takes a permit from every bucket, or from none.
func (m *memoryStore) acquire(now time.Time, buckets []*pb.Bucket) (bool, map[string]time.Duration) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	var exhaustedKeyToRetryDelay map[string]time.Duration
	nextReplenishTimes := make([]time.Time, len(buckets))
	for i, bucket := range buckets {
		period := bucket.GetLimit().GetPeriod().AsDuration()
		interval := period / time.Duration(bucket.GetLimit().GetPermits())
		base := now
		if existing, ok := m.keyToReplenishTime[bucket.GetKey()]; ok && existing.After(base) {
			base = existing
		}
		replenishTime := base.Add(interval)
		nextReplenishTimes[i] = replenishTime
		if retryTime := replenishTime.Add(-period); retryTime.After(now) {
			if exhaustedKeyToRetryDelay == nil {
				exhaustedKeyToRetryDelay = map[string]time.Duration{}
			}
			exhaustedKeyToRetryDelay[bucket.GetKey()] = retryTime.Sub(now)
		}
	}
	if len(exhaustedKeyToRetryDelay) > 0 {
		return false, exhaustedKeyToRetryDelay
	}
	for i, bucket := range buckets {
		m.keyToReplenishTime[bucket.GetKey()] = nextReplenishTimes[i]
	}
	return true, nil
}

// purgeExpired deletes buckets that are full again.
func (m *memoryStore) purgeExpired(now time.Time) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	for key, replenishTime := range m.keyToReplenishTime {
		if !replenishTime.After(now) {
			delete(m.keyToReplenishTime, key)
		}
	}
}
