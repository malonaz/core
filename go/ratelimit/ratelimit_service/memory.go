package ratelimit_service

import (
	"hash/fnv"
	"slices"
	"sync"
	"time"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
)

const shardCount = 256

type memoryShard struct {
	mutex              sync.Mutex
	keyToReplenishTime map[string]time.Time
}

// memoryStore holds in-memory windowed GCRA buckets across fixed shards locked in ascending index
// order.
type memoryStore struct {
	shards [shardCount]memoryShard
}

func newMemoryStore() *memoryStore {
	store := &memoryStore{}
	for i := range store.shards {
		store.shards[i] = memoryShard{
			keyToReplenishTime: map[string]time.Time{},
		}
	}
	return store
}

func shardIndex(key string) int {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(key))
	return int(hasher.Sum32() & (shardCount - 1))
}

// lockShards acquires shard locks in ascending order so multi-key operations cannot deadlock.
func (m *memoryStore) lockShards(keys ...string) func() {
	if len(keys) == 0 {
		return func() {}
	}
	indices := make([]int, 0, len(keys))
	for _, key := range keys {
		indices = append(indices, shardIndex(key))
	}
	slices.Sort(indices)
	indices = slices.Compact(indices)
	for _, index := range indices {
		m.shards[index].mutex.Lock()
	}
	return func() {
		for i := len(indices) - 1; i >= 0; i-- {
			m.shards[indices[i]].mutex.Unlock()
		}
	}
}

// acquire atomically takes a permit from every bucket, or from none.
func (m *memoryStore) acquire(now time.Time, buckets []*pb.Bucket) (acquired bool, exhaustedKeyToRetryDelay map[string]time.Duration) {
	keys := make([]string, len(buckets))
	for i, bucket := range buckets {
		keys[i] = bucket.GetKey()
	}
	unlock := m.lockShards(keys...)
	defer unlock()

	exhaustedKeyToRetryDelay = map[string]time.Duration{}
	nextReplenishTimes := make([]time.Time, len(buckets))
	for i, bucket := range buckets {
		period := bucket.GetLimit().GetPeriod().AsDuration()
		interval := period / time.Duration(bucket.GetLimit().GetPermits())
		shard := &m.shards[shardIndex(bucket.GetKey())]
		base := now
		if existing, ok := shard.keyToReplenishTime[bucket.GetKey()]; ok && existing.After(base) {
			base = existing
		}
		replenishTime := base.Add(interval)
		nextReplenishTimes[i] = replenishTime
		if retryTime := replenishTime.Add(-period); retryTime.After(now) {
			exhaustedKeyToRetryDelay[bucket.GetKey()] = retryTime.Sub(now)
		}
	}
	if len(exhaustedKeyToRetryDelay) > 0 {
		return false, exhaustedKeyToRetryDelay
	}
	for i, bucket := range buckets {
		shard := &m.shards[shardIndex(bucket.GetKey())]
		shard.keyToReplenishTime[bucket.GetKey()] = nextReplenishTimes[i]
	}
	return true, nil
}

// clear drops all in-memory state when acquiring or releasing leadership.
func (m *memoryStore) clear() {
	for i := range m.shards {
		m.shards[i].mutex.Lock()
		clear(m.shards[i].keyToReplenishTime)
		m.shards[i].mutex.Unlock()
	}
}

func (m *memoryStore) resetKeys(keys []string) {
	unlock := m.lockShards(keys...)
	defer unlock()
	for _, key := range keys {
		delete(m.shards[shardIndex(key)].keyToReplenishTime, key)
	}
}

// purgeExpired deletes replenished buckets shard by shard.
func (m *memoryStore) purgeExpired(now time.Time) {
	for i := range m.shards {
		shard := &m.shards[i]
		shard.mutex.Lock()
		for key, replenishTime := range shard.keyToReplenishTime {
			if !replenishTime.After(now) {
				delete(shard.keyToReplenishTime, key)
			}
		}
		shard.mutex.Unlock()
	}
}
