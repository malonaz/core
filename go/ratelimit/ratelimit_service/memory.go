package ratelimit_service

import (
	"hash/fnv"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/malonaz/core/genproto/ratelimit/ratelimit_service/v1"
	"github.com/malonaz/core/go/uuid"
)

const shardCount = 256

type memoryShard struct {
	mutex               sync.Mutex
	keyToReplenishTime  map[string]time.Time
	keyToConcurrency    map[string]map[string]time.Time
	keyToPermanentCount map[string]int64
}

type leaseEntry struct {
	keys         []string
	maxExpiresAt time.Time
}

// memoryStore holds in-memory windowed GCRA buckets, concurrency leases, and the write-through
// cache of permanent bucket counts across fixed shards locked in ascending index order.
type memoryStore struct {
	shards        [shardCount]memoryShard
	leasePrefix   string
	leaseSequence atomic.Uint64

	leaseMutex     sync.Mutex
	leaseIDToEntry map[string]leaseEntry
}

func newMemoryStore() *memoryStore {
	store := &memoryStore{
		leasePrefix:    uuid.MustNewV7().String() + "-",
		leaseIDToEntry: map[string]leaseEntry{},
	}
	for i := range store.shards {
		store.shards[i] = memoryShard{
			keyToReplenishTime:  map[string]time.Time{},
			keyToConcurrency:    map[string]map[string]time.Time{},
			keyToPermanentCount: map[string]int64{},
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

func (m *memoryStore) nextLeaseID() string {
	return m.leasePrefix + strconv.FormatUint(m.leaseSequence.Add(1), 36)
}

type memoryCheckResult struct {
	exhaustedKeyToRetryDelay map[string]time.Duration
	permanentlyExhaustedSet  map[string]struct{}
}

func (r *memoryCheckResult) hasExhausted() bool {
	return len(r.exhaustedKeyToRetryDelay) > 0 || len(r.permanentlyExhaustedSet) > 0
}

// checkReadOnly inspects in-memory windowed buckets, concurrency slots, and cached permanent counts
// without mutating any bucket. Used before touching Postgres so exhausted callers pay zero DB cost.
func (m *memoryStore) checkReadOnly(
	now time.Time,
	windowedBuckets []*pb.Bucket,
	permanentBuckets []*pb.Bucket,
	concurrencySlots []*pb.ConcurrencySlot,
) memoryCheckResult {
	keys := make([]string, 0, len(windowedBuckets)+len(permanentBuckets)+len(concurrencySlots))
	for _, bucket := range windowedBuckets {
		keys = append(keys, bucket.GetKey())
	}
	for _, bucket := range permanentBuckets {
		keys = append(keys, bucket.GetKey())
	}
	for _, slot := range concurrencySlots {
		keys = append(keys, slot.GetKey())
	}
	unlock := m.lockShards(keys...)
	defer unlock()

	result := memoryCheckResult{
		exhaustedKeyToRetryDelay: map[string]time.Duration{},
		permanentlyExhaustedSet:  map[string]struct{}{},
	}
	for _, bucket := range windowedBuckets {
		if retryDelay, exhausted := m.checkWindowedLocked(now, bucket); exhausted {
			result.exhaustedKeyToRetryDelay[bucket.GetKey()] = retryDelay
		}
	}
	for _, bucket := range permanentBuckets {
		shard := &m.shards[shardIndex(bucket.GetKey())]
		if count, ok := shard.keyToPermanentCount[bucket.GetKey()]; ok && count >= int64(bucket.GetLimit().GetPermits()) {
			result.permanentlyExhaustedSet[bucket.GetKey()] = struct{}{}
		}
	}
	for _, slot := range concurrencySlots {
		if retryDelay, exhausted := m.checkConcurrencyLocked(now, slot); exhausted {
			result.exhaustedKeyToRetryDelay[slot.GetKey()] = retryDelay
		}
	}
	return result
}

// acquireWindowedAndConcurrency atomically acquires all in-memory windowed buckets and concurrency
// slots, or none.
func (m *memoryStore) acquireWindowedAndConcurrency(
	now time.Time,
	windowedBuckets []*pb.Bucket,
	concurrencySlots []*pb.ConcurrencySlot,
) (acquired bool, leaseID string, exhaustedKeyToRetryDelay map[string]time.Duration) {
	keys := make([]string, 0, len(windowedBuckets)+len(concurrencySlots))
	for _, bucket := range windowedBuckets {
		keys = append(keys, bucket.GetKey())
	}
	for _, slot := range concurrencySlots {
		keys = append(keys, slot.GetKey())
	}
	unlock := m.lockShards(keys...)
	defer unlock()

	exhaustedKeyToRetryDelay = map[string]time.Duration{}
	nextReplenishTimes := make([]time.Time, len(windowedBuckets))
	for i, bucket := range windowedBuckets {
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
	for _, slot := range concurrencySlots {
		if retryDelay, exhausted := m.checkConcurrencyLocked(now, slot); exhausted {
			exhaustedKeyToRetryDelay[slot.GetKey()] = retryDelay
		}
	}
	if len(exhaustedKeyToRetryDelay) > 0 {
		return false, "", exhaustedKeyToRetryDelay
	}

	for i, bucket := range windowedBuckets {
		shard := &m.shards[shardIndex(bucket.GetKey())]
		shard.keyToReplenishTime[bucket.GetKey()] = nextReplenishTimes[i]
	}
	if len(concurrencySlots) > 0 {
		leaseID = m.nextLeaseID()
		slotKeys := make([]string, len(concurrencySlots))
		var maxExpiresAt time.Time
		for i, slot := range concurrencySlots {
			key := slot.GetKey()
			slotKeys[i] = key
			shard := &m.shards[shardIndex(key)]
			leases := shard.keyToConcurrency[key]
			if leases == nil {
				leases = map[string]time.Time{}
				shard.keyToConcurrency[key] = leases
			}
			expiresAt := now.Add(slot.GetLeaseDuration().AsDuration())
			if expiresAt.After(maxExpiresAt) {
				maxExpiresAt = expiresAt
			}
			leases[leaseID] = expiresAt
		}
		m.leaseMutex.Lock()
		m.leaseIDToEntry[leaseID] = leaseEntry{keys: slotKeys, maxExpiresAt: maxExpiresAt}
		m.leaseMutex.Unlock()
	}
	return true, leaseID, nil
}

func (m *memoryStore) checkWindowedLocked(now time.Time, bucket *pb.Bucket) (time.Duration, bool) {
	period := bucket.GetLimit().GetPeriod().AsDuration()
	interval := period / time.Duration(bucket.GetLimit().GetPermits())
	shard := &m.shards[shardIndex(bucket.GetKey())]
	base := now
	if existing, ok := shard.keyToReplenishTime[bucket.GetKey()]; ok && existing.After(base) {
		base = existing
	}
	retryTime := base.Add(interval).Add(-period)
	if retryTime.After(now) {
		return retryTime.Sub(now), true
	}
	return 0, false
}

func (m *memoryStore) checkConcurrencyLocked(now time.Time, slot *pb.ConcurrencySlot) (time.Duration, bool) {
	key := slot.GetKey()
	shard := &m.shards[shardIndex(key)]
	leases := shard.keyToConcurrency[key]
	if len(leases) == 0 {
		return 0, false
	}
	var earliestExpiry time.Time
	for leaseID, expiresAt := range leases {
		if !expiresAt.After(now) {
			delete(leases, leaseID)
			continue
		}
		if earliestExpiry.IsZero() || expiresAt.Before(earliestExpiry) {
			earliestExpiry = expiresAt
		}
	}
	if len(leases) == 0 {
		delete(shard.keyToConcurrency, key)
		return 0, false
	}
	if len(leases) >= int(slot.GetMaxConcurrent()) {
		return max(earliestExpiry.Sub(now), 100*time.Millisecond), true
	}
	return 0, false
}

// releaseLease frees concurrency slots held by leaseID. Idempotent for unknown or expired leases.
func (m *memoryStore) releaseLease(leaseID string) {
	m.leaseMutex.Lock()
	entry, ok := m.leaseIDToEntry[leaseID]
	if ok {
		delete(m.leaseIDToEntry, leaseID)
	}
	m.leaseMutex.Unlock()
	if !ok {
		return
	}
	unlock := m.lockShards(entry.keys...)
	defer unlock()
	for _, key := range entry.keys {
		shard := &m.shards[shardIndex(key)]
		if leases := shard.keyToConcurrency[key]; leases != nil {
			delete(leases, leaseID)
			if len(leases) == 0 {
				delete(shard.keyToConcurrency, key)
			}
		}
	}
}

func (m *memoryStore) setPermanentCounts(keyToCount map[string]int64) {
	if len(keyToCount) == 0 {
		return
	}
	keys := make([]string, 0, len(keyToCount))
	for key := range keyToCount {
		keys = append(keys, key)
	}
	unlock := m.lockShards(keys...)
	defer unlock()
	for key, count := range keyToCount {
		m.shards[shardIndex(key)].keyToPermanentCount[key] = count
	}
}

// replaceAllPermanentCounts replaces the permanent cache wholesale on leadership acquisition.
func (m *memoryStore) replaceAllPermanentCounts(keyToCount map[string]int64) {
	for i := range m.shards {
		m.shards[i].mutex.Lock()
		clear(m.shards[i].keyToPermanentCount)
		m.shards[i].mutex.Unlock()
	}
	m.setPermanentCounts(keyToCount)
}

// clearVolatileState drops windowed and concurrency state when taking or losing leadership.
func (m *memoryStore) clearVolatileState() {
	for i := range m.shards {
		m.shards[i].mutex.Lock()
		clear(m.shards[i].keyToReplenishTime)
		clear(m.shards[i].keyToConcurrency)
		m.shards[i].mutex.Unlock()
	}
	m.leaseMutex.Lock()
	clear(m.leaseIDToEntry)
	m.leaseMutex.Unlock()
}

func (m *memoryStore) resetKeys(keys []string) {
	unlock := m.lockShards(keys...)
	defer unlock()
	for _, key := range keys {
		shard := &m.shards[shardIndex(key)]
		delete(shard.keyToReplenishTime, key)
		delete(shard.keyToConcurrency, key)
		delete(shard.keyToPermanentCount, key)
	}
}

// purgeExpired deletes replenished windowed buckets and expired concurrency leases shard by shard.
func (m *memoryStore) purgeExpired(now time.Time) {
	for i := range m.shards {
		shard := &m.shards[i]
		shard.mutex.Lock()
		for key, replenishTime := range shard.keyToReplenishTime {
			if !replenishTime.After(now) {
				delete(shard.keyToReplenishTime, key)
			}
		}
		for key, leases := range shard.keyToConcurrency {
			for leaseID, expiresAt := range leases {
				if !expiresAt.After(now) {
					delete(leases, leaseID)
				}
			}
			if len(leases) == 0 {
				delete(shard.keyToConcurrency, key)
			}
		}
		shard.mutex.Unlock()
	}
	m.leaseMutex.Lock()
	for leaseID, entry := range m.leaseIDToEntry {
		if !entry.maxExpiresAt.After(now) {
			delete(m.leaseIDToEntry, leaseID)
		}
	}
	m.leaseMutex.Unlock()
}
