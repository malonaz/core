package pbreflection

import (
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"google.golang.org/protobuf/types/descriptorpb"
)

var (
	memCache   = make(map[string]*cacheEntry)
	memCacheMu sync.RWMutex
)

type cacheEntry struct {
	schema    *Schema
	expiresAt time.Time
}

type schemaData struct {
	FileDescriptors []*descriptorpb.FileDescriptorProto
	ServiceSet      []string
}

func hashKey(key string) string {
	hash := sha256.Sum256([]byte(key))
	return hex.EncodeToString(hash[:])
}

// WithMemCache reuses the schema resolved under key for ttl.
func WithMemCache(key string, ttl time.Duration) ResolveSchemaOption {
	return func(o *resolveSchemaOptions) {
		o.cacheKey = hashKey(key)
		o.cacheTTL = ttl
	}
}

func loadFromMemCache(opts *resolveSchemaOptions) *Schema {
	memCacheMu.RLock()
	defer memCacheMu.RUnlock()
	if entry, ok := memCache[opts.cacheKey]; ok && time.Now().Before(entry.expiresAt) {
		return entry.schema
	}
	return nil
}

func saveToMemCache(schema *Schema, opts *resolveSchemaOptions) {
	memCacheMu.Lock()
	defer memCacheMu.Unlock()
	memCache[opts.cacheKey] = &cacheEntry{schema: schema, expiresAt: time.Now().Add(opts.cacheTTL)}
}
