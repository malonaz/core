// Package ratelimit_service holds the in-memory windowed GCRA buckets rate limits are counted in.
package ratelimit_service

import (
	"context"
	"fmt"
	"time"

	"github.com/malonaz/core/go/routine"
)

type Opts struct {
	PurgeInterval time.Duration `long:"purge-interval" env:"PURGE_INTERVAL" default:"1m" description:"Interval between passes deleting replenished buckets"`
}

type runtime struct {
	memory *memoryStore
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.PurgeInterval <= 0 {
		return nil, fmt.Errorf("purge-interval must be positive")
	}
	return &runtime{
		memory: newMemoryStore(),
	}, nil
}

// start runs the purge of the buckets that are full again.
func (s *Service) start(ctx context.Context) (func(), error) {
	purgeRoutine := routine.New("rate-limit-purge", s.purgeBuckets).
		WithTicker(s.opts.PurgeInterval).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx)
	return purgeRoutine.Close, nil
}
