// Package ratelimit_service holds the buckets rate limits are counted in: sharded in-memory GCRA
// and concurrency leases for hot-path windowed limits, plus write-through cached Postgres buckets
// for permanent and opt-in persistent limits.
package ratelimit_service

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/malonaz/core/go/routine"
)

type Opts struct {
	PurgeInterval           time.Duration `long:"purge-interval"              env:"PURGE_INTERVAL"              default:"1m"                 description:"Interval between passes deleting replenished buckets and expired concurrency leases"`
	LeaderElection          bool          `long:"leader-election"             env:"LEADER_ELECTION"             description:"Enable Kubernetes Lease leader election so only the active leader reports ready"`
	LeaderElectionLeaseName string        `long:"leader-election-lease-name"  env:"LEADER_ELECTION_LEASE_NAME"  default:"rate-limit-service" description:"Kubernetes Lease name for leader election"`
	LeaderElectionNamespace string        `long:"leader-election-namespace"   env:"LEADER_ELECTION_NAMESPACE"   description:"Kubernetes namespace for the leader election Lease (defaults to in-cluster namespace)"`
	LeaderElectionIdentity  string        `long:"leader-election-identity"    env:"LEADER_ELECTION_IDENTITY"    description:"Unique identity for leader election (defaults to pod hostname)"`
	LeaderElectionDuration  time.Duration `long:"leader-election-duration"    env:"LEADER_ELECTION_DURATION"    default:"5s"                 description:"Lease duration for leader election"`
}

type runtime struct {
	memory *memoryStore
	ready  atomic.Bool
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.PurgeInterval <= 0 {
		return nil, fmt.Errorf("purge-interval must be positive")
	}
	if opts.LeaderElection && opts.LeaderElectionDuration < 2*time.Second {
		return nil, fmt.Errorf("leader-election-duration must be at least 2s, got %s", opts.LeaderElectionDuration)
	}
	return &runtime{
		memory: newMemoryStore(),
	}, nil
}

// start runs background bucket purging and optional Kubernetes Lease leader election.
func (s *Service) start(ctx context.Context) (func(), error) {
	stopLeaderElection, err := s.startLeaderElection(ctx)
	if err != nil {
		return nil, err
	}
	purgeRoutine := routine.New("rate-limit-purge", s.purgeBuckets).
		WithTicker(s.opts.PurgeInterval).WithConstantBackOff(1).WithMetrics().WithLogger(s.log).Start(ctx)
	return func() {
		stopLeaderElection()
		purgeRoutine.Close()
	}, nil
}
