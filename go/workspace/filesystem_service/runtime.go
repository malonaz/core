// Package filesystem_service stores the filesystems workspaces mount, tracks which workspaces
// mount them, and has the workspace agent on their node snapshot, purge and measure them.
package filesystem_service

import (
	"context"
	"fmt"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/malonaz/core/go/routine"
)

const pruneBackoffSeconds = 60

type Opts struct {
	AgentNamespace        string        `long:"agent-namespace" env:"AGENT_NAMESPACE" required:"true" description:"The namespace the workspace agent's pods run in, one per node"`
	AgentPort             int           `long:"agent-port" env:"AGENT_PORT" default:"9090" description:"The workspace agent's gRPC port"`
	AgentDisableTLS       bool          `long:"agent-disable-tls" env:"AGENT_DISABLE_TLS" description:"Dial the workspace agent in plaintext"`
	LocalQuotaBytes       int64         `long:"local-quota-bytes" env:"LOCAL_QUOTA_BYTES" default:"10737418240" description:"A LOCAL filesystem's default and maximum quota_bytes; 0 for none"`
	SharedQuotaBytes      int64         `long:"shared-quota-bytes" env:"SHARED_QUOTA_BYTES" default:"1073741824" description:"A SHARED filesystem's default and maximum quota_bytes; 0 for none"`
	PruneInterval         time.Duration `long:"prune-interval" env:"PRUNE_INTERVAL" default:"1h" description:"How often to prune superseded LOCAL snapshot chains and delete unused LOCAL filesystems; 0 to disable"`
	SnapshotHistoryWindow time.Duration `long:"snapshot-history-window" env:"SNAPSHOT_HISTORY_WINDOW" default:"720h" description:"How long superseded LOCAL snapshot chains are kept before pruning; 0 to disable snapshot pruning"`
	UnusedFilesystemTTL   time.Duration `long:"unused-filesystem-ttl" env:"UNUSED_FILESYSTEM_TTL" default:"2160h" description:"How long an unattached LOCAL filesystem may go unused before DeleteFilesystem deletes it; 0 to disable unused filesystem deletion"`
}

type runtime struct {
	// nodes reaches the workspace agent of a node; set on start, or by tests.
	nodes nodes
	// now returns the current time; overridden by tests.
	now func() time.Time
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.LocalQuotaBytes < 0 {
		return nil, fmt.Errorf("local-quota-bytes must not be negative")
	}
	if opts.SharedQuotaBytes < 0 {
		return nil, fmt.Errorf("shared-quota-bytes must not be negative")
	}
	if opts.PruneInterval < 0 {
		return nil, fmt.Errorf("prune-interval must not be negative")
	}
	if opts.SnapshotHistoryWindow < 0 {
		return nil, fmt.Errorf("snapshot-history-window must not be negative")
	}
	if opts.UnusedFilesystemTTL < 0 {
		return nil, fmt.Errorf("unused-filesystem-ttl must not be negative")
	}
	return &runtime{now: time.Now}, nil
}

func (s *Service) start(ctx context.Context) (func(), error) {
	if s.nodes == nil {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("loading in-cluster config: %w", err)
		}
		clientset, err := kubernetes.NewForConfig(config)
		if err != nil {
			return nil, fmt.Errorf("creating kubernetes client: %w", err)
		}
		s.nodes = newAgentNodes(clientset, s.opts)
	}
	if s.opts.PruneInterval == 0 || (s.opts.SnapshotHistoryWindow == 0 && s.opts.UnusedFilesystemTTL == 0) {
		return func() {}, nil
	}
	pruner := routine.New("workspace-filesystem-prune", s.prune).
		WithTicker(s.opts.PruneInterval).
		WithConstantBackOff(pruneBackoffSeconds).
		WithMetrics().
		WithLogger(s.log).
		Start(ctx)
	return pruner.Close, nil
}
