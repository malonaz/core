// Package node_service is the workspace agent's share of the filesystems' work on one node: it
// snapshots LOCAL filesystems to object storage, restores and purges them, syncs node-local cache
// seeds from object storage, and is the CSI node plugin kubelet calls to mount volumes into
// workspace pods.
package node_service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/container-storage-interface/spec/lib/go/csi"

	"github.com/malonaz/core/go/grpc"
	"github.com/malonaz/core/go/health"
	"github.com/malonaz/core/go/prometheus"
	"github.com/malonaz/core/go/routine"
)

const (
	// localDirectory holds a LOCAL filesystem's files, at its resource name.
	localDirectory = "local"
	// sharedDirectory is the network filesystem every node mounts, a directory per SHARED filesystem.
	sharedDirectory = "shared"
	// stateDirectory holds what the node knows of each LOCAL filesystem's copy, beside its files.
	stateDirectory = "state"
	// temporaryDirectory holds snapshots being written and copies being removed.
	temporaryDirectory = "tmp"

	// fullSnapshotTurns is how many incremental snapshots may follow a full one before the next is full.
	fullSnapshotTurns = 20
	// fullSnapshotRatio makes the next snapshot full once the incrementals since the last full
	// exceed 1/fullSnapshotRatio of its size, keeping a restore to ~1.25x one full.
	fullSnapshotRatio = 4
	// maxRecordedRequests is how many snapshot request ids each filesystem remembers, to answer retries.
	maxRecordedRequests = 16
)

type Opts struct {
	Directory          string        `long:"directory" env:"DIRECTORY" default:"/var/lib/workspaces" description:"The node's workspace disk: LOCAL filesystems in local/, the SHARED network filesystem mounted at shared/"`
	Bucket             string        `long:"bucket" env:"BUCKET" required:"true" description:"The S3 bucket holding LOCAL filesystems' snapshots and cache seeds"`
	NodeName           string        `long:"node-name" env:"NODE_NAME" required:"true" description:"The node this agent runs on, which kubelet asks the CSI plugin for"`
	CSISocketPath      string        `long:"csi-socket-path" env:"CSI_SOCKET_PATH" default:"/csi/csi.sock" description:"The unix socket kubelet calls the CSI plugin on"`
	RequireSharedMount bool          `long:"require-shared-mount" env:"REQUIRE_SHARED_MOUNT" description:"Refuse to mount or measure SHARED filesystems while nothing is mounted at shared/, so their files never land on the node's disk"`
	HeadMaxBytes       int64         `long:"head-max-bytes" env:"HEAD_MAX_BYTES" default:"104857600" description:"Maximum size of a LOCAL filesystem to also upload whole as head.tar.zst; 0 to disable"`
	Caches             []string      `long:"caches" env:"CACHES" env-delim:"," description:"NAME=KEY cache seeds unpacked from S3 onto the node for per-pod overlayfs mounts"`
	CacheSyncInterval  time.Duration `long:"cache-sync-interval" env:"CACHE_SYNC_INTERVAL" default:"5m" description:"How often to check S3 for updated cache seeds"`
}

type runtime struct {
	directory         string
	cacheNameToKey    map[string]string
	cacheSyncInterval time.Duration
	// objects, mounter and quotas are set on start, or by tests.
	objects objects
	mounter mounter
	quotas  quotas
	// filesystemToMutex serializes the work on each filesystem's copy.
	filesystemToMutex sync.Map
	// cacheMutex protects cache symlink swaps and GC against concurrent overlay mounts.
	cacheMutex sync.RWMutex
	// initialCacheSyncDone closes once the first cache sync pass finishes.
	initialCacheSyncDone chan struct{}
	initialCacheSyncOnce sync.Once
}

func newRuntime(opts *Opts) (*runtime, error) {
	if opts.HeadMaxBytes < 0 {
		return nil, fmt.Errorf("head-max-bytes must not be negative")
	}
	if opts.CacheSyncInterval < 0 {
		return nil, fmt.Errorf("cache-sync-interval must not be negative")
	}
	cacheSyncInterval := opts.CacheSyncInterval
	if cacheSyncInterval == 0 {
		cacheSyncInterval = defaultCacheSyncInterval
	}
	cacheNameToKey := map[string]string{}
	for _, entry := range opts.Caches {
		if entry == "" {
			continue
		}
		name, key, ok := strings.Cut(entry, "=")
		if !ok || !validCacheName(name) || key == "" {
			return nil, fmt.Errorf("cache %q must be NAME=KEY with a valid cache name", entry)
		}
		if _, duplicate := cacheNameToKey[name]; duplicate {
			return nil, fmt.Errorf("duplicate cache %q", name)
		}
		cacheNameToKey[name] = key
	}
	directory, err := filepath.Abs(opts.Directory)
	if err != nil {
		return nil, fmt.Errorf("resolving directory: %w", err)
	}
	return &runtime{
		directory:         directory,
		cacheNameToKey:    cacheNameToKey,
		cacheSyncInterval: cacheSyncInterval,
	}, nil
}

// start creates the disk's layout, connects to S3, starts cache syncing and serves the CSI plugin to kubelet.
func (s *Service) start(ctx context.Context) (func(), error) {
	if err := s.createLayout(); err != nil {
		return nil, err
	}
	if s.objects == nil {
		awsConfig, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("loading aws config: %w", err)
		}
		s.objects = &s3Objects{client: s3.NewFromConfig(awsConfig), bucket: s.opts.Bucket}
	}
	if s.mounter == nil {
		s.mounter = bindMounter{}
	}
	if s.quotas == nil {
		xfsQuotas, err := newXFSQuotas(s.directory)
		if err != nil {
			return nil, err
		}
		s.quotas = xfsQuotas
	}

	s.gcOrphanedOverlays(ctx)

	var cacheSyncer *routine.Routine
	if len(s.cacheNameToKey) > 0 {
		s.initialCacheSyncDone = make(chan struct{})
		cacheSyncer = routine.New("workspace-cache-sync", s.syncCaches).
			WithTicker(s.cacheSyncInterval).
			WithConstantBackOff(cacheSyncBackoffSeconds).
			WithMetrics().
			WithLogger(s.log).
			Start(ctx)
	}

	// Kubelet dials the socket in plaintext, as the node's root.
	serverOpts := &grpc.ServerOpts{
		Health:              &health.GRPCOpts{Interval: 5 * time.Second, Timeout: 30 * time.Second, Startup: 30 * time.Second},
		DisableTLS:          true,
		GracefulStopTimeout: 10,
		SocketPath:          s.opts.CSISocketPath,
	}
	register := func(server *grpc.Server) {
		csi.RegisterIdentityServer(server.Raw, &identityServer{})
		csi.RegisterNodeServer(server.Raw, &nodeServer{service: s})
	}
	// Metrics on: kubelet's calls show in the binary's gRPC server metrics as the `csi.v1` services.
	csiServer, err := grpc.NewServer(serverOpts, nil, &prometheus.Opts{}, "csi", grpc.ServerOptions{}, register)
	if err != nil {
		if cacheSyncer != nil {
			cacheSyncer.Close()
		}
		return nil, fmt.Errorf("creating csi server: %w", err)
	}
	csiServer.WithLogger(s.log)
	if err := csiServer.Listen(ctx); err != nil {
		if cacheSyncer != nil {
			cacheSyncer.Close()
		}
		return nil, fmt.Errorf("listening on csi socket: %w", err)
	}
	go func() {
		if err := csiServer.Serve(ctx); err != nil {
			s.log.ErrorContext(ctx, "serving csi", "error", err)
		}
	}()
	return func() {
		if cacheSyncer != nil {
			cacheSyncer.Close()
		}
		if err := csiServer.GracefulStop(); err != nil {
			s.log.Error("stopping csi server", "error", err)
		}
	}, nil
}

// createLayout creates the disk's directories.
func (r *runtime) createLayout() error {
	for _, name := range []string{
		localDirectory,
		sharedDirectory,
		stateDirectory,
		temporaryDirectory,
		cachesDirectory,
		filepath.Join(cachesDirectory, emptyLowerDirectory),
		overlaysDirectory,
	} {
		if err := os.MkdirAll(filepath.Join(r.directory, name), 0o755); err != nil {
			return fmt.Errorf("creating %s directory: %w", name, err)
		}
	}
	return nil
}

// lockFilesystem serializes work on a filesystem's copy and returns its unlock.
func (r *runtime) lockFilesystem(filesystem string) func() {
	value, _ := r.filesystemToMutex.LoadOrStore(filesystem, &sync.Mutex{})
	mutex := value.(*sync.Mutex)
	mutex.Lock()
	return mutex.Unlock
}
