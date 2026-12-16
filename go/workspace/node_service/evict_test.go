package node_service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
	"github.com/malonaz/core/go/uuid"
)

func metricValue(t *testing.T, metric prometheus.Metric) float64 {
	t.Helper()
	var protoMetric dto.Metric
	require.NoError(t, metric.Write(&protoMetric))
	if protoMetric.Gauge != nil {
		return protoMetric.GetGauge().GetValue()
	}
	if protoMetric.Counter != nil {
		return protoMetric.GetCounter().GetValue()
	}
	t.Fatalf("unsupported metric type")
	return 0
}

func (n *testNode) publishFilesystem(t *testing.T, filesystem string) (target, copyPath string) {
	t.Helper()
	target = filepath.Join(t.TempDir(), "mount")
	request := &csi.NodePublishVolumeRequest{
		TargetPath:    target,
		VolumeContext: map[string]string{filesystemAttribute: filesystem, kindAttribute: kindLocal, "readOnly": "false"},
	}
	_, err := n.csi.NodePublishVolume(context.Background(), request)
	require.NoError(t, err)
	return target, n.mounter.targetToBind[target].Source
}

func (n *testNode) unpublish(t *testing.T, target string) {
	t.Helper()
	request := &csi.NodeUnpublishVolumeRequest{TargetPath: target}
	_, err := n.csi.NodeUnpublishVolume(context.Background(), request)
	require.NoError(t, err)
}

func (n *testNode) snapshotFilesystem(t *testing.T, filesystem string) *pb.Snapshot {
	t.Helper()
	requestID := uuid.MustNewV7().String()
	request := &nodeservicepb.SnapshotFilesystemRequest{
		Snapshot:  &pb.Snapshot{Name: filesystem + "/snapshots/" + requestID, Trigger: pb.Snapshot_TRIGGER_TURN, Turn: "turn"},
		RequestId: requestID,
	}
	snapshot, err := n.service.SnapshotFilesystem(context.Background(), request)
	require.NoError(t, err)
	return snapshot
}

func TestEvictByAge(t *testing.T) {
	objects := newFakeObjects()
	opts := &Opts{
		Directory:  t.TempDir(),
		NodeName:   "node-a",
		EvictAfter: 72 * time.Hour,
	}
	nodeA := newTestNodeWithOpts(t, objects, opts)
	nodeB := newTestNode(t, objects)

	const (
		fsOldClean    = "organizations/o/users/u/filesystems/old-clean"
		fsRecent      = "organizations/o/users/u/filesystems/recent"
		fsMounted     = "organizations/o/users/u/filesystems/mounted"
		fsUnsnapNew   = "organizations/o/users/u/filesystems/unsnap-new"
		fsUnsnapEdit  = "organizations/o/users/u/filesystems/unsnap-edit"
		fsStaleOther  = "organizations/o/users/u/filesystems/stale-other"
		fsPurgedOther = "organizations/o/users/u/filesystems/purged-other"
	)

	// Old, cleanly snapshotted and unmounted -> evicted.
	target, copyPath := nodeA.publishFilesystem(t, fsOldClean)
	writeTestFile(t, filepath.Join(copyPath, "a.txt"), "a")
	nodeA.snapshotFilesystem(t, fsOldClean)
	nodeA.unpublish(t, target)

	// Old, still mounted -> kept.
	_, copyPath = nodeA.publishFilesystem(t, fsMounted)
	writeTestFile(t, filepath.Join(copyPath, "m.txt"), "m")
	nodeA.snapshotFilesystem(t, fsMounted)

	// Old, unmounted, never snapshotted with files on disk -> kept (nothing unsnapshotted lost).
	target, copyPath = nodeA.publishFilesystem(t, fsUnsnapNew)
	writeTestFile(t, filepath.Join(copyPath, "draft.txt"), "draft")
	nodeA.unpublish(t, target)

	// Old, unmounted, edited after its last snapshot -> kept.
	target, copyPath = nodeA.publishFilesystem(t, fsUnsnapEdit)
	writeTestFile(t, filepath.Join(copyPath, "v1.txt"), "v1")
	nodeA.snapshotFilesystem(t, fsUnsnapEdit)
	writeTestFile(t, filepath.Join(copyPath, "v2.txt"), "v2")
	nodeA.unpublish(t, target)

	// Old, unmounted, clean on nodeA, then superseded by a newer snapshot on nodeB -> evicted.
	target, copyPath = nodeA.publishFilesystem(t, fsStaleOther)
	writeTestFile(t, filepath.Join(copyPath, "s.txt"), "v1")
	nodeA.snapshotFilesystem(t, fsStaleOther)
	nodeA.unpublish(t, target)
	targetB, copyPathB := nodeB.publishFilesystem(t, fsStaleOther)
	writeTestFile(t, filepath.Join(copyPathB, "s.txt"), "v2-updated")
	nodeB.snapshotFilesystem(t, fsStaleOther)
	nodeB.unpublish(t, targetB)

	// Old, unmounted, then purged on nodeB -> evicted.
	target, copyPath = nodeA.publishFilesystem(t, fsPurgedOther)
	writeTestFile(t, filepath.Join(copyPath, "p.txt"), "p")
	nodeA.snapshotFilesystem(t, fsPurgedOther)
	nodeA.unpublish(t, target)
	purgeRequest := &nodeservicepb.PurgeFilesystemRequest{Filesystem: fsPurgedOther}
	_, err := nodeB.service.PurgeFilesystem(context.Background(), purgeRequest)
	require.NoError(t, err)

	// Recent copy published/unpublished 48h later -> kept at 73h (only 25h old).
	nodeA.clock = nodeA.clock.Add(48 * time.Hour)
	target, copyPath = nodeA.publishFilesystem(t, fsRecent)
	writeTestFile(t, filepath.Join(copyPath, "r.txt"), "r")
	nodeA.snapshotFilesystem(t, fsRecent)
	nodeA.unpublish(t, target)

	// Advance past 72h from T0 (25h after fsRecent).
	nodeA.clock = nodeA.clock.Add(25 * time.Hour)
	beforeAge := metricValue(t, evictionsCounter.WithLabelValues(evictionTriggerAge))

	require.NoError(t, nodeA.service.evictCopies(context.Background()))

	require.NoDirExists(t, nodeA.service.localPath(fsOldClean))
	require.NoFileExists(t, nodeA.service.statePath(fsOldClean))
	require.NoDirExists(t, nodeA.service.localPath(fsStaleOther))
	require.NoDirExists(t, nodeA.service.localPath(fsPurgedOther))

	require.DirExists(t, nodeA.service.localPath(fsRecent))
	require.DirExists(t, nodeA.service.localPath(fsMounted))
	require.DirExists(t, nodeA.service.localPath(fsUnsnapNew))
	require.DirExists(t, nodeA.service.localPath(fsUnsnapEdit))

	require.Equal(t, beforeAge+3, metricValue(t, evictionsCounter.WithLabelValues(evictionTriggerAge)))
	require.Equal(t, float64(4), metricValue(t, copiesGauge))
}

func TestEvictByUsageLRU(t *testing.T) {
	objects := newFakeObjects()
	opts := &Opts{
		Directory:         t.TempDir(),
		NodeName:          "node",
		DiskLowWatermark:  70,
		DiskHighWatermark: 80,
		DiskHardWatermark: 90,
	}
	node := newTestNodeWithOpts(t, objects, opts)

	const (
		fs1 = "organizations/o/users/u/filesystems/fs1"
		fs2 = "organizations/o/users/u/filesystems/fs2"
		fs3 = "organizations/o/users/u/filesystems/fs3"
		fs4 = "organizations/o/users/u/filesystems/fs4"
	)

	// Publish & snapshot 4 copies at distinct timestamps; fs1 stays mounted.
	_, copyPath := node.publishFilesystem(t, fs1)
	writeTestFile(t, filepath.Join(copyPath, "f.txt"), "1")
	node.snapshotFilesystem(t, fs1)

	node.clock = node.clock.Add(time.Minute)
	target2, copyPath := node.publishFilesystem(t, fs2)
	writeTestFile(t, filepath.Join(copyPath, "f.txt"), "2")
	node.snapshotFilesystem(t, fs2)
	node.unpublish(t, target2)

	node.clock = node.clock.Add(time.Minute)
	target3, copyPath := node.publishFilesystem(t, fs3)
	writeTestFile(t, filepath.Join(copyPath, "f.txt"), "3")
	node.snapshotFilesystem(t, fs3)
	node.unpublish(t, target3)

	node.clock = node.clock.Add(time.Minute)
	target4, copyPath := node.publishFilesystem(t, fs4)
	writeTestFile(t, filepath.Join(copyPath, "f.txt"), "4")
	node.snapshotFilesystem(t, fs4)
	node.unpublish(t, target4)

	// Re-publish and unpublish fs2 so it becomes most recently used: LRU order is now fs3, fs4, fs2.
	node.clock = node.clock.Add(time.Minute)
	target2Again, _ := node.publishFilesystem(t, fs2)
	node.clock = node.clock.Add(time.Minute)
	node.unpublish(t, target2Again)

	// Simulate disk usage: 45 GiB base + 10 GiB per copy on disk (total 100 GiB -> 85% with 4 copies).
	// Evicting 2 copies drops usage from 85% -> 75% -> 65% (< 70% low watermark).
	const giB = int64(1 << 30)
	node.disk.statsFn = func() (diskStats, error) {
		copies, err := node.service.listCopies(context.Background())
		if err != nil {
			return diskStats{}, err
		}
		return diskStats{
			TotalBytes: 100 * giB,
			UsedBytes:  (45 + int64(len(copies))*10) * giB,
		}, nil
	}

	beforeUsage := metricValue(t, evictionsCounter.WithLabelValues(evictionTriggerUsage))
	require.NoError(t, node.service.evictCopies(context.Background()))

	// fs1 mounted -> kept; fs3 and fs4 were oldest unmounted -> evicted; fs2 was bumped -> kept.
	require.DirExists(t, node.service.localPath(fs1))
	require.DirExists(t, node.service.localPath(fs2))
	require.NoDirExists(t, node.service.localPath(fs3))
	require.NoDirExists(t, node.service.localPath(fs4))
	require.Equal(t, beforeUsage+2, metricValue(t, evictionsCounter.WithLabelValues(evictionTriggerUsage)))
	require.Equal(t, float64(65*giB), metricValue(t, diskUsedBytesGauge))
	require.Equal(t, float64(100*giB), metricValue(t, diskTotalBytesGauge))
	require.Equal(t, float64(2), metricValue(t, copiesGauge))

	// Below high watermark (75%): nothing evicted.
	node.disk.statsFn = nil
	node.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 75 * giB}
	require.NoError(t, node.service.evictCopies(context.Background()))
	require.DirExists(t, node.service.localPath(fs2))
}

func TestEvictLegacyCopyWithoutLastUseTime(t *testing.T) {
	objects := newFakeObjects()
	opts := &Opts{
		Directory:  t.TempDir(),
		NodeName:   "node",
		EvictAfter: 72 * time.Hour,
	}
	node := newTestNodeWithOpts(t, objects, opts)

	target, copyPath := node.publishFilesystem(t, testFilesystem)
	writeTestFile(t, filepath.Join(copyPath, "a.txt"), "a")
	node.snapshotFilesystem(t, testFilesystem)
	node.unpublish(t, target)

	// Simulate a copy created before last_use_time existed, with an old state file mtime.
	state, err := node.service.readState(testFilesystem)
	require.NoError(t, err)
	state.LastUseTime = nil
	require.NoError(t, node.service.writeState(testFilesystem, state))
	oldTime := node.clock.Add(-80 * time.Hour)
	require.NoError(t, os.Chtimes(node.service.statePath(testFilesystem), oldTime, oldTime))

	require.NoError(t, node.service.evictCopies(context.Background()))
	require.NoDirExists(t, node.service.localPath(testFilesystem))
}

func TestDiskPressureTaintHysteresis(t *testing.T) {
	objects := newFakeObjects()
	opts := &Opts{
		Directory:         t.TempDir(),
		NodeName:          "node",
		DiskLowWatermark:  70,
		DiskHighWatermark: 80,
		DiskHardWatermark: 90,
	}
	node := newTestNodeWithOpts(t, objects, opts)
	const giB = int64(1 << 30)

	// Start at 60%: untainted.
	node.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 60 * giB}
	require.NoError(t, node.service.evictCopies(context.Background()))
	require.False(t, node.tainter.pressured)
	require.Equal(t, float64(0), metricValue(t, diskPressureGauge))

	// Rise to 85% (below hard): stays untainted.
	node.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 85 * giB}
	require.NoError(t, node.service.evictCopies(context.Background()))
	require.False(t, node.tainter.pressured)
	require.Equal(t, float64(0), metricValue(t, diskPressureGauge))

	// Cross hard watermark (92%): tainted.
	node.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 92 * giB}
	require.NoError(t, node.service.evictCopies(context.Background()))
	require.True(t, node.tainter.pressured)
	require.Equal(t, float64(1), metricValue(t, diskPressureGauge))

	// Drop to 75% (hysteresis band): stays tainted.
	node.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 75 * giB}
	require.NoError(t, node.service.evictCopies(context.Background()))
	require.True(t, node.tainter.pressured)
	require.Equal(t, float64(1), metricValue(t, diskPressureGauge))

	// Exactly 70% (not under low watermark): stays tainted.
	node.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 70 * giB}
	require.NoError(t, node.service.evictCopies(context.Background()))
	require.True(t, node.tainter.pressured)

	// Drop below low watermark (69%): untainted.
	node.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 69 * giB}
	require.NoError(t, node.service.evictCopies(context.Background()))
	require.False(t, node.tainter.pressured)
	require.Equal(t, float64(0), metricValue(t, diskPressureGauge))
}

func TestKubernetesNodeTainter(t *testing.T) {
	existingTaint := corev1.Taint{Key: "karpenter.sh/registered", Value: "true", Effect: corev1.TaintEffectNoSchedule}
	nodeObj := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1", ResourceVersion: "1"},
		Spec:       corev1.NodeSpec{Taints: []corev1.Taint{existingTaint}},
	}
	clientset := k8sfake.NewSimpleClientset(nodeObj)
	tainter := newKubernetesNodeTainter(clientset, "node-1")

	ctx := context.Background()
	pressured, err := tainter.DiskPressure(ctx)
	require.NoError(t, err)
	require.False(t, pressured)

	// Adding taint preserves existing taints.
	changed, err := tainter.SetDiskPressure(ctx, true)
	require.NoError(t, err)
	require.True(t, changed)

	node, err := clientset.CoreV1().Nodes().Get(ctx, "node-1", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, []corev1.Taint{
		existingTaint,
		{Key: DiskPressureTaintKey, Effect: DiskPressureTaintEffect},
	}, node.Spec.Taints)

	// Idempotent when already tainted.
	changed, err = tainter.SetDiskPressure(ctx, true)
	require.NoError(t, err)
	require.False(t, changed)

	pressured, err = tainter.DiskPressure(ctx)
	require.NoError(t, err)
	require.True(t, pressured)

	// Removing taint removes only the disk-pressure taint.
	changed, err = tainter.SetDiskPressure(ctx, false)
	require.NoError(t, err)
	require.True(t, changed)

	node, err = clientset.CoreV1().Nodes().Get(ctx, "node-1", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, []corev1.Taint{existingTaint}, node.Spec.Taints)

	// Idempotent when already untainted.
	changed, err = tainter.SetDiskPressure(ctx, false)
	require.NoError(t, err)
	require.False(t, changed)

	// Node with no other taints cleanly adds and removes the sole taint.
	bareNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-bare", ResourceVersion: "1"}}
	_, err = clientset.CoreV1().Nodes().Create(ctx, bareNode, metav1.CreateOptions{})
	require.NoError(t, err)
	bareTainter := newKubernetesNodeTainter(clientset, "node-bare")
	changed, err = bareTainter.SetDiskPressure(ctx, true)
	require.NoError(t, err)
	require.True(t, changed)
	changed, err = bareTainter.SetDiskPressure(ctx, false)
	require.NoError(t, err)
	require.True(t, changed)
	node, err = clientset.CoreV1().Nodes().Get(ctx, "node-bare", metav1.GetOptions{})
	require.NoError(t, err)
	require.Empty(t, node.Spec.Taints)

	// Missing node fails.
	missingTainter := newKubernetesNodeTainter(clientset, "missing-node")
	_, err = missingTainter.SetDiskPressure(ctx, true)
	require.Error(t, err)
}

func TestNodePublishVolumeResourceExhausted(t *testing.T) {
	const giB = int64(1 << 30)

	t.Run("restore refused above hard watermark while kept copy still mounts", func(t *testing.T) {
		objects := newFakeObjects()
		nodeA := newTestNode(t, objects)
		targetA, copyA := nodeA.publishFilesystem(t, testFilesystem)
		writeTestFile(t, filepath.Join(copyA, "a.txt"), "hello")
		nodeA.snapshotFilesystem(t, testFilesystem)
		nodeA.unpublish(t, targetA)

		// Node B is above hard watermark: restoring fails with ResourceExhausted without downloading.
		opts := &Opts{
			Directory:         t.TempDir(),
			NodeName:          "node-b",
			DiskLowWatermark:  70,
			DiskHighWatermark: 80,
			DiskHardWatermark: 90,
		}
		nodeB := newTestNodeWithOpts(t, objects, opts)
		nodeB.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 91 * giB}
		objects.takeGets()

		request := &csi.NodePublishVolumeRequest{
			TargetPath:    filepath.Join(t.TempDir(), "mount"),
			VolumeContext: map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindLocal},
		}
		_, err := nodeB.csi.NodePublishVolume(context.Background(), request)
		grpcrequire.Error(t, codes.ResourceExhausted, err)
		require.Contains(t, err.Error(), "node-b")
		require.Empty(t, objects.takeGets())

		// Drop below hard watermark, restore succeeds.
		nodeB.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 50 * giB}
		targetB, _ := nodeB.publishFilesystem(t, testFilesystem)
		nodeB.unpublish(t, targetB)

		// Rise above hard watermark again: kept copy still mounts.
		nodeB.disk.stats = diskStats{TotalBytes: 100 * giB, UsedBytes: 95 * giB}
		_, _ = nodeB.publishFilesystem(t, testFilesystem)
	})

	t.Run("ENOSPC during bind or head restore or cache publish returns ResourceExhausted", func(t *testing.T) {
		objects := newFakeObjects()
		node := newTestNode(t, objects)
		node.mounter.bindError = syscall.ENOSPC
		request := &csi.NodePublishVolumeRequest{
			TargetPath:    filepath.Join(t.TempDir(), "mount"),
			VolumeContext: map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindLocal},
		}
		_, err := node.csi.NodePublishVolume(context.Background(), request)
		grpcrequire.Error(t, codes.ResourceExhausted, err)

		// ENOSPC while reading head does not fall back to chain and returns ResourceExhausted.
		objectsHead := newFakeObjects()
		nodeSrc := newTestNodeWithOpts(t, objectsHead, &Opts{Directory: t.TempDir(), NodeName: "src", HeadMaxBytes: 1 << 20})
		targetSrc, copySrc := nodeSrc.publishFilesystem(t, testFilesystem)
		writeTestFile(t, filepath.Join(copySrc, "a.txt"), "hello")
		nodeSrc.snapshotFilesystem(t, testFilesystem)
		nodeSrc.unpublish(t, targetSrc)

		nodeDst := newTestNode(t, objectsHead)
		objectsHead.getError[headKey(testFilesystem)] = syscall.ENOSPC
		objectsHead.takeGets()
		nodePublishVolumeRequest := &csi.NodePublishVolumeRequest{
			TargetPath:    filepath.Join(t.TempDir(), "mount"),
			VolumeContext: map[string]string{filesystemAttribute: testFilesystem, kindAttribute: kindLocal},
		}
		_, err = nodeDst.csi.NodePublishVolume(context.Background(), nodePublishVolumeRequest)
		grpcrequire.Error(t, codes.ResourceExhausted, err)
		require.Equal(t, []string{headKey(testFilesystem)}, objectsHead.takeGets())

		// Cache overlay ENOSPC returns ResourceExhausted.
		nodeCache := newTestNode(t, newFakeObjects())
		nodeCache.mounter.overlayError = syscall.ENOSPC
		nodePublishVolumeRequest2 := &csi.NodePublishVolumeRequest{
			TargetPath:    filepath.Join(t.TempDir(), "mount"),
			VolumeContext: map[string]string{kindAttribute: kindCache, cacheAttribute: "gomodcache"},
		}
		_, err = nodeCache.csi.NodePublishVolume(context.Background(), nodePublishVolumeRequest2)
		grpcrequire.Error(t, codes.ResourceExhausted, err)
	})
}

func TestEvictionFailurePathsAndOptsValidation(t *testing.T) {
	t.Run("mountinfo failure skips eviction but reconciles taint", func(t *testing.T) {
		objects := newFakeObjects()
		opts := &Opts{
			Directory:         t.TempDir(),
			NodeName:          "node",
			EvictAfter:        time.Hour,
			DiskLowWatermark:  70,
			DiskHighWatermark: 80,
			DiskHardWatermark: 90,
		}
		node := newTestNodeWithOpts(t, objects, opts)
		target, copyPath := node.publishFilesystem(t, testFilesystem)
		writeTestFile(t, filepath.Join(copyPath, "a.txt"), "a")
		node.snapshotFilesystem(t, testFilesystem)
		node.unpublish(t, target)

		node.clock = node.clock.Add(2 * time.Hour)
		node.mounter.activeError = errors.New("mountinfo unreadable")
		node.disk.stats = diskStats{TotalBytes: 100, UsedBytes: 95}

		require.Error(t, node.service.evictCopies(context.Background()))
		require.DirExists(t, node.service.localPath(testFilesystem))
		require.True(t, node.tainter.pressured)
	})

	t.Run("S3 list failure keeps copy", func(t *testing.T) {
		objects := newFakeObjects()
		opts := &Opts{Directory: t.TempDir(), NodeName: "node", EvictAfter: time.Hour}
		node := newTestNodeWithOpts(t, objects, opts)
		target, copyPath := node.publishFilesystem(t, testFilesystem)
		writeTestFile(t, filepath.Join(copyPath, "a.txt"), "a")
		node.snapshotFilesystem(t, testFilesystem)
		node.unpublish(t, target)

		node.clock = node.clock.Add(2 * time.Hour)
		objects.listError = errors.New("s3 down")

		require.Error(t, node.service.evictCopies(context.Background()))
		require.DirExists(t, node.service.localPath(testFilesystem))
	})

	t.Run("disk stats and tainter errors propagate", func(t *testing.T) {
		opts := &Opts{
			Directory:         t.TempDir(),
			NodeName:          "node",
			DiskLowWatermark:  70,
			DiskHighWatermark: 80,
			DiskHardWatermark: 90,
		}
		node := newTestNodeWithOpts(t, newFakeObjects(), opts)
		node.disk.statsError = errors.New("statfs failed")
		require.Error(t, node.service.evictCopies(context.Background()))

		node.disk.statsError = nil
		node.disk.stats = diskStats{TotalBytes: 100, UsedBytes: 95}
		node.tainter.setError = errors.New("k8s down")
		require.Error(t, node.service.evictCopies(context.Background()))
	})

	t.Run("unpublish succeeds even when ActiveBinds fails", func(t *testing.T) {
		node := newTestNode(t, newFakeObjects())
		target, _ := node.publishFilesystem(t, testFilesystem)
		node.mounter.activeError = errors.New("mountinfo failed")
		node.unpublish(t, target)
		mounted, err := node.mounter.Mounted(target)
		require.NoError(t, err)
		require.False(t, mounted)
	})

	t.Run("invalid eviction and watermark opts rejected", func(t *testing.T) {
		dir := t.TempDir()
		badOpts := []*Opts{
			{Directory: dir, NodeName: "n", EvictAfter: -time.Second},
			{Directory: dir, NodeName: "n", EvictInterval: -time.Second},
			{Directory: dir, NodeName: "n", DiskLowWatermark: -1},
			{Directory: dir, NodeName: "n", DiskHighWatermark: 101},
			{Directory: dir, NodeName: "n", DiskLowWatermark: 70},
			{Directory: dir, NodeName: "n", DiskHighWatermark: 80},
			{Directory: dir, NodeName: "n", DiskLowWatermark: 80, DiskHighWatermark: 80},
			{Directory: dir, NodeName: "n", DiskLowWatermark: 70, DiskHighWatermark: 95, DiskHardWatermark: 90},
			{Directory: dir, NodeName: "n", DiskLowWatermark: 90, DiskHardWatermark: 90},
		}
		for _, opt := range badOpts {
			_, err := New(opt)
			require.Error(t, err)
		}
	})
}

func TestParseActiveBinds(t *testing.T) {
	t.Run("dedicated XFS volume with pod binds, EFS and overlay", func(t *testing.T) {
		mountInfo := strings.Join([]string{
			"20 1 8:1 / / rw - ext4 /dev/xvda1 rw",
			"36 20 259:2 / /var/lib/workspaces rw - xfs /dev/xvdb rw,prjquota",
			"40 36 0:55 / /var/lib/workspaces/shared rw - nfs4 fs-123:/ rw",
			"50 20 259:2 /local/organizations/o/users/u/filesystems/repo /var/lib/kubelet/pods/p1/mount rw - xfs /dev/xvdb rw",
			`51 20 259:2 /local/organizations/o/users/u/filesystems/other /var/lib/kubelet/pods/p\0402/mount ro - xfs /dev/xvdb rw`,
			"52 20 0:55 /organizations/o/users/u/filesystems/shared /var/lib/kubelet/pods/p1/shared rw - nfs4 fs-123:/ rw",
			"53 20 0:60 / /var/lib/kubelet/pods/p1/cache rw - overlay overlay rw,lowerdir=/var/lib/workspaces/caches/go/versions/v1",
		}, "\n")
		binds, err := parseActiveBinds(strings.NewReader(mountInfo), "/var/lib/workspaces/local")
		require.NoError(t, err)
		require.Equal(t, map[string]string{
			"/var/lib/kubelet/pods/p1/mount":  "/var/lib/workspaces/local/organizations/o/users/u/filesystems/repo",
			"/var/lib/kubelet/pods/p 2/mount": "/var/lib/workspaces/local/organizations/o/users/u/filesystems/other",
		}, binds)
	})

	t.Run("hostPath submount with non-root mount root", func(t *testing.T) {
		mountInfo := strings.Join([]string{
			"20 1 8:1 / / rw - ext4 /dev/xvda1 rw",
			"36 20 259:2 /data/workspaces /var/lib/workspaces rw - xfs /dev/xvdb rw",
			"50 20 259:2 /data/workspaces/local/organizations/o/users/u/filesystems/repo /var/lib/kubelet/pods/p1/mount rw - xfs /dev/xvdb rw",
		}, "\n")
		binds, err := parseActiveBinds(strings.NewReader(mountInfo), "/var/lib/workspaces/local")
		require.NoError(t, err)
		require.Equal(t, map[string]string{
			"/var/lib/kubelet/pods/p1/mount": "/var/lib/workspaces/local/organizations/o/users/u/filesystems/repo",
		}, binds)
	})

	t.Run("directory on root filesystem", func(t *testing.T) {
		mountInfo := strings.Join([]string{
			"20 1 8:1 / / rw - ext4 /dev/xvda1 rw",
			"50 20 8:1 /tmp/ws/local/organizations/o/users/u/filesystems/repo /tmp/pod/mount rw - ext4 /dev/xvda1 rw",
		}, "\n")
		binds, err := parseActiveBinds(strings.NewReader(mountInfo), "/tmp/ws/local")
		require.NoError(t, err)
		require.Equal(t, map[string]string{
			"/tmp/pod/mount": "/tmp/ws/local/organizations/o/users/u/filesystems/repo",
		}, binds)
	})
}
