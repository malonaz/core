package node_service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	nodeservicepb "github.com/malonaz/core/genproto/workspace/node_service/v1"
	pb "github.com/malonaz/core/genproto/workspace/v1"
)

const (
	// DiskPressureTaintKey is placed on nodes whose workspace disk exceeds the hard watermark.
	DiskPressureTaintKey    = "workspace.malonaz.com/disk-pressure"
	DiskPressureTaintEffect = corev1.TaintEffectNoSchedule

	defaultEvictInterval = time.Minute
	evictBackoffSeconds  = 30
	maxTaintPatchRetries = 3
)

// diskStats is the capacity and usage of the node's workspace disk.
type diskStats struct {
	TotalBytes int64
	UsedBytes  int64
}

func (d diskStats) usedPercent() float64 {
	if d.TotalBytes <= 0 {
		return 0
	}
	return float64(d.UsedBytes) * 100 / float64(d.TotalBytes)
}

// disk reads usage of the node's workspace disk.
type disk interface {
	Stats() (diskStats, error)
}

// statfsDisk reads disk usage from the kernel with statfs.
type statfsDisk struct {
	directory string
}

// Stats implements disk.
func (d *statfsDisk) Stats() (diskStats, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(d.directory, &stat); err != nil {
		return diskStats{}, fmt.Errorf("statfs %s: %w", d.directory, err)
	}
	if stat.Bsize <= 0 {
		return diskStats{}, fmt.Errorf("statfs %s returned non-positive block size %d", d.directory, stat.Bsize)
	}
	blockSize := uint64(stat.Bsize)
	totalBytes := stat.Blocks * blockSize
	availableBytes := stat.Bavail * blockSize
	var usedBytes uint64
	if totalBytes > availableBytes {
		usedBytes = totalBytes - availableBytes
	}
	return diskStats{TotalBytes: int64(totalBytes), UsedBytes: int64(usedBytes)}, nil
}

// nodeTainter manages the disk-pressure taint on this agent's Kubernetes node.
type nodeTainter interface {
	// SetDiskPressure ensures the node's disk-pressure taint matches pressured, reporting whether
	// the node's taints changed.
	SetDiskPressure(ctx context.Context, pressured bool) (bool, error)
	// DiskPressure reports whether the node currently carries the disk-pressure taint.
	DiskPressure(ctx context.Context) (bool, error)
}

// kubernetesNodeTainter patches the agent's Node object through the Kubernetes API.
type kubernetesNodeTainter struct {
	nodes    typedcorev1.NodeInterface
	nodeName string
}

func newKubernetesNodeTainter(clientset kubernetes.Interface, nodeName string) *kubernetesNodeTainter {
	return &kubernetesNodeTainter{nodes: clientset.CoreV1().Nodes(), nodeName: nodeName}
}

func hasDiskPressureTaint(taints []corev1.Taint) bool {
	for _, taint := range taints {
		if taint.Key == DiskPressureTaintKey && taint.Effect == DiskPressureTaintEffect {
			return true
		}
	}
	return false
}

// DiskPressure implements nodeTainter.
func (t *kubernetesNodeTainter) DiskPressure(ctx context.Context) (bool, error) {
	node, err := t.nodes.Get(ctx, t.nodeName, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("getting node %s: %w", t.nodeName, err)
	}
	return hasDiskPressureTaint(node.Spec.Taints), nil
}

// SetDiskPressure implements nodeTainter with optimistic concurrency on metadata.resourceVersion.
func (t *kubernetesNodeTainter) SetDiskPressure(ctx context.Context, pressured bool) (bool, error) {
	for attempt := range maxTaintPatchRetries {
		node, err := t.nodes.Get(ctx, t.nodeName, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("getting node %s: %w", t.nodeName, err)
		}
		if hasDiskPressureTaint(node.Spec.Taints) == pressured {
			return false, nil
		}
		taints := make([]corev1.Taint, 0, len(node.Spec.Taints)+1)
		for _, taint := range node.Spec.Taints {
			if taint.Key == DiskPressureTaintKey && taint.Effect == DiskPressureTaintEffect {
				continue
			}
			taints = append(taints, taint)
		}
		if pressured {
			taints = append(taints, corev1.Taint{
				Key:    DiskPressureTaintKey,
				Effect: DiskPressureTaintEffect,
			})
		}
		patch := map[string]any{
			"metadata": map[string]any{"resourceVersion": node.ResourceVersion},
			"spec":     map[string]any{"taints": taints},
		}
		patchBytes, err := json.Marshal(patch)
		if err != nil {
			return false, fmt.Errorf("marshaling node taint patch: %w", err)
		}
		if _, err := t.nodes.Patch(ctx, t.nodeName, types.MergePatchType, patchBytes, metav1.PatchOptions{}); err != nil {
			if apierrors.IsConflict(err) && attempt+1 < maxTaintPatchRetries {
				continue
			}
			return false, fmt.Errorf("patching node %s taints: %w", t.nodeName, err)
		}
		return true, nil
	}
	return false, fmt.Errorf("patching node %s taints: exceeded %d conflict retries", t.nodeName, maxTaintPatchRetries)
}

type localCopy struct {
	filesystem  string
	lastUseTime time.Time
}

// evictCopies measures disk usage, evicts eligible unmounted LOCAL copies by age and disk usage,
// and reconciles the node's disk-pressure taint.
func (s *Service) evictCopies(ctx context.Context) error {
	copies, err := s.listCopies(ctx)
	if err != nil {
		return err
	}
	remainingCopies := len(copies)
	copiesGauge.Set(float64(remainingCopies))

	usage, err := s.disk.Stats()
	if err != nil {
		return err
	}
	recordDiskMetrics(usage)

	localRoot := filepath.Join(s.directory, localDirectory)
	targetToSource, mountErr := s.mounter.ActiveBinds(localRoot)
	if mountErr != nil {
		s.log.WarnContext(ctx, "reading active mounts for eviction, skipping eviction", "error", mountErr)
	}

	var passErrors []error
	if mountErr == nil {
		mountedFilesystemSet := make(map[string]struct{}, len(targetToSource))
		for _, source := range targetToSource {
			if relativePath, err := filepath.Rel(localRoot, source); err == nil {
				mountedFilesystemSet[relativePath] = struct{}{}
			}
		}

		unmounted := make([]localCopy, 0, len(copies))
		for _, copy := range copies {
			if _, mounted := mountedFilesystemSet[copy.filesystem]; !mounted {
				unmounted = append(unmounted, copy)
			}
		}
		// Least recently used first; tie-break by filesystem name for determinism.
		slices.SortFunc(unmounted, func(a, b localCopy) int {
			if comparison := a.lastUseTime.Compare(b.lastUseTime); comparison != 0 {
				return comparison
			}
			return strings.Compare(a.filesystem, b.filesystem)
		})

		// Age trigger: evict unmounted copies unused past --evict-after.
		var keptUnmounted []localCopy
		evictedAny := false
		if s.opts.EvictAfter > 0 {
			cutoff := s.now().Add(-s.opts.EvictAfter)
			for _, copy := range unmounted {
				if !copy.lastUseTime.Before(cutoff) {
					keptUnmounted = append(keptUnmounted, copy)
					continue
				}
				evicted, err := s.tryEvictCopy(ctx, copy.filesystem, evictionTriggerAge, &cutoff)
				if err != nil {
					passErrors = append(passErrors, fmt.Errorf("evicting %s by age: %w", copy.filesystem, err))
					keptUnmounted = append(keptUnmounted, copy)
					continue
				}
				if evicted {
					remainingCopies--
					evictedAny = true
				} else {
					keptUnmounted = append(keptUnmounted, copy)
				}
			}
		} else {
			keptUnmounted = unmounted
		}

		if evictedAny {
			copiesGauge.Set(float64(remainingCopies))
			if updatedUsage, err := s.disk.Stats(); err != nil {
				passErrors = append(passErrors, err)
			} else {
				usage = updatedUsage
				recordDiskMetrics(usage)
			}
		}

		// Usage trigger: above high watermark, evict LRU copies until under low watermark.
		if s.opts.DiskHighWatermark > 0 && usage.usedPercent() >= float64(s.opts.DiskHighWatermark) {
			for _, copy := range keptUnmounted {
				if usage.usedPercent() < float64(s.opts.DiskLowWatermark) {
					break
				}
				evicted, err := s.tryEvictCopy(ctx, copy.filesystem, evictionTriggerUsage, nil)
				if err != nil {
					passErrors = append(passErrors, fmt.Errorf("evicting %s by usage: %w", copy.filesystem, err))
					continue
				}
				if !evicted {
					continue
				}
				remainingCopies--
				copiesGauge.Set(float64(remainingCopies))
				updatedUsage, err := s.disk.Stats()
				if err != nil {
					passErrors = append(passErrors, err)
					break
				}
				usage = updatedUsage
				recordDiskMetrics(usage)
			}
		}
	}

	if err := s.reconcileDiskPressureTaint(ctx, usage); err != nil {
		passErrors = append(passErrors, err)
	}
	if mountErr != nil {
		passErrors = append(passErrors, mountErr)
	}
	return errors.Join(passErrors...)
}

func recordDiskMetrics(usage diskStats) {
	diskUsedBytesGauge.Set(float64(usage.UsedBytes))
	diskTotalBytesGauge.Set(float64(usage.TotalBytes))
}

func (s *Service) reconcileDiskPressureTaint(ctx context.Context, usage diskStats) error {
	if s.opts.DiskHardWatermark == 0 || s.tainter == nil {
		return nil
	}
	usedPercent := usage.usedPercent()
	switch {
	case usedPercent >= float64(s.opts.DiskHardWatermark):
		changed, err := s.tainter.SetDiskPressure(ctx, true)
		if err != nil {
			return fmt.Errorf("tainting node for disk pressure: %w", err)
		}
		diskPressureGauge.Set(1)
		if changed {
			s.log.WarnContext(ctx, "tainted node for disk pressure", "node", s.opts.NodeName, "used_percent", usedPercent, "used_bytes", usage.UsedBytes, "total_bytes", usage.TotalBytes)
		}
	case usedPercent < float64(s.opts.DiskLowWatermark):
		changed, err := s.tainter.SetDiskPressure(ctx, false)
		if err != nil {
			return fmt.Errorf("removing disk pressure taint: %w", err)
		}
		diskPressureGauge.Set(0)
		if changed {
			s.log.InfoContext(ctx, "removed disk pressure taint from node", "node", s.opts.NodeName, "used_percent", usedPercent, "used_bytes", usage.UsedBytes, "total_bytes", usage.TotalBytes)
		}
	default:
		pressured, err := s.tainter.DiskPressure(ctx)
		if err != nil {
			return fmt.Errorf("reading node disk pressure taint: %w", err)
		}
		if pressured {
			diskPressureGauge.Set(1)
		} else {
			diskPressureGauge.Set(0)
		}
	}
	return nil
}

// listCopies returns every LOCAL copy held on this node's disk with its last-use timestamp.
func (s *Service) listCopies(ctx context.Context) ([]localCopy, error) {
	stateRoot := filepath.Join(s.directory, stateDirectory)
	var copies []localCopy
	walk := func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(path, stateSuffix) {
			return nil
		}
		relativePath, err := filepath.Rel(stateRoot, path)
		if err != nil {
			return nil
		}
		filesystemRn, err := pb.ParseFilesystemRn(strings.TrimSuffix(relativePath, stateSuffix))
		if err != nil {
			return nil
		}
		filesystem := filesystemRn.String()
		if _, err := os.Lstat(s.localPath(filesystem)); err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				s.log.WarnContext(ctx, "stating local copy", "filesystem", filesystem, "error", err)
			}
			return nil
		}
		state, err := s.readStateFile(filesystem)
		if err != nil {
			s.log.WarnContext(ctx, "reading state while listing copies", "filesystem", filesystem, "error", err)
			return nil
		}
		if state == nil {
			return nil
		}
		lastUseTime, err := copyLastUseTime(state, path)
		if err != nil {
			s.log.WarnContext(ctx, "reading last use time", "filesystem", filesystem, "error", err)
			return nil
		}
		copies = append(copies, localCopy{filesystem: filesystem, lastUseTime: lastUseTime})
		return nil
	}
	if err := filepath.WalkDir(stateRoot, walk); err != nil {
		return nil, fmt.Errorf("walking state directory: %w", err)
	}
	return copies, nil
}

// copyLastUseTime returns state's recorded last_use_time, falling back to the state file's mtime
// for copies created before last_use_time was recorded.
func copyLastUseTime(state *nodeservicepb.Copy, statePath string) (time.Time, error) {
	if state.GetLastUseTime() != nil {
		return state.GetLastUseTime().AsTime(), nil
	}
	info, err := os.Stat(statePath)
	if err != nil {
		return time.Time{}, err
	}
	return info.ModTime(), nil
}

// isLocalMounted reports whether filesystem is currently bind-mounted into any pod.
func (s *Service) isLocalMounted(filesystem string) (bool, error) {
	localRoot := filepath.Join(s.directory, localDirectory)
	targetToSource, err := s.mounter.ActiveBinds(localRoot)
	if err != nil {
		return false, err
	}
	expected := filepath.Clean(s.localPath(filesystem))
	for _, source := range targetToSource {
		if filepath.Clean(source) == expected {
			return true, nil
		}
	}
	return false, nil
}

// tryEvictCopy evicts filesystem if it is unmounted, still older than maxLastUse (when set), and
// has no unsnapshotted local changes.
func (s *Service) tryEvictCopy(ctx context.Context, filesystem, trigger string, maxLastUse *time.Time) (bool, error) {
	unlock := s.lockFilesystem(filesystem)
	defer unlock()

	state, err := s.readState(filesystem)
	if err != nil {
		return false, err
	}
	if state == nil {
		return false, nil
	}
	mounted, err := s.isLocalMounted(filesystem)
	if err != nil {
		return false, err
	}
	if mounted {
		return false, nil
	}
	if maxLastUse != nil {
		lastUseTime, err := copyLastUseTime(state, s.statePath(filesystem))
		if err != nil {
			return false, err
		}
		if !lastUseTime.Before(*maxLastUse) {
			return false, nil
		}
	}

	snapshotObjects, _, err := s.listSnapshotObjects(ctx, filesystem)
	if err != nil {
		return false, err
	}
	var latest int64
	if len(snapshotObjects) > 0 {
		latest = snapshotObjects[len(snapshotObjects)-1].sequence
	}
	if state.GetSequence() > latest && latest > 0 {
		s.log.WarnContext(ctx, "skipping eviction of copy ahead of object storage", "filesystem", filesystem, "sequence", state.GetSequence(), "latest", latest)
		return false, nil
	}
	// When state.Sequence <= latest, verify no unsnapshotted edits exist on disk.
	// When state.Sequence > 0 && latest == 0, the filesystem was purged from S3 on another node.
	if state.GetSequence() <= latest {
		root, err := os.OpenRoot(s.localPath(filesystem))
		if err != nil {
			return false, fmt.Errorf("opening copy: %w", err)
		}
		files, walkErr := walkCopy(root)
		root.Close()
		if walkErr != nil {
			return false, walkErr
		}
		if diff := diffCopy(state.GetFiles(), files); !diff.empty() {
			s.log.WarnContext(ctx, "skipping eviction of copy with unsnapshotted changes",
				"filesystem", filesystem,
				"added", len(diff.added),
				"changed", len(diff.changed),
				"deleted", len(diff.deleted),
			)
			return false, nil
		}
	}

	if err := s.removeCopy(ctx, filesystem); err != nil {
		return false, err
	}
	evictionsCounter.WithLabelValues(trigger).Inc()
	s.log.InfoContext(ctx, "evicted local copy", "filesystem", filesystem, "trigger", trigger, "sequence", state.GetSequence(), "latest", latest)
	return true, nil
}
