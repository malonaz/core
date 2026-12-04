package node_service

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

const (
	// cachesDirectory holds unpacked read-only cache seeds, one subdirectory per cache name.
	cachesDirectory = "caches"
	// overlaysDirectory holds per-pod writable upper and work directories for overlay mounts.
	overlaysDirectory = "overlays"
	// cacheVersionsDirectory holds immutable unpacked versions of a cache seed.
	cacheVersionsDirectory = "versions"
	// cacheCurrentLink is a relative symlink (versions/<id>) pointing to the active seed version.
	cacheCurrentLink = "current"
	// emptyLowerDirectory is an empty read-only directory used as lowerdir before a seed is synced.
	emptyLowerDirectory = "_empty"
	// defaultCacheSyncInterval is how often S3 is polled for updated cache seeds.
	defaultCacheSyncInterval = 5 * time.Minute
	// initialCacheSyncWait bounds how long a pod mount waits for an in-flight initial seed download.
	initialCacheSyncWait = 30 * time.Second
	// cacheSyncBackoffSeconds is the retry delay when a cache sync encounters a transient error.
	cacheSyncBackoffSeconds = 30
)

// validCacheName reports whether name is safe as a directory name and overlayfs mount option.
func validCacheName(name string) bool {
	if name == "" || len(name) > 63 {
		return false
	}
	for i := range len(name) {
		character := name[i]
		isAlphanumeric := (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9')
		if i == 0 && !isAlphanumeric {
			return false
		}
		if !isAlphanumeric && character != '-' && character != '_' && character != '.' {
			return false
		}
	}
	return true
}

func (r *runtime) cacheDir(name string) string {
	return filepath.Join(r.directory, cachesDirectory, name)
}

func (r *runtime) cacheVersionsDir(name string) string {
	return filepath.Join(r.directory, cachesDirectory, name, cacheVersionsDirectory)
}

func (r *runtime) cacheCurrentPath(name string) string {
	return filepath.Join(r.directory, cachesDirectory, name, cacheCurrentLink)
}

func (r *runtime) emptyLowerPath() string {
	return filepath.Join(r.directory, cachesDirectory, emptyLowerDirectory)
}

func (r *runtime) overlayPath(targetPath string) string {
	sum := sha256.Sum256([]byte(filepath.Clean(targetPath)))
	return filepath.Join(r.directory, overlaysDirectory, hex.EncodeToString(sum[:])[:20])
}

func cacheVersionID(etag string) string {
	sum := sha256.Sum256([]byte(etag))
	return hex.EncodeToString(sum[:])[:20]
}

// currentCacheLower resolves the active immutable version directory for name, or "" if none is unpacked.
func (r *runtime) currentCacheLower(name string) string {
	linkTarget, err := os.Readlink(r.cacheCurrentPath(name))
	if err != nil {
		return ""
	}
	resolved := linkTarget
	if !filepath.IsAbs(resolved) {
		resolved = filepath.Join(r.cacheDir(name), linkTarget)
	}
	resolved = filepath.Clean(resolved)
	info, err := os.Stat(resolved)
	if err != nil || !info.IsDir() {
		return ""
	}
	return resolved
}

// publishCache mounts a per-pod overlayfs at targetPath backed by the node's unpacked cache seed.
// If the seed is not yet available, it mounts an overlay over an empty lowerdir so pod start never blocks on S3.
func (s *Service) publishCache(ctx context.Context, cacheName, targetPath string, quotaBytes int64, readOnly bool) error {
	if _, configured := s.cacheNameToKey[cacheName]; configured && s.initialCacheSyncDone != nil {
		s.cacheMutex.RLock()
		hasLower := s.currentCacheLower(cacheName) != ""
		s.cacheMutex.RUnlock()
		if !hasLower {
			timer := time.NewTimer(initialCacheSyncWait)
			select {
			case <-s.initialCacheSyncDone:
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return status.Errorf(codes.Canceled, "waiting for cache %s: %v", cacheName, ctx.Err()).Err()
			}
			timer.Stop()
		}
	}

	overlayDir := s.overlayPath(targetPath)
	if _, err := os.Lstat(overlayDir); err == nil {
		if err := s.removeOverlayDir(ctx, overlayDir); err != nil {
			return status.Errorf(codes.Internal, "clearing stale overlay for %s: %v", cacheName, err).Err()
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return status.Errorf(codes.Internal, "stating overlay for %s: %v", cacheName, err).Err()
	}

	if err := os.MkdirAll(overlayDir, 0o755); err != nil {
		return status.Errorf(codes.Internal, "creating overlay for %s: %v", cacheName, err).Err()
	}
	cleanupOnError := func() {
		if err := s.removeOverlayDir(ctx, overlayDir); err != nil {
			s.log.WarnContext(ctx, "cleaning up failed overlay", "cache", cacheName, "overlay", overlayDir, "error", err)
		}
	}

	if quotaBytes > 0 {
		project, err := s.allocateProject()
		if err != nil {
			cleanupOnError()
			return status.Errorf(codes.Internal, "allocating project for cache %s: %v", cacheName, err).Err()
		}
		// Set on the overlay parent before creating upper and work so both inherit the same project id.
		if err := s.quotas.SetProject(overlayDir, project); err != nil {
			cleanupOnError()
			return status.Errorf(codes.Internal, "setting project for cache %s: %v", cacheName, err).Err()
		}
		if err := s.quotas.SetLimit(project, quotaBytes); err != nil {
			cleanupOnError()
			return status.Errorf(codes.Internal, "setting limit for cache %s: %v", cacheName, err).Err()
		}
	}

	upperDir := filepath.Join(overlayDir, "upper")
	workDir := filepath.Join(overlayDir, "work")
	if err := os.Mkdir(upperDir, 0o755); err != nil {
		cleanupOnError()
		return status.Errorf(codes.Internal, "creating overlay upper for %s: %v", cacheName, err).Err()
	}
	if err := os.Mkdir(workDir, 0o755); err != nil {
		cleanupOnError()
		return status.Errorf(codes.Internal, "creating overlay work for %s: %v", cacheName, err).Err()
	}
	if err := os.MkdirAll(targetPath, 0o750); err != nil {
		cleanupOnError()
		return status.Errorf(codes.Internal, "creating target: %v", err).Err()
	}

	// Hold RLock across resolving lowerdir and mounting so GC cannot remove lowerdir mid-mount.
	s.cacheMutex.RLock()
	lowerDir := s.currentCacheLower(cacheName)
	mode := "overlay"
	if lowerDir == "" {
		lowerDir = s.emptyLowerPath()
		mode = "empty"
	}
	mountErr := s.mounter.Overlay(lowerDir, upperDir, workDir, targetPath, readOnly)
	s.cacheMutex.RUnlock()
	if mountErr != nil {
		cleanupOnError()
		return status.Errorf(codes.Internal, "mounting cache %s: %v", cacheName, mountErr).Err()
	}

	cacheMountsCounter.WithLabelValues(cacheName, mode).Inc()
	if mode == "empty" {
		s.log.WarnContext(ctx, "cache seed not ready, mounted empty overlay", "cache", cacheName, "target", targetPath, "read_only", readOnly)
	} else {
		s.log.InfoContext(ctx, "mounted cache overlay", "cache", cacheName, "lower", lowerDir, "target", targetPath, "read_only", readOnly)
	}
	return nil
}

// cleanupOverlay removes the per-pod overlay directory for targetPath if one exists.
func (s *Service) cleanupOverlay(ctx context.Context, targetPath string) error {
	overlayDir := s.overlayPath(targetPath)
	if _, err := os.Lstat(overlayDir); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("stating overlay: %w", err)
	}
	return s.removeOverlayDir(ctx, overlayDir)
}

// removeOverlayDir deletes an overlay's upper and work directories and releases its XFS project limit.
func (s *Service) removeOverlayDir(ctx context.Context, overlayDir string) error {
	project, err := s.quotas.Project(overlayDir)
	if err != nil {
		s.log.WarnContext(ctx, "reading overlay project before removal: project keeps its limits", "overlay", overlayDir, "error", err)
		project = 0
	}
	temporaryPath := filepath.Join(s.directory, temporaryDirectory, uuid.MustNewV7().String())
	if err := os.Rename(overlayDir, temporaryPath); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("moving overlay aside: %w", err)
		}
	} else if err := makeWritableAndRemoveAll(temporaryPath); err != nil {
		return fmt.Errorf("removing overlay: %w", err)
	}
	if project != 0 {
		if err := s.quotas.SetLimit(project, 0); err != nil {
			return err
		}
	}
	return nil
}

// gcOrphanedOverlays removes any per-pod overlay directories not backed by an active mount.
// Called once during startup before CSI begins serving new mounts.
func (s *Service) gcOrphanedOverlays(ctx context.Context) {
	overlaysRoot := filepath.Join(s.directory, overlaysDirectory)
	entries, err := os.ReadDir(overlaysRoot)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			s.log.WarnContext(ctx, "listing overlays for startup gc", "error", err)
		}
		return
	}
	if len(entries) == 0 {
		return
	}
	active, err := s.mounter.ActiveOverlays()
	if err != nil {
		s.log.WarnContext(ctx, "reading active overlays for startup gc, skipping", "error", err)
		return
	}
	for _, entry := range entries {
		overlayDir := filepath.Join(overlaysRoot, entry.Name())
		upperDir := filepath.Clean(filepath.Join(overlayDir, "upper"))
		if _, mounted := active.upperDirSet[upperDir]; mounted {
			continue
		}
		if err := s.removeOverlayDir(ctx, overlayDir); err != nil {
			s.log.WarnContext(ctx, "removing orphaned overlay", "overlay", overlayDir, "error", err)
		}
	}
}

// syncCaches checks S3 for updates to every configured cache seed.
func (s *Service) syncCaches(ctx context.Context) error {
	defer s.markInitialCacheSyncDone()
	names := slices.Sorted(maps.Keys(s.cacheNameToKey))
	var syncErrors []error
	for _, name := range names {
		if err := s.syncCache(ctx, name, s.cacheNameToKey[name]); err != nil {
			syncErrors = append(syncErrors, fmt.Errorf("syncing cache %s: %w", name, err))
		}
	}
	return errors.Join(syncErrors...)
}

func (r *runtime) markInitialCacheSyncDone() {
	if r.initialCacheSyncDone == nil {
		return
	}
	r.initialCacheSyncOnce.Do(func() {
		close(r.initialCacheSyncDone)
	})
}

// syncCache downloads and unpacks key into an immutable version directory when its S3 ETag changes,
// atomically swaps the current symlink, and removes unmounted older versions.
func (s *Service) syncCache(ctx context.Context, name, key string) (err error) {
	timer := newOperationTimer(operationCacheSync, "cache", name, "key", key)
	defer func() { s.endOperation(ctx, timer, err) }()

	info, err := s.objects.Head(ctx, key)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			cacheSyncCounter.WithLabelValues(name, "missing").Inc()
			timer.with("outcome", "missing")
			return nil
		}
		return err
	}
	timer.phase("head")
	if info.ETag == "" {
		return fmt.Errorf("empty ETag for %s", key)
	}
	version := cacheVersionID(info.ETag)
	versionPath := filepath.Join(s.cacheVersionsDir(name), version)
	timer.with("version", version)

	s.cacheMutex.RLock()
	alreadyCurrent := s.currentCacheLower(name) == versionPath
	s.cacheMutex.RUnlock()
	if alreadyCurrent {
		s.gcCacheVersions(ctx, name, version)
		cacheSyncCounter.WithLabelValues(name, "unchanged").Inc()
		timer.with("outcome", "unchanged")
		return nil
	}

	if _, statErr := os.Stat(versionPath); errors.Is(statErr, fs.ErrNotExist) {
		if err := s.downloadAndExtractCache(ctx, name, key, versionPath, info.Size); err != nil {
			return err
		}
		timer.phase("download_extract")
		cacheSyncBytesCounter.WithLabelValues(name).Add(float64(info.Size))
		timer.with("bytes", info.Size)
	} else if statErr != nil {
		return fmt.Errorf("stating version %s: %w", version, statErr)
	}

	if err := s.swapCacheCurrent(name, version); err != nil {
		return err
	}
	timer.phase("swap")
	s.gcCacheVersions(ctx, name, version)
	timer.phase("gc")
	cacheSyncCounter.WithLabelValues(name, "updated").Inc()
	timer.with("outcome", "updated")
	return nil
}

func (s *Service) downloadAndExtractCache(ctx context.Context, name, key, versionPath string, size int64) error {
	temporaryPath := filepath.Join(s.directory, temporaryDirectory, "cache-"+uuid.MustNewV7().String())
	if err := os.Mkdir(temporaryPath, 0o755); err != nil {
		return fmt.Errorf("creating temp cache directory: %w", err)
	}
	defer func() {
		if temporaryPath != "" {
			if err := makeWritableAndRemoveAll(temporaryPath); err != nil {
				s.log.WarnContext(ctx, "removing failed cache extraction", "cache", name, "path", temporaryPath, "error", err)
			}
		}
	}()

	root, err := os.OpenRoot(temporaryPath)
	if err != nil {
		return fmt.Errorf("opening temp cache directory: %w", err)
	}
	reader, err := s.objects.Get(ctx, key)
	if err != nil {
		root.Close()
		return err
	}
	extractErr := extractTarZst(root, reader)
	closeErr := reader.Close()
	rootCloseErr := root.Close()
	if extractErr != nil {
		return fmt.Errorf("extracting %s (%d bytes): %w", key, size, extractErr)
	}
	if closeErr != nil {
		return fmt.Errorf("closing %s: %w", key, closeErr)
	}
	if rootCloseErr != nil {
		return fmt.Errorf("closing temp cache root: %w", rootCloseErr)
	}

	if err := os.MkdirAll(s.cacheVersionsDir(name), 0o755); err != nil {
		return fmt.Errorf("creating versions directory: %w", err)
	}
	if err := os.Rename(temporaryPath, versionPath); err != nil {
		// Another attempt already placed this immutable version.
		if _, statErr := os.Stat(versionPath); statErr == nil {
			return nil
		}
		return fmt.Errorf("moving version in: %w", err)
	}
	temporaryPath = ""
	return nil
}

func (s *Service) swapCacheCurrent(name, version string) error {
	if err := os.MkdirAll(s.cacheDir(name), 0o755); err != nil {
		return fmt.Errorf("creating cache directory: %w", err)
	}
	temporaryLink := filepath.Join(s.cacheDir(name), ".current."+uuid.MustNewV7().String())
	relativeTarget := filepath.Join(cacheVersionsDirectory, version)
	if err := os.Symlink(relativeTarget, temporaryLink); err != nil {
		return fmt.Errorf("creating cache symlink: %w", err)
	}
	s.cacheMutex.Lock()
	err := os.Rename(temporaryLink, s.cacheCurrentPath(name))
	s.cacheMutex.Unlock()
	if err != nil {
		os.Remove(temporaryLink)
		return fmt.Errorf("swapping cache symlink: %w", err)
	}
	return nil
}

// gcCacheVersions removes older versions of name that are not referenced by any mounted overlay.
func (s *Service) gcCacheVersions(ctx context.Context, name, keepVersion string) {
	versionsDir := s.cacheVersionsDir(name)
	var toDelete []string

	s.cacheMutex.Lock()
	entries, err := os.ReadDir(versionsDir)
	if err != nil {
		s.cacheMutex.Unlock()
		if !errors.Is(err, fs.ErrNotExist) {
			s.log.WarnContext(ctx, "listing cache versions for gc", "cache", name, "error", err)
		}
		return
	}
	var candidates []string
	for _, entry := range entries {
		if entry.Name() == keepVersion {
			continue
		}
		candidates = append(candidates, entry.Name())
	}
	if len(candidates) == 0 {
		s.cacheMutex.Unlock()
		return
	}
	active, err := s.mounter.ActiveOverlays()
	if err != nil {
		s.cacheMutex.Unlock()
		s.log.WarnContext(ctx, "reading active overlays for cache gc, skipping", "cache", name, "error", err)
		return
	}
	for _, candidate := range candidates {
		versionPath := filepath.Clean(filepath.Join(versionsDir, candidate))
		if _, mounted := active.lowerDirSet[versionPath]; mounted {
			continue
		}
		temporaryPath := filepath.Join(s.directory, temporaryDirectory, "gc-"+uuid.MustNewV7().String())
		if err := os.Rename(versionPath, temporaryPath); err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				s.log.WarnContext(ctx, "moving stale cache version aside", "cache", name, "version", candidate, "error", err)
			}
			continue
		}
		toDelete = append(toDelete, temporaryPath)
	}
	s.cacheMutex.Unlock()

	for _, temporaryPath := range toDelete {
		if err := makeWritableAndRemoveAll(temporaryPath); err != nil {
			s.log.WarnContext(ctx, "removing stale cache version", "cache", name, "path", temporaryPath, "error", err)
		}
	}
}

type deferredDirMode struct {
	path string
	mode fs.FileMode
}

// extractTarZst extracts a plain zstd-compressed tar stream into root, deferring read-only
// directory permissions until after their children are written.
func extractTarZst(root *os.Root, reader io.Reader) error {
	decoder, err := zstd.NewReader(reader)
	if err != nil {
		return fmt.Errorf("creating zstd reader: %w", err)
	}
	defer decoder.Close()
	tarReader := tar.NewReader(decoder)
	var dirModes []deferredDirMode
	for {
		tarHeader, err := tarReader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("reading tar: %w", err)
		}
		deferred, err := extractCacheEntry(root, tarReader, tarHeader)
		if err != nil {
			return fmt.Errorf("extracting %s: %w", tarHeader.Name, err)
		}
		if deferred != nil {
			dirModes = append(dirModes, *deferred)
		}
	}
	// Apply deepest directories first so read-only parents do not block chmod on children.
	slices.SortFunc(dirModes, func(a, b deferredDirMode) int {
		depthA := strings.Count(a.path, string(filepath.Separator))
		depthB := strings.Count(b.path, string(filepath.Separator))
		if depthA != depthB {
			return depthB - depthA
		}
		return len(b.path) - len(a.path)
	})
	for _, entry := range dirModes {
		if err := root.Chmod(entry.path, entry.mode); err != nil {
			return fmt.Errorf("chmod %s: %w", entry.path, err)
		}
	}
	return nil
}

func extractCacheEntry(root *os.Root, tarReader *tar.Reader, tarHeader *tar.Header) (*deferredDirMode, error) {
	path := filepath.Clean(tarHeader.Name)
	if path == "." {
		return nil, nil
	}
	if !filepath.IsLocal(path) {
		return nil, fmt.Errorf("path is not local")
	}
	mode := fs.FileMode(tarHeader.Mode).Perm()
	if parent := filepath.Dir(path); parent != "." {
		if err := root.MkdirAll(parent, 0o755); err != nil {
			return nil, err
		}
	}
	info, err := root.Lstat(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	exists := err == nil
	if exists && !(tarHeader.Typeflag == tar.TypeDir && info.IsDir()) {
		if err := root.RemoveAll(path); err != nil {
			return nil, err
		}
		exists = false
	}

	switch tarHeader.Typeflag {
	case tar.TypeDir:
		if !exists {
			if err := root.Mkdir(path, 0o755); err != nil {
				return nil, err
			}
		}
		if mode != 0o755 {
			return &deferredDirMode{path: path, mode: mode}, nil
		}
		return nil, nil
	case tar.TypeSymlink:
		return nil, root.Symlink(tarHeader.Linkname, path)
	case tar.TypeLink:
		linkTarget := filepath.Clean(tarHeader.Linkname)
		if !filepath.IsLocal(linkTarget) {
			return nil, fmt.Errorf("link target %q is not local", tarHeader.Linkname)
		}
		return nil, root.Link(linkTarget, path)
	case tar.TypeReg, tar.TypeRegA:
		if tarHeader.Size < 0 {
			return nil, fmt.Errorf("negative file size %d", tarHeader.Size)
		}
		file, err := root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, mode|0o200)
		if err != nil {
			return nil, err
		}
		if _, err := io.CopyN(file, tarReader, tarHeader.Size); err != nil {
			file.Close()
			return nil, err
		}
		if err := file.Close(); err != nil {
			return nil, err
		}
		if err := root.Chmod(path, mode); err != nil {
			return nil, err
		}
		if err := root.Chtimes(path, tarHeader.AccessTime, tarHeader.ModTime); err != nil {
			return nil, err
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("unsupported entry type %q", tarHeader.Typeflag)
	}
}

// makeWritableAndRemoveAll removes path even when it contains read-only directories (such as Go module trees).
// WalkDir does not follow symlinks, so chmod touches only real directories inside path.
func makeWritableAndRemoveAll(path string) error {
	walk := func(entryPath string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if entry.IsDir() {
			if chmodErr := os.Chmod(entryPath, 0o700); chmodErr != nil && !errors.Is(chmodErr, fs.ErrNotExist) {
				return chmodErr
			}
		}
		return nil
	}
	if err := filepath.WalkDir(path, walk); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.RemoveAll(path)
}
