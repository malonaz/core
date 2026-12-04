package node_service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/uuid"
)

const (
	cachesDirectory         = "caches"
	overlaysDirectory       = "overlays"
	cacheVersionsDirectory  = "versions"
	cacheCurrentLink        = "current"
	emptyLowerDirectory     = "_empty"
	cacheSyncInterval       = 5 * time.Minute
	cacheSyncBackoffSeconds = 30
)

func validCacheName(name string) bool {
	if name == "" || len(name) > 63 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		alnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if (i == 0 && !alnum) || (!alnum && c != '-' && c != '_' && c != '.') {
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
	if info, err := os.Stat(resolved); err != nil || !info.IsDir() {
		return ""
	}
	return resolved
}

// publishCache mounts a per-pod overlayfs at targetPath backed by the node's unpacked cache seed,
// falling back to an empty lowerdir when the seed is not yet synced.
func (s *Service) publishCache(ctx context.Context, cacheName, targetPath string, readOnly bool) error {
	overlayDir := s.overlayPath(targetPath)
	if err := os.RemoveAll(overlayDir); err != nil {
		return status.Errorf(codes.Internal, "clearing overlay for %s: %v", cacheName, err).Err()
	}
	upperDir := filepath.Join(overlayDir, "upper")
	workDir := filepath.Join(overlayDir, "work")
	for _, directory := range []string{upperDir, workDir} {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			_ = os.RemoveAll(overlayDir)
			return status.Errorf(codes.Internal, "creating overlay for %s: %v", cacheName, err).Err()
		}
	}
	if err := os.MkdirAll(targetPath, 0o750); err != nil {
		_ = os.RemoveAll(overlayDir)
		return status.Errorf(codes.Internal, "creating target: %v", err).Err()
	}

	// Hold RLock across resolving lowerdir and mounting so GC cannot remove lowerdir mid-mount.
	s.cacheMutex.RLock()
	lowerDir := s.currentCacheLower(cacheName)
	seeded := lowerDir != ""
	if !seeded {
		lowerDir = s.emptyLowerPath()
	}
	mountErr := s.mounter.Overlay(lowerDir, upperDir, workDir, targetPath, readOnly)
	s.cacheMutex.RUnlock()
	if mountErr != nil {
		_ = os.RemoveAll(overlayDir)
		return status.Errorf(codes.Internal, "mounting cache %s: %v", cacheName, mountErr).Err()
	}
	if !seeded {
		s.log.WarnContext(ctx, "cache seed not ready, mounted empty overlay", "cache", cacheName, "target", targetPath)
	} else {
		s.log.InfoContext(ctx, "mounted cache overlay", "cache", cacheName, "lower", lowerDir, "target", targetPath)
	}
	return nil
}

// syncCaches checks S3 for updates to every configured cache seed.
func (s *Service) syncCaches(ctx context.Context) error {
	var syncErrors []error
	for _, name := range slices.Sorted(maps.Keys(s.cacheNameToKey)) {
		if err := s.syncCache(ctx, name, s.cacheNameToKey[name]); err != nil {
			syncErrors = append(syncErrors, fmt.Errorf("syncing cache %s: %w", name, err))
		}
	}
	return errors.Join(syncErrors...)
}

// syncCache downloads and unpacks key into an immutable version directory when its S3 ETag changes,
// atomically swaps the current symlink, and removes unmounted older versions.
func (s *Service) syncCache(ctx context.Context, name, key string) error {
	info, err := s.objects.Head(ctx, key)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.ETag == "" {
		return fmt.Errorf("empty ETag for %s", key)
	}
	version := cacheVersionID(info.ETag)
	versionPath := filepath.Join(s.cacheVersionsDir(name), version)

	s.cacheMutex.RLock()
	alreadyCurrent := s.currentCacheLower(name) == versionPath
	s.cacheMutex.RUnlock()
	if alreadyCurrent {
		s.gcCacheVersions(ctx, name, version)
		return nil
	}

	if _, err := os.Stat(versionPath); errors.Is(err, fs.ErrNotExist) {
		if err := s.downloadAndExtractCache(ctx, key, versionPath); err != nil {
			return err
		}
	} else if err != nil {
		return fmt.Errorf("stating version %s: %w", version, err)
	}

	if err := os.MkdirAll(s.cacheDir(name), 0o755); err != nil {
		return fmt.Errorf("creating cache directory: %w", err)
	}
	temporaryLink := filepath.Join(s.cacheDir(name), ".current."+uuid.MustNewV7().String())
	if err := os.Symlink(filepath.Join(cacheVersionsDirectory, version), temporaryLink); err != nil {
		return fmt.Errorf("creating cache symlink: %w", err)
	}
	s.cacheMutex.Lock()
	err = os.Rename(temporaryLink, s.cacheCurrentPath(name))
	s.cacheMutex.Unlock()
	if err != nil {
		_ = os.Remove(temporaryLink)
		return fmt.Errorf("swapping cache symlink: %w", err)
	}
	s.log.InfoContext(ctx, "updated cache seed", "cache", name, "version", version, "bytes", info.Size)
	s.gcCacheVersions(ctx, name, version)
	return nil
}

func (s *Service) downloadAndExtractCache(ctx context.Context, key, versionPath string) error {
	temporaryPath := filepath.Join(s.directory, temporaryDirectory, "cache-"+uuid.MustNewV7().String())
	if err := os.Mkdir(temporaryPath, 0o755); err != nil {
		return fmt.Errorf("creating temp cache directory: %w", err)
	}
	defer func() {
		if temporaryPath != "" {
			_ = os.RemoveAll(temporaryPath)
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
		return fmt.Errorf("extracting %s: %w", key, extractErr)
	}
	if closeErr != nil {
		return fmt.Errorf("closing %s: %w", key, closeErr)
	}
	if rootCloseErr != nil {
		return fmt.Errorf("closing temp cache root: %w", rootCloseErr)
	}
	if err := os.MkdirAll(filepath.Dir(versionPath), 0o755); err != nil {
		return fmt.Errorf("creating versions directory: %w", err)
	}
	if err := os.Rename(temporaryPath, versionPath); err != nil {
		if _, statErr := os.Stat(versionPath); statErr == nil {
			return nil
		}
		return fmt.Errorf("moving version in: %w", err)
	}
	temporaryPath = ""
	return nil
}

// gcCacheVersions removes older versions of name not referenced by any mounted overlay.
func (s *Service) gcCacheVersions(ctx context.Context, name, keepVersion string) {
	versionsDir := s.cacheVersionsDir(name)
	var toDelete []string

	s.cacheMutex.Lock()
	entries, err := os.ReadDir(versionsDir)
	if err != nil || len(entries) <= 1 {
		s.cacheMutex.Unlock()
		return
	}
	activeLowers, err := s.mounter.ActiveOverlayLowers()
	if err != nil {
		s.cacheMutex.Unlock()
		s.log.WarnContext(ctx, "reading active overlays for cache gc, skipping", "cache", name, "error", err)
		return
	}
	for _, entry := range entries {
		if entry.Name() == keepVersion {
			continue
		}
		versionPath := filepath.Clean(filepath.Join(versionsDir, entry.Name()))
		if _, mounted := activeLowers[versionPath]; mounted {
			continue
		}
		temporaryPath := filepath.Join(s.directory, temporaryDirectory, "gc-"+uuid.MustNewV7().String())
		if err := os.Rename(versionPath, temporaryPath); err == nil {
			toDelete = append(toDelete, temporaryPath)
		}
	}
	s.cacheMutex.Unlock()

	for _, temporaryPath := range toDelete {
		if err := os.RemoveAll(temporaryPath); err != nil {
			s.log.WarnContext(ctx, "removing stale cache version", "cache", name, "path", temporaryPath, "error", err)
		}
	}
}
