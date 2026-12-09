package node_service

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sync/errgroup"

	"github.com/malonaz/core/go/uuid"
)

const (
	// restoreDownloadConcurrency bounds parallel snapshot downloads during a restore.
	restoreDownloadConcurrency = 16
	// restoreExtractConcurrency bounds parallel file extractions during a restore.
	restoreExtractConcurrency = 16
	// extractBufferSize is the per-worker copy buffer for extracting regular files.
	extractBufferSize = 32 * 1024
)

type indexedEntry struct {
	path   string
	header *tar.Header
	offset int64
}

type downloadedSnapshot struct {
	file    *os.File
	header  *snapshotHeader
	entries []indexedEntry
}

type plannedEntry struct {
	snapshotIndex int
	path          string
	header        *tar.Header
	offset        int64
}

type restorePlan struct {
	directories  []plannedEntry
	symlinks     []plannedEntry
	regularFiles []plannedEntry
	hardLinks    []plannedEntry
}

// snapshotChain returns the last full snapshot at or before targetSequence and every incremental
// after it up to targetSequence, or nil when snapshotObjects is empty.
func snapshotChain(snapshotObjects []snapshotObject, targetSequence int64) ([]snapshotObject, error) {
	if len(snapshotObjects) == 0 {
		return nil, nil
	}
	end := -1
	for index := len(snapshotObjects) - 1; index >= 0; index-- {
		if snapshotObjects[index].sequence <= targetSequence {
			end = index
			break
		}
	}
	if end < 0 {
		return nil, fmt.Errorf("no snapshot at or before sequence %d", targetSequence)
	}
	for index := end; index >= 0; index-- {
		if snapshotObjects[index].full {
			return snapshotObjects[index : end+1], nil
		}
	}
	return nil, fmt.Errorf("no full snapshot at or before sequence %d", targetSequence)
}

// restoreChain downloads chain's snapshots in parallel into tmp/ on the node's disk, resolves each
// path's final version across the chain, and extracts surviving entries once into root.
func (s *Service) restoreChain(ctx context.Context, timer *operationTimer, root *os.Root, chain []snapshotObject) (int64, error) {
	if len(chain) == 0 {
		return 0, nil
	}
	downloadDirectory := filepath.Join(s.directory, temporaryDirectory, "restore-"+uuid.MustNewV7().String())
	if err := os.Mkdir(downloadDirectory, 0o755); err != nil {
		return 0, fmt.Errorf("creating restore download directory: %w", err)
	}
	defer os.RemoveAll(downloadDirectory)

	downloaded := make([]*downloadedSnapshot, len(chain))
	defer func() {
		for _, snapshot := range downloaded {
			if snapshot != nil && snapshot.file != nil {
				snapshot.file.Close()
			}
		}
	}()

	eg, ctxEg := errgroup.WithContext(ctx)
	eg.SetLimit(restoreDownloadConcurrency)
	for index, snapshot := range chain {
		eg.Go(func() error {
			downloadedSnapshot, err := s.downloadAndIndexSnapshot(ctxEg, downloadDirectory, index, snapshot.key)
			if err != nil {
				return err
			}
			downloaded[index] = downloadedSnapshot
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return 0, err
	}
	if timer != nil {
		timer.phase("download")
	}

	plan, err := planRestore(downloaded)
	if err != nil {
		return 0, err
	}
	if err := extractRestorePlan(ctx, root, downloaded, plan); err != nil {
		return 0, err
	}
	if timer != nil {
		timer.phase("extract")
	}

	var restoreBytes int64
	for _, snapshot := range chain {
		restoreBytes += snapshot.size
	}
	return restoreBytes, nil
}

func (s *Service) downloadAndIndexSnapshot(ctx context.Context, downloadDirectory string, index int, key string) (*downloadedSnapshot, error) {
	reader, err := s.objects.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	filePath := filepath.Join(downloadDirectory, fmt.Sprintf("%04d.tar", index))
	file, err := os.OpenFile(filePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fmt.Errorf("creating temporary tar for %s: %w", key, err)
	}
	closeOnError := true
	defer func() {
		if closeOnError {
			file.Close()
		}
	}()

	decoder, err := zstd.NewReader(reader)
	if err != nil {
		return nil, fmt.Errorf("restoring %s: creating zstd reader: %w", key, err)
	}
	defer decoder.Close()

	fileSize, err := io.Copy(file, decoder)
	if err != nil {
		return nil, fmt.Errorf("restoring %s: decompressing snapshot: %w", key, err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("restoring %s: rewinding tar: %w", key, err)
	}

	header, entries, err := indexSnapshotTar(file, fileSize)
	if err != nil {
		return nil, fmt.Errorf("restoring %s: %w", key, err)
	}
	closeOnError = false
	return &downloadedSnapshot{
		file:    file,
		header:  header,
		entries: entries,
	}, nil
}

// indexSnapshotTar reads a decompressed snapshot tar's header and records each entry's byte offset.
func indexSnapshotTar(file *os.File, fileSize int64) (*snapshotHeader, []indexedEntry, error) {
	tarReader := tar.NewReader(file)
	header, err := readSnapshotHeader(tarReader)
	if err != nil {
		return nil, nil, err
	}
	var entries []indexedEntry
	for {
		tarHeader, err := tarReader.Next()
		if errors.Is(err, io.EOF) {
			return header, entries, nil
		}
		if err != nil {
			return nil, nil, fmt.Errorf("reading tar: %w", err)
		}
		path := filepath.Clean(tarHeader.Name)
		if path == "." {
			continue
		}
		if !filepath.IsLocal(path) {
			return nil, nil, fmt.Errorf("extracting %s: path is not local", tarHeader.Name)
		}
		var offset int64
		switch tarHeader.Typeflag {
		case tar.TypeReg, tar.TypeRegA:
			offset, err = file.Seek(0, io.SeekCurrent)
			if err != nil {
				return nil, nil, fmt.Errorf("locating %s: %w", tarHeader.Name, err)
			}
			if tarHeader.Size < 0 || offset+tarHeader.Size > fileSize {
				return nil, nil, fmt.Errorf("reading tar: %s: %w", tarHeader.Name, io.ErrUnexpectedEOF)
			}
		case tar.TypeDir, tar.TypeSymlink:
		case tar.TypeLink:
			linkTarget := filepath.Clean(tarHeader.Linkname)
			if !filepath.IsLocal(linkTarget) {
				return nil, nil, fmt.Errorf("extracting %s: link target %q is not local", tarHeader.Name, tarHeader.Linkname)
			}
		default:
			return nil, nil, fmt.Errorf("extracting %s: unsupported entry type %q", tarHeader.Name, tarHeader.Typeflag)
		}
		entries = append(entries, indexedEntry{
			path:   path,
			header: tarHeader,
			offset: offset,
		})
	}
}

// planRestore replays deletes and overwrites in chain order so each surviving path is extracted once.
func planRestore(downloaded []*downloadedSnapshot) (*restorePlan, error) {
	pathToEntry := map[string]plannedEntry{}
	for snapshotIndex, snapshot := range downloaded {
		if len(snapshot.header.Deleted) > 0 {
			deletedPathSet := make(map[string]struct{}, len(snapshot.header.Deleted))
			for _, rawPath := range snapshot.header.Deleted {
				if !filepath.IsLocal(rawPath) {
					return nil, fmt.Errorf("deleted path %q is not local", rawPath)
				}
				deletedPathSet[filepath.Clean(rawPath)] = struct{}{}
			}
			deleteSubtrees(pathToEntry, deletedPathSet)
		}

		var replacedDirectorySet map[string]struct{}
		for _, entry := range snapshot.entries {
			if existing, ok := pathToEntry[entry.path]; ok &&
				existing.header.Typeflag == tar.TypeDir &&
				entry.header.Typeflag != tar.TypeDir {
				if replacedDirectorySet == nil {
					replacedDirectorySet = map[string]struct{}{}
				}
				replacedDirectorySet[entry.path] = struct{}{}
			}
			pathToEntry[entry.path] = plannedEntry{
				snapshotIndex: snapshotIndex,
				path:          entry.path,
				header:        entry.header,
				offset:        entry.offset,
			}
		}
		if len(replacedDirectorySet) > 0 {
			deleteDescendants(pathToEntry, replacedDirectorySet)
		}
	}

	plan := &restorePlan{}
	for _, entry := range pathToEntry {
		switch entry.header.Typeflag {
		case tar.TypeDir:
			plan.directories = append(plan.directories, entry)
		case tar.TypeSymlink:
			plan.symlinks = append(plan.symlinks, entry)
		case tar.TypeReg, tar.TypeRegA:
			plan.regularFiles = append(plan.regularFiles, entry)
		case tar.TypeLink:
			plan.hardLinks = append(plan.hardLinks, entry)
		}
	}
	compareEntryPath := func(a, b plannedEntry) int { return strings.Compare(a.path, b.path) }
	slices.SortFunc(plan.directories, compareEntryPath)
	slices.SortFunc(plan.symlinks, compareEntryPath)
	slices.SortFunc(plan.regularFiles, compareEntryPath)
	slices.SortFunc(plan.hardLinks, compareEntryPath)
	return plan, nil
}

func deleteSubtrees(pathToEntry map[string]plannedEntry, deletedPathSet map[string]struct{}) {
	if _, ok := deletedPathSet["."]; ok {
		clear(pathToEntry)
		return
	}
	for path := range pathToEntry {
		if _, ok := deletedPathSet[path]; ok || hasAncestorInSet(path, deletedPathSet) {
			delete(pathToEntry, path)
		}
	}
}

func deleteDescendants(pathToEntry map[string]plannedEntry, directorySet map[string]struct{}) {
	for path := range pathToEntry {
		if hasAncestorInSet(path, directorySet) {
			delete(pathToEntry, path)
		}
	}
}

func hasAncestorInSet(path string, pathSet map[string]struct{}) bool {
	for index := strings.IndexByte(path, '/'); index >= 0; {
		if _, ok := pathSet[path[:index]]; ok {
			return true
		}
		next := strings.IndexByte(path[index+1:], '/')
		if next < 0 {
			return false
		}
		index += 1 + next
	}
	return false
}

func extractRestorePlan(ctx context.Context, root *os.Root, downloaded []*downloadedSnapshot, plan *restorePlan) error {
	// Explicit directories first (parents before children), writable until final permissions are applied.
	for _, entry := range plan.directories {
		if parent := filepath.Dir(entry.path); parent != "." {
			if err := root.MkdirAll(parent, 0o755); err != nil {
				return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
			}
		}
		if err := root.Mkdir(entry.path, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
		}
	}

	// Symlinks before regular files so os.Root rejects any file path traversing a symlink outside root.
	for _, entry := range plan.symlinks {
		if parent := filepath.Dir(entry.path); parent != "." {
			if err := root.MkdirAll(parent, 0o755); err != nil {
				return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
			}
		}
		if err := root.Symlink(entry.header.Linkname, entry.path); err != nil {
			return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
		}
		if err := root.Lchown(entry.path, entry.header.Uid, entry.header.Gid); err != nil {
			return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
		}
	}

	// Implicit parent directories of regular files before parallel writes avoid concurrent MkdirAll races.
	parentDirectorySet := map[string]struct{}{}
	for _, entry := range plan.regularFiles {
		if parent := filepath.Dir(entry.path); parent != "." {
			parentDirectorySet[parent] = struct{}{}
		}
	}
	if len(parentDirectorySet) > 0 {
		parentDirectories := make([]string, 0, len(parentDirectorySet))
		for directory := range parentDirectorySet {
			parentDirectories = append(parentDirectories, directory)
		}
		slices.Sort(parentDirectories)
		for _, directory := range parentDirectories {
			if err := root.MkdirAll(directory, 0o755); err != nil {
				return fmt.Errorf("creating directory %s: %w", directory, err)
			}
		}
	}

	if len(plan.regularFiles) > 0 {
		workerCount := min(restoreExtractConcurrency, len(plan.regularFiles))
		var nextIndex atomic.Int64
		eg, ctxEg := errgroup.WithContext(ctx)
		for range workerCount {
			eg.Go(func() error {
				buffer := make([]byte, extractBufferSize)
				for {
					if err := ctxEg.Err(); err != nil {
						return err
					}
					index := int(nextIndex.Add(1) - 1)
					if index >= len(plan.regularFiles) {
						return nil
					}
					entry := plan.regularFiles[index]
					if err := extractRegularFile(root, downloaded[entry.snapshotIndex].file, entry, buffer); err != nil {
						return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
					}
				}
			})
		}
		if err := eg.Wait(); err != nil {
			return err
		}
	}

	for _, entry := range plan.hardLinks {
		if parent := filepath.Dir(entry.path); parent != "." {
			if err := root.MkdirAll(parent, 0o755); err != nil {
				return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
			}
		}
		linkTarget := filepath.Clean(entry.header.Linkname)
		if err := root.Link(linkTarget, entry.path); err != nil {
			return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
		}
	}

	// Bottom-up so read-only directories do not block chmod/lchown of their children.
	for index := len(plan.directories) - 1; index >= 0; index-- {
		entry := plan.directories[index]
		mode := fs.FileMode(entry.header.Mode).Perm()
		if err := root.Chmod(entry.path, mode); err != nil {
			return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
		}
		if err := root.Lchown(entry.path, entry.header.Uid, entry.header.Gid); err != nil {
			return fmt.Errorf("extracting %s: %w", entry.header.Name, err)
		}
	}
	return nil
}

func extractRegularFile(root *os.Root, tarFile *os.File, entry plannedEntry, buffer []byte) error {
	mode := fs.FileMode(entry.header.Mode).Perm()
	file, err := root.OpenFile(entry.path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, mode)
	if err != nil {
		return err
	}
	section := io.NewSectionReader(tarFile, entry.offset, entry.header.Size)
	written, err := io.CopyBuffer(file, section, buffer)
	if err != nil {
		file.Close()
		return err
	}
	if written != entry.header.Size {
		file.Close()
		return io.ErrUnexpectedEOF
	}
	if err := file.Chown(entry.header.Uid, entry.header.Gid); err != nil {
		file.Close()
		return err
	}
	if err := file.Chmod(mode); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return root.Chtimes(entry.path, entry.header.AccessTime, entry.header.ModTime)
}
