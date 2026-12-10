package codegen

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/malonaz/core/tools/niwa/repo"
)

// source is the output a copy is made of, and the destination directory it is copied into.
type source struct {
	output    string
	directory string
}

// plan maps every copy, relative to the root, to its source; directory outputs are copied whole.
func plan(r *repo.Repo, outputToDestination map[string]destination) (map[string]source, error) {
	fileToSource := map[string]source{}
	for output, destination := range outputToDestination {
		info, err := os.Stat(r.Path(output))
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			fileToSource[destination.copy(output)] = source{output: output, directory: destination.dir}
			continue
		}
		relative := destination.relative(output)
		err = filepath.WalkDir(r.Path(output), func(file string, entry fs.DirEntry, err error) error {
			if err != nil || !entry.Type().IsRegular() {
				return err
			}
			inner, err := filepath.Rel(r.Path(output), file)
			inner = filepath.ToSlash(inner)
			fileToSource[path.Join(destination.dir, relative, inner)] = source{output: path.Join(output, inner), directory: destination.dir}
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	return fileToSource, nil
}

// tally counts a destination's copies.
type tally struct {
	files   int
	written atomic.Int64
	deleted int
}

// inPlaceManifest records the repository-relative paths copied into the repo root (`.`),
// so a later full sync can prune orphaned in-place copies (e.g. after switching branches).
const inPlaceManifest = "plz-out/.niwa-in-place-copies"

// sync writes the copies that changed then, with deleteStale set, deletes from each destination directory
// what is no longer copied there. A directory nested in another is tallied and cleaned as part of it;
// in-place copies (.) are cleaned through inPlaceManifest.
func sync(ctx context.Context, r *repo.Repo, directories []string, fileToSource map[string]source, deleteStale bool) (string, error) {
	directoryToRoot := roots(directories)
	rootToTally := map[string]*tally{}
	for _, root := range directoryToRoot {
		rootToTally[root] = &tally{}
	}

	eg, ctxEg := errgroup.WithContext(ctx)
	eg.SetLimit(runtime.GOMAXPROCS(0))
	for file, source := range fileToSource {
		tally := rootToTally[directoryToRoot[source.directory]]
		tally.files++
		eg.Go(func() error {
			if err := ctxEg.Err(); err != nil {
				return err
			}
			written, err := write(r.Path(file), r.Path(source.output))
			if written {
				tally.written.Add(1)
			}
			return err
		})
	}
	if err := eg.Wait(); err != nil {
		return "", err
	}

	activeDirectorySet := map[string]bool{}
	for file := range fileToSource {
		activeDirectorySet[path.Dir(file)] = true
	}
	for root, tally := range rootToTally {
		if !deleteStale {
			continue
		}
		if root == "." {
			deleted, err := cleanInPlace(r, directoryToRoot, fileToSource)
			if err != nil {
				return "", err
			}
			tally.deleted = deleted
			continue
		}
		deleted, err := clean(r, root, fileToSource, activeDirectorySet)
		if err != nil {
			return "", err
		}
		tally.deleted = deleted
	}
	return summary(rootToTally), nil
}

// cleanInPlace removes files previously copied into the repo root that are no longer in
// fileToSource, then updates inPlaceManifest with the current set.
func cleanInPlace(r *repo.Repo, directoryToRoot map[string]string, fileToSource map[string]source) (int, error) {
	var current []string
	for file, source := range fileToSource {
		if directoryToRoot[source.directory] == "." {
			current = append(current, file)
		}
	}
	slices.Sort(current)

	manifestPath := r.Path(inPlaceManifest)
	deleted := 0
	if previous, err := os.ReadFile(manifestPath); err == nil {
		for _, file := range strings.Split(strings.TrimSpace(string(previous)), "\n") {
			if file == "" {
				continue
			}
			if _, ok := fileToSource[file]; ok {
				continue
			}
			absolute := r.Path(file)
			if err := os.Remove(absolute); err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					continue
				}
				return deleted, err
			}
			deleted++
			for dir := filepath.Dir(absolute); dir != r.Root && strings.HasPrefix(dir, r.Root+string(filepath.Separator)); dir = filepath.Dir(dir) {
				entries, err := os.ReadDir(dir)
				if err != nil || len(entries) > 0 {
					break
				}
				if err := os.Remove(dir); err != nil {
					break
				}
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}

	if err := os.MkdirAll(filepath.Dir(manifestPath), 0o755); err != nil {
		return deleted, err
	}
	content := strings.Join(current, "\n")
	if content != "" {
		content += "\n"
	}
	return deleted, os.WriteFile(manifestPath, []byte(content), 0o644)
}

// roots maps each destination directory to the outermost one containing it.
func roots(directories []string) map[string]string {
	directoryToRoot := map[string]string{}
	for _, directory := range directories {
		directoryToRoot[directory] = directory
		for _, other := range directories {
			if other != "." && strings.HasPrefix(directory, other+"/") && len(other) < len(directoryToRoot[directory]) {
				directoryToRoot[directory] = other
			}
		}
	}
	return directoryToRoot
}

// write copies source to file unless it already holds the same content, reporting whether it did.
func write(file, source string) (bool, error) {
	content, err := os.ReadFile(source)
	if err != nil {
		return false, err
	}
	if existing, err := os.ReadFile(file); err == nil && bytes.Equal(existing, content) {
		return false, nil
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return false, err
	}
	return true, os.WriteFile(file, content, 0o644)
}

// clean deletes the files of root no longer copied, and the BUILD.plz of directories no longer
// receiving copies, then the directories left empty. It returns how many files it deleted.
func clean(r *repo.Repo, root string, fileToSource map[string]source, activeDirectorySet map[string]bool) (int, error) {
	var directories []string
	deleted := 0
	err := filepath.WalkDir(r.Path(root), func(absolute string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) && absolute == r.Path(root) {
				return fs.SkipAll
			}
			return err
		}
		if entry.IsDir() {
			directories = append(directories, absolute)
			return nil
		}
		file, err := filepath.Rel(r.Root, absolute)
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		file = filepath.ToSlash(file)
		if _, ok := fileToSource[file]; ok {
			return nil
		}
		if path.Base(file) == "BUILD.plz" && activeDirectorySet[path.Dir(file)] {
			return nil
		}
		deleted++
		return os.Remove(absolute)
	})
	if err != nil {
		return deleted, err
	}
	// Deepest first, so a directory emptied of empty directories goes too.
	for _, directory := range slices.Backward(directories) {
		if entries, err := os.ReadDir(directory); err == nil && len(entries) == 0 {
			if err := os.Remove(directory); err != nil {
				return deleted, err
			}
		}
	}
	return deleted, nil
}

// summary reports each destination: "genproto 565 files, 2 written, 1 deleted".
func summary(rootToTally map[string]*tally) string {
	var parts []string
	for _, root := range slices.Sorted(maps.Keys(rootToTally)) {
		tally := rootToTally[root]
		part := fmt.Sprintf("%s %d files", root, tally.files)
		if written := tally.written.Load(); written > 0 {
			part += fmt.Sprintf(", %d written", written)
		}
		if tally.deleted > 0 {
			part += fmt.Sprintf(", %d deleted", tally.deleted)
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, "; ")
}
