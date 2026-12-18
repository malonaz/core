package golint

import (
	"bufio"
	"context"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/malonaz/core/tools/niwa/repo"
)

// selectPackagePatterns determines which Go package patterns golint analyzes:
//   - Local runs ($CI unset): packages containing Go files changed since origin/master.
//   - CI pull_request / merge_group: changed packages plus every package that transitively
//     imports any changed package (including regenerated genproto/ and gengo/ packages),
//     falling back to full-repo when build/module/lint configuration changed.
//   - CI push (e.g. master) or manual CI=1: every Go package in the repository.
func selectPackagePatterns(ctx context.Context, r *repo.Repo, remapper *remapper, allGoFiles []string) ([]string, error) {
	thirdParty := r.Config.Go.ThirdParty
	excludes := r.Config.Lint.Go.Exclude

	if os.Getenv("CI") == "" {
		changedFiles, err := r.ChangedFiles(ctx, "*.go")
		if err != nil {
			return nil, err
		}
		return resolvePackagePatterns(changedFiles, thirdParty, excludes, remapper), nil
	}

	eventName := os.Getenv("GITHUB_EVENT_NAME")
	if eventName != "pull_request" && eventName != "merge_group" {
		return resolvePackagePatterns(allGoFiles, thirdParty, excludes, remapper), nil
	}

	base, ok := prMergeBase(ctx, r)
	if !ok {
		return resolvePackagePatterns(allGoFiles, thirdParty, excludes, remapper), nil
	}

	changedPaths, err := changedPathsSince(ctx, r, base)
	if err != nil {
		return nil, err
	}
	if len(changedPaths) == 0 {
		return nil, nil
	}
	if needsFullRepo(changedPaths, r.Config.Lint.Go.Baseline) {
		return resolvePackagePatterns(allGoFiles, thirdParty, excludes, remapper), nil
	}

	var changedGoPaths []string
	for _, changedPath := range changedPaths {
		if strings.HasSuffix(changedPath, ".go") {
			changedGoPaths = append(changedGoPaths, changedPath)
		}
	}
	if len(changedGoPaths) == 0 {
		return nil, nil
	}

	affectedDirs := expandReverseImporters(r.Root, r.Module, allGoFiles, changedGoPaths, remapper)
	return resolveDirsToPatterns(affectedDirs, thirdParty, excludes, remapper), nil
}

// prMergeBase returns the merge-base with origin/master when HEAD differs from it.
// If origin/master is missing or equals HEAD, returns ("", false) so callers run full-repo.
func prMergeBase(ctx context.Context, r *repo.Repo) (string, bool) {
	baseOut, err := r.Git(ctx, "merge-base", "HEAD", "origin/master")
	if err != nil {
		return "", false
	}
	base := strings.TrimSpace(string(baseOut))
	if base == "" {
		return "", false
	}
	headOut, err := r.Git(ctx, "rev-parse", "HEAD")
	if err != nil {
		return "", false
	}
	if strings.TrimSpace(string(headOut)) == base {
		return "", false
	}
	return base, true
}

// changedPathsSince returns all repo-relative paths modified, added, deleted, or untracked since base.
func changedPathsSince(ctx context.Context, r *repo.Repo, base string) ([]string, error) {
	diffOut, err := r.Git(ctx, "diff", "--name-only", "-z", base, "--")
	if err != nil {
		return nil, err
	}
	untrackedOut, err := r.Git(ctx, "ls-files", "-z", "--others", "--exclude-standard", "--")
	if err != nil {
		return nil, err
	}
	pathSet := map[string]bool{}
	for _, raw := range [][]byte{diffOut, untrackedOut} {
		for _, entry := range strings.FieldsFunc(string(raw), func(c rune) bool { return c == 0 }) {
			if entry != "" {
				pathSet[filepath.ToSlash(filepath.Clean(entry))] = true
			}
		}
	}
	paths := make([]string, 0, len(pathSet))
	for p := range pathSet {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	return paths, nil
}

// needsFullRepo reports whether any changed path affects global module, analyzer, or lint configuration.
func needsFullRepo(changedPaths []string, baselineFile string) bool {
	cleanBaseline := ""
	if baselineFile != "" {
		cleanBaseline = filepath.ToSlash(filepath.Clean(baselineFile))
	}
	for _, p := range changedPaths {
		slashed := filepath.ToSlash(filepath.Clean(p))
		switch slashed {
		case "go.mod", "go.sum", "niwa.yaml":
			return true
		}
		if cleanBaseline != "" && slashed == cleanBaseline {
			return true
		}
		if strings.HasPrefix(slashed, ".plzconfig") ||
			strings.HasPrefix(slashed, "plugins/") ||
			strings.HasPrefix(slashed, "tools/niwa/golint/") {
			return true
		}
	}
	return false
}

// expandReverseImporters returns the repo-relative directories of every existing package containing
// changedGoPaths plus every package in allGoFiles that transitively imports any changed package.
func expandReverseImporters(
	root string,
	module string,
	allGoFiles []string,
	changedGoPaths []string,
	remapper *remapper,
) []string {
	existingDirSet := map[string]bool{}
	for _, file := range allGoFiles {
		existingDirSet[filepath.ToSlash(filepath.Dir(filepath.Clean(file)))] = true
	}

	importPathToImporters := buildReverseImportGraph(root, module, allGoFiles)

	visitedImportSet := map[string]bool{}
	affectedDirSet := map[string]bool{}
	var queue []string

	enqueueDir := func(dir string) {
		dir = filepath.ToSlash(filepath.Clean(dir))
		sourceDir := remapper.ToSourceDir(dir)
		if existingDirSet[sourceDir] {
			affectedDirSet[sourceDir] = true
		} else if existingDirSet[dir] {
			affectedDirSet[dir] = true
		}
		for _, candidateDir := range []string{dir, sourceDir, remapper.ResolveDir(sourceDir)} {
			importPath := dirToImportPath(module, candidateDir)
			if !visitedImportSet[importPath] {
				visitedImportSet[importPath] = true
				queue = append(queue, importPath)
			}
		}
	}

	for _, changedPath := range changedGoPaths {
		dir := filepath.ToSlash(filepath.Dir(filepath.Clean(changedPath)))
		enqueueDir(dir)
	}

	for len(queue) > 0 {
		currentImport := queue[0]
		queue = queue[1:]
		for importerDir := range importPathToImporters[currentImport] {
			enqueueDir(importerDir)
		}
	}

	dirs := make([]string, 0, len(affectedDirSet))
	for dir := range affectedDirSet {
		dirs = append(dirs, dir)
	}
	slices.Sort(dirs)
	return dirs
}

func buildReverseImportGraph(root, module string, allGoFiles []string) map[string]map[string]bool {
	type fileImports struct {
		dir     string
		imports []string
	}

	workers := min(max(runtime.GOMAXPROCS(0), 1), 8)
	jobs := make(chan string, len(allGoFiles))
	for _, file := range allGoFiles {
		jobs <- file
	}
	close(jobs)

	var (
		mutex   sync.Mutex
		results []fileImports
		wg      sync.WaitGroup
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fset := token.NewFileSet()
			var local []fileImports
			for relFile := range jobs {
				absPath := filepath.Join(root, filepath.FromSlash(relFile))
				parsed, err := parser.ParseFile(fset, absPath, nil, parser.ImportsOnly)
				if err != nil {
					continue
				}
				var intraModule []string
				for _, spec := range parsed.Imports {
					importPath, err := strconv.Unquote(spec.Path.Value)
					if err != nil {
						continue
					}
					if importPath == module || strings.HasPrefix(importPath, module+"/") {
						intraModule = append(intraModule, importPath)
					}
				}
				if len(intraModule) > 0 {
					local = append(local, fileImports{
						dir:     filepath.ToSlash(filepath.Dir(filepath.Clean(relFile))),
						imports: intraModule,
					})
				}
			}
			if len(local) > 0 {
				mutex.Lock()
				results = append(results, local...)
				mutex.Unlock()
			}
		}()
	}
	wg.Wait()

	importPathToImporters := map[string]map[string]bool{}
	for _, entry := range results {
		for _, imp := range entry.imports {
			importers := importPathToImporters[imp]
			if importers == nil {
				importers = map[string]bool{}
				importPathToImporters[imp] = importers
			}
			importers[entry.dir] = true
		}
	}
	return importPathToImporters
}

func dirToImportPath(module, dir string) string {
	dir = filepath.ToSlash(filepath.Clean(dir))
	if dir == "." || dir == "" {
		return module
	}
	return path.Join(module, dir)
}

func resolveDirsToPatterns(dirs []string, thirdPartyDir string, excludes []string, remapper *remapper) []string {
	thirdPartyDir = strings.TrimSuffix(filepath.ToSlash(thirdPartyDir), "/")
	patternSet := map[string]bool{}
	for _, dir := range dirs {
		slashed := filepath.ToSlash(filepath.Clean(dir))
		if thirdPartyDir != "" && (slashed == thirdPartyDir || strings.HasPrefix(slashed, thirdPartyDir+"/")) {
			continue
		}
		if isExcluded(slashed, excludes) {
			continue
		}
		if hasTestdataSegment(slashed) {
			continue
		}
		if remapper.IsCopyDir(slashed) {
			continue
		}
		resolved := remapper.ResolveDir(slashed)
		if resolved == "." {
			patternSet["."] = true
		} else {
			patternSet["./"+resolved] = true
		}
	}
	patterns := make([]string, 0, len(patternSet))
	for pattern := range patternSet {
		patterns = append(patterns, pattern)
	}
	slices.Sort(patterns)
	return patterns
}

// batchSizeForMemory picks a package batch size scaled to container/host RAM so CI runners
// (16 GiB+) avoid excessive sequential go list invocations while smaller workspaces avoid OOM.
func batchSizeForMemory() int {
	return batchSizeFromBytes(availableMemoryBytes())
}

func batchSizeFromBytes(memBytes uint64) int {
	const giB = 1024 * 1024 * 1024
	switch {
	case memBytes == 0:
		return 25
	case memBytes < 4*giB:
		return 10
	case memBytes < 8*giB:
		return 25
	case memBytes < 14*giB:
		return 40
	case memBytes < 24*giB:
		return 60
	default:
		return 100
	}
}

func availableMemoryBytes() uint64 {
	memTotal := readMemInfoTotalBytes()
	cgroupLimit := readCgroupMemoryLimitBytes()
	if cgroupLimit > 0 && (memTotal == 0 || cgroupLimit < memTotal) {
		return cgroupLimit
	}
	return memTotal
}

func readCgroupMemoryLimitBytes() uint64 {
	for _, limitPath := range []string{
		"/sys/fs/cgroup/memory.max",
		"/sys/fs/cgroup/memory/memory.limit_in_bytes",
	} {
		content, err := os.ReadFile(limitPath)
		if err != nil {
			continue
		}
		trimmed := strings.TrimSpace(string(content))
		if trimmed == "" || trimmed == "max" {
			continue
		}
		parsed, err := strconv.ParseUint(trimmed, 10, 64)
		if err != nil || parsed == 0 || parsed > 1<<50 {
			continue
		}
		return parsed
	}
	return 0
}

func readMemInfoTotalBytes() uint64 {
	file, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kib, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		return kib * 1024
	}
	if err := scanner.Err(); err != nil {
		return 0
	}
	return 0
}
