package gomod

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/build"
	"go/parser"
	"go/scanner"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/mod/modfile"
	modpath "golang.org/x/mod/module"
	"golang.org/x/sync/errgroup"

	"github.com/malonaz/core/tools/niwa/repo"
)

// headSize is how much of a Go file we read first: build tags and imports sit at the top.
const headSize = 16 << 10

type buildModule struct {
	Path    string
	Version string
	Dir     string
	Main    bool
	Replace *buildModule
}

func (m *buildModule) toListed() *listedModule {
	listed := &listedModule{Path: m.Path, Version: m.Version}
	if m.Replace != nil {
		listed.Replace = &listedModule{Path: m.Replace.Path, Version: m.Replace.Version}
	}
	return listed
}

// downloadSpec returns the path@version to pass to `go mod download`, or "" for local replaces.
func (m *buildModule) downloadSpec() string {
	if m.Replace != nil {
		if m.Replace.Version == "" {
			return ""
		}
		return m.Replace.Path + "@" + m.Replace.Version
	}
	if m.Version == "" {
		return ""
	}
	return m.Path + "@" + m.Version
}

type goEnv struct {
	GOMODCACHE string
	GOROOT     string
	GOVERSION  string
}

type scannedPackage struct {
	module   *listedModule
	existsOn [4]bool
	imports  [4][]string
}

type ignorePattern struct {
	anchored bool
	path     string
}

// list walks the repository's packages (including tests) and their transitive third-party imports
// in a single pass across all target platforms, returning packages indexed like platforms. When
// HostRedirectExcludeDirs is set, it also returns the set of third-party import paths transitively
// reachable from non-excluded repository directories; otherwise that set is nil (redirect all).
func list(ctx context.Context, r *repo.Repo, extraGoFiles []string) ([][]listedPackage, map[string]bool, error) {
	pathToModule, env, err := loadModules(ctx, r)
	if err != nil {
		return nil, nil, err
	}
	ignores, err := readIgnorePatterns(r.Path("go.mod"))
	if err != nil {
		return nil, nil, err
	}
	contexts := platformContexts(env.GOROOT, env.GOVERSION)

	dirToFiles, err := collectRepoFiles(ctx, r, ignores, extraGoFiles)
	if err != nil {
		return nil, nil, err
	}

	workerLimit := max(2, runtime.GOMAXPROCS(0))
	dirs := slices.Sorted(func(yield func(string) bool) {
		for dir := range dirToFiles {
			if !yield(dir) {
				return
			}
		}
	})

	repoImports := make([][4][]string, len(dirs))
	eg, _ := errgroup.WithContext(ctx)
	eg.SetLimit(workerLimit)
	for i, dir := range dirs {
		files := dirToFiles[dir]
		eg.Go(func() error {
			_, perPlatform := scanFiles(dir, files, true, contexts)
			repoImports[i] = perPlatform
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, nil, err
	}

	frontier := map[string]uint8{}
	visited := map[string]uint8{}
	excludeDirs := r.Config.Go.HostRedirectExcludeDirs
	var redirectedSet map[string]bool
	var redirectedQueue []string
	if len(excludeDirs) > 0 {
		redirectedSet = map[string]bool{}
	}
	for dirIndex, perPlatform := range repoImports {
		excluded := false
		if len(excludeDirs) > 0 {
			relDir, err := filepath.Rel(r.Root, dirs[dirIndex])
			if err == nil {
				excluded = isExcludedDir(filepath.ToSlash(relDir), excludeDirs)
			}
		}
		for i, imports := range perPlatform {
			for _, importPath := range imports {
				if !isThirdPartyImport(r.Module, importPath, pathToModule) {
					continue
				}
				frontier[importPath] |= 1 << i
				visited[importPath] |= 1 << i
				if redirectedSet != nil && !excluded && !redirectedSet[importPath] {
					redirectedSet[importPath] = true
					redirectedQueue = append(redirectedQueue, importPath)
				}
			}
		}
	}

	platformPackages := make([][]listedPackage, len(platforms))
	importPathToScanned := map[string]*scannedPackage{}
	submoduleCache := map[string]bool{}
	var submoduleMutex sync.Mutex

	for len(frontier) > 0 {
		if err := ensureModuleDirs(ctx, r, env.GOMODCACHE, frontier, pathToModule); err != nil {
			return nil, nil, err
		}

		var toScan []string
		for importPath := range frontier {
			if _, ok := importPathToScanned[importPath]; !ok {
				toScan = append(toScan, importPath)
			}
		}
		slices.Sort(toScan)

		if len(toScan) > 0 {
			scanned := make([]*scannedPackage, len(toScan))
			egScan, _ := errgroup.WithContext(ctx)
			egScan.SetLimit(workerLimit)
			for i, importPath := range toScan {
				egScan.Go(func() error {
					scanned[i] = scanThirdPartyPackage(r.Module, importPath, pathToModule, contexts, submoduleCache, &submoduleMutex)
					return nil
				})
			}
			if err := egScan.Wait(); err != nil {
				return nil, nil, err
			}
			for i, importPath := range toScan {
				importPathToScanned[importPath] = scanned[i]
			}
		}

		nextFrontier := map[string]uint8{}
		for importPath, mask := range frontier {
			pkg := importPathToScanned[importPath]
			if pkg == nil {
				continue
			}
			for i := range platforms {
				if mask&(1<<i) == 0 || !pkg.existsOn[i] {
					continue
				}
				platformPackages[i] = append(platformPackages[i], listedPackage{
					ImportPath: importPath,
					Module:     pkg.module,
					Imports:    pkg.imports[i],
				})
				for _, dep := range pkg.imports[i] {
					if visited[dep]&(1<<i) == 0 {
						visited[dep] |= 1 << i
						nextFrontier[dep] |= 1 << i
					}
				}
			}
		}
		frontier = nextFrontier
	}

	if redirectedSet != nil {
		for len(redirectedQueue) > 0 {
			current := redirectedQueue[0]
			redirectedQueue = redirectedQueue[1:]
			pkg := importPathToScanned[current]
			if pkg == nil {
				continue
			}
			for _, platformImports := range pkg.imports {
				for _, dep := range platformImports {
					if !redirectedSet[dep] {
						redirectedSet[dep] = true
						redirectedQueue = append(redirectedQueue, dep)
					}
				}
			}
		}
	}

	for i := range platformPackages {
		slices.SortFunc(platformPackages[i], func(a, b listedPackage) int {
			return strings.Compare(a.ImportPath, b.ImportPath)
		})
	}
	return platformPackages, redirectedSet, nil
}

func isExcludedDir(relDir string, excludeDirs []string) bool {
	for _, exclude := range excludeDirs {
		prefix := strings.Trim(filepath.ToSlash(exclude), "/")
		if prefix == "" {
			continue
		}
		if relDir == prefix || strings.HasPrefix(relDir, prefix+"/") {
			return true
		}
	}
	return false
}

// loadModules queries `go list -m -json all` and `go env` once in parallel.
func loadModules(ctx context.Context, r *repo.Repo) (map[string]*buildModule, *goEnv, error) {
	var modulesOutput []byte
	var envOutput []byte
	eg, ctxEg := errgroup.WithContext(ctx)
	eg.Go(func() error {
		var err error
		modulesOutput, err = r.Go(ctxEg, "list", "-m", "-json", "all")
		return err
	})
	eg.Go(func() error {
		var err error
		envOutput, err = r.Go(ctxEg, "env", "-json", "GOMODCACHE", "GOROOT", "GOVERSION")
		return err
	})
	if err := eg.Wait(); err != nil {
		return nil, nil, err
	}

	env := &goEnv{}
	if err := json.Unmarshal(envOutput, env); err != nil {
		return nil, nil, fmt.Errorf("decoding go env: %w", err)
	}

	pathToModule := map[string]*buildModule{}
	decoder := json.NewDecoder(bytes.NewReader(modulesOutput))
	for {
		var mod buildModule
		if err := decoder.Decode(&mod); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, nil, fmt.Errorf("decoding go list -m: %w", err)
		}
		if mod.Main {
			continue
		}
		if mod.Dir == "" && mod.Replace != nil && mod.Replace.Dir != "" {
			mod.Dir = mod.Replace.Dir
		}
		pathToModule[mod.Path] = &mod
	}
	return pathToModule, env, nil
}

// ensureModuleDirs resolves or downloads source directories for any module reached in frontier whose Dir is empty.
func ensureModuleDirs(ctx context.Context, r *repo.Repo, goModCache string, frontier map[string]uint8, pathToModule map[string]*buildModule) error {
	specToModules := map[string][]*buildModule{}
	for importPath := range frontier {
		owner := findModule(importPath, pathToModule)
		if owner == nil || owner.Dir != "" {
			continue
		}
		if dir := cachedModuleDir(goModCache, owner); dir != "" {
			owner.Dir = dir
			continue
		}
		spec := owner.downloadSpec()
		if spec == "" {
			continue
		}
		specToModules[spec] = append(specToModules[spec], owner)
	}
	if len(specToModules) == 0 {
		return nil
	}

	specs := slices.Sorted(func(yield func(string) bool) {
		for spec := range specToModules {
			if !yield(spec) {
				return
			}
		}
	})
	args := append([]string{"mod", "download", "-json"}, specs...)
	output, err := r.Go(ctx, args...)
	if err != nil {
		return err
	}
	type downloadedModule struct {
		Path    string
		Version string
		Dir     string
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	for {
		var downloaded downloadedModule
		if err := decoder.Decode(&downloaded); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return fmt.Errorf("decoding go mod download: %w", err)
		}
		spec := downloaded.Path + "@" + downloaded.Version
		for _, owner := range specToModules[spec] {
			owner.Dir = downloaded.Dir
		}
	}
}

func cachedModuleDir(goModCache string, owner *buildModule) string {
	if goModCache == "" {
		return ""
	}
	modPath, version := owner.Path, owner.Version
	if owner.Replace != nil {
		if owner.Replace.Version == "" {
			return owner.Replace.Dir
		}
		modPath, version = owner.Replace.Path, owner.Replace.Version
	}
	escapedPath, err := modpath.EscapePath(modPath)
	if err != nil {
		return ""
	}
	escapedVersion, err := modpath.EscapeVersion(version)
	if err != nil {
		return ""
	}
	candidate := filepath.Join(goModCache, filepath.FromSlash(escapedPath)+"@"+escapedVersion)
	if info, err := os.Stat(candidate); err == nil && info.IsDir() {
		return candidate
	}
	return ""
}

// platformContexts builds one go/build.Context per target platform with CGO_ENABLED=1.
func platformContexts(goroot, goVersion string) []build.Context {
	tags := releaseTags(goVersion)
	contexts := make([]build.Context, len(platforms))
	for i, target := range platforms {
		context := build.Default
		context.GOOS = target.os
		context.GOARCH = target.arch
		context.CgoEnabled = true
		context.BuildTags = nil
		if goroot != "" {
			context.GOROOT = goroot
		}
		if len(tags) > 0 {
			context.ReleaseTags = tags
		}
		contexts[i] = context
	}
	return contexts
}

// releaseTags computes go1.1..go1.N from a GOVERSION string such as "go1.27.3".
func releaseTags(goVersion string) []string {
	trimmed := strings.TrimPrefix(strings.TrimSpace(goVersion), "go1.")
	if trimmed == strings.TrimSpace(goVersion) {
		return nil
	}
	minorStr := trimmed
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] < '0' || trimmed[i] > '9' {
			minorStr = trimmed[:i]
			break
		}
	}
	minor, err := strconv.Atoi(minorStr)
	if err != nil || minor < 1 {
		return nil
	}
	tags := make([]string, minor)
	for i := 1; i <= minor; i++ {
		tags[i-1] = "go1." + strconv.Itoa(i)
	}
	return tags
}

// readIgnorePatterns parses `ignore` directives from go.mod.
func readIgnorePatterns(goModPath string) ([]ignorePattern, error) {
	data, err := os.ReadFile(goModPath)
	if err != nil {
		return nil, err
	}
	file, err := modfile.ParseLax(goModPath, data, nil)
	if err != nil {
		return nil, fmt.Errorf("parsing %s: %w", goModPath, err)
	}
	patterns := make([]ignorePattern, 0, len(file.Ignore))
	for _, entry := range file.Ignore {
		raw := filepath.ToSlash(entry.Path)
		anchored := strings.HasPrefix(raw, "./")
		cleaned := strings.TrimPrefix(path.Clean(raw), "./")
		if cleaned == "" || cleaned == "." {
			continue
		}
		patterns = append(patterns, ignorePattern{anchored: anchored, path: cleaned})
	}
	return patterns, nil
}

func ignoredByGoMod(relSlash string, patterns []ignorePattern) bool {
	for _, pattern := range patterns {
		if pattern.anchored {
			if relSlash == pattern.path || strings.HasPrefix(relSlash, pattern.path+"/") {
				return true
			}
			continue
		}
		if relSlash == pattern.path ||
			strings.HasPrefix(relSlash, pattern.path+"/") ||
			strings.HasSuffix(relSlash, "/"+pattern.path) ||
			strings.Contains(relSlash, "/"+pattern.path+"/") {
			return true
		}
	}
	return false
}

// collectRepoFiles groups every non-ignored Go file in the repository by its absolute directory.
// Uses git ls-files when available (skipping gitignored trees like plz-out), else walks r.Root,
// then merges any extraGoFiles (e.g. gitignored generated Go materialized on disk).
func collectRepoFiles(ctx context.Context, r *repo.Repo, ignores []ignorePattern, extraGoFiles []string) (map[string][]string, error) {
	files, err := r.Files(ctx, "*.go")
	if err != nil {
		return walkRepoFiles(r.Root, ignores)
	}
	submoduleCache := map[string]bool{}
	dirToFiles := map[string][]string{}
	seenSet := map[string]bool{}
	add := func(relPath string) {
		relSlash := filepath.ToSlash(relPath)
		if seenSet[relSlash] {
			return
		}
		seenSet[relSlash] = true
		if skipRepoRelPath(relSlash, ignores) {
			return
		}
		relDir := path.Dir(relSlash)
		if inNestedModule(r.Root, relDir, submoduleCache) {
			return
		}
		absDir := r.Root
		if relDir != "." {
			absDir = filepath.Join(r.Root, filepath.FromSlash(relDir))
		}
		dirToFiles[absDir] = append(dirToFiles[absDir], path.Base(relSlash))
	}
	for _, relPath := range files {
		add(relPath)
	}
	for _, relPath := range extraGoFiles {
		add(relPath)
	}
	return dirToFiles, nil
}

func walkRepoFiles(root string, ignores []ignorePattern) (map[string][]string, error) {
	dirToFiles := map[string][]string{}
	err := filepath.WalkDir(root, func(current string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if current == root {
			return nil
		}
		name := entry.Name()
		rel, err := filepath.Rel(root, current)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if entry.IsDir() {
			if skipDirName(name) || ignoredByGoMod(relSlash, ignores) {
				return filepath.SkipDir
			}
			if _, err := os.Stat(filepath.Join(current, "go.mod")); err == nil {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
			return nil
		}
		dir := filepath.Dir(current)
		dirToFiles[dir] = append(dirToFiles[dir], name)
		return nil
	})
	return dirToFiles, err
}

func skipDirName(name string) bool {
	return name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")
}

func skipRepoRelPath(relSlash string, ignores []ignorePattern) bool {
	base := path.Base(relSlash)
	if !strings.HasSuffix(base, ".go") || strings.HasPrefix(base, ".") || strings.HasPrefix(base, "_") {
		return true
	}
	dir := path.Dir(relSlash)
	if dir == "." {
		return false
	}
	if ignoredByGoMod(dir, ignores) {
		return true
	}
	for _, segment := range strings.Split(dir, "/") {
		if skipDirName(segment) {
			return true
		}
	}
	return false
}

// inNestedModule reports whether relDir (slash-separated, relative to root) lies inside a nested go.mod.
func inNestedModule(root, relDir string, cache map[string]bool) bool {
	if relDir == "." || relDir == "" {
		return false
	}
	if result, ok := cache[relDir]; ok {
		return result
	}
	parent := path.Dir(relDir)
	if inNestedModule(root, parent, cache) {
		cache[relDir] = true
		return true
	}
	_, err := os.Stat(filepath.Join(root, filepath.FromSlash(relDir), "go.mod"))
	result := err == nil
	cache[relDir] = result
	return result
}

func scanThirdPartyPackage(
	rootModule string,
	importPath string,
	pathToModule map[string]*buildModule,
	contexts []build.Context,
	submoduleCache map[string]bool,
	submoduleMutex *sync.Mutex,
) *scannedPackage {
	owner := findModule(importPath, pathToModule)
	if owner == nil || owner.Dir == "" {
		return nil
	}
	relSubdir := strings.TrimPrefix(importPath, owner.Path)
	relSubdir = strings.TrimPrefix(relSubdir, "/")
	pkgDir := owner.Dir
	if relSubdir != "" {
		if hasIntermediateGoMod(owner.Dir, relSubdir, submoduleCache, submoduleMutex) {
			return nil
		}
		pkgDir = filepath.Join(owner.Dir, filepath.FromSlash(relSubdir))
	}
	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		return nil
	}
	var files []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
			continue
		}
		files = append(files, name)
	}
	if len(files) == 0 {
		return nil
	}
	existsOn, rawImports := scanFiles(pkgDir, files, false, contexts)
	pkg := &scannedPackage{
		module:   owner.toListed(),
		existsOn: existsOn,
	}
	for i := range platforms {
		if !existsOn[i] {
			continue
		}
		var thirdPartyImports []string
		for _, dep := range rawImports[i] {
			if isThirdPartyImport(rootModule, dep, pathToModule) {
				thirdPartyImports = append(thirdPartyImports, dep)
			}
		}
		pkg.imports[i] = thirdPartyImports
	}
	return pkg
}

func hasIntermediateGoMod(moduleDir, relSubdir string, cache map[string]bool, mutex *sync.Mutex) bool {
	parts := strings.Split(relSubdir, "/")
	current := moduleDir
	for _, part := range parts {
		current = filepath.Join(current, part)
		mutex.Lock()
		cached, ok := cache[current]
		mutex.Unlock()
		if ok {
			if cached {
				return true
			}
			continue
		}
		_, err := os.Stat(filepath.Join(current, "go.mod"))
		hasMod := err == nil
		mutex.Lock()
		cache[current] = hasMod
		mutex.Unlock()
		if hasMod {
			return true
		}
	}
	return false
}

// isThirdPartyImport reports whether importPath belongs to a third-party module in pathToModule.
func isThirdPartyImport(rootModule, importPath string, pathToModule map[string]*buildModule) bool {
	if importPath == "" || importPath == "C" || importPath == "unsafe" || strings.HasPrefix(importPath, ".") {
		return false
	}
	if importPath == rootModule || strings.HasPrefix(importPath, rootModule+"/") {
		return false
	}
	owner := findModule(importPath, pathToModule)
	if owner == nil {
		return false
	}
	return owner.Path != rootModule && !strings.HasPrefix(owner.Path, rootModule+"/")
}

// findModule returns the module with the longest path prefix matching importPath.
func findModule(importPath string, pathToModule map[string]*buildModule) *buildModule {
	candidate := importPath
	for {
		if mod, ok := pathToModule[candidate]; ok {
			return mod
		}
		slash := strings.LastIndexByte(candidate, '/')
		if slash < 0 {
			return nil
		}
		candidate = candidate[:slash]
	}
}

// scanFiles evaluates Go build constraints across all platforms and parses imports once per matched file.
func scanFiles(dir string, filenames []string, includeTests bool, contexts []build.Context) ([4]bool, [4][]string) {
	var existsOn [4]bool
	var importSets [4]map[string]bool
	for i := range importSets {
		importSets[i] = map[string]bool{}
	}

	for _, filename := range filenames {
		if !strings.HasSuffix(filename, ".go") || strings.HasPrefix(filename, ".") || strings.HasPrefix(filename, "_") {
			continue
		}
		if !includeTests && strings.HasSuffix(filename, "_test.go") {
			continue
		}
		fullPath := filepath.Join(dir, filename)
		var (
			head       []byte
			complete   bool
			headLoaded bool
			headErr    error
			full       []byte
			fullLoaded bool
		)
		loadHead := func() ([]byte, error) {
			if !headLoaded {
				headLoaded = true
				head, complete, headErr = readHead(fullPath)
			}
			return head, headErr
		}
		loadFull := func() ([]byte, error) {
			if !fullLoaded {
				fullLoaded = true
				if headLoaded && complete && headErr == nil {
					full = head
				} else {
					var err error
					full, err = os.ReadFile(fullPath)
					if err != nil {
						return nil, err
					}
				}
			}
			return full, nil
		}

		var matchedMask uint8
		for i := range contexts {
			context := contexts[i]
			context.OpenFile = func(string) (io.ReadCloser, error) {
				if fullLoaded {
					return io.NopCloser(bytes.NewReader(full)), nil
				}
				data, err := loadHead()
				if err != nil {
					return nil, err
				}
				return io.NopCloser(bytes.NewReader(data)), nil
			}
			matched, err := context.MatchFile(dir, filename)
			if err != nil && !fullLoaded && headLoaded && !complete {
				if data, readErr := loadFull(); readErr == nil {
					context.OpenFile = func(string) (io.ReadCloser, error) {
						return io.NopCloser(bytes.NewReader(data)), nil
					}
					matched, err = context.MatchFile(dir, filename)
				}
			}
			if err == nil && matched {
				matchedMask |= 1 << i
			}
		}
		if matchedMask == 0 {
			continue
		}

		var content []byte
		var err error
		if fullLoaded {
			content = full
		} else {
			content, err = loadHead()
			if err != nil {
				continue
			}
		}

		packageName, imports, ended, parseErr := parseImports(fullPath, content)
		if !fullLoaded && !complete && (parseErr != nil || !ended) {
			if fullContent, readErr := loadFull(); readErr == nil {
				packageName, imports, _, parseErr = parseImports(fullPath, fullContent)
			}
		}
		if parseErr != nil || packageName == "documentation" {
			continue
		}
		for i := range contexts {
			if matchedMask&(1<<i) == 0 {
				continue
			}
			existsOn[i] = true
			for _, importPath := range imports {
				importSets[i][importPath] = true
			}
		}
	}

	var perPlatform [4][]string
	for i := range importSets {
		if len(importSets[i]) == 0 {
			continue
		}
		imports := make([]string, 0, len(importSets[i]))
		for importPath := range importSets[i] {
			imports = append(imports, importPath)
		}
		slices.Sort(imports)
		perPlatform[i] = imports
	}
	return existsOn, perPlatform
}

func readHead(filePath string) ([]byte, bool, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, false, err
	}
	defer file.Close()
	head := make([]byte, headSize)
	n, err := io.ReadFull(file, head)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return head[:n], true, nil
	}
	return head, false, err
}

func parseImports(filePath string, content []byte) (string, []string, bool, error) {
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, filePath, content, parser.ImportsOnly)
	if err != nil {
		return "", nil, false, err
	}
	imports := make([]string, 0, len(file.Imports))
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return "", nil, false, err
		}
		imports = append(imports, importPath)
	}
	importsEnd := file.Name.End()
	if len(file.Imports) > 0 {
		importsEnd = file.Imports[len(file.Imports)-1].End()
	}
	ended := endsImports(content[fileSet.Position(importsEnd).Offset:])
	return file.Name.Name, imports, ended, nil
}

// endsImports reports whether the rest of a head after its last import holds a declaration, proving
// no import follows.
func endsImports(rest []byte) bool {
	var tokens scanner.Scanner
	tokens.Init(token.NewFileSet().AddFile("", -1, len(rest)), rest, nil, 0)
	for {
		switch _, kind, _ := tokens.Scan(); kind {
		case token.RPAREN, token.SEMICOLON:
		case token.EOF, token.IMPORT, token.ILLEGAL:
			return false
		default:
			return true
		}
	}
}
