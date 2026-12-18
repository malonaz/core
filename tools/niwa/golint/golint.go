// Package golint runs go vet, staticcheck (SA and U1000), and core convention analyzers over changed Go packages.
package golint

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/suite/vet"
	"golang.org/x/tools/go/packages"
	"honnef.co/go/tools/config"
	"honnef.co/go/tools/go/buildid"
	"honnef.co/go/tools/lintcmd/cache"
	"honnef.co/go/tools/lintcmd/runner"
	"honnef.co/go/tools/staticcheck"
	"honnef.co/go/tools/unused"

	"github.com/malonaz/core/tools/niwa/golint/analyzers"
	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Diagnostic is a single Go static analysis finding reported relative to the repository root.
type Diagnostic struct {
	File     string
	Line     int
	Column   int
	Category string
	Message  string
}

// String formats a diagnostic as file:line:column: message (category).
func (d Diagnostic) String() string {
	if d.Column > 0 {
		return fmt.Sprintf("%s:%d:%d: %s (%s)", d.File, d.Line, d.Column, d.Message, d.Category)
	}
	return fmt.Sprintf("%s:%d: %s (%s)", d.File, d.Line, d.Message, d.Category)
}

// Options configures a single Lint run.
type Options struct {
	Root        string
	Module      string
	GoTool      string
	ImportRemap map[string]string
	Patterns    []string
	AllGoFiles  []string
	Disabled    []string
	Baseline    *Baseline
	CacheDir    string
}

const hint = "Suppress a deliberate exception with `//lint:ignore <check> <reason>`."

// Step runs Go static analysis on changed packages locally, changed + transitive reverse-importers
// on PR/merge_group CI runs, and all packages on master pushes.
func Step(r *repo.Repo) pipeline.Step {
	return pipeline.Task("go lint", func(ctx context.Context) (string, error) {
		allFiles, err := r.Files(ctx, "*.go")
		if err != nil {
			return "", err
		}
		if len(allFiles) == 0 {
			return "", nil
		}
		remapper := newRemapper(r.Root, r.Module, r.Config.Go.Remap)
		patterns, err := selectPackagePatterns(ctx, r, remapper, allFiles)
		if err != nil {
			return "", err
		}
		if len(patterns) == 0 {
			return "", nil
		}
		var baseline *Baseline
		if path := r.Config.Lint.Go.Baseline; path != "" {
			baseline, err = LoadBaseline(r.Path(path))
			if err != nil {
				return "", err
			}
		}
		diagnostics, err := Lint(ctx, Options{
			Root:        r.Root,
			Module:      r.Module,
			GoTool:      r.GoTool(),
			ImportRemap: r.Config.Go.Remap,
			Patterns:    patterns,
			AllGoFiles:  allFiles,
			Disabled:    r.Config.Lint.Go.Disable,
			Baseline:    baseline,
		})
		if err != nil {
			return "", err
		}
		if len(diagnostics) > 0 {
			lines := make([]string, 0, len(diagnostics)+1)
			for _, diagnostic := range diagnostics {
				lines = append(lines, diagnostic.String())
			}
			lines = append(lines, hint)
			return "", errors.New(strings.Join(lines, "\n"))
		}
		return fmt.Sprintf("%d packages", len(patterns)), nil
	})
}

// AllAnalyzers returns the full analyzer suite: go vet, staticcheck SA*, U1000, and Wave 1 convention analyzers,
// minus any checks matching disabled.
func AllAnalyzers(disabled []string) ([]*analysis.Analyzer, map[string]bool) {
	all := make([]*analysis.Analyzer, 0, len(vet.Suite)+len(staticcheck.Analyzers)+1+len(analyzers.All()))
	all = append(all, vet.Suite...)
	for _, sa := range staticcheck.Analyzers {
		all = append(all, sa.Analyzer)
	}
	all = append(all, unused.Analyzer.Analyzer)
	all = append(all, analyzers.All()...)

	enabledSet := make(map[string]bool, len(all))
	filtered := make([]*analysis.Analyzer, 0, len(all))
	for _, analyzer := range all {
		if isDisabled(analyzer.Name, disabled) {
			continue
		}
		filtered = append(filtered, analyzer)
		enabledSet[strings.ToLower(analyzer.Name)] = true
	}
	return filtered, enabledSet
}

func isDisabled(name string, disabled []string) bool {
	lowerName := strings.ToLower(name)
	for _, pattern := range disabled {
		if matched, _ := filepath.Match(strings.ToLower(pattern), lowerName); matched {
			return true
		}
	}
	return false
}

var saltOnce sync.Once

func initCacheSalt() {
	saltOnce.Do(func() {
		executable, err := os.Executable()
		if err != nil {
			return
		}
		if id, err := buildid.ReadFile(executable); err == nil {
			cache.SetSalt([]byte(id))
			return
		}
		file, err := os.Open(executable)
		if err != nil {
			return
		}
		defer file.Close()
		hash := sha256.New()
		if _, err := io.Copy(hash, file); err == nil {
			cache.SetSalt(hash.Sum(nil))
		}
	})
}

// Lint runs the configured analyzers over opts.Patterns and returns the sorted, filtered diagnostics.
func Lint(ctx context.Context, opts Options) ([]Diagnostic, error) {
	if len(opts.Patterns) == 0 {
		return nil, nil
	}
	initCacheSalt()

	var (
		diskCache cache.Cache
		tempCache string
		err       error
	)
	if opts.CacheDir != "" {
		if err = os.MkdirAll(opts.CacheDir, 0o755); err == nil {
			diskCache, err = cache.Open(opts.CacheDir)
		}
	} else {
		diskCache, err = cache.Default()
	}
	if err != nil {
		tempCache, err = os.MkdirTemp("", "niwa-golint-cache-*")
		if err != nil {
			return nil, fmt.Errorf("creating golint cache dir: %w", err)
		}
		defer os.RemoveAll(tempCache)
		diskCache, err = cache.Open(tempCache)
		if err != nil {
			return nil, fmt.Errorf("opening golint cache: %w", err)
		}
	}

	remapper := newRemapper(opts.Root, opts.Module, opts.ImportRemap)
	scanFiles := opts.AllGoFiles
	if len(scanFiles) == 0 {
		scanFiles = collectGoFilesForPatterns(opts.Root, opts.Patterns)
	}
	overlay := buildEmbedOverlay(opts.Root, scanFiles)

	runnerConfig := config.DefaultConfig
	runnerConfig.Checks = []string{"all"}

	if opts.GoTool != "" && filepath.IsAbs(opts.GoTool) {
		ensureDirInPath(filepath.Dir(opts.GoTool))
	}
	env := append([]string{}, os.Environ()...)
	// Disable cgo so stdlib packages (net, os/user, crypto/x509) stay independent of the host gcc version
	// and pre-warmed GOCACHE/staticcheck seeds hit across runner and workspace OS images.
	env = append(env, "GOTOOLCHAIN=local", "CGO_ENABLED=0")

	packagesConfig := &packages.Config{
		Context:    ctx,
		Dir:        opts.Root,
		Env:        env,
		BuildFlags: []string{"-trimpath"},
		Tests:      true,
		Overlay:    overlay,
	}

	selectedAnalyzers, enabledSet := AllAnalyzers(opts.Disabled)

	generatedCache := map[string]bool{}
	isGenerated := func(absPath string) bool {
		if result, ok := generatedCache[absPath]; ok {
			return result
		}
		result := isGeneratedFile(absPath)
		generatedCache[absPath] = result
		return result
	}

	normalizeFile := func(pkgPath, filename string) string {
		if filename == "" {
			return ""
		}
		if rel, err := filepath.Rel(opts.Root, filename); err == nil && !strings.HasPrefix(rel, "..") && !filepath.IsAbs(rel) {
			return remapper.ToSourcePath(filepath.ToSlash(rel))
		}
		// Cached diagnostics from another checkout root carry that checkout's absolute path;
		// reconstruct the repo-relative path from the package's import path and basename.
		if pkgRel, ok := moduleRelPath(opts.Module, pkgPath); ok {
			base := filepath.Base(filename)
			joined := base
			if pkgRel != "" {
				joined = pkgRel + "/" + base
			}
			return remapper.ToSourcePath(joined)
		}
		return filepath.ToSlash(filename)
	}
	localPathFor := func(normalizedFile, rawFilename string) string {
		if normalizedFile != "" && !filepath.IsAbs(normalizedFile) {
			return filepath.Join(opts.Root, filepath.FromSlash(normalizedFile))
		}
		return rawFilename
	}

	type unusedKey struct {
		pkgPath string
		base    string
		line    int
		name    string
	}
	type unusedEntry struct {
		key unusedKey
		obj unused.Object
	}

	var (
		collected  []Diagnostic
		loadErrors []string
	)

	batchSize := batchSizeForMemory()
	for start := 0; start < len(opts.Patterns); start += batchSize {
		end := min(start+batchSize, len(opts.Patterns))
		batchPatterns := opts.Patterns[start:end]

		results, err := runBatch(runnerConfig, diskCache, packagesConfig, selectedAnalyzers, opts.Module, batchPatterns)
		if err != nil {
			return nil, err
		}

		usedSet := map[unusedKey]bool{}
		var unusedEntries []unusedEntry
		var batchIgnoreRules []ignoreRule

		for _, result := range results {
			if result.Failed {
				for _, resultErr := range result.Errors {
					loadErrors = append(loadErrors, formatLoadError(opts.Root, remapper, resultErr))
				}
				continue
			}
			if result.Skipped || !result.Initial {
				continue
			}
			data, err := result.Load()
			if err != nil {
				return nil, fmt.Errorf("loading analysis result for %s: %w", result.Package.PkgPath, err)
			}

			pkgPath := result.Package.PkgPath
			normalizeForPkg := func(filename string) string {
				return normalizeFile(pkgPath, filename)
			}

			rules, directiveDiagnostics := parseDirectives(data.Directives, normalizeForPkg)
			batchIgnoreRules = append(batchIgnoreRules, rules...)
			collected = append(collected, directiveDiagnostics...)

			for _, diag := range data.Diagnostics {
				if !enabledSet[strings.ToLower(diag.Category)] {
					continue
				}
				file := normalizeForPkg(diag.Position.Filename)
				if diag.Position.Filename != "" && isGenerated(localPathFor(file, diag.Position.Filename)) {
					continue
				}
				if remapper.IsCopyDir(filepath.Dir(file)) {
					continue
				}
				candidate := Diagnostic{
					File:     file,
					Line:     diag.Position.Line,
					Column:   diag.Position.Column,
					Category: diag.Category,
					Message:  strings.Join(strings.Fields(diag.Message), " "),
				}
				if isIgnored(rules, candidate) {
					continue
				}
				collected = append(collected, candidate)
			}

			if enabledSet["u1000"] {
				for _, obj := range data.Unused.Used {
					key := unusedKey{
						pkgPath: result.Package.PkgPath,
						base:    filepath.Base(obj.Position.Filename),
						line:    obj.Position.Line,
						name:    obj.Name,
					}
					usedSet[key] = true
				}
				for _, obj := range data.Unused.Unused {
					key := unusedKey{
						pkgPath: result.Package.PkgPath,
						base:    filepath.Base(obj.Position.Filename),
						line:    obj.Position.Line,
						name:    obj.Name,
					}
					unusedEntries = append(unusedEntries, unusedEntry{key: key, obj: obj})
				}
			}
		}

		for _, entry := range unusedEntries {
			if usedSet[entry.key] {
				continue
			}
			pos := entry.obj.DisplayPosition
			file := normalizeFile(entry.key.pkgPath, pos.Filename)
			if pos.Filename != "" && isGenerated(localPathFor(file, pos.Filename)) {
				continue
			}
			if remapper.IsCopyDir(filepath.Dir(file)) {
				continue
			}
			candidate := Diagnostic{
				File:     file,
				Line:     pos.Line,
				Column:   pos.Column,
				Category: "U1000",
				Message:  fmt.Sprintf("%s %s is unused", entry.obj.Kind, entry.obj.Name),
			}
			if isIgnored(batchIgnoreRules, candidate) {
				continue
			}
			collected = append(collected, candidate)
		}

		if end < len(opts.Patterns) {
			runtime.GC()
			debug.FreeOSMemory()
		}
	}

	if len(loadErrors) > 0 {
		slices.Sort(loadErrors)
		loadErrors = slices.Compact(loadErrors)
		return nil, errors.New(strings.Join(loadErrors, "\n"))
	}

	collected = deduplicateDiagnostics(collected)
	sortDiagnostics(collected)
	if opts.Baseline != nil {
		collected = opts.Baseline.Apply(collected)
	}
	return collected, nil
}

func runBatch(
	runnerConfig config.Config,
	diskCache cache.Cache,
	packagesConfig *packages.Config,
	selectedAnalyzers []*analysis.Analyzer,
	module string,
	patterns []string,
) ([]runner.Result, error) {
	analysisRunner, err := runner.New(runnerConfig, diskCache)
	if err != nil {
		return nil, fmt.Errorf("creating analysis runner: %w", err)
	}
	analysisRunner.GoVersion = "module"

	results, err := analysisRunner.Run(packagesConfig, selectedAnalyzers, patterns)
	if err != nil {
		return nil, fmt.Errorf("running Go analysis: %w", err)
	}

	// Packages whose Please go_test uses external=True with an internal package name can hit
	// "import cycle not allowed in test" under go list -test; retry those packages without tests
	// so their non-test sources are still analyzed.
	var testCyclePatterns []string
	for _, result := range results {
		if !result.Failed {
			continue
		}
		if isTestImportCycle(result.Errors) && result.Package != nil && result.Package.PkgPath != "" {
			if rel, ok := moduleRelPath(module, result.Package.PkgPath); ok {
				if rel == "" {
					testCyclePatterns = append(testCyclePatterns, ".")
				} else {
					testCyclePatterns = append(testCyclePatterns, "./"+rel)
				}
			}
		}
	}
	if len(testCyclePatterns) > 0 {
		slices.Sort(testCyclePatterns)
		testCyclePatterns = slices.Compact(testCyclePatterns)
		noTestConfig := *packagesConfig
		noTestConfig.Tests = false
		retryRunner, err := runner.New(runnerConfig, diskCache)
		if err != nil {
			return nil, fmt.Errorf("creating retry analysis runner: %w", err)
		}
		retryRunner.GoVersion = "module"
		retryResults, retryErr := retryRunner.Run(&noTestConfig, selectedAnalyzers, testCyclePatterns)
		if retryErr != nil {
			return nil, fmt.Errorf("running Go analysis without tests: %w", retryErr)
		}
		filtered := results[:0]
		for _, result := range results {
			if result.Failed && isTestImportCycle(result.Errors) {
				continue
			}
			filtered = append(filtered, result)
		}
		results = append(filtered, retryResults...)
	}
	return results, nil
}

func resolvePackagePatterns(files []string, thirdPartyDir string, excludes []string, remapper *remapper) []string {
	thirdPartyDir = strings.TrimSuffix(filepath.ToSlash(thirdPartyDir), "/")
	patternSet := map[string]bool{}
	for _, file := range files {
		slashed := filepath.ToSlash(filepath.Clean(file))
		if thirdPartyDir != "" && (slashed == thirdPartyDir || strings.HasPrefix(slashed, thirdPartyDir+"/")) {
			continue
		}
		if isExcluded(slashed, excludes) {
			continue
		}
		if hasTestdataSegment(slashed) {
			continue
		}
		dir := filepath.ToSlash(filepath.Dir(slashed))
		if remapper.IsCopyDir(dir) {
			continue
		}
		resolved := remapper.ResolveDir(dir)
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

func isExcluded(file string, excludes []string) bool {
	for _, exclude := range excludes {
		clean := strings.TrimSuffix(filepath.ToSlash(filepath.Clean(exclude)), "/")
		if file == clean || strings.HasPrefix(file, clean+"/") {
			return true
		}
	}
	return false
}

func hasTestdataSegment(slashed string) bool {
	for _, segment := range strings.Split(slashed, "/") {
		if segment == "testdata" {
			return true
		}
	}
	return false
}

func collectGoFilesForPatterns(root string, patterns []string) []string {
	var files []string
	for _, pattern := range patterns {
		dir := strings.TrimPrefix(pattern, "./")
		absDir := filepath.Join(root, filepath.FromSlash(dir))
		entries, err := os.ReadDir(absDir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".go") {
				files = append(files, filepath.ToSlash(filepath.Join(dir, entry.Name())))
			}
		}
	}
	return files
}

func formatLoadError(root string, remapper *remapper, err error) string {
	message := strings.TrimSpace(err.Error())
	if pkgErr, ok := err.(packages.Error); ok {
		pos := pkgErr.Pos
		if pos != "" {
			if rel, relErr := filepath.Rel(root, pos); relErr == nil && !strings.HasPrefix(rel, "..") {
				pos = remapper.ToSourcePath(filepath.ToSlash(rel))
			}
			return fmt.Sprintf("%s: %s", pos, strings.TrimSpace(pkgErr.Msg))
		}
		return strings.TrimSpace(pkgErr.Msg)
	}
	return message
}

// generatedFilePattern matches Go's standard generated file header (https://go.dev/s/generatedcode).
var generatedFilePattern = regexp.MustCompile(`^// Code generated .* DO NOT EDIT\.$`)

func isGeneratedFile(absPath string) bool {
	file, err := os.Open(absPath)
	if err != nil {
		return false
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if generatedFilePattern.MatchString(line) {
			return true
		}
		if strings.HasPrefix(line, "package ") {
			return false
		}
	}
	if err := scanner.Err(); err != nil {
		return false
	}
	return false
}

func deduplicateDiagnostics(diagnostics []Diagnostic) []Diagnostic {
	seenSet := make(map[Diagnostic]bool, len(diagnostics))
	unique := make([]Diagnostic, 0, len(diagnostics))
	for _, diagnostic := range diagnostics {
		if seenSet[diagnostic] {
			continue
		}
		seenSet[diagnostic] = true
		unique = append(unique, diagnostic)
	}
	return unique
}

func sortDiagnostics(diagnostics []Diagnostic) {
	slices.SortFunc(diagnostics, func(a, b Diagnostic) int {
		return cmp.Or(
			cmp.Compare(a.File, b.File),
			cmp.Compare(a.Line, b.Line),
			cmp.Compare(a.Column, b.Column),
			cmp.Compare(a.Category, b.Category),
			cmp.Compare(a.Message, b.Message),
		)
	})
}

var pathMutex sync.Mutex

// ensureDirInPath prepends dir to the process PATH so go/packages's exec.LookPath("go")
// finds the resolved toolchain even when no system go is installed.
func ensureDirInPath(dir string) {
	pathMutex.Lock()
	defer pathMutex.Unlock()
	current := os.Getenv("PATH")
	for _, entry := range filepath.SplitList(current) {
		if entry == dir {
			return
		}
	}
	if current == "" {
		_ = os.Setenv("PATH", dir)
	} else {
		_ = os.Setenv("PATH", dir+string(os.PathListSeparator)+current)
	}
}

func isTestImportCycle(errs []error) bool {
	if len(errs) == 0 {
		return false
	}
	for _, err := range errs {
		if !strings.Contains(err.Error(), "import cycle not allowed in test") {
			return false
		}
	}
	return true
}
