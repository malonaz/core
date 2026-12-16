package format

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"golang.org/x/sync/errgroup"
	"gopkg.in/yaml.v3"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// defaultAPILinterConfig configures api-linter in a repository without its own api-linter.yaml.
//
//go:embed api-linter.yaml
var defaultAPILinterConfig string

const (
	maxReportedAPILintProblems = 50
	// Above this file count, compiling once with `buf build` and passing --skip-compilation
	// to api-linter is ~3-4x faster than letting api-linter recompile each proto file itself.
	apiLintDescriptorSetThreshold = 20
)

type apiLintFileResult struct {
	FilePath string           `json:"file_path"`
	Problems []apiLintProblem `json:"problems"`
}

type apiLintProblem struct {
	Message  string          `json:"message"`
	RuleID   string          `json:"rule_id"`
	Location apiLintLocation `json:"location"`
}

type apiLintLocation struct {
	StartPosition apiLintPosition `json:"start_position"`
}

type apiLintPosition struct {
	LineNumber int `json:"line_number"`
}

type bufModuleConfig struct {
	Modules []struct {
		Path     string   `yaml:"path"`
		Excludes []string `yaml:"excludes"`
	} `yaml:"modules"`
}

// APILintProto lints the changed protobuf files against AIP rules with api-linter.
// Imports resolve from plz-out/gen: run it after codegen.
func APILintProto(r *repo.Repo) pipeline.Step {
	return pipeline.Task("api-linter", func(ctx context.Context) (string, error) {
		files, err := apiLintFiles(ctx, r)
		if err != nil || len(files) == 0 {
			return "", err
		}
		configPath, cleanup, err := resolveAPILinterConfig(r)
		if err != nil {
			return "", err
		}
		defer cleanup()

		var results []apiLintFileResult
		if len(files) > apiLintDescriptorSetThreshold {
			results, err = runAPILinterSharded(ctx, r, configPath, files)
		} else {
			results, err = runAPILinter(ctx, r, apiLintArgs(r, configPath, files))
		}
		if err != nil {
			return "", err
		}
		if formatted := formatAPILintProblems(results); formatted != "" {
			return "", fmt.Errorf("%s", formatted)
		}
		return fmt.Sprintf("%d files", len(files)), nil
	})
}

func apiLintFiles(ctx context.Context, r *repo.Repo) ([]string, error) {
	// Editing api-linter.yaml changes which rules apply to every proto: lint all of them.
	configChanged, err := r.ChangedFiles(ctx, "api-linter.yaml")
	if err != nil {
		return nil, err
	}
	var files []string
	if len(configChanged) > 0 {
		files, err = r.Files(ctx, "*.proto")
	} else {
		files, err = r.ChangedFiles(ctx, "*.proto")
	}
	if err != nil {
		return nil, err
	}
	excludes := rootBufExcludes(r)
	if len(excludes) == 0 {
		return files, nil
	}
	return slices.DeleteFunc(files, func(file string) bool {
		return isExcluded(file, excludes)
	}), nil
}

func resolveAPILinterConfig(r *repo.Repo) (string, func(), error) {
	combined := defaultAPILinterConfig
	if repoBytes, err := os.ReadFile(r.Path("api-linter.yaml")); err == nil && len(strings.TrimSpace(string(repoBytes))) > 0 {
		combined = strings.TrimRight(combined, "\n") + "\n" + string(repoBytes)
	}
	file, err := os.CreateTemp("", "niwa-api-linter-*.yaml")
	if err != nil {
		return "", nil, fmt.Errorf("creating temp api-linter config: %w", err)
	}
	path := file.Name()
	cleanup := func() { _ = os.Remove(path) }
	if _, err := file.WriteString(combined); err != nil {
		_ = file.Close()
		cleanup()
		return "", nil, fmt.Errorf("writing temp api-linter config: %w", err)
	}
	if err := file.Close(); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("closing temp api-linter config: %w", err)
	}
	return path, cleanup, nil
}

func apiLintArgs(r *repo.Repo, configPath string, files []string) []string {
	args := []string{
		"--config", configPath,
		"--output-format", "json",
		"-I", ".",
	}
	thirdPartyProto := r.Path("plz-out", "gen", "third_party", "proto")
	if _, err := os.Stat(thirdPartyProto); err == nil {
		args = append(args, "-I", filepath.Join("plz-out", "gen", "third_party", "proto"))
	}
	return append(args, files...)
}

func runAPILinter(ctx context.Context, r *repo.Repo, args []string) ([]apiLintFileResult, error) {
	output, err := r.APILinter(ctx, args...)
	if err != nil {
		return nil, err
	}
	var results []apiLintFileResult
	if err := json.Unmarshal(output, &results); err != nil {
		return nil, fmt.Errorf("parsing api-linter output: %w", err)
	}
	return results, nil
}

// runAPILinterSharded compiles the repo once with `buf build` and fans api-linter out across
// GOMAXPROCS workers with --skip-compilation so full-repo CI lint finishes in a few seconds.
func runAPILinterSharded(ctx context.Context, r *repo.Repo, configPath string, files []string) ([]apiLintFileResult, error) {
	descriptorSet, cleanupDS, err := buildAPILintDescriptorSet(ctx, r)
	if err != nil {
		return nil, err
	}
	defer cleanupDS()

	workers := min(max(runtime.GOMAXPROCS(0), 1), 8, len(files))
	shards := make([][]apiLintFileResult, workers)
	eg, ctxEg := errgroup.WithContext(ctx)
	for worker := range workers {
		start := worker * len(files) / workers
		end := (worker + 1) * len(files) / workers
		chunk := files[start:end]
		eg.Go(func() error {
			shardResults, err := runAPILinter(ctxEg, r, apiLintDescriptorSetArgs(configPath, descriptorSet, chunk))
			if err != nil {
				return err
			}
			shards[worker] = shardResults
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	merged := make([]apiLintFileResult, 0, len(files))
	for _, shard := range shards {
		merged = append(merged, shard...)
	}
	return merged, nil
}

func apiLintDescriptorSetArgs(configPath, descriptorSet string, files []string) []string {
	args := []string{
		"--config", configPath,
		"--descriptor-set-in", descriptorSet,
		"--skip-compilation",
		"--output-format", "json",
	}
	return append(args, files...)
}

func buildAPILintDescriptorSet(ctx context.Context, r *repo.Repo) (string, func(), error) {
	file, err := os.CreateTemp("", "niwa-apilint-ds-*.binpb")
	if err != nil {
		return "", nil, fmt.Errorf("creating temp descriptor set: %w", err)
	}
	path := file.Name()
	_ = file.Close()
	cleanup := func() { _ = os.Remove(path) }

	bufConfig := r.Path("buf.yaml")
	if _, err := os.Stat(bufConfig); err != nil {
		bufConfig = defaultBufConfig
	}
	if _, err := r.Buf(ctx, "build", "--config", bufConfig, "--exclude-path", "plz-out", "-o", path); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("building descriptor set for api-linter: %w", err)
	}
	return path, cleanup, nil
}

func formatAPILintProblems(results []apiLintFileResult) string {
	var formatted []string
	total := 0
	for _, fileResult := range results {
		for _, problem := range fileResult.Problems {
			total++
			if len(formatted) < maxReportedAPILintProblems {
				message := strings.ReplaceAll(strings.TrimSpace(problem.Message), "\n", " ")
				formatted = append(formatted, fmt.Sprintf("%s:%d: %s: %s", fileResult.FilePath, problem.Location.StartPosition.LineNumber, problem.RuleID, message))
			}
		}
	}
	if total == 0 {
		return ""
	}
	if total > maxReportedAPILintProblems {
		formatted = append(formatted, fmt.Sprintf("... and %d more (%d total); fix or exempt with // (-- api-linter: <rule>=disabled --)", total-maxReportedAPILintProblems, total))
	}
	return strings.Join(formatted, "\n")
}

func rootBufExcludes(r *repo.Repo) []string {
	raw := []byte(defaultBufConfig)
	if content, err := os.ReadFile(r.Path("buf.yaml")); err == nil {
		raw = content
	}
	var parsed bufModuleConfig
	if err := yaml.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	for _, module := range parsed.Modules {
		if filepath.Clean(module.Path) == "." {
			cleaned := make([]string, 0, len(module.Excludes))
			for _, exclude := range module.Excludes {
				cleaned = append(cleaned, filepath.Clean(exclude))
			}
			return cleaned
		}
	}
	return nil
}

func isExcluded(file string, excludes []string) bool {
	cleaned := filepath.Clean(file)
	for _, exclude := range excludes {
		if cleaned == exclude || strings.HasPrefix(cleaned, exclude+string(filepath.Separator)) {
			return true
		}
	}
	return false
}
