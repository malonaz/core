// Package apilint lints a repository's protos against Google's API Improvement Proposals with the api-linter.
package apilint

import (
	"bytes"
	"cmp"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bufbuild/protocompile"
	"github.com/bufbuild/protocompile/reporter"
	"github.com/googleapis/api-linter/v2/lint"
	"github.com/googleapis/api-linter/v2/rules"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// defaultConfig holds the rules core's style guide departs from, applied before a repository's own config.
//
//go:embed defaults.yaml
var defaultConfig []byte

// importPaths resolve a proto's imports: the repository's own, then the third-party protos codegen builds.
var importPaths = []string{".", "plz-out/gen/third_party/proto"}

// Step lints the changed protobuf files. Imports resolve from plz-out/gen: run it after codegen.
func Step(r *repo.Repo) pipeline.Step {
	return pipeline.Task("api lint", func(ctx context.Context) (string, error) {
		files, err := r.ChangedFiles(ctx, "*.proto")
		if err != nil {
			return "", err
		}
		// One compilation holds one symbol table: a fixture redeclaring a real symbol fails it.
		files = slices.DeleteFunc(files, func(file string) bool {
			return slices.ContainsFunc(r.Config.Lint.APILinter.Exclude, func(exclude string) bool {
				return file == exclude || strings.HasPrefix(file, strings.TrimSuffix(exclude, "/")+"/")
			})
		})
		if len(files) == 0 {
			return "", nil
		}
		linter, err := newLinter(r)
		if err != nil {
			return "", err
		}
		problems, err := Lint(ctx, linter, r.Root, files)
		if err != nil {
			return "", err
		}
		if len(problems) > 0 {
			return "", errors.New(strings.Join(problems, "\n") + "\n" + hint)
		}
		return fmt.Sprintf("%d files", len(files)), nil
	})
}

const hint = "Rules: https://linter.aip.dev. A deliberate departure: `(-- api-linter: <rule>=disabled --)` in the element's comment."

// newLinter builds a linter of every AIP rule under niwa's defaults, then the repository's config.
func newLinter(r *repo.Repo) (*lint.Linter, error) {
	registry := lint.NewRuleRegistry()
	if err := rules.Add(registry); err != nil {
		return nil, err
	}
	configs, err := lint.ReadConfigsYAML(bytes.NewReader(defaultConfig))
	if err != nil {
		return nil, fmt.Errorf("parsing niwa's api-linter defaults: %w", err)
	}
	if path := r.Config.Lint.APILinter.Config; path != "" {
		repositoryConfigs, err := lint.ReadConfigsFromFile(r.Path(path))
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", path, err)
		}
		configs = append(configs, repositoryConfigs...)
	}
	return lint.New(registry, configs), nil
}

// Lint compiles files from root and lints them, returning one `file:line:column: message (rule)` per problem.
func Lint(ctx context.Context, linter *lint.Linter, root string, files []string) ([]string, error) {
	var compileErrors []string
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			ImportPaths: importPaths,
			Accessor:    func(path string) (io.ReadCloser, error) { return os.Open(filepath.Join(root, path)) },
		}),
		// The rules read comments and option locations.
		SourceInfoMode: protocompile.SourceInfoExtraOptionLocations,
		// Report every file that fails to compile, not just the first.
		Reporter: reporter.NewReporter(func(err reporter.ErrorWithPos) error {
			compileErrors = append(compileErrors, err.Error())
			return nil
		}, nil),
	}
	compiled, err := compiler.Compile(ctx, files...)
	if len(compileErrors) > 0 {
		return nil, errors.New(strings.Join(compileErrors, "\n"))
	}
	if err != nil {
		return nil, err
	}
	descriptors := make([]protoreflect.FileDescriptor, 0, len(compiled))
	for _, file := range compiled {
		descriptors = append(descriptors, file)
	}
	responses, err := linter.LintProtos(descriptors...)
	if err != nil {
		return nil, err
	}
	var problems []problem
	for _, response := range responses {
		for _, p := range response.Problems {
			problems = append(problems, newProblem(response.FilePath, p))
		}
	}
	slices.SortFunc(problems, func(a, b problem) int {
		return cmp.Or(cmp.Compare(a.file, b.file), cmp.Compare(a.line, b.line), cmp.Compare(a.column, b.column), cmp.Compare(a.text, b.text))
	})
	lines := make([]string, 0, len(problems))
	for _, p := range problems {
		lines = append(lines, fmt.Sprintf("%s:%d:%d: %s", p.file, p.line, p.column, p.text))
	}
	return lines, nil
}

type problem struct {
	file         string
	line, column int
	text         string
}

// newProblem places a problem on one line, at its own location else its descriptor's, one-based as editors count.
func newProblem(file string, p lint.Problem) problem {
	span := p.Location.GetSpan()
	if len(span) < 2 {
		location := p.Descriptor.ParentFile().SourceLocations().ByDescriptor(p.Descriptor)
		span = []int32{int32(location.StartLine), int32(location.StartColumn)}
	}
	return problem{file: file, line: int(span[0]) + 1, column: int(span[1]) + 1, text: fmt.Sprintf("%s (%s)", strings.Join(strings.Fields(p.Message), " "), p.RuleID)}
}
