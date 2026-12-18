// Package gomod turns go.mod into the third-party package's go_module rules, and resolves import
// paths to the targets building them.
package gomod

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"

	"github.com/bazelbuild/buildtools/build"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Step tidies go.mod then regenerates the third-party BUILD file from it.
// extraGoFiles, when non-nil, supplies repository-relative .go paths not tracked by git
// (e.g. gitignored generated code materialized by codegen).
func Step(r *repo.Repo, extraGoFiles func() []string) pipeline.Step {
	return pipeline.Sequence(
		pipeline.Task("go mod tidy", func(ctx context.Context) (string, error) {
			before := read(r.Path("go.mod"), r.Path("go.sum"))
			if _, err := r.Go(ctx, "mod", "tidy"); err != nil {
				return "", err
			}
			if bytes.Equal(before, read(r.Path("go.mod"), r.Path("go.sum"))) {
				return "unchanged", nil
			}
			return "updated", nil
		}),
		pipeline.Task("go modules", func(ctx context.Context) (string, error) {
			var extra []string
			if extraGoFiles != nil {
				extra = extraGoFiles()
			}
			platformPackages, redirectedSet, err := list(ctx, r, extra)
			if err != nil {
				return "", err
			}
			modules := resolve(r.Module, platformPackages)
			content := render(modules, r.Config.Go, redirectedSet)
			summary := fmt.Sprintf("%d modules", len(modules))
			written, err := write(buildFile(r), content)
			if err != nil || !written {
				return summary, err
			}
			return summary + ", updated", nil
		}),
	)
}

// Index maps every import path the repository can resolve outside its own packages to the target
// building it: the third-party BUILD file's go_modules and niwa.yaml's go.imports.
func Index(r *repo.Repo) (map[string]string, error) {
	content, err := os.ReadFile(buildFile(r))
	if err != nil {
		return nil, err
	}
	file, err := build.ParseBuild(buildFile(r), content)
	if err != nil {
		return nil, err
	}
	importPathToTarget := map[string]string{}
	for _, rule := range goModules(file.Stmt) {
		module, target := rule.AttrString("module"), "//"+r.Config.Go.ThirdParty+":"+rule.Name()
		for _, install := range rule.AttrStrings("install") {
			importPathToTarget[path.Join(module, install)] = target
		}
	}
	for importPath, target := range r.Config.Go.Imports {
		importPathToTarget[importPath] = target
	}
	return importPathToTarget, nil
}

// goModules finds the go_module rules among statements, including those guarded by conditionals.
func goModules(statements []build.Expr) []*build.Rule {
	var rules []*build.Rule
	for _, statement := range statements {
		switch statement := statement.(type) {
		case *build.CallExpr:
			if rule := build.NewRule(statement); rule.Kind() == "go_module" {
				rules = append(rules, rule)
			}
		case *build.IfStmt:
			rules = append(rules, goModules(statement.True)...)
			rules = append(rules, goModules(statement.False)...)
		}
	}
	return rules
}

func buildFile(r *repo.Repo) string {
	return r.Path(r.Config.Go.ThirdParty, "BUILD.plz")
}

// write writes content to file unless it already holds it, reporting whether it did.
func write(file string, content []byte) (bool, error) {
	if existing, err := os.ReadFile(file); err == nil && bytes.Equal(existing, content) {
		return false, nil
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return false, err
	}
	return true, os.WriteFile(file, content, 0o644)
}

// read concatenates the files' contents, missing ones read as empty.
func read(files ...string) []byte {
	var content []byte
	for _, file := range files {
		bytes, _ := os.ReadFile(file)
		content = append(content, bytes...)
	}
	return content
}
