// Package buildfile keeps the Go rules of BUILD files in step with the sources: their srcs, and
// the deps their imports need.
package buildfile

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/bazelbuild/buildtools/build"
	"golang.org/x/sync/errgroup"

	"github.com/malonaz/core/tools/niwa/gomod"
	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Step updates every first-party Go rule's srcs and deps, creating rules for new packages. source is
// where to read a generated file below plz-out/gen from.
func Step(r *repo.Repo, source func(generated string) string) pipeline.Step {
	return pipeline.Task("build files", func(ctx context.Context) (string, error) {
		var importPathToTarget map[string]string
		var dirToPkg map[string]*pkg
		eg, ctxEg := errgroup.WithContext(ctx)
		eg.Go(func() (err error) {
			importPathToTarget, err = gomod.Index(r)
			return err
		})
		eg.Go(func() error {
			files, err := r.Files(ctxEg)
			if err != nil {
				return err
			}
			dirToPkg, err = scan(ctxEg, r.Root, files, r.Config.Go.ThirdParty)
			return err
		})
		if err := eg.Wait(); err != nil {
			return "", err
		}
		resolver := &resolver{
			module:             r.Module,
			remap:              r.Config.Go.Remap,
			subrepoModules:     r.Config.Go.SubrepoModules,
			importPathToTarget: importPathToTarget,
			dirToPkg:           dirToPkg,
			source:             source,
		}
		outcomes, err := update(ctx, r.Root, resolver)
		if err != nil {
			return "", err
		}
		return summarize(outcomes), nil
	})
}

// outcome is what the step did to a BUILD file.
type outcome int

const (
	absent outcome = iota
	unchanged
	updated
	created
	deleted
)

func (o outcome) String() string {
	return [...]string{"absent", "unchanged", "updated", "created", "deleted"}[o]
}

// summarize counts the BUILD files there are, and those the step changed.
func summarize(outcomes []outcome) string {
	outcomeToCount := map[outcome]int{}
	for _, outcome := range outcomes {
		outcomeToCount[outcome]++
	}
	summary := fmt.Sprintf("%d BUILD files", outcomeToCount[unchanged]+outcomeToCount[updated]+outcomeToCount[created])
	for _, outcome := range []outcome{updated, created, deleted} {
		if count := outcomeToCount[outcome]; count > 0 {
			summary += fmt.Sprintf(", %d %s", count, outcome)
		}
	}
	return summary
}

// update brings every package's Go rules in step with its sources, then writes the BUILD files that
// changed. A package failing to update is left as it was.
func update(ctx context.Context, root string, resolver *resolver) ([]outcome, error) {
	dirs := sortedKeys(resolver.dirToPkg)
	// Every package's generated files are known before any BUILD file changes under a reader.
	for _, dir := range dirs {
		p := resolver.dirToPkg[dir]
		ruleToGenerator, err := generators(p, resolver.dirToPkg)
		if err != nil {
			return nil, err
		}
		p.ruleToGenerator = ruleToGenerator
	}
	errs := make([]error, len(dirs))
	outcomes := make([]outcome, len(dirs))
	eg, ctxEg := errgroup.WithContext(ctx)
	eg.SetLimit(runtime.NumCPU())
	for i, dir := range dirs {
		eg.Go(func() error {
			if err := ctxEg.Err(); err != nil {
				return err
			}
			outcomes[i], errs[i] = updatePackage(resolver.dirToPkg[dir], root, resolver)
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	return outcomes, errors.Join(errs...)
}

func updatePackage(p *pkg, root string, resolver *resolver) (outcome, error) {
	u := newPackageUpdate(p, root, resolver)
	if p.hasGo() {
		if err := u.run(); err != nil {
			return unchanged, err
		}
	}
	return write(root, u.buildFile, p.content, u.file)
}

// write writes a BUILD file when its content changed, deleting it when it holds no rules.
func write(root, buildFile string, content []byte, file *build.File) (outcome, error) {
	path := filepath.Join(root, buildFile)
	if isEmpty(file) {
		if content == nil {
			return absent, nil
		}
		if err := os.Remove(path); err != nil {
			return unchanged, err
		}
		return deleted, removeEmptyDirs(root, filepath.Dir(path))
	}
	formatted := build.Format(file)
	if bytes.Equal(formatted, content) {
		return unchanged, nil
	}
	if err := os.WriteFile(path, formatted, 0o644); err != nil {
		return unchanged, err
	}
	if content == nil {
		return created, nil
	}
	return updated, nil
}

// isEmpty reports whether a BUILD file defines nothing: it holds only comments, package() and
// subinclude() calls.
func isEmpty(file *build.File) bool {
	for _, statement := range file.Stmt {
		switch statement := statement.(type) {
		case *build.CommentBlock:
		case *build.CallExpr:
			if kind := build.NewRule(statement).Kind(); kind != "package" && kind != "subinclude" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// removeEmptyDirs removes dir and its parents up to root while they are empty.
func removeEmptyDirs(root, dir string) error {
	for ; dir != root; dir = filepath.Dir(dir) {
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) > 0 {
			return err
		}
		if err := os.Remove(dir); err != nil {
			return err
		}
	}
	return nil
}
