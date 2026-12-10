// Package codegen builds the generated code and copies it where its copy_generated_code label says,
// so IDEs and go tooling see it beside the sources.
package codegen

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Options configures a Codegen run.
type Options struct {
	// Changed builds only the targets changed since the merge-base with origin/master.
	Changed bool
	// Copy syncs built outputs to their copy_generated_code destinations.
	Copy bool
	// LintOnly narrows the build to targets lint reads (proto source imports and first-party
	// generated Go), skipping frontend, Python, third-party protoc and k8s outputs.
	LintOnly bool
}

// Codegen tends a repository's generated code.
type Codegen struct {
	r       *repo.Repo
	options Options
	// index is set once the codegen targets are known.
	index *index
	// copiedGoFiles holds the repository-relative paths of .go files synced by the copy step.
	copiedGoFiles []string
}

// New tends r's generated code according to options.
func New(r *repo.Repo, options Options) *Codegen {
	return &Codegen{r: r, options: options}
}

// Step builds the codegen targets and, when Copy is set, syncs the copies: writing what changed
// and, when it built every target, deleting what is gone. A failed build touches no copy.
func (c *Codegen) Step() pipeline.Step {
	var outputToDestination map[string]destination
	var directories []string
	var partial bool
	buildTask := pipeline.Task("codegen", func(ctx context.Context) (string, error) {
		nameToTarget, err := query(ctx, c.r)
		if err != nil || len(nameToTarget) == 0 {
			return "no targets", err
		}
		if c.index, err = newIndex(nameToTarget); err != nil {
			return "", err
		}
		toBuild := nameToTarget
		switch {
		case c.options.Changed:
			if toBuild, err = changed(ctx, c.r, nameToTarget, c.options.LintOnly); err != nil {
				return "", err
			}
		case c.options.LintOnly:
			toBuild = lintTargets(nameToTarget, true)
		}
		var outputs []string
		if len(toBuild) > 0 {
			if outputs, err = build(ctx, c.r, toBuild); err != nil {
				return "", err
			}
		}
		outputToDestination = attribute(c.index, outputs)
		directories = destinationDirectories(nameToTarget)
		if partial = len(toBuild) < len(nameToTarget); partial {
			return fmt.Sprintf("%d of %d targets", len(toBuild), len(nameToTarget)), nil
		}
		return fmt.Sprintf("%d targets", len(nameToTarget)), nil
	})
	if !c.options.Copy {
		return buildTask
	}
	return pipeline.Sequence(
		buildTask,
		pipeline.Task("copy", func(ctx context.Context) (string, error) {
			fileToSource, err := plan(c.r, outputToDestination)
			if err != nil {
				return "", err
			}
			var goFiles []string
			for file := range fileToSource {
				if strings.HasSuffix(file, ".go") {
					goFiles = append(goFiles, file)
				}
			}
			slices.Sort(goFiles)
			c.copiedGoFiles = goFiles
			return sync(ctx, c.r, directories, fileToSource, !partial)
		}),
	)
}

// Source is where to read generated, a file below plz-out/gen, from once Step ran: its copy when
// Copy is set and it has one, else generated itself.
func (c *Codegen) Source(generated string) string {
	if c.index == nil || !c.options.Copy {
		return generated
	}
	if destination, ok := c.index.destination(generated); ok {
		return destination.copy(generated)
	}
	return generated
}

// CopiedGoFiles returns the repository-relative paths of .go files synced by the copy step.
func (c *Codegen) CopiedGoFiles() []string {
	return c.copiedGoFiles
}
