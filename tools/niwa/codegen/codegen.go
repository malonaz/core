// Package codegen builds the generated code and copies it where its copy_generated_code label says,
// so IDEs and go tooling see it beside the sources.
package codegen

import (
	"context"
	"fmt"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Codegen tends a repository's generated code.
type Codegen struct {
	r *repo.Repo
	// changed builds only the targets changed since the merge-base with origin/master.
	changed bool
	// index is set once the codegen targets are known.
	index *index
}

// New tends r's generated code. With changed set, it builds only the codegen targets changed since
// the merge-base with origin/master, and those copied nowhere: CI keeps the other copies in step, but
// their plz-out/gen outputs are left as they were.
func New(r *repo.Repo, changed bool) *Codegen {
	return &Codegen{r: r, changed: changed}
}

// Step builds the codegen targets and syncs the copies: writing what changed and, when it built every
// target, deleting what is gone. A failed build touches no copy.
func (c *Codegen) Step() pipeline.Step {
	var outputToDestination map[string]destination
	var directories []string
	var partial bool
	return pipeline.Sequence(
		pipeline.Task("codegen", func(ctx context.Context) (string, error) {
			nameToTarget, err := query(ctx, c.r)
			if err != nil || len(nameToTarget) == 0 {
				return "no targets", err
			}
			if c.index, err = newIndex(nameToTarget); err != nil {
				return "", err
			}
			toBuild := nameToTarget
			if c.changed {
				if toBuild, err = changed(ctx, c.r, nameToTarget); err != nil {
					return "", err
				}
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
		}),
		pipeline.Task("copy", func(ctx context.Context) (string, error) {
			fileToSource, err := plan(c.r, outputToDestination)
			if err != nil {
				return "", err
			}
			return sync(ctx, c.r, directories, fileToSource, !partial)
		}),
	)
}

// Source is where to read generated, a file below plz-out/gen, from once Step ran: its copy when it
// has one, as up to date as the copy step or CI left it, else generated itself.
func (c *Codegen) Source(generated string) string {
	if c.index == nil {
		return generated
	}
	if destination, ok := c.index.destination(generated); ok {
		return destination.copy(generated)
	}
	return generated
}
