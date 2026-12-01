// Package codegen builds the generated code and copies it where its copy_generated_code label says,
// so IDEs and go tooling see it beside the sources.
package codegen

import (
	"context"
	"fmt"

	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Step builds every codegen target and syncs the copies: writing what changed, deleting what is gone.
// A failed build touches no copy.
func Step(r *repo.Repo) pipeline.Step {
	var outputToDestination map[string]destination
	var directories []string
	return pipeline.Sequence(
		pipeline.Task("codegen", func(ctx context.Context) (string, error) {
			nameToTarget, err := query(ctx, r)
			if err != nil || len(nameToTarget) == 0 {
				return "no targets", err
			}
			outputs, err := build(ctx, r, nameToTarget)
			if err != nil {
				return "", err
			}
			if outputToDestination, err = attribute(nameToTarget, outputs); err != nil {
				return "", err
			}
			directories = destinationDirectories(nameToTarget)
			return fmt.Sprintf("%d targets", len(nameToTarget)), nil
		}),
		pipeline.Task("copy", func(ctx context.Context) (string, error) {
			fileToSource, err := plan(r, outputToDestination)
			if err != nil {
				return "", err
			}
			return sync(ctx, r, directories, fileToSource)
		}),
	)
}
