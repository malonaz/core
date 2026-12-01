// Package buildfile keeps the Go rules of BUILD files in step with the sources: their srcs, and
// the deps their imports need.
package buildfile

import (
	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Step updates every first-party Go rule's srcs and deps, creating rules for new packages.
func Step(r *repo.Repo) pipeline.Step {
	panic("unimplemented")
}
