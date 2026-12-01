// Package codegen builds the generated code and copies it where its copy_generated_code label says,
// so IDEs and go tooling see it beside the sources.
package codegen

import (
	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Step builds every codegen target and syncs the copies: writing what changed, deleting what is gone.
func Step(r *repo.Repo) pipeline.Step {
	panic("unimplemented")
}
