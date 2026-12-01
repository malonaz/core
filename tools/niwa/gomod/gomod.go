// Package gomod turns go.mod into the third-party package's go_module rules, and resolves import
// paths to the targets building them.
package gomod

import (
	"github.com/malonaz/core/tools/niwa/pipeline"
	"github.com/malonaz/core/tools/niwa/repo"
)

// Step tidies go.mod then regenerates the third-party BUILD file from it.
func Step(r *repo.Repo) pipeline.Step {
	panic("unimplemented")
}

// Index maps every import path the repository can resolve outside its own packages to the target
// building it: the third-party BUILD file's go_modules and niwa.yaml's go.imports.
func Index(r *repo.Repo) (map[string]string, error) {
	panic("unimplemented")
}
