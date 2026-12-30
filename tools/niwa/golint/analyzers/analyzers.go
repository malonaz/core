// Package analyzers implements Go convention analyzers enforcing core's style guide and repo conventions.
package analyzers

import (
	"go/ast"
	"go/token"

	"golang.org/x/tools/go/analysis"
)

// All returns the Wave 1 convention analyzers.
func All() []*analysis.Analyzer {
	return []*analysis.Analyzer{
		CoreLibs,
		UUIDNamespace,
		ResourceNameConcat,
		ContextDetach,
		FilterValue,
		GRPCName,
	}
}

func isTestFile(fset *token.FileSet, file *ast.File) bool {
	filename := fset.Position(file.Pos()).Filename
	return len(filename) > len("_test.go") && filename[len(filename)-len("_test.go"):] == "_test.go"
}
