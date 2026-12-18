package analyzers

import (
	"go/ast"
	"go/token"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// UUIDNamespace flags hardcoded UUID namespaces parsed via uuid.MustParse("<literal>").
var UUIDNamespace = &analysis.Analyzer{
	Name:     "uuidns",
	Doc:      "forbid hardcoded UUID namespaces via uuid.MustParse with a string literal",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runUUIDNamespace,
}

var uuidPackageSet = map[string]bool{
	"github.com/malonaz/core/go/uuid": true,
	"github.com/google/uuid":          true,
}

func runUUIDNamespace(pass *analysis.Pass) (any, error) {
	nodeInspector := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	nodeFilter := []ast.Node{(*ast.File)(nil), (*ast.CallExpr)(nil)}

	skipFile := false
	nodeInspector.Nodes(nodeFilter, func(node ast.Node, push bool) bool {
		if !push {
			return false
		}
		if file, ok := node.(*ast.File); ok {
			skipFile = ast.IsGenerated(file) || isTestFile(pass.Fset, file)
			return !skipFile
		}
		if skipFile {
			return false
		}
		call := node.(*ast.CallExpr)
		if len(call.Args) != 1 {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "MustParse" {
			return true
		}
		object := pass.TypesInfo.Uses[selector.Sel]
		if object == nil || object.Pkg() == nil || !uuidPackageSet[object.Pkg().Path()] {
			return true
		}
		literal, ok := call.Args[0].(*ast.BasicLit)
		if !ok || literal.Kind != token.STRING {
			return true
		}
		pass.Reportf(
			call.Pos(),
			"hardcoded UUID namespace via uuid.MustParse(%s): derive from the resource's proto UUID namespace with aip.MustGetUUIDNamespace(&pb.Resource{}) (lores/conventions)",
			literal.Value,
		)
		return true
	})
	return nil, nil
}
