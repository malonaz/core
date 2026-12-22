package analyzers

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// GRPCName flags gRPC service and method names typed as string literals in a package importing the generated service.
var GRPCName = &analysis.Analyzer{
	Name:     "grpcname",
	Doc:      "forbid hardcoded gRPC service and method names where the generated constants are imported",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runGRPCName,
}

const fullMethodNameSuffix = "_FullMethodName"

func runGRPCName(pass *analysis.Pass) (any, error) {
	nameToReplacement := importedGRPCNames(pass.Pkg)
	if len(nameToReplacement) == 0 {
		return nil, nil
	}

	nodeInspector := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	nodeFilter := []ast.Node{(*ast.File)(nil), (*ast.BasicLit)(nil)}
	nodeInspector.Nodes(nodeFilter, func(node ast.Node, push bool) bool {
		if !push {
			return false
		}
		if file, ok := node.(*ast.File); ok {
			return !ast.IsGenerated(file)
		}
		literal := node.(*ast.BasicLit)
		if literal.Kind != token.STRING {
			return true
		}
		value, err := strconv.Unquote(literal.Value)
		if err != nil {
			return true
		}
		// Trimmed so "/{service}/", which a method is appended to, matches its service.
		if replacement, ok := nameToReplacement[strings.Trim(value, "/")]; ok {
			pass.Reportf(literal.Pos(), "hardcoded gRPC name %s: use the generated %s (core style/go.md)", literal.Value, replacement)
		}
		return true
	})
	return nil, nil
}

// importedGRPCNames maps each service ("{service}") and method ("{service}/{method}") generated in a package pkg
// imports directly to the Go identifier holding its name.
func importedGRPCNames(pkg *types.Package) map[string]string {
	nameToReplacement := map[string]string{}
	for _, imported := range pkg.Imports() {
		scope := imported.Scope()
		for _, identifier := range scope.Names() {
			if !strings.HasSuffix(identifier, fullMethodNameSuffix) {
				continue
			}
			object, ok := scope.Lookup(identifier).(*types.Const)
			if !ok || object.Val().Kind() != constant.String {
				continue
			}
			fullMethod := strings.TrimPrefix(constant.StringVal(object.Val()), "/")
			service, method, ok := strings.Cut(fullMethod, "/")
			if !ok {
				continue
			}
			goService := strings.TrimSuffix(identifier, "_"+method+fullMethodNameSuffix)
			nameToReplacement[fullMethod] = identifier
			nameToReplacement[service] = goService + "_ServiceDesc.ServiceName"
		}
	}
	return nameToReplacement
}
