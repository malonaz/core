package analyzers

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"
	"unicode"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// InlineRequest flags inline &pb.XRequest{...} composite literals passed directly as function call arguments.
var InlineRequest = &analysis.Analyzer{
	Name:     "inlinereq",
	Doc:      "forbid inline &XRequest{...} protobuf request literals in function calls",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runInlineRequest,
}

var allowedInlineRequestPkgPrefixes = []string{
	"github.com/stretchr/testify",
	"github.com/malonaz/core/go/grpc/require",
	"github.com/google/go-cmp/cmp",
	"google.golang.org/protobuf/proto",
	"github.com/malonaz/core/go/pbutil",
	"fmt",
	"reflect",
	"encoding/json",
}

func runInlineRequest(pass *analysis.Pass) (any, error) {
	nodeInspector := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	nodeFilter := []ast.Node{(*ast.File)(nil), (*ast.CallExpr)(nil)}

	skipFile := false
	nodeInspector.Nodes(nodeFilter, func(node ast.Node, push bool) bool {
		if !push {
			return false
		}
		if file, ok := node.(*ast.File); ok {
			skipFile = ast.IsGenerated(file)
			return !skipFile
		}
		if skipFile {
			return false
		}
		call := node.(*ast.CallExpr)
		if isExemptInlineRequestCall(pass.TypesInfo, call) {
			return true
		}
		for _, arg := range call.Args {
			typeName, ok := inlineProtoRequestType(pass.TypesInfo, arg)
			if !ok {
				continue
			}
			pass.Reportf(
				arg.Pos(),
				"inline &%s{...}: define it as %s first (core style/go.md)",
				typeName,
				lowerFirst(typeName),
			)
		}
		return true
	})
	return nil, nil
}

func isExemptInlineRequestCall(typesInfo *types.Info, call *ast.CallExpr) bool {
	if ident, ok := call.Fun.(*ast.Ident); ok {
		if _, isBuiltin := typesInfo.Uses[ident].(*types.Builtin); isBuiltin {
			return true
		}
	}
	var object types.Object
	switch fn := call.Fun.(type) {
	case *ast.SelectorExpr:
		object = typesInfo.Uses[fn.Sel]
	case *ast.IndexExpr:
		if selector, ok := fn.X.(*ast.SelectorExpr); ok {
			object = typesInfo.Uses[selector.Sel]
		}
	case *ast.IndexListExpr:
		if selector, ok := fn.X.(*ast.SelectorExpr); ok {
			object = typesInfo.Uses[selector.Sel]
		}
	}
	if object == nil || object.Pkg() == nil {
		return false
	}
	pkgPath := object.Pkg().Path()
	for _, prefix := range allowedInlineRequestPkgPrefixes {
		if pkgPath == prefix || strings.HasPrefix(pkgPath, prefix+"/") {
			return true
		}
	}
	return false
}

func inlineProtoRequestType(typesInfo *types.Info, expr ast.Expr) (string, bool) {
	unary, ok := expr.(*ast.UnaryExpr)
	if !ok || unary.Op != token.AND {
		return "", false
	}
	literal, ok := unary.X.(*ast.CompositeLit)
	if !ok {
		return "", false
	}
	typ := typesInfo.TypeOf(literal)
	named, ok := typ.(*types.Named)
	if !ok {
		return "", false
	}
	name := named.Obj().Name()
	if len(name) <= len("Request") || !strings.HasSuffix(name, "Request") {
		return "", false
	}
	if !hasProtoReflectMethod(types.NewPointer(named)) {
		return "", false
	}
	return name, true
}

func hasProtoReflectMethod(typ types.Type) bool {
	methodSet := types.NewMethodSet(typ)
	for i := range methodSet.Len() {
		if methodSet.At(i).Obj().Name() == "ProtoReflect" {
			return true
		}
	}
	return false
}

func lowerFirst(s string) string {
	runes := []rune(s)
	if len(runes) == 0 {
		return s
	}
	runes[0] = unicode.ToLower(runes[0])
	return string(runes)
}
