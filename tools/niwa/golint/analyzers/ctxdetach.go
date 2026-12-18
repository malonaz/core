package analyzers

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// ContextDetach flags context.Background() and context.TODO() inside functions that already have a context.Context in scope.
var ContextDetach = &analysis.Analyzer{
	Name:     "ctxdetach",
	Doc:      "forbid context.Background() or context.TODO() when a context.Context is already in scope",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runContextDetach,
}

func runContextDetach(pass *analysis.Pass) (any, error) {
	nodeInspector := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	nodeFilter := []ast.Node{
		(*ast.File)(nil),
		(*ast.FuncDecl)(nil),
		(*ast.FuncLit)(nil),
		(*ast.CallExpr)(nil),
	}

	var contextDepthStack []bool
	hasContextInScope := func() bool {
		for _, has := range contextDepthStack {
			if has {
				return true
			}
		}
		return false
	}

	nodeInspector.Nodes(nodeFilter, func(node ast.Node, push bool) bool {
		switch typed := node.(type) {
		case *ast.File:
			if !push {
				return false
			}
			return !ast.IsGenerated(typed) && !isTestFile(pass.Fset, typed)
		case *ast.FuncDecl:
			if push {
				contextDepthStack = append(contextDepthStack, hasNamedContextParam(pass.TypesInfo, typed.Type))
			} else if len(contextDepthStack) > 0 {
				contextDepthStack = contextDepthStack[:len(contextDepthStack)-1]
			}
			return true
		case *ast.FuncLit:
			if push {
				contextDepthStack = append(contextDepthStack, hasNamedContextParam(pass.TypesInfo, typed.Type))
			} else if len(contextDepthStack) > 0 {
				contextDepthStack = contextDepthStack[:len(contextDepthStack)-1]
			}
			return true
		case *ast.CallExpr:
			if !push || !hasContextInScope() || len(typed.Args) != 0 {
				return true
			}
			selector, ok := typed.Fun.(*ast.SelectorExpr)
			if !ok || (selector.Sel.Name != "Background" && selector.Sel.Name != "TODO") {
				return true
			}
			object := pass.TypesInfo.Uses[selector.Sel]
			if object == nil || object.Pkg() == nil || object.Pkg().Path() != "context" {
				return true
			}
			pass.Reportf(
				typed.Pos(),
				"context.%s() with a ctx in scope: use ctx, or context.WithoutCancel(ctx) to outlive the caller (lores/conventions)",
				selector.Sel.Name,
			)
			return true
		}
		return true
	})
	return nil, nil
}

func hasNamedContextParam(typesInfo *types.Info, funcType *ast.FuncType) bool {
	if funcType == nil || funcType.Params == nil {
		return false
	}
	for _, field := range funcType.Params.List {
		paramType := typesInfo.TypeOf(field.Type)
		if !isContextType(paramType) {
			continue
		}
		for _, ident := range field.Names {
			if ident.Name != "" && ident.Name != "_" {
				return true
			}
		}
	}
	return false
}

func isContextType(typ types.Type) bool {
	named, ok := typ.(*types.Named)
	if !ok {
		return false
	}
	object := named.Obj()
	return object != nil && object.Pkg() != nil && object.Pkg().Path() == "context" && object.Name() == "Context"
}
