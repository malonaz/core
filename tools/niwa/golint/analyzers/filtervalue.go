package analyzers

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// FilterValue flags AIP-160 filter values interpolated with %q, quoted %s,
// strconv.Quote, or string concatenation instead of aip.QuoteFilterValue. Map
// keys and values built to start or end with a `*` wildcard are allowed.
var FilterValue = &analysis.Analyzer{
	Name:     "filtervalue",
	Doc:      "forbid building AIP-160 filter values without aip.QuoteFilterValue",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runFilterValue,
}

var (
	rawFilterValueFormatRe = regexp.MustCompile(`(?:[=<>:]|!=)\s*(?:%q|"%s"|'%s')`)
	formatVerbRe           = regexp.MustCompile(`%[^a-zA-Z%]*[a-zA-Z%]`)
	rawFilterConcatLeftRe  = regexp.MustCompile(`(?:[=<>:]|!=)\s*["']$`)
)

const filterValueDiagnostic = "filter value built without aip.QuoteFilterValue: use aip.QuoteFilterValue(...) so leading/trailing '*' matches literally (core lores/aip/querying.md)"

func runFilterValue(pass *analysis.Pass) (any, error) {
	checker := &filterValueChecker{
		pass:           pass,
		funcToReturns:  map[*types.Func][]ast.Expr{},
		funcToParams:   map[*types.Func][]*types.Var{},
		varToFuncLit:   map[*types.Var]*ast.FuncLit{},
		varToExprs:     map[*types.Var][]ast.Expr{},
		reportedPosSet: map[token.Pos]bool{},
		visitedVarSet:  map[*types.Var]bool{},
		visitedFuncSet: map[*types.Func]bool{},
	}

	checker.indexPackage()

	nodeInspector := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	nodeFilter := []ast.Node{
		(*ast.File)(nil),
		(*ast.CompositeLit)(nil),
		(*ast.AssignStmt)(nil),
		(*ast.CallExpr)(nil),
	}

	nodeInspector.Nodes(nodeFilter, func(node ast.Node, push bool) bool {
		if !push {
			return false
		}
		switch typed := node.(type) {
		case *ast.File:
			return !ast.IsGenerated(typed) && !isTestFile(pass.Fset, typed)
		case *ast.CompositeLit:
			if !hasGetFilterMethod(pass.TypesInfo.TypeOf(typed)) {
				return true
			}
			for _, elt := range typed.Elts {
				kv, ok := elt.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				ident, ok := kv.Key.(*ast.Ident)
				if !ok || ident.Name != "Filter" {
					continue
				}
				checker.checkExpr(kv.Value)
			}
			return true
		case *ast.AssignStmt:
			for i, lhs := range typed.Lhs {
				if i >= len(typed.Rhs) {
					break
				}
				sel, ok := lhs.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "Filter" {
					continue
				}
				if !hasGetFilterMethod(pass.TypesInfo.TypeOf(sel.X)) {
					continue
				}
				checker.checkExpr(typed.Rhs[i])
			}
			return true
		case *ast.CallExpr:
			sel, ok := typed.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "SetFilter" || len(typed.Args) != 1 {
				return true
			}
			if !hasGetFilterMethod(pass.TypesInfo.TypeOf(sel.X)) {
				return true
			}
			checker.checkExpr(typed.Args[0])
			return true
		}
		return true
	})

	return nil, nil
}

type filterValueChecker struct {
	pass           *analysis.Pass
	funcToReturns  map[*types.Func][]ast.Expr
	funcToParams   map[*types.Func][]*types.Var
	varToFuncLit   map[*types.Var]*ast.FuncLit
	varToExprs     map[*types.Var][]ast.Expr
	reportedPosSet map[token.Pos]bool
	visitedVarSet  map[*types.Var]bool
	visitedFuncSet map[*types.Func]bool
}

func (c *filterValueChecker) recordIdent(ident *ast.Ident, expr ast.Expr) {
	if ident == nil {
		return
	}
	obj := c.pass.TypesInfo.Defs[ident]
	if obj == nil {
		obj = c.pass.TypesInfo.Uses[ident]
	}
	variable, ok := obj.(*types.Var)
	if !ok {
		return
	}
	c.varToExprs[variable] = append(c.varToExprs[variable], expr)
	if lit, ok := expr.(*ast.FuncLit); ok {
		c.varToFuncLit[variable] = lit
	}
}

func (c *filterValueChecker) extractParams(fieldList *ast.FieldList) []*types.Var {
	if fieldList == nil {
		return nil
	}
	var params []*types.Var
	for _, field := range fieldList.List {
		if len(field.Names) == 0 {
			params = append(params, nil)
			continue
		}
		for _, name := range field.Names {
			v, _ := c.pass.TypesInfo.Defs[name].(*types.Var)
			params = append(params, v)
		}
	}
	return params
}

func (c *filterValueChecker) indexPackage() {
	// Pass 1: collect variables, struct fields, function returns, parameter vars, and local closures.
	for _, file := range c.pass.Files {
		if ast.IsGenerated(file) || isTestFile(c.pass.Fset, file) {
			continue
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch typed := n.(type) {
			case *ast.FuncDecl:
				if typed.Body == nil {
					return true
				}
				if obj, ok := c.pass.TypesInfo.Defs[typed.Name].(*types.Func); ok {
					c.funcToParams[obj] = c.extractParams(typed.Type.Params)
					var returns []ast.Expr
					ast.Inspect(typed.Body, func(inner ast.Node) bool {
						if _, isLit := inner.(*ast.FuncLit); isLit {
							return false
						}
						ret, ok := inner.(*ast.ReturnStmt)
						if ok && len(ret.Results) == 1 {
							returns = append(returns, ret.Results[0])
						}
						return true
					})
					c.funcToReturns[obj] = returns
				}
			case *ast.AssignStmt:
				for i, lhs := range typed.Lhs {
					if i >= len(typed.Rhs) {
						break
					}
					rhs := typed.Rhs[i]
					switch target := lhs.(type) {
					case *ast.Ident:
						if call, ok := rhs.(*ast.CallExpr); ok && isBuiltinAppend(call) && len(call.Args) >= 2 {
							for _, arg := range call.Args[1:] {
								c.recordIdent(target, arg)
							}
						} else {
							c.recordIdent(target, rhs)
						}
					case *ast.IndexExpr:
						if ident, ok := target.X.(*ast.Ident); ok {
							c.recordIdent(ident, rhs)
						}
					case *ast.SelectorExpr:
						c.recordIdent(target.Sel, rhs)
					}
				}
			case *ast.ValueSpec:
				for i, name := range typed.Names {
					if i < len(typed.Values) {
						c.recordIdent(name, typed.Values[i])
					}
				}
			case *ast.KeyValueExpr:
				if ident, ok := typed.Key.(*ast.Ident); ok {
					c.recordIdent(ident, typed.Value)
				}
			}
			return true
		})
	}

	// Pass 2: connect call arguments to same-package function and local closure parameters.
	for _, file := range c.pass.Files {
		if ast.IsGenerated(file) || isTestFile(c.pass.Fset, file) {
			continue
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			var params []*types.Var
			switch fun := call.Fun.(type) {
			case *ast.Ident:
				switch obj := c.pass.TypesInfo.Uses[fun].(type) {
				case *types.Func:
					params = c.funcToParams[obj]
				case *types.Var:
					if lit := c.varToFuncLit[obj]; lit != nil {
						params = c.extractParams(lit.Type.Params)
					}
				}
			case *ast.SelectorExpr:
				if fnObj, ok := c.pass.TypesInfo.Uses[fun.Sel].(*types.Func); ok {
					params = c.funcToParams[fnObj]
				}
			}
			for i, arg := range call.Args {
				if i >= len(params) {
					break
				}
				if params[i] != nil {
					c.varToExprs[params[i]] = append(c.varToExprs[params[i]], arg)
				}
			}
			return true
		})
	}
}

func (c *filterValueChecker) checkExpr(expr ast.Expr) {
	if expr == nil {
		return
	}
	switch typed := expr.(type) {
	case *ast.ParenExpr:
		c.checkExpr(typed.X)
	case *ast.Ident:
		c.checkVar(c.pass.TypesInfo.Uses[typed])
	case *ast.SelectorExpr:
		c.checkVar(c.pass.TypesInfo.Uses[typed.Sel])
	case *ast.BinaryExpr:
		if typed.Op != token.ADD {
			return
		}
		parts := flattenAdd(typed, map[ast.Node]bool{})
		for i, part := range parts {
			if i > 0 && strings.HasSuffix(c.constantValue(parts[i-1]), ".") {
				continue
			}
			c.checkExpr(part)
			if i+1 < len(parts) && isRawFilterConcat(part, parts[i+1]) && !c.isWildcard(parts[i+1]) {
				// `field = "` + value + `*"`.
				if i+2 < len(parts) && strings.HasPrefix(c.constantValue(parts[i+2]), "*") {
					continue
				}
				c.report(typed.Pos())
			}
		}
	case *ast.CompositeLit:
		for _, elt := range typed.Elts {
			c.checkExpr(elt)
		}
	case *ast.CallExpr:
		c.checkCallExpr(typed)
	}
}

func (c *filterValueChecker) checkVar(obj types.Object) {
	variable, ok := obj.(*types.Var)
	if !ok || c.visitedVarSet[variable] {
		return
	}
	c.visitedVarSet[variable] = true
	defer delete(c.visitedVarSet, variable)
	for _, assigned := range c.varToExprs[variable] {
		c.checkExpr(assigned)
	}
}

func (c *filterValueChecker) checkCallExpr(call *ast.CallExpr) {
	if isPkgFunc(c.pass.TypesInfo, call.Fun, "strconv", "Quote") {
		if len(call.Args) == 1 && !c.isWildcard(call.Args[0]) {
			c.report(call.Pos())
		}
		return
	}
	if isPkgFunc(c.pass.TypesInfo, call.Fun, "fmt", "Sprintf") {
		c.checkSprintf(call)
		return
	}
	if isPkgFunc(c.pass.TypesInfo, call.Fun, "strings", "Join") && len(call.Args) >= 1 {
		c.checkExpr(call.Args[0])
		return
	}
	var fnObj *types.Func
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		fnObj, _ = c.pass.TypesInfo.Uses[fun].(*types.Func)
	case *ast.SelectorExpr:
		fnObj, _ = c.pass.TypesInfo.Uses[fun.Sel].(*types.Func)
	}
	if fnObj == nil || c.visitedFuncSet[fnObj] {
		return
	}
	returns, ok := c.funcToReturns[fnObj]
	if !ok {
		return
	}
	c.visitedFuncSet[fnObj] = true
	defer delete(c.visitedFuncSet, fnObj)
	for _, retExpr := range returns {
		c.checkExpr(retExpr)
	}
}

func (c *filterValueChecker) checkSprintf(call *ast.CallExpr) {
	if len(call.Args) < 2 {
		return
	}
	args := call.Args[1:]
	format := c.constantValue(call.Args[0])
	rawValues := rawFilterValueFormatRe.FindAllStringIndex(format, -1)
	mapKeySet := map[int]bool{}
	argIndex := 0
	for _, verb := range formatVerbRe.FindAllStringIndex(format, -1) {
		if format[verb[1]-1] == '%' {
			continue
		}
		if argIndex >= len(args) {
			break
		}
		if strings.HasSuffix(format[:verb[0]], ".") {
			mapKeySet[argIndex] = true
		}
		for _, rawValue := range rawValues {
			if rawValue[0] < verb[0] && verb[1] <= rawValue[1] && !c.isWildcard(args[argIndex]) {
				c.report(call.Pos())
			}
		}
		argIndex++
	}
	for i, arg := range args {
		if !mapKeySet[i] {
			c.checkExpr(arg)
		}
	}
}

// isWildcard reports whether the expression is built to start or end with `*`.
func (c *filterValueChecker) isWildcard(expr ast.Expr) bool {
	switch typed := ast.Unparen(expr).(type) {
	case *ast.BinaryExpr:
		if typed.Op != token.ADD {
			return false
		}
		parts := flattenAdd(typed, map[ast.Node]bool{})
		return strings.HasPrefix(c.constantValue(parts[0]), "*") || strings.HasSuffix(c.constantValue(parts[len(parts)-1]), "*")
	case *ast.Ident:
		variable, ok := c.pass.TypesInfo.Uses[typed].(*types.Var)
		if !ok || c.visitedVarSet[variable] {
			return false
		}
		c.visitedVarSet[variable] = true
		defer delete(c.visitedVarSet, variable)
		return slices.ContainsFunc(c.varToExprs[variable], c.isWildcard)
	}
	return false
}

// constantValue is the value of a constant string expression, else "".
func (c *filterValueChecker) constantValue(expr ast.Expr) string {
	value := c.pass.TypesInfo.Types[expr].Value
	if value == nil || value.Kind() != constant.String {
		return ""
	}
	return constant.StringVal(value)
}

func (c *filterValueChecker) report(pos token.Pos) {
	if c.reportedPosSet[pos] {
		return
	}
	c.reportedPosSet[pos] = true
	c.pass.Reportf(pos, filterValueDiagnostic)
}

func isRawFilterConcat(left, right ast.Expr) bool {
	leftLit, ok := left.(*ast.BasicLit)
	if !ok || leftLit.Kind != token.STRING {
		return false
	}
	leftValue, err := strconv.Unquote(leftLit.Value)
	if err != nil || !rawFilterConcatLeftRe.MatchString(leftValue) {
		return false
	}
	if rightLit, ok := right.(*ast.BasicLit); ok && rightLit.Kind == token.STRING {
		return false
	}
	return true
}

func isPkgFunc(typesInfo *types.Info, fun ast.Expr, pkgPath, name string) bool {
	sel, ok := fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	obj := typesInfo.Uses[sel.Sel]
	return obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == pkgPath
}

func isBuiltinAppend(call *ast.CallExpr) bool {
	ident, ok := call.Fun.(*ast.Ident)
	return ok && ident.Name == "append"
}

func hasGetFilterMethod(typ types.Type) bool {
	if typ == nil {
		return false
	}
	for _, candidate := range []types.Type{typ, types.NewPointer(typ)} {
		obj, _, _ := types.LookupFieldOrMethod(candidate, true, nil, "GetFilter")
		fn, ok := obj.(*types.Func)
		if !ok {
			continue
		}
		sig, ok := fn.Type().(*types.Signature)
		if !ok || sig.Params().Len() != 0 || sig.Results().Len() != 1 {
			continue
		}
		if basic, ok := sig.Results().At(0).Type().(*types.Basic); ok && basic.Kind() == types.String {
			return true
		}
	}
	return false
}
