package analyzers

import (
	"go/ast"
	"go/token"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// ResourceNameConcat flags manual AIP resource name construction via string concatenation or fmt.Sprintf.
var ResourceNameConcat = &analysis.Analyzer{
	Name:     "rnconcat",
	Doc:      "forbid manual AIP resource name construction via string concatenation or fmt.Sprintf",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runResourceNameConcat,
}

// resourceCollectionPrefixes are AIP root collection prefixes that strongly indicate a resource name.
var resourceCollectionPrefixes = []string{
	"organizations/",
	"lenders/",
	"accounts/",
	"chats/",
	"agents/",
	"spaces/",
	"workspaces/",
	"filesystems/",
	"queues/",
	"jobs/",
	"schedules/",
}

// resourceCollectionSegments are child AIP collection segments that strongly indicate a resource name.
var resourceCollectionSegments = []string{
	"/users/",
	"/contacts/",
	"/projects/",
	"/quotes/",
	"/invoices/",
	"/contracts/",
	"/payments/",
	"/accounts/",
	"/chats/",
	"/messages/",
	"/agents/",
	"/spaces/",
	"/issues/",
	"/workspaces/",
	"/filesystems/",
	"/schedules/",
	"/queues/",
	"/jobs/",
	"/documents/",
	"/files/",
	"/calls/",
	"/campaigns/",
	"/subscriptions/",
	"/revisions/",
	"/events/",
	"/applications/",
	"/notifications/",
	"/connections/",
}

func runResourceNameConcat(pass *analysis.Pass) (any, error) {
	nodeInspector := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	nodeFilter := []ast.Node{
		(*ast.File)(nil),
		(*ast.BinaryExpr)(nil),
		(*ast.CallExpr)(nil),
	}

	// Track outer binary '+' chains so a single chained concat reports once.
	reportedConcatSet := map[ast.Node]bool{}
	skipFile := false

	nodeInspector.Nodes(nodeFilter, func(node ast.Node, push bool) bool {
		if !push {
			return false
		}
		switch typed := node.(type) {
		case *ast.File:
			skipFile = ast.IsGenerated(typed)
			return !skipFile
		case *ast.BinaryExpr:
			if skipFile || typed.Op != token.ADD || reportedConcatSet[typed] {
				return true
			}
			parts := flattenAdd(typed, reportedConcatSet)
			if looksLikeResourceNameConcat(parts) {
				pass.Reportf(
					typed.Pos(),
					"manual resource name concatenation: use the generated {Type}Rn type (New{Type}Rn / {Parent}Rn.{Child}Rn().String()) (core style/go.md)",
				)
			}
			return true
		case *ast.CallExpr:
			if skipFile || len(typed.Args) < 2 {
				return true
			}
			selector, ok := typed.Fun.(*ast.SelectorExpr)
			if !ok || selector.Sel.Name != "Sprintf" {
				return true
			}
			object := pass.TypesInfo.Uses[selector.Sel]
			if object == nil || object.Pkg() == nil || object.Pkg().Path() != "fmt" {
				return true
			}
			formatLit, ok := typed.Args[0].(*ast.BasicLit)
			if !ok || formatLit.Kind != token.STRING {
				return true
			}
			formatString, err := strconv.Unquote(formatLit.Value)
			if err != nil {
				return true
			}
			if looksLikeResourceNameFormat(formatString) {
				pass.Reportf(
					typed.Pos(),
					"manual resource name formatting via fmt.Sprintf(%s, ...): use the generated {Type}Rn type (New{Type}Rn / {Parent}Rn.{Child}Rn().String()) (core style/go.md)",
					formatLit.Value,
				)
			}
			return true
		}
		return true
	})
	return nil, nil
}

func flattenAdd(expr *ast.BinaryExpr, visitedSet map[ast.Node]bool) []ast.Expr {
	visitedSet[expr] = true
	var parts []ast.Expr
	if left, ok := expr.X.(*ast.BinaryExpr); ok && left.Op == token.ADD {
		parts = append(parts, flattenAdd(left, visitedSet)...)
	} else {
		parts = append(parts, expr.X)
	}
	if right, ok := expr.Y.(*ast.BinaryExpr); ok && right.Op == token.ADD {
		parts = append(parts, flattenAdd(right, visitedSet)...)
	} else {
		parts = append(parts, expr.Y)
	}
	return parts
}

func looksLikeResourceNameConcat(parts []ast.Expr) bool {
	if len(parts) < 2 {
		return false
	}
	hasDynamic := false
	var literals []string
	for i, part := range parts {
		lit, ok := part.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			hasDynamic = true
			continue
		}
		value, err := strconv.Unquote(lit.Value)
		if err != nil {
			continue
		}
		if looksLikeURLOrPath(value) {
			return false
		}
		literals = append(literals, value)
		// Leading literal like "organizations/" + id.
		if i == 0 && matchesPrefix(value) {
			// Still check all remaining parts for URL exclusions below.
			continue
		}
	}
	if !hasDynamic || len(literals) == 0 {
		return false
	}
	// AIP resource names never start or end with a slash: leading "/" is a URL/HTTP/filesystem path.
	if firstLit, ok := parts[0].(*ast.BasicLit); ok && firstLit.Kind == token.STRING {
		if value, err := strconv.Unquote(firstLit.Value); err == nil && strings.HasPrefix(value, "/") {
			return false
		}
	}
	if lastLit, ok := parts[len(parts)-1].(*ast.BasicLit); ok && lastLit.Kind == token.STRING {
		if value, err := strconv.Unquote(lastLit.Value); err == nil && strings.HasSuffix(value, "/") {
			return false
		}
	}
	// Check first part for root collection prefix ("organizations/" + id).
	if firstLit, ok := parts[0].(*ast.BasicLit); ok && firstLit.Kind == token.STRING {
		if value, err := strconv.Unquote(firstLit.Value); err == nil && matchesPrefix(value) {
			return true
		}
	}
	// Check any literal part for a child collection segment (parent + "/users/" + id).
	for _, value := range literals {
		if matchesSegment(value) {
			return true
		}
	}
	return false
}

func looksLikeResourceNameFormat(formatString string) bool {
	if looksLikeURLOrPath(formatString) {
		return false
	}
	if strings.HasPrefix(formatString, "/") || strings.HasSuffix(formatString, "/") || strings.Contains(formatString, "%s/v") {
		return false
	}
	if !strings.Contains(formatString, "%") {
		return false
	}
	if matchesPrefix(formatString) {
		return true
	}
	return matchesSegment(formatString)
}

func looksLikeURLOrPath(s string) bool {
	lower := strings.ToLower(s)
	for _, token := range []string{"://", "http:", "https:", "/v1/", "/v2/", "/v3/", "?", "#", "@", "\n", "select ", "insert ", "update ", "delete ", ".json", ".yaml", ".yml", ".sql", ".go", ".html", ".pdf", ".png", ".jpg", ".csv", ".txt", ".tmpl", ".proto"} {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

func matchesPrefix(s string) bool {
	for _, prefix := range resourceCollectionPrefixes {
		if s == prefix || strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

func matchesSegment(s string) bool {
	for _, segment := range resourceCollectionSegments {
		if strings.Contains(s, segment) {
			return true
		}
	}
	return false
}
