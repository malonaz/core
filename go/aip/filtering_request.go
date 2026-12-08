package aip

import (
	"fmt"
	"strings"

	"go.einride.tech/aip/filtering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"google.golang.org/protobuf/proto"

	canonicalizepb "github.com/malonaz/core/genproto/canonicalize/v1"
	aippb "github.com/malonaz/core/genproto/codegen/aip/v1"
	"github.com/malonaz/core/go/aip/transpiler/postgres"
	"github.com/malonaz/core/go/canonicalize"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
)

// EscapeWildcards escapes value so `field = %q` matches it exactly, as `=` reads a `*` as a wildcard.
// In filter text a literal `*` is written `\\*`.
func EscapeWildcards(value string) string {
	return postgres.EscapeWildcards(value)
}

type filteringRequest interface {
	proto.Message
	filtering.Request
	SetFilter(string)
}

type FilteringRequestOpt func(*filteringRequestOpts)

type filteringRequestOpts struct {
	withFQN bool
}

// WithFQN prepends table names to column references in generated SQL.
func WithFQN() FilteringRequestOpt {
	return func(o *filteringRequestOpts) {
		o.withFQN = true
	}
}

type FilteringRequestParser[T filteringRequest, R proto.Message] struct {
	declarations      *filtering.Declarations
	macroDeclarations *filtering.Declarations
	macros            []filtering.Macro
	tree              *Tree
	joinedFieldSet    map[string]struct{}
}

func MustNewFilteringRequestParser[T filteringRequest, R proto.Message](opts ...FilteringRequestOpt) *FilteringRequestParser[T, R] {
	parser, err := NewFilteringRequestParser[T, R](opts...)
	if err != nil {
		panic(err)
	}
	return parser
}

func NewFilteringRequestParser[T filteringRequest, R proto.Message](opts ...FilteringRequestOpt) (*FilteringRequestParser[T, R], error) {
	var options filteringRequestOpts
	for _, opt := range opts {
		opt(&options)
	}

	var zero T
	filteringOptions, err := pbutil.GetMessageOption[*aippb.FilteringOptions](zero, aippb.E_Filtering)
	if err != nil {
		return nil, fmt.Errorf("getting filtering options: %v", err)
	}

	var zeroResource R
	if err := pbfieldmask.FromPaths(filteringOptions.GetPaths()...).Validate(zeroResource); err != nil {
		return nil, fmt.Errorf("validating paths: %w", err)
	}

	tree, err := BuildResourceTree[R](WithAllowedPaths(filteringOptions.GetPaths()))
	if err != nil {
		return nil, err
	}

	declarations, macroDeclarations, macros, err := NewFilterDeclarations(tree, options.withFQN, nil)
	if err != nil {
		return nil, err
	}

	return &FilteringRequestParser[T, R]{
		declarations:      declarations,
		macroDeclarations: macroDeclarations,
		macros:            macros,
		tree:              tree,
		joinedFieldSet:    tree.JoinedFieldSet(),
	}, nil
}

func (p *FilteringRequestParser[T, R]) Parse(request T) (*FilteringRequest, error) {
	filter, err := filtering.ParseFilter(request, p.declarations)
	if err != nil {
		return nil, fmt.Errorf("parsing filter: %w", err)
	}
	// Read before the macros rewrite field paths into column references.
	readsJoinedFields := p.readsJoinedFields(filter)
	if filter.CheckedExpr != nil {
		filter, err = filtering.ApplyMacros(filter, p.macroDeclarations, p.macros...)
		if err != nil {
			return nil, fmt.Errorf("applying macros: %w", err)
		}
	}
	whereClause, whereParams, err := postgres.TranspileFilter(filter)
	if err != nil {
		return nil, fmt.Errorf("transpiling filter to SQL: %w", err)
	}
	return &FilteringRequest{
		request:           request,
		filter:            filter,
		whereClause:       whereClause,
		whereParams:       whereParams,
		readsJoinedFields: readsJoinedFields,
	}, nil
}

// readsJoinedFields reports whether the filter reads a field a join populates:
// every path is rooted at an ident, so checking idents covers nested paths.
func (p *FilteringRequestParser[T, R]) readsJoinedFields(filter filtering.Filter) bool {
	var readsJoinedFields bool
	filtering.Walk(func(currExpr, _ *expr.Expr) bool {
		if _, ok := p.joinedFieldSet[currExpr.GetIdentExpr().GetName()]; ok {
			readsJoinedFields = true
		}
		return !readsJoinedFields
	}, filter.CheckedExpr.GetExpr())
	return readsJoinedFields
}

type FilteringRequest struct {
	request           filtering.Request
	filter            filtering.Filter
	whereClause       string
	whereParams       []any
	readsJoinedFields bool
}

func (f *FilteringRequest) GetSQLWhereClause() (string, []any) {
	return f.whereClause, f.whereParams
}

func (f *FilteringRequest) GetFilter() filtering.Filter {
	return f.filter
}

// ReadsJoinedFields reports whether the filter reads a field a join populates.
func (f *FilteringRequest) ReadsJoinedFields() bool {
	return f.readsJoinedFields
}

// CorrelatedRoot prefixes the correlated row's fields in a filter, e.g.
// `create_time > this.last_read_time`.
const CorrelatedRoot = "this"

// NewFilterDeclarations builds the filter declarations of a resource tree:
// idents matching proto field paths, macro idents matching database column
// references, and the macros rewriting the former into the latter. withFQN
// qualifies column references with their table (or join alias).
//
// A non-nil correlated tree exposes the row a subquery is correlated with:
// its fields are addressed as `this.{path}` and always render fully
// qualified, as the row lives in another table. It must hold top-level stored
// columns only: a nested path would read as a column of its root.
func NewFilterDeclarations(tree *Tree, withFQN bool, correlated *Tree) (declarations, macroDeclarations *filtering.Declarations, macros []filtering.Macro, err error) {
	sharedDeclarationOptions := append([]filtering.DeclarationOption{
		filtering.DeclareIdent("true", filtering.TypeBool),
		filtering.DeclareIdent("false", filtering.TypeBool),
		filtering.DeclareStandardFunctions(),
	}, dateComparisonDeclarations()...)
	declarationOptions := []filtering.DeclarationOption{}      // ident declarations matching proto fields.
	macroDeclarationOptions := []filtering.DeclarationOption{} // ident declarations matching db column names.

	identNameToFQN := map[string]string{}
	// Correlated paths parse as select expressions, not idents.
	correlatedPathToFQN := map[string]string{}
	// Ident name (proto path or FQN) -> canonicalization rule, used to
	// canonicalize filter values the same way stored values were canonicalized.
	identNameToCanonicalizeRule := map[string]*canonicalizepb.Field{}

	// declare declares a node under its filter path, and under the column
	// reference the macros rewrite that path into.
	declare := func(node *Node, path, fqn string) {
		declarationOptions = append(declarationOptions, identDeclarations(node, path)...)
		macroDeclarationOptions = append(macroDeclarationOptions, identDeclarations(node, fqn)...)
		if node.Canonicalize != nil {
			identNameToCanonicalizeRule[path] = node.Canonicalize
			identNameToCanonicalizeRule[fqn] = node.Canonicalize
		}
	}

	for node := range tree.FilterableNodes() {
		if node.ExprType == nil && node.EnumType == nil {
			continue
		}
		fqn := node.Path
		if node.ReplacementPath != "" {
			fqn = node.ReplacementPath
		}
		if withFQN {
			fqn = node.TableName + "." + fqn
		}
		identNameToFQN[node.Path] = fqn
		declare(node, node.Path, fqn)
	}

	if correlated != nil {
		if _, ok := identNameToFQN[CorrelatedRoot]; ok {
			return nil, nil, nil, fmt.Errorf("field %q shadows the correlated row", CorrelatedRoot)
		}
		for node := range correlated.FilterableNodes() {
			if node.ExprType == nil && node.EnumType == nil {
				continue
			}
			path := CorrelatedRoot + "." + node.Path
			if node.Depth > 0 || node.AsJsonBytes || node.AsProtoBytes {
				return nil, nil, nil, fmt.Errorf("correlated field %s is not a top-level stored column", path)
			}
			column := node.Path
			if node.ReplacementPath != "" {
				column = node.ReplacementPath
			}
			fqn := node.TableName + "." + column
			correlatedPathToFQN[path] = fqn
			declare(node, path, fqn)
		}
	}

	// Canonicalize string constants compared against canonicalized fields, so
	// filters match the canonicalized values stored in the database.
	macros = append(macros, func(cursor *filtering.Cursor) {
		callExpr := cursor.Expr().GetCallExpr()
		if callExpr == nil || len(callExpr.GetArgs()) != 2 {
			return
		}
		switch callExpr.GetFunction() {
		case filtering.FunctionEquals, filtering.FunctionNotEquals, filtering.FunctionHas:
		default:
			return
		}
		rule, ok := identNameToCanonicalizeRule[exprPath(callExpr.GetArgs()[0])]
		if !ok {
			return
		}
		constExpr := callExpr.GetArgs()[1].GetConstExpr()
		if constExpr == nil {
			return
		}
		value := constExpr.GetStringValue()
		if value == "" {
			return
		}
		// Full canonicalization needs the whole value, so wildcard patterns are
		// only best-effort: emails get lowercased/trimmed (matching the stored
		// casing), phones are left untouched (users must query in E.164 form).
		// A literal is canonicalized once its escapes are resolved, then escaped again. Only `=` and `:`
		// read a `*` as a wildcard.
		literal, wildcard := postgres.DecodeWildcards(value)
		wildcard = wildcard && callExpr.GetFunction() != filtering.FunctionNotEquals
		switch rule.GetRule().(type) {
		case *canonicalizepb.Field_EmailAddress:
			if wildcard {
				constExpr.ConstantKind = &expr.Constant_StringValue{StringValue: strings.ToLower(strings.TrimSpace(value))}
				return
			}
			constExpr.ConstantKind = &expr.Constant_StringValue{StringValue: postgres.EscapeWildcards(canonicalize.EmailAddress(literal))}
		case *canonicalizepb.Field_PhoneNumber:
			if wildcard {
				return
			}
			// On parse failure keep the raw value; the filter simply won't match.
			if canonicalized, err := canonicalize.PhoneNumber(literal, canonicalize.RegionCodeUS); err == nil {
				constExpr.ConstantKind = &expr.Constant_StringValue{StringValue: postgres.EscapeWildcards(canonicalized)}
			}
		}
	})

	macros = append(macros, func(cursor *filtering.Cursor) {
		identExpr := cursor.Expr().GetIdentExpr()
		if fqn, ok := identNameToFQN[identExpr.GetName()]; ok {
			cursor.Replace(filtering.Text(fqn))
		}
	})

	if len(correlatedPathToFQN) > 0 {
		macros = append(macros, func(cursor *filtering.Cursor) {
			if cursor.Expr().GetSelectExpr() == nil {
				return
			}
			if fqn, ok := correlatedPathToFQN[exprPath(cursor.Expr())]; ok {
				cursor.Replace(filtering.Text(fqn))
			}
		})
	}

	declarationOptions = append(declarationOptions, sharedDeclarationOptions...)
	macroDeclarationOptions = append(macroDeclarationOptions, sharedDeclarationOptions...)

	declarations, err = filtering.NewDeclarations(declarationOptions...)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("creating filter declarations: %w", err)
	}
	macroDeclarations, err = filtering.NewDeclarations(macroDeclarationOptions...)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("creating filter macro declarations: %w", err)
	}
	return declarations, macroDeclarations, macros, nil
}

// identDeclarations declares a node's ident under the given name, with its
// `:` overload.
func identDeclarations(node *Node, name string) []filtering.DeclarationOption {
	identType, ident := node.ExprType, filtering.DeclareIdent(name, node.ExprType)
	if node.EnumType != nil {
		identType, ident = filtering.TypeEnum(node.EnumType), filtering.DeclareEnumIdent(name, node.EnumType)
	}
	has := filtering.DeclareFunction(filtering.FunctionHas,
		filtering.NewFunctionOverload(fmt.Sprintf("%s_%s_string", filtering.FunctionHas, name), filtering.TypeBool, identType, filtering.TypeString),
	)
	return []filtering.DeclarationOption{ident, has}
}

// dateComparisonDeclarations declares the comparisons of a date column
// against its string literal, `opened_date >= "2025-09-01"`: AIP-160 has no
// date literal, and the standard functions know no date type.
func dateComparisonDeclarations() []filtering.DeclarationOption {
	functions := []string{
		filtering.FunctionEquals,
		filtering.FunctionNotEquals,
		filtering.FunctionLessThan,
		filtering.FunctionLessEquals,
		filtering.FunctionGreaterThan,
		filtering.FunctionGreaterEquals,
	}
	declarations := make([]filtering.DeclarationOption, 0, len(functions))
	for _, function := range functions {
		declarations = append(declarations, filtering.DeclareFunction(function,
			filtering.NewFunctionOverload(function+"_date_string", filtering.TypeBool, postgres.TypeDate, filtering.TypeString),
		))
	}
	return declarations
}

// exprPath flattens an ident or select-expression chain into a dotted path
// (e.g. metadata.email_address); returns "" for other expression kinds.
func exprPath(e *expr.Expr) string {
	switch kind := e.GetExprKind().(type) {
	case *expr.Expr_IdentExpr:
		return kind.IdentExpr.GetName()
	case *expr.Expr_SelectExpr:
		operand := exprPath(kind.SelectExpr.GetOperand())
		if operand == "" {
			return ""
		}
		return operand + "." + kind.SelectExpr.GetField()
	default:
		return ""
	}
}
