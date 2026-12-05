// Package schema resolves the database mapping of proto resources: tables,
// identifier columns, parent joins and singleton children. It is the single
// source of truth shared by the model, postgres and rpc generators.
package schema

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/huandu/xstrings"
	"go.einride.tech/aip/resourcename"
	annotationspb "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	modelpb "github.com/malonaz/core/genproto/codegen/model/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/aip/transpiler/postgres/static"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/tools/protoc-gen-core/protofield"
	"github.com/malonaz/core/tools/protoc-gen-core/resource"
)

// Table identifies a database table, optionally schema-qualified.
type Table struct {
	Schema string
	Name   string
}

// TableOf resolves the table of a resource from its model options.
func TableOf(parsedResource *resource.ParsedResource, modelOpts *modelpb.ModelOpts) Table {
	name := parsedResource.SingularSnakeCase()
	if modelOpts.GetTableName() != "" {
		name = modelOpts.GetTableName()
	}
	return Table{Schema: modelOpts.GetSchemaName(), Name: name}
}

// Qualified returns the schema-qualified table name, or the bare name when no schema is set.
func (t Table) Qualified() string {
	if t.Schema == "" {
		return t.Name
	}
	return t.Schema + "." + t.Name
}

// SchemaOrPublic returns the table's schema, defaulting to "public".
func (t Table) SchemaOrPublic() string {
	if t.Schema == "" {
		return "public"
	}
	return t.Schema
}

// ColumnBinding maps one resource name pattern variable to its database column.
type ColumnBinding struct {
	// Variable is the snake_case pattern variable, e.g. "shelf".
	Variable string
	// Column is the database column holding the variable's ID, e.g. "shelf_id".
	Column string
	// Shared is true when the variable appears in every pattern of the
	// resource; non-shared variables are stored as nullable columns.
	Shared bool
}

// GoFieldName returns the Go struct field name of the binding, e.g. "ShelfID".
func (b ColumnBinding) GoFieldName() string {
	camelCase := xstrings.ToCamelCase(b.Variable)
	return strings.ToUpper(camelCase[:1]) + camelCase[1:] + "ID"
}

// ColumnBindings returns the database column bound to each variable of the
// pattern. The id_column_name override applies to the resource's own
// identifier — the final pattern variable — and is invalid on singletons,
// which have no identifier of their own.
func ColumnBindings(pattern *resource.ParsedPattern, modelOpts *modelpb.ModelOpts) ([]ColumnBinding, error) {
	idColumnName := modelOpts.GetIdColumnName()
	if idColumnName != "" && pattern.Singleton {
		return nil, fmt.Errorf("singleton resource %s declares an id_column_name", pattern.Resource.Desc.Type)
	}
	bindings := make([]ColumnBinding, len(pattern.Variables))
	for i, variable := range pattern.Variables {
		column := variable + "_id"
		if idColumnName != "" && i == len(pattern.Variables)-1 {
			column = idColumnName
		}
		bindings[i] = ColumnBinding{Variable: variable, Column: column, Shared: true}
	}
	return bindings, nil
}

// UnionColumnBindings returns the database column bound to each variable of
// the union of the resource's patterns. Variables shared by every pattern map
// to non-nullable columns; pattern-specific variables map to nullable columns.
func UnionColumnBindings(parsedResource *resource.ParsedResource, modelOpts *modelpb.ModelOpts) ([]ColumnBinding, error) {
	if len(parsedResource.Patterns) == 1 {
		return ColumnBindings(parsedResource.Patterns[0], modelOpts)
	}
	unionVariables, err := parsedResource.UnionVariables()
	if err != nil {
		return nil, err
	}
	idColumnName := modelOpts.GetIdColumnName()
	if idColumnName != "" && parsedResource.Singleton() {
		return nil, fmt.Errorf("singleton resource %s declares an id_column_name", parsedResource.Desc.Type)
	}
	bindings := make([]ColumnBinding, len(unionVariables))
	for i, unionVariable := range unionVariables {
		column := unionVariable.Name + "_id"
		if idColumnName != "" && i == len(unionVariables)-1 {
			column = idColumnName
		}
		bindings[i] = ColumnBinding{Variable: unionVariable.Name, Column: column, Shared: unionVariable.Shared}
	}
	return bindings, nil
}

// Columns returns the column of each binding.
func Columns(bindings []ColumnBinding) []string {
	columns := make([]string, len(bindings))
	for i, binding := range bindings {
		columns[i] = binding.Column
	}
	return columns
}

// JoinTarget is the joined table and column backing a single joined field.
type JoinTarget struct {
	Table Table
	// Alias is the table alias the join is emitted under. Ancestor joins use
	// the table name; reference joins use the reference field name and query
	// and aggregate joins their own field name, so two joins against the same
	// table cannot collide.
	Alias    string
	Column   string
	Nullable bool
	// Ancestor is true for ancestor joins, whose fields must mirror the
	// source column's nullability.
	Ancestor bool
}

// JoinCondition equates a column on the joined table with an expression on
// the child table.
type JoinCondition struct {
	// SourceColumn is the column on the joined table.
	SourceColumn string
	// ChildExpr is a printf template whose placeholders all take the child
	// table qualifier, e.g. "%s.organization_id",
	// "split_part(%s.active_revision, '/', 12)" or, for a reconstructed name,
	// "'shelves/' || %[1]s.shelf_id".
	ChildExpr string
	// IsNull requires SourceColumn to be NULL instead, excluding the joined
	// rows of another pattern; ChildExpr is unused.
	IsNull bool
}

// Render returns the SQL condition, qualifying both sides.
func (c JoinCondition) Render(alias, childTable string) string {
	if c.IsNull {
		return fmt.Sprintf("%s.%s IS NULL", alias, c.SourceColumn)
	}
	return fmt.Sprintf("%s.%s = %s", alias, c.SourceColumn, fmt.Sprintf(c.ChildExpr, childTable))
}

// JoinField is a child column populated from a joined table column.
type JoinField struct {
	// Alias is the column alias on the child, i.e. the proto field name.
	Alias string
	// Column is the backing column on the joined table.
	Column string
}

// Join groups all joined fields of a message against one join source.
type Join struct {
	// Key identifies the join source: the ancestor resource type, or the
	// reference/anchor field name.
	Key   string
	Table Table
	// Alias is the table alias the join is emitted under.
	Alias string
	// Left is true when the join is emitted as a LEFT JOIN: reference joins
	// on nullable fields, and every query and aggregate join.
	Left       bool
	Conditions []JoinCondition
	Fields     []JoinField
	// Query marks a query join: emitted as a LEFT JOIN LATERAL selecting at
	// most one correlated child row.
	Query *JoinQuery
	// Aggregate marks an aggregate join: emitted as a LEFT JOIN LATERAL
	// folding the correlated child rows into a single value.
	Aggregate *JoinAggregate
}

// PagesBeforeJoins reports whether a List selects its page before its LEFT
// joins: each matches at most one row (a reference by its full name, a lateral
// LIMIT 1, an aggregate), so it neither drops nor repeats a row and can run for
// the page's rows alone. INNER joins decide which rows exist, so they cannot.
func PagesBeforeJoins(joins []Join) bool {
	return slices.ContainsFunc(joins, func(join Join) bool { return join.Left })
}

// JoinQuery is the resolved SQL of a query join's row selection over the
// child table. Filter, OrderBy and NameExpr are qualified by Inner, the alias
// the child table is emitted under inside the lateral subquery: its own bare
// table name.
type JoinQuery struct {
	Inner    string
	Filter   string
	OrderBy  string
	NameExpr string
	// TieBreak is the qualified identifier column of the joined resource. It is
	// appended to OrderBy so that `LIMIT 1` is deterministic: the RETURNING
	// path evaluates one subquery per joined field, and ties on the declared
	// order must not let them pick different rows.
	TieBreak string
}

// OrderByWithTieBreak is the ORDER BY list, made total by the identifier column.
func (q *JoinQuery) OrderByWithTieBreak() string {
	return q.OrderBy + ", " + q.TieBreak
}

// JoinAggregate is the resolved SQL of an aggregate join. Expr folds the child
// rows admitted by Filter, e.g. "SUM(book.page_count)"; both are qualified by
// Inner, the child's bare table name.
type JoinAggregate struct {
	Inner  string
	Expr   string
	Filter string
}

// joinSource bundles everything resolvable from a join's source resource type.
type joinSource struct {
	message   *protogen.Message
	modelOpts *modelpb.ModelOpts
	resource  *resource.ParsedResource
}

func resolveJoinSource(sourceType string) (*joinSource, error) {
	sourceMessage, err := resource.GetMessageByResourceType(sourceType)
	if err != nil {
		return nil, fmt.Errorf("resolving join source resource %q: %w", sourceType, err)
	}
	sourceModelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](sourceMessage.Desc.Options(), modelpb.E_ModelOpts)
	if err != nil {
		return nil, fmt.Errorf("getting model_opts for join source %q: %w", sourceType, err)
	}
	sourceResource, err := resource.ParseFromMessage(sourceMessage)
	if err != nil {
		return nil, fmt.Errorf("parsing join source resource %q: %w", sourceType, err)
	}
	return &joinSource{message: sourceMessage, modelOpts: sourceModelOpts, resource: sourceResource}, nil
}

// resolveReferenceSource resolves the resource referenced by a resource-name
// field via its google.api.resource_reference annotation.
func resolveReferenceSource(referenceField *protogen.Field) (*joinSource, error) {
	name := referenceField.Desc.TextName()
	if referenceField.Desc.Kind() != protoreflect.StringKind || referenceField.Desc.IsList() {
		return nil, fmt.Errorf("reference field %q must be a singular string", name)
	}
	options := referenceField.Desc.Options()
	if options == nil || !proto.HasExtension(options, annotationspb.E_ResourceReference) {
		return nil, fmt.Errorf("reference field %q must declare a google.api.resource_reference", name)
	}
	reference, ok := proto.GetExtension(options, annotationspb.E_ResourceReference).(*annotationspb.ResourceReference)
	if !ok || reference.GetType() == "" || reference.GetType() == "*" {
		return nil, fmt.Errorf("reference field %q must declare a concrete resource_reference type", name)
	}
	return resolveJoinSource(reference.GetType())
}

func fieldByTextName(message *protogen.Message, name string) *protogen.Field {
	for _, field := range message.Fields {
		if field.Desc.TextName() == name {
			return field
		}
	}
	return nil
}

// SetFilesRegistry provides the file registry backing query-join filter
// transpilation. It must be set once before joins are resolved.
func SetFilesRegistry(registry *protoregistry.Files) { filesRegistry = registry }

var filesRegistry *protoregistry.Files

// joinKind discriminates the four join shapes.
type joinKind int

const (
	// ancestorJoin joins the containing row of an ancestor resource.
	ancestorJoin joinKind = iota
	// referenceJoin joins the row named by a stored resource-name field.
	referenceJoin
	// queryJoin selects at most one correlated descendant row.
	queryJoin
	// aggregateJoin folds the correlated descendant rows into one value.
	aggregateJoin
)

func joinKindOf(join *modelpb.Join) (joinKind, error) {
	if join.GetResourceType() == "" {
		return 0, fmt.Errorf("join must declare a resource_type")
	}
	if join.GetField() == "" {
		return 0, fmt.Errorf("join must declare a field")
	}
	switch {
	case join.GetReference() != "":
		return referenceJoin, nil
	case join.GetQuery() != nil:
		return queryJoin, nil
	case join.GetAggregate() != nil:
		return aggregateJoin, nil
	default:
		return ancestorJoin, nil
	}
}

// anchorField returns the query join annotated on a field, if any: such
// fields anchor a lateral join that reference joins can chain onto. An
// aggregate field is no anchor — there is no row behind it to chain from.
func anchorField(field *protogen.Field) (*modelpb.Join, error) {
	fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](field.Desc.Options(), modelpb.E_FieldOpts)
	if err != nil {
		if errors.Is(err, pbutil.ErrExtensionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	join := fieldOpts.GetJoin()
	if join.GetAggregate() != nil {
		return nil, fmt.Errorf("field %q is an aggregate join, which nothing can chain onto", field.Desc.TextName())
	}
	if join.GetQuery() == nil {
		return nil, nil
	}
	return join, nil
}

// ResolveJoin resolves the joined table, alias and column of a join-annotated field.
func ResolveJoin(message *protogen.Message, field *protogen.Field, join *modelpb.Join) (*JoinTarget, error) {
	kind, err := joinKindOf(join)
	if err != nil {
		return nil, err
	}

	var source *joinSource
	var alias string
	switch kind {
	case ancestorJoin:
		if source, err = resolveJoinSource(join.GetResourceType()); err != nil {
			return nil, err
		}
		alias = TableOf(source.resource, source.modelOpts).Name
	case queryJoin:
		// The anchor projects the child's name, reconstructed inside the
		// lateral subquery, and lends its own field name as the join alias.
		if join.GetField() != "name" {
			return nil, fmt.Errorf("query join field must be %q, got %q: chain other fields via reference", "name", join.GetField())
		}
		if source, err = resolveJoinSource(join.GetResourceType()); err != nil {
			return nil, err
		}
		return &JoinTarget{
			Table:    TableOf(source.resource, source.modelOpts),
			Alias:    field.Desc.TextName(),
			Column:   "name",
			Nullable: true,
		}, nil
	case aggregateJoin:
		return resolveAggregateJoin(field, join)
	case referenceJoin:
		referenceField := fieldByTextName(message, join.GetReference())
		if referenceField == nil {
			return nil, fmt.Errorf("reference field %q not found on %s", join.GetReference(), message.Desc.FullName())
		}
		anchor, err := anchorField(referenceField)
		if err != nil {
			return nil, err
		}
		if anchor != nil {
			// A reference onto a query join's anchor collapses into the
			// anchor's lateral join.
			if anchor.GetResourceType() != join.GetResourceType() {
				return nil, fmt.Errorf("reference %q resolves to resource %q, not %q", join.GetReference(), anchor.GetResourceType(), join.GetResourceType())
			}
			source, err = resolveJoinSource(join.GetResourceType())
		} else {
			source, err = resolveReferenceSource(referenceField)
		}
		if err != nil {
			return nil, err
		}
		if source.resource.Desc.GetType() != join.GetResourceType() {
			return nil, fmt.Errorf("reference %q resolves to resource %q, not %q", join.GetReference(), source.resource.Desc.GetType(), join.GetResourceType())
		}
		alias = join.GetReference()
	}

	if join.GetField() == "name" {
		return nil, fmt.Errorf("field %q is only joinable via a query join, whose lateral subquery reconstructs it", "name")
	}
	_, sourceFieldOpts, column, err := joinedColumn(source, join.GetField())
	if err != nil {
		return nil, err
	}
	return &JoinTarget{
		Table:    TableOf(source.resource, source.modelOpts),
		Alias:    alias,
		Column:   column,
		Nullable: sourceFieldOpts.GetNullable(),
		Ancestor: kind == ancestorJoin,
	}, nil
}

// joinedColumn resolves a field of the join source to its field, options and
// backing column.
func joinedColumn(source *joinSource, fieldName string) (*protogen.Field, *modelpb.FieldOpts, string, error) {
	sourceField := fieldByTextName(source.message, fieldName)
	if sourceField == nil {
		return nil, nil, "", fmt.Errorf("field %q not found on joined resource %q", fieldName, source.resource.Desc.Type)
	}
	sourceFieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](sourceField.Desc.Options(), modelpb.E_FieldOpts)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return nil, nil, "", fmt.Errorf("getting field_opts for joined field %q: %w", fieldName, err)
	}
	column := fieldName
	if sourceFieldOpts.GetColumnName() != "" {
		column = sourceFieldOpts.GetColumnName()
	}
	return sourceField, sourceFieldOpts, column, nil
}

// aggregateFunctions maps each aggregate function to its SQL name.
var aggregateFunctions = map[modelpb.Aggregate_Function]string{
	modelpb.Aggregate_FUNCTION_SUM:   "SUM",
	modelpb.Aggregate_FUNCTION_COUNT: "COUNT",
	modelpb.Aggregate_FUNCTION_MIN:   "MIN",
	modelpb.Aggregate_FUNCTION_MAX:   "MAX",
}

// resolveAggregateJoin resolves an aggregate join's target and checks that
// the annotated field can hold the aggregate: nullable and output-only, of
// the type Postgres yields for the function over the source column.
func resolveAggregateJoin(field *protogen.Field, join *modelpb.Join) (*JoinTarget, error) {
	name := field.Desc.TextName()
	fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](field.Desc.Options(), modelpb.E_FieldOpts)
	if err != nil {
		return nil, fmt.Errorf("getting field_opts for %q: %w", name, err)
	}
	if !fieldOpts.GetNullable() {
		return nil, fmt.Errorf("aggregate join field %q must be nullable: an aggregate over no rows is NULL", name)
	}
	behavior, err := pbutil.GetFieldBehavior(field.Desc)
	if err != nil {
		return nil, fmt.Errorf("getting field behavior for %q: %w", name, err)
	}
	if !behavior.OutputOnly {
		return nil, fmt.Errorf("aggregate join field %q must be OUTPUT_ONLY", name)
	}
	source, err := resolveJoinSource(join.GetResourceType())
	if err != nil {
		return nil, err
	}
	if err := checkAggregateType(field, source, join); err != nil {
		return nil, fmt.Errorf("aggregate join field %q: %w", name, err)
	}
	return &JoinTarget{
		Table:    TableOf(source.resource, source.modelOpts),
		Alias:    name,
		Column:   aip.AggregateJoinColumn,
		Nullable: true,
	}, nil
}

// checkAggregateType checks the annotated field's type against what the
// aggregate yields over the source column.
func checkAggregateType(field *protogen.Field, source *joinSource, join *modelpb.Join) error {
	function := join.GetAggregate().GetFunction()
	sql, ok := aggregateFunctions[function]
	if !ok {
		return fmt.Errorf("aggregate must declare a function")
	}
	if function == modelpb.Aggregate_FUNCTION_COUNT {
		if join.GetField() != "name" {
			return fmt.Errorf("COUNT must aggregate %q, got %q", "name", join.GetField())
		}
		if field.Desc.Kind() != protoreflect.Int64Kind {
			return fmt.Errorf("COUNT yields int64, not %s", field.Desc.Kind())
		}
		return nil
	}
	if join.GetField() == "name" {
		return fmt.Errorf("%s cannot aggregate %q: it is not a stored column", sql, "name")
	}
	sourceField, sourceFieldOpts, _, err := joinedColumn(source, join.GetField())
	if err != nil {
		return err
	}
	if sourceField.Desc.IsList() || sourceField.Desc.IsMap() || sourceFieldOpts.GetAsJsonBytes() || sourceFieldOpts.GetAsProtoBytes() {
		return fmt.Errorf("%s over %q: not a scalar stored column", sql, join.GetField())
	}
	switch function {
	case modelpb.Aggregate_FUNCTION_SUM:
		switch {
		case protofield.IsDecimal(sourceField):
			if !protofield.IsDecimal(field) {
				return fmt.Errorf("SUM over decimal %q yields google.type.Decimal, not %s", join.GetField(), fieldTypeName(field))
			}
		case isInteger(sourceField):
			// Postgres widens integer sums to bigint.
			if field.Desc.Kind() != protoreflect.Int64Kind {
				return fmt.Errorf("SUM over %s %q yields int64, not %s", fieldTypeName(sourceField), join.GetField(), fieldTypeName(field))
			}
		default:
			return fmt.Errorf("SUM over %s %q: only google.type.Decimal and integer columns can be summed", fieldTypeName(sourceField), join.GetField())
		}
	default:
		// Postgres has no min/max over boolean or bytea.
		if kind := sourceField.Desc.Kind(); kind == protoreflect.BoolKind || kind == protoreflect.BytesKind {
			return fmt.Errorf("%s over %s %q: Postgres cannot order it", sql, kind, join.GetField())
		}
		if fieldTypeName(field) != fieldTypeName(sourceField) {
			return fmt.Errorf("%s over %q keeps its type %s, not %s", sql, join.GetField(), fieldTypeName(sourceField), fieldTypeName(field))
		}
	}
	return nil
}

func isInteger(field *protogen.Field) bool {
	switch field.Desc.Kind() {
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind, protoreflect.Uint32Kind, protoreflect.Fixed32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return true
	}
	return false
}

// fieldTypeName names a field's type for diagnostics: the message or enum
// full name, else the scalar kind.
func fieldTypeName(field *protogen.Field) string {
	switch {
	case field.Message != nil:
		return string(field.Message.Desc.FullName())
	case field.Enum != nil:
		return string(field.Enum.Desc.FullName())
	}
	return field.Desc.Kind().String()
}

// ParseJoins collects a message's join annotations, grouped by join source in
// field-declaration order. Reference joins chained onto a query join's anchor
// field share the anchor's lateral join; aggregate joins each stand alone.
func ParseJoins(message *protogen.Message) ([]Join, error) {
	var keys []string
	keyToJoin := map[string]*Join{}

	for _, field := range message.Fields {
		fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](field.Desc.Options(), modelpb.E_FieldOpts)
		if err != nil {
			if errors.Is(err, pbutil.ErrExtensionNotFound) {
				continue
			}
			return nil, fmt.Errorf("getting field_opts for %s: %w", field.Desc.Name(), err)
		}
		joinOpts := fieldOpts.GetJoin()
		if joinOpts == nil {
			continue
		}

		target, err := ResolveJoin(message, field, joinOpts)
		if err != nil {
			return nil, fmt.Errorf("resolving join for field %s: %w", field.Desc.Name(), err)
		}
		kind, err := joinKindOf(joinOpts)
		if err != nil {
			return nil, err
		}

		key := joinKey(field, joinOpts)
		join, ok := keyToJoin[key]
		if !ok {
			join = &Join{Key: key, Table: target.Table, Alias: target.Alias}
			switch kind {
			case ancestorJoin:
				join.Conditions, err = ancestorJoinConditions(joinOpts.GetResourceType())
			case queryJoin:
				join.Left = true
				join.Conditions, err = descendantJoinConditions(message, joinOpts.GetResourceType())
				if err == nil {
					join.Query, err = buildJoinQuery(message, joinOpts)
				}
			case aggregateJoin:
				join.Left = true
				if joinOpts.GetAggregate().GetBackReference() != "" {
					join.Conditions, err = backReferenceJoinConditions(message, joinOpts)
				} else {
					join.Conditions, err = descendantJoinConditions(message, joinOpts.GetResourceType())
				}
				if err == nil {
					join.Aggregate, err = buildJoinAggregate(message, joinOpts)
				}
			case referenceJoin:
				referenceField := fieldByTextName(message, joinOpts.GetReference())
				anchor, anchorErr := anchorField(referenceField)
				if anchorErr != nil {
					return nil, anchorErr
				}
				if anchor != nil {
					// The anchor field declares the group; a chained
					// reference encountered first is an ordering error.
					return nil, fmt.Errorf("field %s references query join anchor %q, which must be declared before it", field.Desc.Name(), joinOpts.GetReference())
				}
				join.Conditions, err = referenceJoinConditions(message, joinOpts.GetReference())
				join.Left = fieldOpts.GetNullable()
			}
			if err != nil {
				return nil, err
			}
			keyToJoin[key] = join
			keys = append(keys, key)
		}
		// One reference or query join is a single LEFT/INNER decision, so all
		// of its fields must agree on nullability.
		if kind != ancestorJoin && join.Left != fieldOpts.GetNullable() {
			return nil, fmt.Errorf("field %s joined via %q must have nullable=%v", field.Desc.Name(), join.Alias, join.Left)
		}
		join.Fields = append(join.Fields, JoinField{Alias: string(field.Desc.Name()), Column: target.Column})
	}

	joins := make([]Join, 0, len(keys))
	for _, key := range keys {
		joins = append(joins, *keyToJoin[key])
	}
	return joins, nil
}

// joinKey identifies a field's join group: query anchors and the references
// chained onto them share the anchor field's key; an aggregate is its own.
func joinKey(field *protogen.Field, join *modelpb.Join) string {
	switch {
	case join.GetReference() != "":
		return "reference:" + join.GetReference()
	case join.GetQuery() != nil:
		return "reference:" + field.Desc.TextName()
	case join.GetAggregate() != nil:
		return "aggregate:" + field.Desc.TextName()
	}
	return ancestorJoinKey(join.GetResourceType())
}

// ancestorJoinKey identifies the join of an ancestor's containing row.
func ancestorJoinKey(ancestorType string) string {
	return "ancestor:" + ancestorType
}

// descendantJoinConditions equates each of this resource's identifier columns
// with the descendant's corresponding foreign key column, correlating the
// lateral subquery with the outer row. A multi-pattern descendant is joined
// through its narrowest pattern extending this resource's: the identifier
// columns of its other patterns must be NULL, so a comment under an initiative
// is counted by the initiative and not by an issue, nor the other way around.
func descendantJoinConditions(message *protogen.Message, descendantType string) ([]JoinCondition, error) {
	descendant, err := resolveJoinSource(descendantType)
	if err != nil {
		return nil, err
	}
	ownResource, err := resource.ParseFromMessage(message)
	if err != nil {
		return nil, err
	}
	ownModelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](message.Desc.Options(), modelpb.E_ModelOpts)
	if err != nil {
		return nil, fmt.Errorf("getting model_opts for %s: %w", message.Desc.FullName(), err)
	}
	ownPattern, err := ownResource.SinglePattern()
	if err != nil {
		return nil, err
	}
	var descendantPattern *resource.ParsedPattern
	for _, pattern := range descendant.resource.Patterns {
		if !strings.HasPrefix(pattern.Value, ownPattern.Value+"/") {
			continue
		}
		switch {
		case descendantPattern == nil || len(pattern.Variables) < len(descendantPattern.Variables):
			descendantPattern = pattern
		case len(pattern.Variables) == len(descendantPattern.Variables):
			return nil, fmt.Errorf("descendant join on %q is ambiguous: patterns %q and %q both extend %q", descendantType, descendantPattern.Value, pattern.Value, ownPattern.Value)
		}
	}
	if descendantPattern == nil {
		patterns := make([]string, 0, len(descendant.resource.Patterns))
		for _, pattern := range descendant.resource.Patterns {
			patterns = append(patterns, strconv.Quote(pattern.Value))
		}
		return nil, fmt.Errorf("descendant join resource pattern %s does not extend %q", strings.Join(patterns, ", "), ownPattern.Value)
	}

	ownBindings, err := ColumnBindings(ownPattern, ownModelOpts)
	if err != nil {
		return nil, err
	}
	descendantBindings, err := ColumnBindings(descendantPattern, descendant.modelOpts)
	if err != nil {
		return nil, err
	}
	descendantColumns := make(map[string]string, len(descendantBindings))
	for _, binding := range descendantBindings {
		descendantColumns[binding.Variable] = binding.Column
	}

	conditions := make([]JoinCondition, 0, len(ownBindings))
	for _, ownBinding := range ownBindings {
		descendantColumn, ok := descendantColumns[ownBinding.Variable]
		if !ok {
			return nil, fmt.Errorf("descendant %q has no identifier column for variable %q", descendantType, ownBinding.Variable)
		}
		conditions = append(conditions, JoinCondition{SourceColumn: descendantColumn, ChildExpr: "%s." + ownBinding.Column})
	}
	if len(descendant.resource.Patterns) == 1 {
		return conditions, nil
	}
	unionBindings, err := UnionColumnBindings(descendant.resource, descendant.modelOpts)
	if err != nil {
		return nil, err
	}
	patternColumnSet := make(map[string]struct{}, len(descendantBindings))
	for _, binding := range descendantBindings {
		patternColumnSet[binding.Column] = struct{}{}
	}
	for _, binding := range unionBindings {
		if _, ok := patternColumnSet[binding.Column]; !ok {
			conditions = append(conditions, JoinCondition{SourceColumn: binding.Column, IsNull: true})
		}
	}
	return conditions, nil
}

// backReferenceJoinConditions correlates an aggregate's rows through their `back_reference`
// resource-name field instead of the name hierarchy: the field names this
// resource, rebuilt from its identifier columns.
func backReferenceJoinConditions(message *protogen.Message, join *modelpb.Join) ([]JoinCondition, error) {
	source, err := resolveJoinSource(join.GetResourceType())
	if err != nil {
		return nil, err
	}
	backReference := join.GetAggregate().GetBackReference()
	backReferenceField := fieldByTextName(source.message, backReference)
	if backReferenceField == nil {
		return nil, fmt.Errorf("back_reference field %q not found on joined resource %q", backReference, join.GetResourceType())
	}
	referenced, err := resolveReferenceSource(backReferenceField)
	if err != nil {
		return nil, fmt.Errorf("back_reference field: %w", err)
	}
	_, _, column, err := joinedColumn(source, backReference)
	if err != nil {
		return nil, err
	}

	ownResource, err := resource.ParseFromMessage(message)
	if err != nil {
		return nil, err
	}
	ownModelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](message.Desc.Options(), modelpb.E_ModelOpts)
	if err != nil {
		return nil, fmt.Errorf("getting model_opts for %s: %w", message.Desc.FullName(), err)
	}
	ownPattern, err := ownResource.SinglePattern()
	if err != nil {
		return nil, err
	}
	ownBindings, err := ColumnBindings(ownPattern, ownModelOpts)
	if err != nil {
		return nil, err
	}
	referencedPattern, err := referenced.resource.SinglePattern()
	if err != nil {
		return nil, fmt.Errorf("back_reference field %q: %w", backReference, err)
	}
	if referencedPattern.Value != ownPattern.Value {
		return nil, fmt.Errorf("back_reference field %q references pattern %q, not %q", backReference, referencedPattern.Value, ownPattern.Value)
	}
	return []JoinCondition{{SourceColumn: column, ChildExpr: resourceNameExpr(ownPattern, ownBindings, "%[1]s")}}, nil
}

// descendantQuery is what a descendant join's subquery is transpiled against:
// the child resource, its table, and a transpiler qualifying by `inner` — the
// alias the child's table takes inside the correlated subquery.
type descendantQuery struct {
	child      *joinSource
	table      Table
	inner      string
	transpiler *static.Transpiler
}

func newDescendantQuery(message *protogen.Message, join *modelpb.Join) (*descendantQuery, error) {
	child, err := resolveJoinSource(join.GetResourceType())
	if err != nil {
		return nil, err
	}
	childTable := TableOf(child.resource, child.modelOpts)
	ownResource, err := resource.ParseFromMessage(message)
	if err != nil {
		return nil, err
	}
	ownModelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](message.Desc.Options(), modelpb.E_ModelOpts)
	if err != nil {
		return nil, fmt.Errorf("getting model_opts for %s: %w", message.Desc.FullName(), err)
	}
	// The subquery correlates on the outer table by bare name, so a join back
	// onto the same table (sub-issues counted by their parent) renames the inner one.
	inner := childTable.Name
	if TableOf(ownResource, ownModelOpts).Name == inner {
		inner = selfJoinAlias(inner)
	}
	// Filters may also address this resource's own row, e.g.
	// `create_time > this.inventory_time`: the subquery is correlated on it.
	transpiler, err := static.NewTranspiler(child.message.Desc, static.WithRegistry(filesRegistry), static.WithCorrelation(message.Desc), static.WithAlias(inner))
	if err != nil {
		return nil, fmt.Errorf("building transpiler for %q: %w", join.GetResourceType(), err)
	}
	return &descendantQuery{child: child, table: childTable, inner: inner, transpiler: transpiler}, nil
}

// selfJoinAlias names a table inside a subquery correlated with a row of that same table.
func selfJoinAlias(table string) string {
	return "joined_" + table
}

// buildJoinQuery transpiles a query join's filter and order_by against the
// child resource, and composes the child's name expression, all qualified by
// the alias the child's table takes inside the lateral.
func buildJoinQuery(message *protogen.Message, join *modelpb.Join) (*JoinQuery, error) {
	if join.GetQuery().GetOrderBy() == "" {
		return nil, fmt.Errorf("query join on %q must declare an order_by", join.GetResourceType())
	}
	descendant, err := newDescendantQuery(message, join)
	if err != nil {
		return nil, err
	}
	filter, err := descendant.transpiler.TranspileFilter(join.GetQuery().GetFilter())
	if err != nil {
		return nil, fmt.Errorf("query join filter on %q: %w", join.GetResourceType(), err)
	}
	orderBy, err := descendant.transpiler.TranspileOrderBy(join.GetQuery().GetOrderBy())
	if err != nil {
		return nil, fmt.Errorf("query join order_by on %q: %w", join.GetResourceType(), err)
	}

	childPattern, err := descendant.child.resource.SinglePattern()
	if err != nil {
		return nil, err
	}
	childBindings, err := ColumnBindings(childPattern, descendant.child.modelOpts)
	if err != nil {
		return nil, err
	}
	return &JoinQuery{
		Inner:    descendant.inner,
		Filter:   filter,
		OrderBy:  orderBy,
		NameExpr: resourceNameExpr(childPattern, childBindings, descendant.inner),
		TieBreak: descendant.inner + "." + childBindings[len(childBindings)-1].Column,
	}, nil
}

// buildJoinAggregate transpiles an aggregate join's filter against the child
// resource and composes the aggregate expression over its column, both
// qualified by the alias the child's table takes inside the subquery.
func buildJoinAggregate(message *protogen.Message, join *modelpb.Join) (*JoinAggregate, error) {
	descendant, err := newDescendantQuery(message, join)
	if err != nil {
		return nil, err
	}
	aggregate := join.GetAggregate()
	filter, err := descendant.transpiler.TranspileFilter(aggregate.GetFilter())
	if err != nil {
		return nil, fmt.Errorf("aggregate join filter on %q: %w", join.GetResourceType(), err)
	}
	expr := "COUNT(*)"
	if aggregate.GetFunction() != modelpb.Aggregate_FUNCTION_COUNT {
		_, _, column, err := joinedColumn(descendant.child, join.GetField())
		if err != nil {
			return nil, err
		}
		expr = aggregateFunctions[aggregate.GetFunction()] + "(" + descendant.inner + "." + column + ")"
	}
	return &JoinAggregate{Inner: descendant.inner, Expr: expr, Filter: filter}, nil
}

// resourceNameExpr composes the SQL expression reconstructing a resource's
// name from its identifier columns, e.g.
// "'shelves/' || shelf.shelf_id || '/books/' || book.book_id".
// The literals between variables are sliced from the pattern itself, so its
// slashes are kept as written. Bindings are consumed positionally: they are
// ordered like the pattern's variables, whose names they do not necessarily
// share (id_column_name and singular-derived overrides).
func resourceNameExpr(pattern *resource.ParsedPattern, bindings []ColumnBinding, qualifier string) string {
	var parts []string
	appendLiteral := func(literal string) {
		if literal != "" {
			parts = append(parts, "'"+literal+"'")
		}
	}
	var sc resourcename.Scanner
	sc.Init(pattern.Value)
	literalStart, next := 0, 0
	for sc.Scan() {
		if !sc.Segment().IsVariable() {
			continue
		}
		appendLiteral(pattern.Value[literalStart:sc.Start()])
		parts = append(parts, qualifier+"."+bindings[next].Column)
		next++
		literalStart = sc.End()
	}
	appendLiteral(pattern.Value[literalStart:])
	return strings.Join(parts, " || ")
}

// ancestorJoinConditions equates each of the ancestor's identifier columns
// with this resource's corresponding foreign key column.
func ancestorJoinConditions(ancestorType string) ([]JoinCondition, error) {
	parent, err := resolveJoinSource(ancestorType)
	if err != nil {
		return nil, err
	}
	parentPattern, err := parent.resource.SinglePattern()
	if err != nil {
		return nil, fmt.Errorf("ancestor join %q: %w", ancestorType, err)
	}
	parentBindings, err := ColumnBindings(parentPattern, parent.modelOpts)
	if err != nil {
		return nil, err
	}
	conditions := make([]JoinCondition, len(parentBindings))
	for i, binding := range parentBindings {
		conditions[i] = JoinCondition{SourceColumn: binding.Column, ChildExpr: "%s." + binding.Variable + "_id"}
	}
	return conditions, nil
}

// referenceJoinConditions equates the shared identifier columns of the
// referencing and referenced resources, and extracts the referenced
// resource's own identifier from the stored resource name.
func referenceJoinConditions(message *protogen.Message, referenceFieldName string) ([]JoinCondition, error) {
	referenceField := fieldByTextName(message, referenceFieldName)
	if referenceField == nil {
		return nil, fmt.Errorf("reference field %q not found on %s", referenceFieldName, message.Desc.FullName())
	}
	source, err := resolveReferenceSource(referenceField)
	if err != nil {
		return nil, err
	}

	ownModelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](message.Desc.Options(), modelpb.E_ModelOpts)
	if err != nil {
		return nil, fmt.Errorf("getting model_opts for %s: %w", message.Desc.FullName(), err)
	}
	ownResource, err := resource.ParseFromMessage(message)
	if err != nil {
		return nil, err
	}
	ownPattern, err := ownResource.SinglePattern()
	if err != nil {
		return nil, err
	}
	sourcePattern, err := source.resource.SinglePattern()
	if err != nil {
		return nil, fmt.Errorf("join reference %q: %w", referenceFieldName, err)
	}
	if sourcePattern.Singleton {
		return nil, fmt.Errorf("join reference %q targets singleton resource %s", referenceFieldName, source.resource.Desc.Type)
	}
	if !strings.HasPrefix(sourcePattern.Value, ownPattern.Value+"/") {
		return nil, fmt.Errorf("referenced resource pattern %q does not extend %q", sourcePattern.Value, ownPattern.Value)
	}

	ownBindings, err := ColumnBindings(ownPattern, ownModelOpts)
	if err != nil {
		return nil, err
	}
	variableToOwnColumn := make(map[string]string, len(ownBindings))
	for _, binding := range ownBindings {
		variableToOwnColumn[binding.Variable] = binding.Column
	}
	sourceBindings, err := ColumnBindings(sourcePattern, source.modelOpts)
	if err != nil {
		return nil, err
	}

	referenceFieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](referenceField.Desc.Options(), modelpb.E_FieldOpts)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return nil, fmt.Errorf("getting field_opts for reference field %q: %w", referenceFieldName, err)
	}
	referenceColumn := referenceField.Desc.TextName()
	if referenceFieldOpts.GetColumnName() != "" {
		referenceColumn = referenceFieldOpts.GetColumnName()
	}

	conditions := make([]JoinCondition, 0, len(sourceBindings))
	for i, sourceBinding := range sourceBindings {
		// The referenced resource's own identifier is the last segment of the
		// stored name; the segment index is static from the pattern. An empty
		// reference extracts "" and matches nothing.
		if i == len(sourceBindings)-1 {
			segmentIndex := strings.Count(sourcePattern.Value, "/") + 1
			conditions = append(conditions, JoinCondition{
				SourceColumn: sourceBinding.Column,
				ChildExpr:    fmt.Sprintf("split_part(%%s.%s, '/', %d)", referenceColumn, segmentIndex),
			})
			continue
		}
		ownColumn, ok := variableToOwnColumn[sourceBinding.Variable]
		if !ok {
			return nil, fmt.Errorf("referenced resource variable %q has no identifier column on %s", sourceBinding.Variable, message.Desc.FullName())
		}
		conditions = append(conditions, JoinCondition{SourceColumn: sourceBinding.Column, ChildExpr: "%s." + ownColumn})
	}
	return conditions, nil
}

// SingletonChild is a persisted singleton child resource, created and deleted
// alongside its parent.
type SingletonChild struct {
	Resource *resource.ParsedResource
	// Pattern is the child's singleton pattern parented by the resource it was
	// resolved against. Its variables are exactly the parent's identifiers.
	Pattern   *resource.ParsedPattern
	Message   *protogen.Message
	ModelOpts *modelpb.ModelOpts
}

// SingletonChildren returns the persisted singleton children of a resource.
// Children without model options are not persisted and are skipped; any other
// resolution failure — or a soft-deletability mismatch with the parent — is an error.
func SingletonChildren(parentMessage *protogen.Message, parent *resource.ParsedResource) ([]SingletonChild, error) {
	parentSoftDeletable := parentMessage.Desc.Fields().ByName("delete_time") != nil
	var children []SingletonChild
	for _, childResource := range parent.Children {
		childPattern := singletonPatternUnder(childResource, parent)
		if childPattern == nil {
			continue
		}
		childMessage, err := resource.GetMessageByResourceType(childResource.Desc.Type)
		if err != nil {
			return nil, fmt.Errorf("resolving message for singleton child %s: %w", childResource.Desc.Type, err)
		}
		childModelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](childMessage.Desc.Options(), modelpb.E_ModelOpts)
		if err != nil {
			if errors.Is(err, pbutil.ErrExtensionNotFound) {
				continue
			}
			return nil, fmt.Errorf("getting model_opts for singleton child %s: %w", childResource.Desc.Type, err)
		}
		childSoftDeletable := childMessage.Desc.Fields().ByName("delete_time") != nil
		if parentSoftDeletable != childSoftDeletable {
			if parentSoftDeletable {
				return nil, fmt.Errorf("singleton child %s must have a delete_time field because its parent %s is soft-deletable", childResource.Desc.Type, parent.Desc.Type)
			}
			return nil, fmt.Errorf("singleton child %s has a delete_time field but its parent %s is not soft-deletable", childResource.Desc.Type, parent.Desc.Type)
		}
		children = append(children, SingletonChild{
			Resource:  childResource,
			Pattern:   childPattern,
			Message:   childMessage,
			ModelOpts: childModelOpts,
		})
	}
	return children, nil
}

// singletonPatternUnder returns the child's singleton pattern parented by the
// given resource, if any.
func singletonPatternUnder(child, parent *resource.ParsedResource) *resource.ParsedPattern {
	for _, pattern := range child.Patterns {
		if pattern.Singleton && pattern.Parent != nil && pattern.Parent.Resource.Desc.GetType() == parent.Desc.GetType() {
			return pattern
		}
	}
	return nil
}

// LazySingleton reports whether a resource is a singleton whose parent has no
// table in its package (a resource_definition, or a message without model
// options), so no parent insert ever creates its row. It reads as its default
// until its first update upserts it. A default never comes from the database,
// hence no tombstone, no soft-deletable ancestor and only reference joins.
// Multi-pattern singletons are supported when every pattern has a silent parent.
func LazySingleton(message *protogen.Message, parsedResource *resource.ParsedResource) (bool, error) {
	if !parsedResource.Singleton() {
		return false, nil
	}
	registry := resource.GetOrCreateRegistry(message.Desc.ParentFile().Package())
	resourceType := parsedResource.Desc.GetType()
	multiPattern := len(parsedResource.Patterns) > 1

	lazyCount := 0
	for _, pattern := range parsedResource.Patterns {
		if pattern.Parent == nil {
			if multiPattern {
				return false, fmt.Errorf("multi-pattern singleton %s cannot have parentless pattern %q", resourceType, pattern.Value)
			}
			return false, nil
		}
		_, ok, err := persistedMessage(registry, pattern.Parent.Resource)
		if err != nil {
			return false, err
		}
		if !ok {
			lazyCount++
		}
	}
	if lazyCount == 0 {
		if multiPattern {
			return false, fmt.Errorf("multi-pattern eager singleton %s is not supported", resourceType)
		}
		return false, nil
	}
	if lazyCount != len(parsedResource.Patterns) {
		return false, fmt.Errorf("multi-pattern singleton %s mixes persisted and silent parents", resourceType)
	}

	if hasDeleteTime(message) {
		return false, fmt.Errorf("lazy singleton %s cannot have a delete_time field: its parent %s has no table", resourceType, parsedResource.Patterns[0].Parent.Resource.Desc.GetType())
	}
	for _, pattern := range parsedResource.Patterns {
		for ancestor := pattern.Parent.Parent; ancestor != nil; ancestor = ancestor.Parent {
			ancestorMessage, ok, err := persistedMessage(registry, ancestor.Resource)
			if err != nil {
				return false, err
			}
			if ok && hasDeleteTime(ancestorMessage) {
				return false, fmt.Errorf("lazy singleton %s cannot sit under soft-deletable resource %s", resourceType, ancestor.Resource.Desc.GetType())
			}
		}
	}
	for _, field := range message.Fields {
		fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](field.Desc.Options(), modelpb.E_FieldOpts)
		if err != nil {
			if errors.Is(err, pbutil.ErrExtensionNotFound) {
				continue
			}
			return false, fmt.Errorf("getting field_opts for %s: %w", field.Desc.Name(), err)
		}
		if fieldOpts.GetJoin() == nil {
			continue
		}
		kind, err := joinKindOf(fieldOpts.GetJoin())
		if err != nil {
			return false, err
		}
		if kind != referenceJoin {
			return false, fmt.Errorf("lazy singleton %s cannot declare join field %s: only reference joins resolve on its default", resourceType, field.Desc.Name())
		}
	}
	return true, nil
}

// persistedMessage returns the message backing a resource with a table in the
// registry's package; ok is false for silent resources.
func persistedMessage(registry *resource.Registry, parsedResource *resource.ParsedResource) (*protogen.Message, bool, error) {
	message, ok := registry.ResourceTypeToMessage[parsedResource.Desc.GetType()]
	if !ok {
		return nil, false, nil
	}
	if _, err := pbutil.GetExtension[*modelpb.ModelOpts](message.Desc.Options(), modelpb.E_ModelOpts); err != nil {
		if errors.Is(err, pbutil.ErrExtensionNotFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("getting model_opts for %s: %w", parsedResource.Desc.GetType(), err)
	}
	return message, true, nil
}
