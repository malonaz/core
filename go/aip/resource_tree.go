package aip

import (
	"errors"
	"fmt"
	"iter"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/huandu/xstrings"
	annotationspb "google.golang.org/genproto/googleapis/api/annotations"
	v1alpha1 "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	canonicalizepb "github.com/malonaz/core/genproto/canonicalize/v1"
	modelpb "github.com/malonaz/core/genproto/codegen/model/v1"
	"github.com/malonaz/core/go/aip/transpiler/postgres"
	"github.com/malonaz/core/go/pbutil"
)

const (
	defaultMaxDepth = 10
)

// TreeConfig holds configuration for building a resource tree.
type TreeConfig struct {
	maxDepth     int
	allowedPaths []string
	registry     *protoregistry.Files
}

// Tree represents the parsed structure of a protobuf resource message,
// including all its fields as nodes with metadata about types, column mappings,
// and allowed paths for filtering/ordering/updating.
type Tree struct {
	Config         *TreeConfig
	Resource       *ParsedResource
	AllowAllPaths  bool
	AllowedPathSet map[string]struct{}
	Nodes          []*Node
	IDColumnName   string
	Registry       *protoregistry.Files
}

// TreeOption configures how a resource tree is built.
type TreeOption func(*TreeConfig)

// WithMaxDepth sets the maximum depth for exploring nested message fields.
func WithMaxDepth(maxDepth int) TreeOption {
	return func(tc *TreeConfig) {
		tc.maxDepth = maxDepth
	}
}

// WithAllowedPaths restricts which field paths are considered allowed.
// Use "*" to allow all paths.
func WithAllowedPaths(paths []string) TreeOption {
	return func(tc *TreeConfig) {
		tc.allowedPaths = paths
	}
}

// WithRegistry sets the protobuf file registry used to resolve cross-message
// references (e.g. join parent resources). Defaults to protoregistry.GlobalFiles.
func WithRegistry(registry *protoregistry.Files) TreeOption {
	return func(tc *TreeConfig) {
		tc.registry = registry
	}
}

// BuildResourceTreeFromDescriptor builds a tree from a raw message descriptor
// without requiring a concrete Go type. Useful for dynamic/codegen scenarios.
// It parses the resource descriptor, model options, and field options to
// produce nodes with column name mappings and replacement paths.
func BuildResourceTreeFromDescriptor(msgDesc protoreflect.MessageDescriptor, opts ...TreeOption) (*Tree, error) {
	config := &TreeConfig{}
	for _, opt := range opts {
		opt(config)
	}
	tree, err := newTree(config)
	if err != nil {
		return nil, err
	}

	{
		resourceDescriptor, err := pbutil.GetExtension[*annotationspb.ResourceDescriptor](msgDesc.Options(), annotationspb.E_Resource)
		if err != nil {
			return nil, fmt.Errorf("getting resource descriptor: %w", err)
		}
		resource, err := ParseResource(resourceDescriptor)
		if err != nil {
			return nil, fmt.Errorf("parsing resource descriptor: %w", err)
		}
		tree.Resource = resource
	}

	defaultTableName := xstrings.ToSnakeCase(tree.Resource.Singular)
	{
		modelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](msgDesc.Options(), modelpb.E_ModelOpts)
		if err == nil && modelOpts != nil {
			tree.IDColumnName = modelOpts.GetIdColumnName()
			if modelOpts.GetTableName() != "" {
				defaultTableName = modelOpts.GetTableName()
			}
		}
	}

	fields := msgDesc.Fields()

	fieldPathToJoin := map[string]*modelpb.Join{}
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		fOpts, fErr := pbutil.GetExtension[*modelpb.FieldOpts](field.Options(), modelpb.E_FieldOpts)
		if fErr == nil && fOpts.GetJoin() != nil {
			fieldPathToJoin[field.TextName()] = fOpts.GetJoin()
		}
	}

	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		fieldName := field.TextName()
		if err := tree.Explore(fieldName, field, 0); err != nil {
			return nil, fmt.Errorf("exploring %s: %v", fieldName, err)
		}
	}

	tree.SortAsc()

	fieldPathToReplacement := map[string]string{}
	for _, node := range tree.Nodes {
		node.AllowedPath = tree.IsPathAllowed(node)

		if node.JoinTableName != "" {
			node.TableName = node.JoinTableName
			if join, ok := fieldPathToJoin[node.Path]; ok && node.ColumnName == "" {
				joinColName, err := resolveJoinFieldColumnName(tree.Registry, msgDesc, join)
				if err != nil {
					return nil, fmt.Errorf("resolving join column name for %s: %v", node.Path, err)
				}
				node.ColumnName = joinColName
			}
		} else {
			node.TableName = defaultTableName
		}

		replacementPath := node.Path

		if node.Depth == 0 && node.ColumnName != "" {
			replacementPath = node.ColumnName
		}

		if node.Depth > 0 {
			rootNodePath := node.RootNodePath()
			if rootNodeReplacement, ok := fieldPathToReplacement[rootNodePath]; ok {
				replacementPath = strings.Replace(replacementPath, rootNodePath, rootNodeReplacement, 1)
			}
		}

		if replacementPath != node.Path {
			node.ReplacementPath = replacementPath
			node.ReplacementPathRegexp = getReplacementPathRegexp(node.Path)
			fieldPathToReplacement[node.Path] = replacementPath
		}
	}

	return tree, nil
}

// BuildResourceTree builds a tree for a concrete protobuf resource type.
func BuildResourceTree[R proto.Message](opts ...TreeOption) (*Tree, error) {
	var resourceZero R
	return BuildResourceTreeFromDescriptor(resourceZero.ProtoReflect().Descriptor(), opts...)
}

// OrderableNodes returns an iterator over nodes that can be used in ORDER BY clauses.
func (t *Tree) OrderableNodes() iter.Seq[*Node] {
	return t.FilterableNodes()
}

// FilterableNodes returns an iterator over nodes that can be used in filter expressions.
// Excludes IDENTIFIER and INPUT_ONLY fields.
func (t *Tree) FilterableNodes() iter.Seq[*Node] {
	return func(yield func(*Node) bool) {
		for node := range t.allowedNodes() {
			if node.HasFieldBehavior(annotationspb.FieldBehavior_IDENTIFIER) || node.HasFieldBehavior(annotationspb.FieldBehavior_INPUT_ONLY) {
				continue
			}
			if !yield(node) {
				return
			}
		}
	}
}

// JoinedFieldSet returns the top-level fields a join populates: a filter or
// order_by reading any path under one reads a joined column.
func (t *Tree) JoinedFieldSet() map[string]struct{} {
	joinedFieldSet := map[string]struct{}{}
	for _, node := range t.Nodes {
		if node.Depth == 0 && node.JoinTableName != "" {
			joinedFieldSet[node.Path] = struct{}{}
		}
	}
	return joinedFieldSet
}

// UpdatableNodes returns an iterator over nodes that can be updated.
// Excludes IDENTIFIER, OUTPUT_ONLY, and IMMUTABLE fields.
func (t *Tree) UpdatableNodes() iter.Seq[*Node] {
	return func(yield func(*Node) bool) {
		for node := range t.allowedNodes() {
			if node.HasFieldBehavior(annotationspb.FieldBehavior_IDENTIFIER) ||
				node.HasFieldBehavior(annotationspb.FieldBehavior_OUTPUT_ONLY) ||
				node.HasFieldBehavior(annotationspb.FieldBehavior_IMMUTABLE) {
				continue
			}
			if !yield(node) {
				return
			}
		}
	}
}

func (t *Tree) allowedNodes() iter.Seq[*Node] {
	return func(yield func(*Node) bool) {
		for _, node := range t.Nodes {
			if node.AllowedPath {
				if !yield(node) {
					return
				}
			}
		}
	}
}

func newTree(config *TreeConfig) (*Tree, error) {
	if config.maxDepth == 0 {
		config.maxDepth = defaultMaxDepth
	}
	if config.registry == nil {
		config.registry = protoregistry.GlobalFiles
	}

	var allowAllPaths bool
	allowedPathSet := make(map[string]struct{}, len(config.allowedPaths))
	for _, allowedPath := range config.allowedPaths {
		allowedPathSet[allowedPath] = struct{}{}
		if allowedPath == "*" {
			allowAllPaths = true
		}
	}
	if allowAllPaths && len(config.allowedPaths) != 1 {
		return nil, fmt.Errorf("cannot use '*' in combination with other paths")
	}

	return &Tree{
		Config:         config,
		AllowAllPaths:  allowAllPaths,
		AllowedPathSet: allowedPathSet,
		Registry:       config.registry,
	}, nil
}

// SortAsc sorts nodes by depth in ascending order.
func (t *Tree) SortAsc() {
	slices.SortFunc(t.Nodes, func(a, b *Node) int { return a.Depth - b.Depth })
}

// Add appends a node to the tree.
func (t *Tree) Add(n *Node) {
	t.Nodes = append(t.Nodes, n)
}

// IsPathAllowed reports whether the given node's path is permitted by the
// tree's configured allowed paths. A path is considered allowed if:
//   - The tree is configured with the wildcard "*" (all paths allowed).
//   - The path exactly matches a configured allowed path.
//   - A proper ancestor of the path is a configured allowed path, meaning
//     the allowed path implicitly covers all descendants (e.g. "metadata"
//     allows "metadata.country", "metadata.email_addresses", etc.).
//
// Returns false if no allowed paths are configured.
func (t *Tree) IsPathAllowed(node *Node) bool {
	if len(t.AllowedPathSet) == 0 {
		return false
	}
	if t.AllowAllPaths {
		return true
	}

	path := node.Path

	if _, ok := t.AllowedPathSet[path]; ok {
		return true
	}

	// Walk up the path hierarchy checking each ancestor.
	parts := strings.Split(path, ".")
	for i := 1; i < len(parts); i++ {
		parent := strings.Join(parts[:i], ".")
		if _, ok := t.AllowedPathSet[parent]; ok {
			return true
		}
	}

	return false
}

// Node represents a single field in the resource tree, carrying all metadata
// needed for SQL generation, filtering declarations, and update parsing.
type Node struct {
	Depth            int
	TableName        string
	ColumnName       string
	Path             string
	Nullable         bool
	ExprType         *v1alpha1.Type
	EnumType         protoreflect.EnumType
	AsJsonBytes      bool
	AsProtoBytes     bool
	FieldBehaviorSet map[annotationspb.FieldBehavior]struct{}
	IsRepeated       bool
	IsMap            bool
	// Canonicalize holds the field's canonicalization rule (email/phone), if any.
	Canonicalize *canonicalizepb.Field
	// JoinTableName is set for fields populated via a JOIN; it holds the
	// table qualifier the join is emitted under: the joined table's name for
	// parent joins, the reference field name (join alias) for reference joins.
	JoinTableName string

	AllowedPath           bool
	ReplacementPath       string
	ReplacementPathRegexp *regexp.Regexp
}

// HasFieldBehavior returns true if the node has the given field behavior annotation.
func (n *Node) HasFieldBehavior(fb annotationspb.FieldBehavior) bool {
	_, ok := n.FieldBehaviorSet[fb]
	return ok
}

// RootNodePath returns the top-level field name for a potentially nested path.
func (n *Node) RootNodePath() string {
	if idx := strings.Index(n.Path, "."); idx != -1 {
		return n.Path[:idx]
	}
	return n.Path
}

func getReplacementPathRegexp(path string) *regexp.Regexp {
	return regexp.MustCompile(`\b` + regexp.QuoteMeta(path) + `\b(?:[^.]|$)`)
}

// ApplyReplacement replaces all occurrences of a field path in the clause with its replacement.
// The field is treated as an atomic unit — it matches only at word boundaries and
// is NOT followed by a dot (which would make it part of a longer path).
func (n *Node) ApplyReplacement(clause string) string {
	if n.ReplacementPath == "" {
		return clause
	}
	result := n.ReplacementPathRegexp.ReplaceAllStringFunc(clause, func(match string) string {
		fieldLen := len(n.Path)
		suffix := match[fieldLen:]
		return n.ReplacementPath + suffix
	})
	return result
}

// Explore recursively walks a field descriptor and adds nodes to the tree.
// It handles scalars, enums, maps, well-known types, and nested messages.
func (t *Tree) Explore(fieldPath string, fieldDesc protoreflect.FieldDescriptor, depth int) error {
	if depth == t.Config.maxDepth {
		return nil
	}

	fieldName := fieldDesc.TextName()
	options := fieldDesc.Options()
	fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](options, modelpb.E_FieldOpts)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return fmt.Errorf("getting field opts for %s: %v", fieldName, err)
	}
	if fieldOpts.GetSkip() {
		return nil
	}

	// Resolve the join qualifier from the join source if this is a join field.
	var joinTableName string
	if join := fieldOpts.GetJoin(); join != nil {
		tableName, err := resolveJoinAlias(t.Registry, fieldDesc.ContainingMessage(), fieldName, join)
		if err != nil {
			return fmt.Errorf("resolving join table for %s: %v", fieldName, err)
		}
		joinTableName = tableName
	}

	node := &Node{
		Depth:         depth,
		Path:          fieldPath,
		Nullable:      fieldOpts.GetNullable(),
		ColumnName:    fieldOpts.GetColumnName(),
		AsJsonBytes:   depth == 0 && fieldOpts.GetAsJsonBytes(),
		AsProtoBytes:  depth == 0 && fieldOpts.GetAsProtoBytes(),
		IsRepeated:    fieldDesc.IsList(),
		IsMap:         fieldDesc.IsMap(),
		JoinTableName: joinTableName,
	}
	canonicalizeField, err := pbutil.GetExtension[*canonicalizepb.Field](options, canonicalizepb.E_Field)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return fmt.Errorf("getting canonicalize field for %s: %v", fieldName, err)
	}
	node.Canonicalize = canonicalizeField
	t.Add(node)

	behaviors, err := pbutil.GetExtension[[]annotationspb.FieldBehavior](options, annotationspb.E_FieldBehavior)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return fmt.Errorf("getting field behaviors for %s: %v", fieldName, err)
	}
	if len(behaviors) > 0 {
		node.FieldBehaviorSet = make(map[annotationspb.FieldBehavior]struct{}, len(behaviors))
		for _, fb := range behaviors {
			node.FieldBehaviorSet[fb] = struct{}{}
		}
	}

	// wrapIfRepeated wraps a type in a list type when the field is repeated.
	wrapIfRepeated := func(elemType *v1alpha1.Type) *v1alpha1.Type {
		if node.IsRepeated {
			return &v1alpha1.Type{
				TypeKind: &v1alpha1.Type_ListType_{
					ListType: &v1alpha1.Type_ListType{
						ElemType: elemType,
					},
				},
			}
		}
		return elemType
	}

	switch fieldDesc.Kind() {
	case protoreflect.BoolKind:
		node.ExprType = wrapIfRepeated(&v1alpha1.Type{TypeKind: &v1alpha1.Type_Primitive{Primitive: v1alpha1.Type_BOOL}})

	case protoreflect.Int32Kind, protoreflect.Int64Kind, protoreflect.Sint32Kind, protoreflect.Sint64Kind,
		protoreflect.Sfixed32Kind, protoreflect.Sfixed64Kind:
		node.ExprType = wrapIfRepeated(&v1alpha1.Type{TypeKind: &v1alpha1.Type_Primitive{Primitive: v1alpha1.Type_INT64}})

	case protoreflect.FloatKind, protoreflect.DoubleKind:
		node.ExprType = wrapIfRepeated(&v1alpha1.Type{TypeKind: &v1alpha1.Type_Primitive{Primitive: v1alpha1.Type_DOUBLE}})

	case protoreflect.StringKind:
		node.ExprType = wrapIfRepeated(&v1alpha1.Type{TypeKind: &v1alpha1.Type_Primitive{Primitive: v1alpha1.Type_STRING}})

	case protoreflect.EnumKind:
		node.EnumType = dynamicpb.NewEnumType(fieldDesc.Enum())

	case protoreflect.MessageKind:
		if fieldDesc.IsMap() {
			keyKind := fieldDesc.MapKey().Kind()
			valueKind := fieldDesc.MapValue().Kind()
			if keyKind != protoreflect.StringKind {
				break
			}
			if valueKind != protoreflect.StringKind {
				break
			}
			node.ExprType = &v1alpha1.Type{
				TypeKind: &v1alpha1.Type_MapType_{
					MapType: &v1alpha1.Type_MapType{
						KeyType:   &v1alpha1.Type{TypeKind: &v1alpha1.Type_Primitive{Primitive: v1alpha1.Type_STRING}},
						ValueType: &v1alpha1.Type{TypeKind: &v1alpha1.Type_Primitive{Primitive: v1alpha1.Type_STRING}},
					},
				},
			}
		} else {
			msgFullName := fieldDesc.Message().FullName()
			switch msgFullName {
			case "google.protobuf.Timestamp":
				node.ExprType = wrapIfRepeated(&v1alpha1.Type{TypeKind: &v1alpha1.Type_WellKnown{WellKnown: v1alpha1.Type_TIMESTAMP}})
			case "google.type.Decimal":
				node.ExprType = wrapIfRepeated(&v1alpha1.Type{TypeKind: &v1alpha1.Type_Primitive{Primitive: v1alpha1.Type_DOUBLE}})
			case "google.protobuf.Duration":
				node.ExprType = wrapIfRepeated(&v1alpha1.Type{TypeKind: &v1alpha1.Type_WellKnown{WellKnown: v1alpha1.Type_DURATION}})
			// A DATE column when stored as one; inside JSONB it is protojson's
			// {year, month, day} object, filtered by field like any message.
			case "google.type.Date":
				if fieldOpts.GetAsJsonBytes() || depth > 0 {
					return t.exploreMessage(node, fieldPath, fieldDesc, depth, wrapIfRepeated)
				}
				node.ExprType = postgres.TypeDate
			// Skip well-known wrapper/recursive types that cause combinatorial explosion.
			case "google.protobuf.Struct", "google.protobuf.Value", "google.protobuf.ListValue",
				"google.protobuf.Any":
			default:
				if fieldOpts.GetAsJsonBytes() || depth > 0 {
					return t.exploreMessage(node, fieldPath, fieldDesc, depth, wrapIfRepeated)
				}
			}
		}
	}

	return nil
}

// exploreMessage types a JSONB-stored message node and explores its fields.
func (t *Tree) exploreMessage(node *Node, fieldPath string, fieldDesc protoreflect.FieldDescriptor, depth int, wrapIfRepeated func(*v1alpha1.Type) *v1alpha1.Type) error {
	node.ExprType = wrapIfRepeated(&v1alpha1.Type{
		TypeKind: &v1alpha1.Type_MessageType{
			MessageType: string(fieldDesc.Message().FullName()),
		},
	})
	nestedFieldsDescriptor := fieldDesc.Message().Fields()
	for i := 0; i < nestedFieldsDescriptor.Len(); i++ {
		nestedFieldDesc := nestedFieldsDescriptor.Get(i)
		nestedFieldPath := fieldPath + "." + nestedFieldDesc.TextName()
		if err := t.Explore(nestedFieldPath, nestedFieldDesc, depth+1); err != nil {
			return fmt.Errorf("%s: %v", nestedFieldPath, err)
		}
	}
	return nil
}

// resolveJoinSourceMessage resolves the message descriptor backing a join:
// the message carrying the join's resource type.
func resolveJoinSourceMessage(registry *protoregistry.Files, msgDesc protoreflect.MessageDescriptor, join *modelpb.Join) (protoreflect.MessageDescriptor, error) {
	if join.GetResourceType() == "" {
		return nil, fmt.Errorf("join on %s must declare a resource_type", msgDesc.FullName())
	}
	return findMessageByResourceType(registry, join.GetResourceType())
}

// resolveJoinAlias resolves the table alias a joined field is emitted under:
// the reference field name for reference joins (including references chained
// onto a query join's anchor), the field's own name for query and aggregate
// joins, and the source table name for ancestor joins.
func resolveJoinAlias(registry *protoregistry.Files, msgDesc protoreflect.MessageDescriptor, fieldName string, join *modelpb.Join) (string, error) {
	// The alias never depends on the source message for reference, query and
	// aggregate joins, which may not exist in the registry.
	if join.GetReference() != "" {
		return join.GetReference(), nil
	}
	if join.GetQuery() != nil || join.GetAggregate() != nil {
		return fieldName, nil
	}

	sourceMsg, err := resolveJoinSourceMessage(registry, msgDesc, join)
	if err != nil {
		return "", err
	}

	resourceDescriptor, err := pbutil.GetExtension[*annotationspb.ResourceDescriptor](sourceMsg.Options(), annotationspb.E_Resource)
	if err != nil {
		return "", fmt.Errorf("getting resource descriptor: %v", err)
	}
	tableName := xstrings.ToSnakeCase(resourceDescriptor.GetSingular())

	modelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](sourceMsg.Options(), modelpb.E_ModelOpts)
	if err == nil && modelOpts != nil && modelOpts.GetTableName() != "" {
		tableName = modelOpts.GetTableName()
	}

	return tableName, nil
}

var (
	// globalResourceIndex indexes the global registry's resources: every parser built at init looks
	// its joins up there.
	globalResourceIndex atomic.Pointer[resourceIndex]
	// lastResourceIndex indexes the last other registry looked into: a reflected schema builds every
	// resource's tree from one registry, each join a lookup.
	lastResourceIndex atomic.Pointer[resourceIndex]
)

// resourceIndex maps each resource type of a registry to the message declaring it, as of numFiles files.
type resourceIndex struct {
	registry      *protoregistry.Files
	numFiles      int
	typeToMessage map[string]protoreflect.MessageDescriptor
}

func newResourceIndex(registry *protoregistry.Files) *resourceIndex {
	index := &resourceIndex{registry: registry, numFiles: registry.NumFiles(), typeToMessage: map[string]protoreflect.MessageDescriptor{}}
	registry.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		msgs := fd.Messages()
		for i := 0; i < msgs.Len(); i++ {
			msg := msgs.Get(i)
			rd, err := pbutil.GetExtension[*annotationspb.ResourceDescriptor](msg.Options(), annotationspb.E_Resource)
			if err != nil || rd == nil {
				continue
			}
			if _, ok := index.typeToMessage[rd.GetType()]; !ok {
				index.typeToMessage[rd.GetType()] = msg
			}
		}
		return true
	})
	return index
}

// findMessageByResourceType returns the message declaring resourceType.
func findMessageByResourceType(registry *protoregistry.Files, resourceType string) (protoreflect.MessageDescriptor, error) {
	cache := &lastResourceIndex
	if registry == protoregistry.GlobalFiles {
		cache = &globalResourceIndex
	}
	// Registries only grow (the global one while packages initialize): a new file rebuilds the index.
	index := cache.Load()
	if index == nil || index.registry != registry || index.numFiles != registry.NumFiles() {
		index = newResourceIndex(registry)
		cache.Store(index)
	}
	msg, ok := index.typeToMessage[resourceType]
	if !ok {
		return nil, fmt.Errorf("message with resource type %q not found", resourceType)
	}
	return msg, nil
}

// AggregateJoinColumn is the column an aggregate join's lateral subquery
// projects its value under, shared with codegen so runtime filters and the
// emitted SQL agree.
const AggregateJoinColumn = "value"

// resolveJoinFieldColumnName resolves the database column name for a joined field
// by looking up the referenced field on the join source message. Returns the
// field's column_name override if set, otherwise the field's proto name.
func resolveJoinFieldColumnName(registry *protoregistry.Files, msgDesc protoreflect.MessageDescriptor, join *modelpb.Join) (string, error) {
	// An aggregate's lateral projects its value under a fixed column.
	if join.GetAggregate() != nil {
		return AggregateJoinColumn, nil
	}
	sourceMsg, err := resolveJoinSourceMessage(registry, msgDesc, join)
	if err != nil {
		return "", err
	}

	fieldName := join.GetField()
	fieldDesc := sourceMsg.Fields().ByTextName(fieldName)
	if fieldDesc == nil {
		return "", fmt.Errorf("field %q not found on join source of %s", fieldName, msgDesc.FullName())
	}

	fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](fieldDesc.Options(), modelpb.E_FieldOpts)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return "", fmt.Errorf("getting field opts for %s: %v", fieldName, err)
	}

	if fieldOpts.GetColumnName() != "" {
		return fieldOpts.GetColumnName(), nil
	}

	return fieldName, nil
}
