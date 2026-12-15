package schema

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/reflect/protoreflect"

	aippb "github.com/malonaz/core/genproto/codegen/aip/v1"
	modelpb "github.com/malonaz/core/genproto/codegen/model/v1"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/go/pbutil/pbfieldmask"
)

// ViewSet holds the resolved AIP-157 views declared on a resource message via
// (malonaz.codegen.aip.v1.view).
type ViewSet struct {
	Views []*ResolvedView
}

// ByName returns the resolved view with the given proto enum value name, or
// nil when the enum value omits no fields (e.g. *_FULL).
func (vs *ViewSet) ByName(name string) *ResolvedView {
	if vs == nil {
		return nil
	}
	for _, view := range vs.Views {
		if view.Name == name {
			return view
		}
	}
	return nil
}

// AnyGoExcludes reports whether any view in the set requires Go-level field
// pruning after scanning from the database.
func (vs *ViewSet) AnyGoExcludes() bool {
	if vs == nil {
		return false
	}
	for _, view := range vs.Views {
		if len(view.GoExcludePaths) > 0 {
			return true
		}
	}
	return false
}

// ResolvedView describes how a single view value projects a resource's fields.
type ResolvedView struct {
	// Name is the proto enum value name (e.g. "AGENT_VIEW_BASIC").
	Name string
	// ExcludePaths are the raw validated exclude paths in declaration order.
	ExcludePaths []string
	// OmitColumns are top-level DB column names omitted from SELECT.
	OmitColumns []string
	// ColumnExprs maps a JSONB DB column name to its SQL projection expression,
	// e.g. "spec" -> "spec #- '{instructions}' AS spec".
	ColumnExprs map[string]string
	// GoExcludePaths are paths that cannot be stripped in SQL and are cleared
	// in Go via pbfieldmask.ApplyInverse.
	GoExcludePaths []string
}

// HasSQLProjection reports whether this view alters the SQL SELECT column list.
func (v *ResolvedView) HasSQLProjection() bool {
	return len(v.OmitColumns) > 0 || len(v.ColumnExprs) > 0
}

// RequestView holds the resolved view field and default enum value of a
// standard read request (Get, BatchGet, List, Search).
type RequestView struct {
	Field        *protogen.Field
	Enum         *protogen.Enum
	DefaultValue *protogen.EnumValue
}

// ParseViews resolves the (malonaz.codegen.aip.v1.view) options on a resource
// message. Returns nil, nil when the message declares no view options.
func ParseViews(message *protogen.Message) (*ViewSet, error) {
	viewOptionsList, err := pbutil.GetExtension[[]*aippb.ViewOptions](message.Desc.Options(), aippb.E_View)
	if err != nil {
		if errors.Is(err, pbutil.ErrExtensionNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("getting view options for %s: %w", message.GoIdent.GoName, err)
	}
	if len(viewOptionsList) == 0 {
		return nil, nil
	}
	seenNameSet := make(map[string]bool, len(viewOptionsList))
	resolvedViews := make([]*ResolvedView, 0, len(viewOptionsList))
	for _, view := range viewOptionsList {
		name := view.GetName()
		if seenNameSet[name] {
			return nil, fmt.Errorf("view options on %s: duplicate view %q", message.GoIdent.GoName, name)
		}
		seenNameSet[name] = true

		resolved, err := resolveView(message, name, view.GetExcludePaths())
		if err != nil {
			return nil, err
		}
		resolvedViews = append(resolvedViews, resolved)
	}
	return &ViewSet{Views: resolvedViews}, nil
}

// ParseRequestView resolves the `view` field and `(malonaz.codegen.aip.v1.default_view)`
// option on a standard read request message. Returns nil, nil when the request
// has neither.
func ParseRequestView(request *protogen.Message) (*RequestView, error) {
	defaultViewName, err := pbutil.GetExtension[string](request.Desc.Options(), aippb.E_DefaultView)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return nil, fmt.Errorf("getting default_view option for %s: %w", request.GoIdent.GoName, err)
	}

	var viewField *protogen.Field
	for _, field := range request.Fields {
		if field.Desc.Name() == "view" {
			viewField = field
			break
		}
	}
	if viewField == nil {
		if defaultViewName != "" {
			return nil, fmt.Errorf("%s declares default_view %q but has no view field", request.GoIdent.GoName, defaultViewName)
		}
		return nil, nil
	}

	if viewField.Desc.Kind() != protoreflect.EnumKind || viewField.Desc.IsList() || viewField.Desc.IsMap() || viewField.Enum == nil {
		return nil, fmt.Errorf("%s.view must be a singular enum field", request.GoIdent.GoName)
	}
	if defaultViewName == "" {
		return nil, fmt.Errorf("%s has a view field and must declare (malonaz.codegen.aip.v1.default_view)", request.GoIdent.GoName)
	}

	var defaultValue *protogen.EnumValue
	for _, value := range viewField.Enum.Values {
		if string(value.Desc.Name()) == defaultViewName {
			defaultValue = value
			break
		}
	}
	if defaultValue == nil || defaultValue.Desc.Number() == 0 {
		return nil, fmt.Errorf("%s: default_view %q is not a defined non-zero value of %s",
			request.GoIdent.GoName, defaultViewName, viewField.Enum.Desc.FullName())
	}

	return &RequestView{
		Field:        viewField,
		Enum:         viewField.Enum,
		DefaultValue: defaultValue,
	}, nil
}

func resolveView(message *protogen.Message, viewName string, excludePaths []string) (*ResolvedView, error) {
	if err := validateNoOverlappingPaths(message.GoIdent.GoName, viewName, excludePaths); err != nil {
		return nil, err
	}

	resolved := &ResolvedView{
		Name:         viewName,
		ExcludePaths: slices.Clone(excludePaths),
	}
	columnToJSONStrips := map[string][][]string{}
	var jsonStripOrder []string

	for _, path := range excludePaths {
		segments := strings.Split(path, ".")
		topField, err := resolvePath(message, viewName, path, segments)
		if err != nil {
			return nil, err
		}

		fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](topField.Desc.Options(), modelpb.E_FieldOpts)
		if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
			return nil, fmt.Errorf("view %q on %s: getting field_opts for %s: %w", viewName, message.GoIdent.GoName, topField.Desc.Name(), err)
		}

		column := string(topField.Desc.Name())
		if fieldOpts.GetColumnName() != "" {
			column = fieldOpts.GetColumnName()
		}

		// `#-` cannot address every element of a JSON array.
		if slices.Contains(segments, pbfieldmask.WildcardPath) {
			resolved.GoExcludePaths = append(resolved.GoExcludePaths, path)
			continue
		}

		if len(segments) == 1 {
			if canOmitSQLColumn(topField, fieldOpts) {
				resolved.OmitColumns = append(resolved.OmitColumns, column)
			} else {
				resolved.GoExcludePaths = append(resolved.GoExcludePaths, path)
			}
			continue
		}

		if canStripJSONBPath(topField, fieldOpts) {
			if _, ok := columnToJSONStrips[column]; !ok {
				jsonStripOrder = append(jsonStripOrder, column)
			}
			columnToJSONStrips[column] = append(columnToJSONStrips[column], segments[1:])
		} else {
			resolved.GoExcludePaths = append(resolved.GoExcludePaths, path)
		}
	}

	if len(jsonStripOrder) > 0 {
		resolved.ColumnExprs = make(map[string]string, len(jsonStripOrder))
		for _, column := range jsonStripOrder {
			expr := column
			for _, subSegments := range columnToJSONStrips[column] {
				expr += fmt.Sprintf(" #- '{%s}'", strings.Join(subSegments, ","))
			}
			expr += " AS " + column
			resolved.ColumnExprs[column] = expr
		}
	}

	return resolved, nil
}

func validateNoOverlappingPaths(messageName, viewName string, paths []string) error {
	for i, path := range paths {
		if path == "" {
			return fmt.Errorf("view %q on %s: exclude_paths must not contain empty paths", viewName, messageName)
		}
		for j := i + 1; j < len(paths); j++ {
			other := paths[j]
			if path == other {
				return fmt.Errorf("view %q on %s: duplicate exclude path %q", viewName, messageName, path)
			}
			if strings.HasPrefix(other, path+".") || strings.HasPrefix(path, other+".") {
				return fmt.Errorf("view %q on %s: overlapping exclude paths %q and %q", viewName, messageName, path, other)
			}
		}
	}
	return nil
}

// wellKnownLeafTypeSet lists proto message types serialized as atomic values
// (not nested objects with proto field names) so view paths cannot descend into them.
var wellKnownLeafTypeSet = map[protoreflect.FullName]struct{}{
	"google.protobuf.Timestamp":   {},
	"google.protobuf.Duration":    {},
	"google.protobuf.Any":         {},
	"google.protobuf.Struct":      {},
	"google.protobuf.Value":       {},
	"google.protobuf.ListValue":   {},
	"google.protobuf.BoolValue":   {},
	"google.protobuf.BytesValue":  {},
	"google.protobuf.DoubleValue": {},
	"google.protobuf.FloatValue":  {},
	"google.protobuf.Int32Value":  {},
	"google.protobuf.Int64Value":  {},
	"google.protobuf.StringValue": {},
	"google.protobuf.UInt32Value": {},
	"google.protobuf.UInt64Value": {},
	"google.protobuf.FieldMask":   {},
	"google.protobuf.Empty":       {},
	"google.type.Decimal":         {},
	"google.type.Date":            {},
}

func resolvePath(message *protogen.Message, viewName, path string, segments []string) (*protogen.Field, error) {
	if segments[0] == "name" {
		return nil, fmt.Errorf("view %q on %s: cannot exclude resource identifier %q", viewName, message.GoIdent.GoName, path)
	}
	if segments[0] == "etag" {
		return nil, fmt.Errorf("view %q on %s: cannot exclude etag %q", viewName, message.GoIdent.GoName, path)
	}

	current := message
	var topField *protogen.Field
	for i := 0; i < len(segments); i++ {
		segment := segments[i]
		if segment == "" {
			return nil, fmt.Errorf("view %q on %s: invalid path %q", viewName, message.GoIdent.GoName, path)
		}
		var matched *protogen.Field
		for _, field := range current.Fields {
			if field.Desc.TextName() == segment {
				matched = field
				break
			}
		}
		if matched == nil {
			return nil, fmt.Errorf("view %q on %s: unknown field %q in path %q", viewName, message.GoIdent.GoName, segment, path)
		}
		if i == 0 {
			topField = matched
		}
		if i < len(segments)-1 {
			if matched.Desc.Kind() != protoreflect.MessageKind || matched.Desc.IsMap() || matched.Message == nil {
				return nil, fmt.Errorf("view %q on %s: cannot traverse through non-message field %q in path %q",
					viewName, message.GoIdent.GoName, segment, path)
			}
			if _, ok := wellKnownLeafTypeSet[matched.Message.Desc.FullName()]; ok {
				return nil, fmt.Errorf("view %q on %s: cannot traverse through well-known leaf type %s at field %q in path %q",
					viewName, message.GoIdent.GoName, matched.Message.Desc.FullName(), segment, path)
			}
			// AIP-161: a repeated field is traversed through `*`, addressing every element.
			if matched.Desc.IsList() {
				if segments[i+1] != pbfieldmask.WildcardPath || i+2 == len(segments) {
					return nil, fmt.Errorf("view %q on %s: repeated field %q must be followed by `*` and a field in path %q",
						viewName, message.GoIdent.GoName, segment, path)
				}
				i++
			}
			current = matched.Message
		}
	}
	return topField, nil
}

// canOmitSQLColumn reports whether omitting the column from SELECT leaves
// model.ToPb() producing the exact proto zero value without errors.
func canOmitSQLColumn(field *protogen.Field, fieldOpts *modelpb.FieldOpts) bool {
	if fieldOpts.GetSkip() || fieldOpts.GetEmbed() || fieldOpts.GetJoin() != nil {
		return false
	}
	if fieldOpts.GetNullable() {
		return true
	}
	if fieldOpts.GetAsJsonBytes() || fieldOpts.GetAsProtoBytes() || fieldOpts.GetPgVector() {
		return false
	}
	if field.Desc.IsMap() || field.Desc.Kind() == protoreflect.MessageKind {
		return false
	}
	return true
}

// canStripJSONBPath reports whether nested paths under field can be stripped
// in SQL via Postgres JSONB `#-`.
func canStripJSONBPath(field *protogen.Field, fieldOpts *modelpb.FieldOpts) bool {
	if fieldOpts.GetSkip() || fieldOpts.GetEmbed() || fieldOpts.GetJoin() != nil {
		return false
	}
	return fieldOpts.GetAsJsonBytes() && !field.Desc.IsList() && !field.Desc.IsMap()
}
