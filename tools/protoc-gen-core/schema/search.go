package schema

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/huandu/xstrings"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/reflect/protoreflect"

	aippb "github.com/malonaz/core/genproto/codegen/aip/v1"
	modelpb "github.com/malonaz/core/genproto/codegen/model/v1"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/tools/protoc-gen-core/resource"
)

// SearchDocumentColumn is the database column holding a searchable resource's
// tsvector document. Migrations must declare it as a stored generated column
// whose expression matches the codegen-emitted SearchDocumentExpression.
const SearchDocumentColumn = "search_document"

// SearchArrayToStringFunction is an IMMUTABLE wrapper around array_to_string
// (which is only STABLE and therefore unusable in generated columns) that
// migrations must declare alongside array-bearing search documents:
//
//	CREATE OR REPLACE FUNCTION core_array_to_string(text[], text) RETURNS text
//	LANGUAGE sql IMMUTABLE PARALLEL SAFE
//	AS $$ SELECT array_to_string($1, $2) $$;
const SearchArrayToStringFunction = "core_array_to_string"

// SearchPhoneNumberTokensFunction is an IMMUTABLE function emitting, for each
// space-separated phone number, every suffix (length >= 3) of its digits-only
// form — so any fragment of a number prefix-matches a token. Migrations using
// SPLIT_PHONE_NUMBER search fields must declare it:
//
//	CREATE OR REPLACE FUNCTION core_phone_number_tokens(text) RETURNS text
//	LANGUAGE sql IMMUTABLE PARALLEL SAFE
//	AS $$
//	SELECT string_agg(substr(d.digits, s.pos), ' ')
//	FROM unnest(string_to_array($1, ' ')) AS e(elem)
//	CROSS JOIN LATERAL (SELECT regexp_replace(e.elem, '[^0-9]', '', 'g') AS digits) d
//	CROSS JOIN LATERAL generate_series(1, length(d.digits) - 2) AS s(pos)
//	$$;
const SearchPhoneNumberTokensFunction = "core_phone_number_tokens"

// SearchJSONBPathTextFunction is an IMMUTABLE function space-joining the
// values a jsonpath selects, as unescaped text. Search fields traversing
// repeated message fields need it: plain JSONB extraction cannot fan out over
// arrays, and jsonb_path_query is set-returning, unusable in generated
// columns. Migrations using such fields must declare it:
//
//	CREATE OR REPLACE FUNCTION core_jsonb_path_text(jsonb, jsonpath) RETURNS text
//	LANGUAGE sql IMMUTABLE PARALLEL SAFE
//	AS $$ SELECT coalesce(string_agg(j #>> '{}', ' '), '') FROM jsonb_path_query($1, $2) AS j $$;
const SearchJSONBPathTextFunction = "core_jsonb_path_text"

// DefaultTextSearchConfig parses search documents and queries unless a resource
// names another text search configuration: lowercased words, no stemming.
const DefaultTextSearchConfig = "simple"

// SearchIDSnippetPath is the snippet path of an `id` search field's matches:
// the same key on every resource.
const SearchIDSnippetPath = "id"

// SearchDocument resolves a resource message's search options: the SQL
// expression composing its tsvector search document, the ancestor it is also
// searched by and the fields headlined into snippets. Returns nil when the
// message declares no search option.
func SearchDocument(message *protogen.Message) (*SearchDoc, error) {
	searchOptions, err := searchOptionsOf(message)
	if err != nil || searchOptions == nil {
		return nil, err
	}
	parsedResource, err := resource.ParseFromMessage(message)
	if err != nil {
		return nil, fmt.Errorf("search options on %s: %w", message.GoIdent.GoName, err)
	}
	source, err := resolveJoinSource(parsedResource.Desc.GetType())
	if err != nil {
		return nil, err
	}
	config := textSearchConfig(searchOptions)
	expression, snippetFields, err := searchFields(source, searchOptions, config, "")
	if err != nil {
		return nil, err
	}
	searchDoc := &SearchDoc{Expression: expression, Config: config, SnippetFields: snippetFields}

	if searchOptions.GetAncestor() != "" {
		if searchDoc.Ancestor, snippetFields, err = searchAncestor(parsedResource, searchOptions.GetAncestor(), config); err != nil {
			return nil, fmt.Errorf("search ancestor of %s: %w", message.GoIdent.GoName, err)
		}
		searchDoc.SnippetFields = append(searchDoc.SnippetFields, snippetFields...)
	}

	// Snippet paths key the response: a resource field named "id" would clash with the id selector.
	snippetPaths := map[string]bool{}
	for _, snippetField := range searchDoc.SnippetFields {
		if snippetPaths[snippetField.Path] {
			return nil, fmt.Errorf("search field %q on %s is declared twice", snippetField.Path, message.GoIdent.GoName)
		}
		snippetPaths[snippetField.Path] = true
	}
	// Snippet matches surface in field-weight order (A first), declaration
	// order breaking ties: the resource's own fields before its ancestor's.
	sort.SliceStable(searchDoc.SnippetFields, func(i, j int) bool {
		return searchDoc.SnippetFields[i].Weight < searchDoc.SnippetFields[j].Weight
	})
	return searchDoc, nil
}

// searchOptionsOf returns a message's search options, nil when it declares none.
func searchOptionsOf(message *protogen.Message) (*aippb.SearchOptions, error) {
	searchOptions, err := pbutil.GetExtension[*aippb.SearchOptions](message.Desc.Options(), aippb.E_Search)
	if err != nil {
		if errors.Is(err, pbutil.ErrExtensionNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("getting search options for %s: %w", message.GoIdent.GoName, err)
	}
	return searchOptions, nil
}

// textSearchConfig returns the text search configuration a resource's search options name. Its
// buf.validate pattern, checked with the options, keeps it an identifier: it is spliced into SQL.
func textSearchConfig(searchOptions *aippb.SearchOptions) string {
	if config := searchOptions.GetTextSearchConfig(); config != "" {
		return config
	}
	return DefaultTextSearchConfig
}

// searchFields resolves a resource's search fields into the expression
// composing its search document under the text search configuration and the
// fields headlined into snippets, their paths under pathPrefix.
func searchFields(source *joinSource, searchOptions *aippb.SearchOptions, config, pathPrefix string) (string, []SnippetField, error) {
	message := source.message
	// Queries reach the resource's row under its bare table name, ancestor joins included.
	columnPrefix := TableOf(source.resource, source.modelOpts).Name + "."

	expressions := make([]string, 0, len(searchOptions.GetFields()))
	snippetFields := make([]SnippetField, 0, len(searchOptions.GetFields()))
	for _, searchField := range searchOptions.GetFields() {
		snippetField := SnippetField{Path: searchField.GetPath(), ID: searchField.GetId(), Weight: weightLetter(searchField.GetWeight()), MaxLength: searchField.GetMaxLength()}
		if snippetField.ID {
			if searchField.GetSplit() != aippb.SearchOptions_SPLIT_UNSPECIFIED {
				return "", nil, fmt.Errorf("search field id on %s takes no split", message.GoIdent.GoName)
			}
			if snippetField.MaxLength != 0 {
				return "", nil, fmt.Errorf("search field id on %s takes no max_length", message.GoIdent.GoName)
			}
			snippetField.Path = SearchIDSnippetPath
		}

		// The document's base text, distinct from the snippet's, which is
		// unusable in a generated column.
		var base string
		var err error
		if snippetField.ID {
			base, err = resourceIDColumn(message, "")
		} else {
			base, _, err = searchFieldBase(message, snippetField.Path, "")
		}
		if err != nil {
			return "", nil, err
		}
		expression, err := applySplit(capLength(base, snippetField.MaxLength), searchField.GetSplit())
		if err != nil {
			return "", nil, fmt.Errorf("search field %q on %s: %w", snippetField.Path, message.GoIdent.GoName, err)
		}
		expressions = append(expressions, fmt.Sprintf(
			"setweight(to_tsvector('%s', %s), '%s')", config, expression, weightLetter(searchField.GetWeight()),
		))

		// Every search field is snippet-eligible; the client opts in per
		// request. Snippets headline the raw text (no split variant), or
		// fragments would surface mangled tokenized text.
		if snippetField.Expression, err = snippetExpression(message, snippetField, columnPrefix); err != nil {
			return "", nil, err
		}
		snippetField.Path = pathPrefix + snippetField.Path
		snippetFields = append(snippetFields, snippetField)
	}
	return strings.Join(expressions, " || "), snippetFields, nil
}

// searchAncestor resolves the ancestor a resource is also searched by: the
// join reaching its row, and its snippet fields under its singular, e.g.
// "shelf.display_name". Its documents must be parsed with the resource's
// text search configuration, as one query matches both.
func searchAncestor(parsedResource *resource.ParsedResource, ancestorType, config string) (*Join, []SnippetField, error) {
	pattern, err := parsedResource.SinglePattern()
	if err != nil {
		return nil, nil, err
	}
	ancestor := pattern.Parent
	for ancestor != nil && ancestor.Resource.Desc.GetType() != ancestorType {
		ancestor = ancestor.Parent
	}
	if ancestor == nil {
		return nil, nil, fmt.Errorf("%q is not an ancestor", ancestorType)
	}
	source, err := resolveJoinSource(ancestorType)
	if err != nil {
		return nil, nil, err
	}
	searchOptions, err := searchOptionsOf(source.message)
	if err != nil {
		return nil, nil, err
	}
	if searchOptions == nil {
		return nil, nil, fmt.Errorf("%q declares no search options", ancestorType)
	}
	if ancestorConfig := textSearchConfig(searchOptions); ancestorConfig != config {
		return nil, nil, fmt.Errorf("%q parses its document with text search configuration %q, not %q", ancestorType, ancestorConfig, config)
	}
	conditions, err := ancestorJoinConditions(ancestorType)
	if err != nil {
		return nil, nil, err
	}
	table := TableOf(source.resource, source.modelOpts)
	join := &Join{Key: ancestorJoinKey(ancestorType), Table: table, Alias: table.Name, Conditions: conditions}
	_, snippetFields, err := searchFields(source, searchOptions, config, source.resource.SingularSnakeCase()+".")
	return join, snippetFields, err
}

// SearchDoc holds the resolved search document of a resource.
type SearchDoc struct {
	// Expression is the SQL expression composing the tsvector document.
	Expression string
	// Config is the text search configuration parsing the document and queries.
	Config string
	// Ancestor joins the ancestor whose stored search document is matched
	// alongside the resource's own; nil when it is searched by its fields alone.
	Ancestor *Join
	// SnippetFields are the fields producing highlighted snippets in Search
	// responses: the resource's and its ancestor's.
	SnippetFields []SnippetField
}

// SnippetField is one field headlined into a search-result snippet.
type SnippetField struct {
	// Path keys the field's matches in the response: the resource field path,
	// e.g. "biography", SearchIDSnippetPath for the resource ID, or either
	// under the ancestor's singular, e.g. "shelf.display_name".
	Path string
	// ID is true when the field indexes the resource ID rather than a path.
	ID bool
	// Expression is the raw text SQL expression to headline, its columns
	// qualified by the table of the resource declaring the field.
	Expression string
	// Weight is the field's tsvector weight letter (A-D).
	Weight string
	// MaxLength caps the indexed (and headlined) characters; 0 leaves it uncapped.
	MaxLength int32
}

// snippetExpression resolves a snippet field to its raw text SQL expression,
// with column references qualified by the given prefix (see
// SearchFieldExpression).
func snippetExpression(message *protogen.Message, snippetField SnippetField, columnPrefix string) (string, error) {
	if snippetField.ID {
		return resourceIDColumn(message, columnPrefix)
	}
	expression, err := SearchFieldExpression(message, snippetField.Path, columnPrefix)
	if err != nil {
		return "", err
	}
	// Headline the indexed prefix only: matches beyond it are not in the document.
	return capLength(expression, snippetField.MaxLength), nil
}

// capLength truncates a text expression to maxLength characters; 0 leaves it uncapped.
func capLength(expression string, maxLength int32) string {
	if maxLength == 0 {
		return expression
	}
	return fmt.Sprintf("left(%s, %d)", expression, maxLength)
}

// SearchFieldExpression resolves a search field path to the raw text SQL
// expression headlined into snippets, with every column reference qualified
// by the given prefix (e.g. "contact_activity_event."), for use inside
// queries that join other tables where bare column names would be ambiguous.
// Unlike the search document expression, JSONB message/array terminals
// extract only their string leaf values (space-joined) rather than raw JSON
// text — ts_headline fragments must be human-readable. jsonb_path_query is a
// set-returning function, unusable in the stored generated column, but
// snippets are computed per query so it is fine here.
func SearchFieldExpression(message *protogen.Message, path, columnPrefix string) (string, error) {
	base, fansOut, err := searchFieldBase(message, path, columnPrefix)
	if err != nil || fansOut {
		// A fanned-out path already selects string values only.
		return base, err
	}
	terminal, err := resolveSearchField(message, path)
	if err != nil {
		return "", err
	}
	segments := strings.Split(path, ".")
	column := columnPrefix + xstrings.ToSnakeCase(segments[0])
	if len(segments) == 1 {
		fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](terminal.Desc.Options(), modelpb.E_FieldOpts)
		if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
			return "", fmt.Errorf("getting field opts for %s: %w", path, err)
		}
		if isJSONColumn(terminal, fieldOpts) {
			return jsonStringLeaves(column), nil
		}
		return base, nil
	}
	if terminal.Message != nil || terminal.Desc.IsList() {
		return jsonStringLeaves(fmt.Sprintf("%s #> '{%s}'", column, strings.Join(segments[1:], ","))), nil
	}
	return base, nil
}

// jsonStringLeaves returns the string leaves of a JSONB value, space-joined.
func jsonStringLeaves(value string) string {
	return fmt.Sprintf(`coalesce((SELECT string_agg(j #>> '{}', ' ') FROM jsonb_path_query(%s, 'strict $.** ? (@.type() == "string")') AS j), '')`, value)
}

// resolveSearchField walks a search field path and returns its terminal
// field. Validation mirrors searchFieldBase.
func resolveSearchField(message *protogen.Message, path string) (*protogen.Field, error) {
	segments := strings.Split(path, ".")
	field := fieldByName(message, segments[0])
	if field == nil {
		return nil, fmt.Errorf("search field %q not found on %s", path, message.GoIdent.GoName)
	}
	current := field
	for _, segment := range segments[1:] {
		if current.Message == nil {
			return nil, fmt.Errorf("search field %q on %s: segment %q is not a message field", path, message.GoIdent.GoName, segment)
		}
		next := fieldByName(current.Message, segment)
		if next == nil {
			return nil, fmt.Errorf("search field %q on %s: segment %q not found on %s", path, message.GoIdent.GoName, segment, current.Message.GoIdent.GoName)
		}
		current = next
	}
	return current, nil
}

// searchFieldBase resolves a search field path to the raw text SQL expression
// contributing that field to the search document (before split tokenization).
// A dotted path reaches into an as_json_bytes message column via JSONB
// extraction (which is IMMUTABLE, so generated columns keep working). fansOut
// reports a path traversing a repeated message field, whose expression selects
// its string values through a jsonpath (SearchJSONBPathTextFunction).
func searchFieldBase(message *protogen.Message, path, columnPrefix string) (base string, fansOut bool, err error) {
	segments := strings.Split(path, ".")
	field := fieldByName(message, segments[0])
	if field == nil {
		return "", false, fmt.Errorf("search field %q not found on %s", path, message.GoIdent.GoName)
	}

	fieldOpts, err := pbutil.GetExtension[*modelpb.FieldOpts](field.Desc.Options(), modelpb.E_FieldOpts)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return "", false, fmt.Errorf("getting field opts for %s: %w", path, err)
	}
	if fieldOpts.GetJoin() != nil {
		// The search document is a stored generated column: it can only
		// reference columns of its own row, never data projected from a
		// joined table.
		return "", false, fmt.Errorf("search field %q on %s is a joined field: joined fields cannot be indexed into the search document (denormalize the value onto this resource, or search the parent resource instead)", path, message.GoIdent.GoName)
	}

	column := columnPrefix + xstrings.ToSnakeCase(segments[0])
	if len(segments) == 1 {
		if isJSONColumn(field, fieldOpts) {
			// A map or message stored as JSONB: its whole JSON text, keys included, as a message terminal below.
			return fmt.Sprintf("coalesce(%s #>> '{}', '')", column), false, nil
		}
		if field.Desc.Kind() != protoreflect.StringKind || field.Desc.IsMap() {
			return "", false, fmt.Errorf("search field %q on %s must be a string, repeated string, or map or message with as_json_bytes = true", path, message.GoIdent.GoName)
		}
		// Base text: the raw column, arrays joined on spaces, nulls coalesced away.
		if field.Desc.IsList() {
			if fieldOpts.GetNullable() {
				return fmt.Sprintf("%s(coalesce(%s, ARRAY[]::text[]), ' ')", SearchArrayToStringFunction, column), false, nil
			}
			return fmt.Sprintf("%s(%s, ' ')", SearchArrayToStringFunction, column), false, nil
		}
		return fmt.Sprintf("coalesce(%s, '')", column), false, nil
	}

	// Dotted path: the first segment must be a message column stored as JSONB.
	if !fieldOpts.GetAsJsonBytes() || field.Desc.IsMap() || field.Message == nil {
		return "", false, fmt.Errorf("search field %q on %s: first segment %q must be a message field with as_json_bytes = true", path, message.GoIdent.GoName, segments[0])
	}

	// Walk the message definition. JSONB keys are proto field names
	// (pbutil.JSONMarshal sets UseProtoNames), which the segments already are.
	// The jsonpath mirrors the walk, fanning out over repeated fields.
	repeated := field.Desc.IsList()
	jsonPath := "$" + arrayWildcard(field)
	current := field.Message
	for i, segment := range segments[1:] {
		next := fieldByName(current, segment)
		if next == nil {
			return "", false, fmt.Errorf("search field %q on %s: segment %q not found on %s", path, message.GoIdent.GoName, segment, current.GoIdent.GoName)
		}
		jsonPath += "." + segment + arrayWildcard(next)
		terminal := i == len(segments)-2
		if !terminal {
			if next.Message == nil || next.Desc.IsMap() {
				return "", false, fmt.Errorf("search field %q on %s: segment %q on %s is not a message field", path, message.GoIdent.GoName, segment, current.GoIdent.GoName)
			}
			repeated = repeated || next.Desc.IsList()
			current = next.Message
			continue
		}
		// Terminal segment: string, repeated string, or a message (whose whole
		// JSON subtree is indexed: to_tsvector('simple', ...) tokenizes JSON
		// text fine, punctuation and quotes being separators).
		if next.Message == nil && next.Desc.Kind() != protoreflect.StringKind {
			return "", false, fmt.Errorf("search field %q on %s: terminal segment %q must be a string, repeated string or message field", path, message.GoIdent.GoName, segment)
		}
		if repeated && next.Message != nil {
			return "", false, fmt.Errorf("search field %q on %s: a path traversing a repeated field must end in a string or repeated string, not message %q", path, message.GoIdent.GoName, segment)
		}
	}
	if repeated {
		// Lax: elements lacking the key (other oneof variants) select nothing instead of raising.
		return fmt.Sprintf("%s(%s, 'lax %s')", SearchJSONBPathTextFunction, column, jsonPath), true, nil
	}
	return fmt.Sprintf("coalesce(%s #>> '{%s}', '')", column, strings.Join(segments[1:], ",")), false, nil
}

// isJSONColumn reports whether a field is a map or message stored as JSONB.
func isJSONColumn(field *protogen.Field, fieldOpts *modelpb.FieldOpts) bool {
	return fieldOpts.GetAsJsonBytes() && (field.Desc.IsMap() || field.Message != nil)
}

// resourceIDColumn resolves the column holding the resource ID, the last
// segment of its name (the name itself is not stored). It is never null, so
// it needs no coalesce.
func resourceIDColumn(message *protogen.Message, columnPrefix string) (string, error) {
	parsedResource, err := resource.ParseFromMessage(message)
	if err != nil {
		return "", fmt.Errorf("search field id on %s: %w", message.GoIdent.GoName, err)
	}
	for _, pattern := range parsedResource.Patterns {
		if pattern.Singleton {
			return "", fmt.Errorf("search field id on %s: a singleton has no resource ID of its own to index", message.GoIdent.GoName)
		}
	}
	modelOpts, err := pbutil.GetExtension[*modelpb.ModelOpts](message.Desc.Options(), modelpb.E_ModelOpts)
	if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
		return "", fmt.Errorf("getting model_opts for %s: %w", message.GoIdent.GoName, err)
	}
	bindings, err := UnionColumnBindings(parsedResource, modelOpts)
	if err != nil {
		return "", err
	}
	// The resource's own identifier is always the last binding.
	return columnPrefix + bindings[len(bindings)-1].Column, nil
}

// applySplit layers a field's extra tokenization behavior on its raw text expression.
func applySplit(base string, split aippb.SearchOptions_Split) (string, error) {
	switch split {
	case aippb.SearchOptions_SPLIT_UNSPECIFIED:
		return base, nil
	case aippb.SearchOptions_SPLIT_EMAIL_ADDRESS:
		// Index the raw text plus its components: local part, domain labels.
		return fmt.Sprintf("%s || ' ' || translate(%s, '@._-+', '     ')", base, base), nil
	case aippb.SearchOptions_SPLIT_PHONE_NUMBER:
		// Index the raw text plus every digit suffix of each number, so any
		// fragment of a phone number prefix-matches some token (tsquery has
		// no substring matching). Requires SearchPhoneNumberTokensFunction.
		return fmt.Sprintf("%s || ' ' || coalesce(%s(%s), '')", base, SearchPhoneNumberTokensFunction, base), nil
	default:
		return "", fmt.Errorf("unsupported split %v", split)
	}
}

// weightLetter maps a search weight to its postgres tsvector letter,
// defaulting to the lowest relevance.
func weightLetter(weight aippb.SearchOptions_Weight) string {
	switch weight {
	case aippb.SearchOptions_WEIGHT_A:
		return "A"
	case aippb.SearchOptions_WEIGHT_B:
		return "B"
	case aippb.SearchOptions_WEIGHT_C:
		return "C"
	default:
		return "D"
	}
}

// arrayWildcard returns the jsonpath accessor fanning out over a repeated field.
func arrayWildcard(field *protogen.Field) string {
	if field.Desc.IsList() {
		return "[*]"
	}
	return ""
}

func fieldByName(message *protogen.Message, name string) *protogen.Field {
	for _, field := range message.Fields {
		if string(field.Desc.Name()) == name {
			return field
		}
	}
	return nil
}
