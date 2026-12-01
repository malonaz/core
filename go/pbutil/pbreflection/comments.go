package pbreflection

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	aippb "github.com/malonaz/core/genproto/codegen/aip/v1"
	"github.com/malonaz/core/go/aip"
	"github.com/malonaz/core/go/pbutil"
)

// GetComment returns the named descriptor's comment, completed with what its AIP options imply,
// each @comment(name) in it replaced by the comment of the descriptor it names. What cannot be worked
// out is left out: a schema from ResolveSchema reports it up front.
func (s *Schema) GetComment(name protoreflect.FullName, style CommentStyle) string {
	switch style {
	case CommentStyleFirstLine:
		descriptor, err := s.files.FindDescriptorByName(name)
		if err != nil {
			return ""
		}
		comment, _ := s.leadingDocumentation(descriptor)
		comment, _ = s.expandOverrides(comment, s.leadingDocumentation, []protoreflect.FullName{name})
		before, _, _ := strings.Cut(comment, "\n")
		return before
	case CommentStyleSingleLine:
		comment, _ := s.comment(name)
		return strings.ReplaceAll(comment, "\n", " ")
	default:
		comment, _ := s.comment(name)
		return comment
	}
}

type commentResult struct {
	comment string
	err     error
}

func (s *Schema) comment(name protoreflect.FullName) (string, error) {
	s.mutex.Lock()
	result, ok := s.nameToComment[name]
	s.mutex.Unlock()
	if ok {
		return result.comment, result.err
	}
	if descriptor, err := s.files.FindDescriptorByName(name); err == nil {
		comment, err := s.documentation(descriptor)
		result.comment, result.err = s.expandOverrides(comment, s.documentation, []protoreflect.FullName{name})
		result.err = errors.Join(err, result.err)
	}
	s.mutex.Lock()
	s.nameToComment[name] = result
	s.mutex.Unlock()
	return result.comment, result.err
}

// expandOverrides replaces each @comment(name) with the documentation of the descriptor it names,
// itself expanded. A name already being expanded is left as written: a cycle documents nothing.
func (s *Schema) expandOverrides(comment string, documentation func(protoreflect.Descriptor) (string, error), expanding []protoreflect.FullName) (string, error) {
	var errs []error
	comment = commentOverrideRegexp.ReplaceAllStringFunc(comment, func(match string) string {
		name := protoreflect.FullName(commentOverrideRegexp.FindStringSubmatch(match)[1])
		if slices.Contains(expanding, name) {
			return match
		}
		descriptor, err := s.files.FindDescriptorByName(name)
		if err != nil {
			errs = append(errs, fmt.Errorf("@comment(%s) in %s: target not found", name, expanding[len(expanding)-1]))
			return match
		}
		override, err := documentation(descriptor)
		errs = append(errs, err)
		override, err = s.expandOverrides(override, documentation, append(expanding, name))
		errs = append(errs, err)
		return override
	})
	return comment, errors.Join(errs...)
}

// leadingDocumentation returns as much of the descriptor's documentation as its first line needs:
// a method's AIP documentation follows its source comment, so it is worked out only without one.
func (s *Schema) leadingDocumentation(descriptor protoreflect.Descriptor) (string, error) {
	if _, ok := descriptor.(protoreflect.MethodDescriptor); ok {
		if comment := s.sourceComment(descriptor); comment != "" {
			return comment, nil
		}
	}
	return s.documentation(descriptor)
}

// documentation returns the descriptor's source comment, completed with what its AIP options imply
// unless the comment is taken from another descriptor.
func (s *Schema) documentation(descriptor protoreflect.Descriptor) (string, error) {
	comment := s.sourceComment(descriptor)
	if commentOverrideRegexp.MatchString(comment) {
		return comment, nil
	}
	switch descriptor := descriptor.(type) {
	case protoreflect.EnumDescriptor:
		values := descriptor.Values()
		valueNames := make([]string, values.Len())
		for i := range valueNames {
			valueNames[i] = string(values.Get(i).Name())
		}
		valuesDoc := "Values: " + strings.Join(valueNames, ", ")
		if comment == "" {
			return valuesDoc, nil
		}
		return comment + "\n" + valuesDoc, nil
	case protoreflect.MethodDescriptor:
		return s.methodDocumentation(descriptor, comment)
	case protoreflect.FieldDescriptor:
		return s.fieldDocumentation(descriptor, comment)
	}
	return comment, nil
}

func (s *Schema) sourceComment(descriptor protoreflect.Descriptor) string {
	var location protoreflect.SourceLocation
	if locations := descriptor.ParentFile().SourceLocations(); locations.Len() > 0 || s.sourceInfo == nil {
		location = locations.ByDescriptor(descriptor)
	} else {
		location = s.sourceInfo.location(descriptor)
	}
	if comment := trimCommentLines(location.LeadingComments); comment != "" {
		return comment
	}
	return trimCommentLines(location.TrailingComments)
}

func trimCommentLines(s string) string {
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		lines[i] = strings.TrimSpace(line)
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

// option reads an option, nil when unset.
func option[T any](options proto.Message, extensionType protoreflect.ExtensionType) (T, error) {
	value, err := pbutil.GetExtension[T](options, extensionType)
	if errors.Is(err, pbutil.ErrExtensionNotFound) {
		return value, nil
	}
	return value, err
}

// inputOwner returns the method whose request documents the input message's fields: of the methods
// taking it, those not borrowing another's comment, the first by name.
func (s *Schema) inputOwner(input protoreflect.MessageDescriptor) protoreflect.MethodDescriptor {
	var owner protoreflect.MethodDescriptor
	for _, method := range s.inputToMethods()[input.FullName()] {
		if commentOverrideRegexp.MatchString(s.sourceComment(method)) {
			continue
		}
		if owner == nil || method.FullName() < owner.FullName() {
			owner = method
		}
	}
	return owner
}

// filterablePaths returns the top-level fields a standard method filters its resource on, or the
// option's paths for another method. A wildcard resource expands to every leaf, which would dominate
// the documentation (57 paths for Contact): nested fields are documented as reachable with dot
// notation instead.
func (s *Schema) filterablePaths(method protoreflect.MethodDescriptor, filteringOptions *aippb.FilteringOptions) ([]string, error) {
	methodType, err := s.GetStandardMethodType(method.FullName())
	if err != nil || methodType == StandardMethodTypeUnspecified {
		return filteringOptions.GetPaths(), err
	}
	_, resource, err := s.standardMethod(method)
	if err != nil {
		return nil, err
	}
	if resource == nil {
		return nil, fmt.Errorf("could not find resource message descriptor for method %s", method.FullName())
	}
	tree, err := aip.BuildResourceTreeFromDescriptor(
		resource,
		aip.WithAllowedPaths(filteringOptions.GetPaths()),
		aip.WithMaxDepth(3),
		aip.WithRegistry(s.files),
	)
	if err != nil {
		return nil, err
	}
	var paths []string
	for node := range tree.FilterableNodes() {
		if node.Depth == 0 {
			paths = append(paths, node.Path)
		}
	}
	return paths, nil
}

func (s *Schema) methodDocumentation(method protoreflect.MethodDescriptor, comment string) (string, error) {
	inputOptions := method.Input().Options()
	filteringOptions, errFiltering := option[*aippb.FilteringOptions](inputOptions, aippb.E_Filtering)
	orderingOptions, errOrdering := option[*aippb.OrderingOptions](inputOptions, aippb.E_Ordering)
	paginationOptions, errPagination := option[*aippb.PaginationOptions](inputOptions, aippb.E_Pagination)
	updateOptions, errUpdate := option[*aippb.UpdateOptions](inputOptions, aippb.E_Update)
	_, resource, errResource := s.standardMethod(method)
	if err := errors.Join(errFiltering, errOrdering, errPagination, errUpdate, errResource); err != nil {
		return comment, err
	}

	var extras []string
	if len(filteringOptions.GetPaths()) > 0 {
		paths := filteringOptions.GetPaths()
		if s.inputOwner(method.Input()) == method {
			var err error
			if paths, err = s.filterablePaths(method, filteringOptions); err != nil {
				return comment, err
			}
		}
		extras = append(extras, formatFilteringDoc(resource, paths))
	}
	if len(orderingOptions.GetPaths()) > 0 {
		extras = append(extras, formatOrderingDoc(orderingOptions.GetPaths(), orderingOptions.GetDefault()))
	}
	if paginationOptions != nil {
		extras = append(extras, formatPaginationDoc(paginationOptions.GetDefaultPageSize()))
	}
	if len(updateOptions.GetPaths()) > 0 {
		extras = append(extras, formatUpdateDoc(updateOptions.GetPaths()))
	}
	extras = slices.DeleteFunc(extras, func(extra string) bool { return strings.Contains(comment, extra) })
	if len(extras) == 0 {
		return comment, nil
	}
	if comment != "" {
		comment += "\n\n"
	}
	return comment + strings.Join(extras, "\n\n"), nil
}

// fieldDocumentation documents the AIP fields of a request with its options.
func (s *Schema) fieldDocumentation(field protoreflect.FieldDescriptor, comment string) (string, error) {
	input, ok := field.Parent().(protoreflect.MessageDescriptor)
	if !ok {
		return comment, nil
	}
	switch field.Name() {
	case "parent", "filter", "order_by", "page_size", "update_mask":
	default:
		return comment, nil
	}
	owner := s.inputOwner(input)
	if owner == nil {
		return comment, nil
	}
	inputOptions := input.Options()
	switch field.Name() {
	case "parent":
		formatsDoc, err := s.parentFormatsDoc(field)
		return comment + formatsDoc, err
	case "filter":
		filteringOptions, err := option[*aippb.FilteringOptions](inputOptions, aippb.E_Filtering)
		if err != nil || len(filteringOptions.GetPaths()) == 0 {
			return comment, err
		}
		paths, err := s.filterablePaths(owner, filteringOptions)
		if err != nil {
			return comment, err
		}
		return fmt.Sprintf("Filter by top-level field: %s. Nested fields are also filterable via dot notation.", strings.Join(paths, ", ")), nil
	case "order_by":
		orderingOptions, err := option[*aippb.OrderingOptions](inputOptions, aippb.E_Ordering)
		if err != nil || len(orderingOptions.GetPaths()) == 0 {
			return comment, err
		}
		return fmt.Sprintf("Order by: %s (default: %s)", strings.Join(orderingOptions.GetPaths(), ", "), orderingOptions.GetDefault()), nil
	case "page_size":
		paginationOptions, err := option[*aippb.PaginationOptions](inputOptions, aippb.E_Pagination)
		if err != nil || paginationOptions == nil {
			return comment, err
		}
		return fmt.Sprintf("Page size (default: %d)", paginationOptions.GetDefaultPageSize()), nil
	default:
		updateOptions, err := option[*aippb.UpdateOptions](inputOptions, aippb.E_Update)
		if err != nil || len(updateOptions.GetPaths()) == 0 {
			return comment, err
		}
		return fmt.Sprintf("Updatable fields: %s", strings.Join(updateOptions.GetPaths(), ", ")), nil
	}
}

// ParentFormats returns the wildcard formats a parent field accepts: every pattern of the resource
// it references (type), or the parents its child's patterns imply (child_type).
func (s *Schema) ParentFormats(field protoreflect.FieldDescriptor) ([]string, error) {
	resourceReference, err := option[*annotations.ResourceReference](field.Options(), annotations.E_ResourceReference)
	if err != nil {
		return nil, err
	}
	var parentPatterns []string
	switch {
	case resourceReference.GetType() != "":
		resourceDescriptor, err := s.GetResourceDescriptor(resourceReference.GetType())
		if err != nil {
			return nil, err
		}
		parentPatterns = resourceDescriptor.GetPattern()
	case resourceReference.GetChildType() != "":
		resourceDescriptor, err := s.GetResourceDescriptor(resourceReference.GetChildType())
		if err != nil {
			return nil, err
		}
		parentPatterns = parentPatternsOf(resourceDescriptor)
	}
	return wildcardFormats(parentPatterns), nil
}

// parentFormatsDoc documents the formats a parent field accepts.
func (s *Schema) parentFormatsDoc(field protoreflect.FieldDescriptor) (string, error) {
	formats, err := s.ParentFormats(field)
	if err != nil {
		return "", err
	}
	switch len(formats) {
	case 0:
		return "", nil
	case 1:
		return fmt.Sprintf("\nWildcard '-' can be used for any segment: e.g. %s", formats[0]), nil
	default:
		return fmt.Sprintf("\nAccepted parent formats (wildcard '-' can be used for any segment): %s", strings.Join(formats, ", ")), nil
	}
}

// parentPatternsOf returns the parent name pattern of each of the resource's
// patterns, i.e. each pattern with the resource's own trailing segments
// removed. Non-singleton patterns end in "collection/{id}" (two segments);
// singleton patterns end in a literal segment (one segment).
func parentPatternsOf(resourceDescriptor *annotations.ResourceDescriptor) []string {
	seen := map[string]bool{}
	var parents []string
	for _, pattern := range resourceDescriptor.GetPattern() {
		segments := strings.Split(pattern, "/")
		strip := 2
		if !strings.HasSuffix(segments[len(segments)-1], "}") {
			strip = 1
		}
		if len(segments) <= strip {
			continue
		}
		parent := strings.Join(segments[:len(segments)-strip], "/")
		if seen[parent] {
			continue
		}
		seen[parent] = true
		parents = append(parents, parent)
	}
	return parents
}

// wildcardFormats returns the deduplicated wildcard form of each pattern,
// with every variable segment replaced by '-'.
func wildcardFormats(patterns []string) []string {
	seen := map[string]bool{}
	var formats []string
	for _, pattern := range patterns {
		format := resourcePatternWildcard.ReplaceAllString(pattern, "-")
		if seen[format] {
			continue
		}
		seen[format] = true
		formats = append(formats, format)
	}
	return formats
}

func formatFilteringDoc(resourceMsg protoreflect.MessageDescriptor, paths []string) string {
	var examples []string

	if resourceMsg != nil {
		var hasString, hasBool, hasEnum, hasTimestamp, hasDuration, hasDecimal, hasDate bool

		pathSet := make(map[string]struct{})
		for _, p := range paths {
			pathSet[p] = struct{}{}
		}

		fields := resourceMsg.Fields()
		for i := 0; i < fields.Len(); i++ {
			field := fields.Get(i)
			name := string(field.Name())
			if _, ok := pathSet[name]; !ok {
				continue
			}

			switch field.Kind() {
			case protoreflect.StringKind:
				if !hasString {
					examples = append(examples, fmt.Sprintf(`%s = "example"`, name))
					hasString = true
				}
			case protoreflect.BoolKind:
				if !hasBool {
					examples = append(examples, name)
					hasBool = true
				}
			case protoreflect.EnumKind:
				if !hasEnum {
					enumVals := field.Enum().Values()
					if enumVals.Len() > 1 {
						examples = append(examples, fmt.Sprintf(`%s = %s`, name, enumVals.Get(1).Name()))
					}
					hasEnum = true
				}
			case protoreflect.MessageKind:
				switch field.Message().FullName() {
				case "google.protobuf.Timestamp":
					if !hasTimestamp {
						examples = append(examples, fmt.Sprintf(`%s > "2024-01-01T00:00:00Z"`, name))
						hasTimestamp = true
					}
				case "google.protobuf.Duration":
					if !hasDuration {
						examples = append(examples, fmt.Sprintf(`%s > duration("10s")`, name))
						hasDuration = true
					}
				case "google.type.Decimal":
					if !hasDecimal {
						examples = append(examples, fmt.Sprintf(`%s > 10.25`, name))
						hasDecimal = true
					}
				case "google.type.Date":
					if !hasDate {
						examples = append(examples, fmt.Sprintf(`%s >= "2024-01-01"`, name))
						hasDate = true
					}
				}
			}
		}
	}

	if len(examples) == 0 {
		return fmt.Sprintf(`**Filtering (AIP-160)**
Filterable fields: %s
Only top-level fields are listed. Nested fields are also filterable via dot notation, e.g. metadata.some_field = "value".
Wildcards: '*' supported at leading (field="*suffix"), trailing (field="prefix*"), and middle (field="prefix*suffix") positions.
Note: matching is case-sensitive. Boolean fields use 'field_name' (true) or 'NOT field_name' (false). Enum values are unquoted. Duration fields use duration("10s"). Date fields compare against a "YYYY-MM-DD" string.`, strings.Join(paths, ", "))
	}

	exampleStr := "Examples: " + strings.Join(examples, ", ")
	return fmt.Sprintf(`**Filtering (AIP-160)**
%s
Only top-level fields are listed. Nested fields are also filterable via dot notation, e.g. metadata.some_field = "value".
Wildcards: '*' supported at leading (field="*suffix"), trailing (field="prefix*"), and middle (field="prefix*suffix") positions.
Note: matching is case-sensitive. Boolean fields use 'field_name' (true) or 'NOT field_name' (false). Enum values are unquoted. Duration fields use duration("10s"). Date fields compare against a "YYYY-MM-DD" string.`, exampleStr)
}

func formatOrderingDoc(paths []string, defaultOrder string) string {
	return fmt.Sprintf(`**Ordering (AIP-132)**
Order by: %s
Default: %s
Use 'field desc' for descending order.`, strings.Join(paths, ", "), defaultOrder)
}

func formatPaginationDoc(defaultSize int32) string {
	return fmt.Sprintf(`**Pagination (AIP-158)**
Default page size: %d
Use page_token from response to fetch next page.`, defaultSize)
}

func formatUpdateDoc(paths []string) string {
	return fmt.Sprintf(`**Field Mask (AIP-134)**
Updatable fields: %s
Must use the update mask to specify which fields to update.`, strings.Join(paths, ", "))
}
