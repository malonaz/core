package resource

import (
	"fmt"
	"sort"
	"strings"

	"github.com/huandu/xstrings"
	"go.einride.tech/aip/resourcename"
	annotationspb "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/compiler/protogen"
)

// ParsedPattern is one resource name pattern of a resource, with its variables
// and its position in the resource hierarchy resolved.
type ParsedPattern struct {
	// Resource is the resource this pattern belongs to.
	Resource *ParsedResource
	// Value is the raw pattern, e.g. "organizations/{organization}/shelves/{shelf}".
	Value string
	// Variables are the snake_case pattern variables, e.g. ["organization", "shelf"].
	Variables []string
	// Singleton is true when the pattern ends on a literal segment.
	Singleton bool
	// Parent is the parent resource's pattern prefixing this one; nil at the root.
	Parent *ParsedPattern

	// variableEnds are the end offsets of each variable within Value, retained
	// between the scan and parent-linking phases of Parse.
	variableEnds []int
}

// VariableID returns the pattern's own identifier variable, e.g. "shelfId".
// Singletons have no identifier of their own.
func (p *ParsedPattern) VariableID(goStyle bool) (string, error) {
	if p.Singleton {
		return "", fmt.Errorf("singleton pattern %q has no identifier variable", p.Value)
	}
	val := p.Resource.Desc.Singular + "Id"
	if goStyle {
		return val, nil
	}
	return xstrings.ToSnakeCase(val), nil
}

// VariableIDs returns the comma-separated identifier variables of the pattern.
func (p *ParsedPattern) VariableIDs(goStyle bool) string {
	vals := make([]string, 0, len(p.Variables))
	for _, v := range p.Variables {
		val := v + "_id"
		if goStyle {
			val = xstrings.ToCamelCase(val)
		}
		vals = append(vals, val)
	}
	return strings.Join(vals, ", ")
}

// VariableIDPtrs returns the comma-separated addresses of the pattern's identifier variables.
func (p *ParsedPattern) VariableIDPtrs() string {
	vals := make([]string, 0, len(p.Variables))
	for _, v := range p.Variables {
		vals = append(vals, "&"+xstrings.ToCamelCase(v+"_id"))
	}
	return strings.Join(vals, ", ")
}

// ParsedResource is a fully resolved resource with its patterns and children.
type ParsedResource struct {
	Desc     *annotationspb.ResourceDescriptor
	Type     string
	Patterns []*ParsedPattern
	Children []*ParsedResource
}

// SinglePattern returns the resource's only pattern. Generators that do not
// yet support multi-pattern resources use this as an explicit guard.
func (pr *ParsedResource) SinglePattern() (*ParsedPattern, error) {
	if len(pr.Patterns) != 1 {
		return nil, fmt.Errorf("resource %s has %d patterns; multi-pattern resources are not supported here", pr.Desc.Type, len(pr.Patterns))
	}
	return pr.Patterns[0], nil
}

// UnionVariable is a variable in the union of a resource's pattern variables.
type UnionVariable struct {
	// Name is the snake_case variable name.
	Name string
	// Shared is true when the variable appears in every pattern of the resource.
	Shared bool
}

// Singleton reports whether every pattern of the resource is a singleton.
func (pr *ParsedResource) Singleton() bool {
	if len(pr.Patterns) == 0 {
		return false
	}
	for _, pattern := range pr.Patterns {
		if !pattern.Singleton {
			return false
		}
	}
	return true
}

// UnionVariables returns the union of the pattern variables across all
// patterns of the resource. Variables are ordered by first appearance across
// patterns; for collection resources the resource's own identifier is always
// last. Singletons have no own identifier and may have multiple patterns when
// all patterns are singletons.
func (pr *ParsedResource) UnionVariables() ([]UnionVariable, error) {
	if len(pr.Patterns) == 0 {
		return nil, fmt.Errorf("resource %s has no patterns", pr.Desc.Type)
	}
	if len(pr.Patterns) == 1 {
		pattern := pr.Patterns[0]
		variables := make([]UnionVariable, len(pattern.Variables))
		for i, variable := range pattern.Variables {
			variables[i] = UnionVariable{Name: variable, Shared: true}
		}
		return variables, nil
	}
	allSingletons := true
	anySingleton := false
	for _, pattern := range pr.Patterns {
		if pattern.Singleton {
			anySingleton = true
		} else {
			allSingletons = false
		}
		if len(pattern.Variables) == 0 {
			return nil, fmt.Errorf("pattern %q of resource %s has no variables", pattern.Value, pr.Desc.Type)
		}
	}
	if anySingleton && !allSingletons {
		return nil, fmt.Errorf("resource %s mixes singleton and collection patterns", pr.Desc.Type)
	}

	if allSingletons {
		variableToCount := map[string]int{}
		var order []string
		for _, pattern := range pr.Patterns {
			seen := map[string]bool{}
			for _, variable := range pattern.Variables {
				if seen[variable] {
					return nil, fmt.Errorf("pattern %q of resource %s repeats variable %q", pattern.Value, pr.Desc.Type, variable)
				}
				seen[variable] = true
				if variableToCount[variable] == 0 {
					order = append(order, variable)
				}
				variableToCount[variable]++
			}
		}
		variables := make([]UnionVariable, 0, len(order))
		for _, variable := range order {
			variables = append(variables, UnionVariable{Name: variable, Shared: variableToCount[variable] == len(pr.Patterns)})
		}
		return variables, nil
	}

	// All patterns must end on the same identifier variable.
	ownID := pr.Patterns[0].Variables[len(pr.Patterns[0].Variables)-1]
	variableToCount := map[string]int{}
	var order []string
	for _, pattern := range pr.Patterns {
		lastVariable := pattern.Variables[len(pattern.Variables)-1]
		if lastVariable != ownID {
			return nil, fmt.Errorf("patterns of resource %s disagree on the identifier variable: %q vs %q", pr.Desc.Type, ownID, lastVariable)
		}
		seen := map[string]bool{}
		for _, variable := range pattern.Variables {
			if seen[variable] {
				return nil, fmt.Errorf("pattern %q of resource %s repeats variable %q", pattern.Value, pr.Desc.Type, variable)
			}
			seen[variable] = true
			if variableToCount[variable] == 0 && variable != ownID {
				order = append(order, variable)
			}
			variableToCount[variable]++
		}
	}

	variables := make([]UnionVariable, 0, len(order)+1)
	for _, variable := range order {
		variables = append(variables, UnionVariable{Name: variable, Shared: variableToCount[variable] == len(pr.Patterns)})
	}
	variables = append(variables, UnionVariable{Name: ownID, Shared: true})
	return variables, nil
}

func (pr *ParsedResource) patternByValue(value string) *ParsedPattern {
	for _, pattern := range pr.Patterns {
		if pattern.Value == value {
			return pattern
		}
	}
	return nil
}

func (pr *ParsedResource) SingularGoName() string {
	return xstrings.ToPascalCase(pr.Desc.Singular)
}

func (pr *ParsedResource) PluralGoName() string {
	return xstrings.ToPascalCase(pr.Desc.Plural)
}

func (pr *ParsedResource) SingularSnakeCase() string {
	return xstrings.ToSnakeCase(pr.Desc.Singular)
}

// Parse recursively resolves a resource descriptor into a ParsedResource.
//
// Parsing runs in three phases. The resource is memoized and all of its
// patterns are scanned *before* any recursive resolution, so that resources
// reached through a parent/child cycle (e.g. Author → Organization → Note →
// Author) always observe a complete pattern set. Parent links and children
// are filled in afterwards; back-edges to in-progress resources are safe
// because everything is completed by the time the outermost Parse returns.
func Parse(reg *Registry, resourceDescriptor *annotationspb.ResourceDescriptor) (*ParsedResource, error) {
	if val, ok := reg.ParsedResourceTypeToParsedResource[resourceDescriptor.Type]; ok {
		return val, nil
	}

	if resourceDescriptor.Singular == "" {
		return nil, fmt.Errorf("resource descriptor %s must define `singular`", resourceDescriptor.Type)
	}
	if resourceDescriptor.Plural == "" {
		return nil, fmt.Errorf("resource descriptor %s must define `plural`", resourceDescriptor.Type)
	}
	t := resourceDescriptor.GetType()
	if t == "" {
		return nil, fmt.Errorf("no resource type")
	}
	if len(resourceDescriptor.Pattern) == 0 {
		return nil, fmt.Errorf("resource descriptor %s declares no patterns", resourceDescriptor.Type)
	}

	parsedResource := &ParsedResource{
		Desc: resourceDescriptor,
		Type: t[strings.LastIndexByte(t, '/')+1:],
	}
	reg.ParsedResourceTypeToParsedResource[resourceDescriptor.Type] = parsedResource

	// Phase 1: scan all patterns. No recursion happens here.
	for _, pattern := range resourceDescriptor.Pattern {
		variables, variableEnds, singleton, err := scanPattern(reg, pattern)
		if err != nil {
			return nil, fmt.Errorf("parsing pattern %q of resource %s: %w", pattern, resourceDescriptor.Type, err)
		}
		parsedResource.Patterns = append(parsedResource.Patterns, &ParsedPattern{
			Resource:     parsedResource,
			Value:        pattern,
			Variables:    variables,
			Singleton:    singleton,
			variableEnds: variableEnds,
		})
	}

	// Phase 2: link each pattern to its parent pattern (may recurse).
	for _, parsedPattern := range parsedResource.Patterns {
		if err := linkParentPattern(reg, parsedPattern); err != nil {
			return nil, fmt.Errorf("parsing pattern %q of resource %s: %w", parsedPattern.Value, resourceDescriptor.Type, err)
		}
	}

	// Phase 3: resolve children (may recurse).
	for childResourceType := range reg.ResourceTypeToChildResourceTypeSet[resourceDescriptor.Type] {
		childResourceDescriptor, ok := reg.ResourceTypeToResourceDescriptor[childResourceType]
		if !ok {
			return nil, fmt.Errorf("resource descriptor %s not found", childResourceType)
		}
		child, err := Parse(reg, childResourceDescriptor)
		if err != nil {
			return nil, fmt.Errorf("parsing (child) resource descriptor %s: %w", childResourceType, err)
		}
		parsedResource.Children = append(parsedResource.Children, child)
	}

	sort.Slice(parsedResource.Children, func(i, j int) bool {
		return parsedResource.Children[i].Type < parsedResource.Children[j].Type
	})
	return parsedResource, nil
}

// linkParentPattern resolves the parent resource's pattern prefixing the given
// pattern, if any, and links it. Candidate prefixes are tried most specific
// first; the first one backed by a registered resource wins.
func linkParentPattern(reg *Registry, parsedPattern *ParsedPattern) error {
	ends := parentPatternEnds(parsedPattern.Value, parsedPattern.variableEnds, parsedPattern.Singleton)
	if len(ends) == 0 {
		return nil
	}
	var lastErr error
	for _, end := range ends {
		parentPatternValue := parsedPattern.Value[:end]
		parentDescriptor, ok := reg.ResourcePatternToResourceDescriptor[parentPatternValue]
		if !ok {
			lastErr = fmt.Errorf("no resource descriptor found for parent pattern %q", parentPatternValue)
			continue
		}
		parentResource, err := Parse(reg, parentDescriptor)
		if err != nil {
			return fmt.Errorf("parsing (parent) resource descriptor %s: %w", parentDescriptor.Type, err)
		}
		parentPattern := parentResource.patternByValue(parentPatternValue)
		if parentPattern == nil {
			return fmt.Errorf("parent resource %s does not declare pattern %q", parentDescriptor.Type, parentPatternValue)
		}
		parsedPattern.Parent = parentPattern
		return nil
	}
	return lastErr
}

// scanPattern resolves a pattern's variables from the registered sub-pattern
// descriptors, alongside each variable's end offset within the pattern and
// whether the pattern is a singleton (i.e. it ends on a literal segment).
func scanPattern(reg *Registry, pattern string) (variables []string, variableEnds []int, singleton bool, err error) {
	var sc resourcename.Scanner
	sc.Init(pattern)
	lastSegmentIsVariable := false
	for sc.Scan() {
		if !sc.Segment().IsVariable() {
			lastSegmentIsVariable = false
			continue
		}
		subPattern := pattern[:sc.End()]
		rd, ok := reg.ResourcePatternToResourceDescriptor[subPattern]
		if !ok {
			return nil, nil, false, fmt.Errorf("no resource descriptor found for sub-pattern %q in pattern %q", subPattern, pattern)
		}
		variables = append(variables, xstrings.ToSnakeCase(rd.Singular))
		variableEnds = append(variableEnds, sc.End())
		lastSegmentIsVariable = true
	}
	return variables, variableEnds, !lastSegmentIsVariable, nil
}

// parentPatternEnds returns candidate end offsets of the pattern prefix
// identifying the immediate parent, most specific first. A collection
// resource may be parented by a singleton sitting on literal segments, e.g.
// ".../contacts/{contact}/activity/events/{event}" is parented by
// ".../contacts/{contact}/activity", so the prefix obtained by stripping the
// final "collection/{id}" segment pair is tried before the variable-based prefix.
func parentPatternEnds(pattern string, variableEnds []int, singleton bool) []int {
	if singleton {
		if len(variableEnds) == 0 {
			return nil
		}
		return []int{variableEnds[len(variableEnds)-1]}
	}
	if len(variableEnds) == 0 {
		return nil
	}

	var sc resourcename.Scanner
	sc.Init(pattern)
	var segmentEnds []int
	for sc.Scan() {
		segmentEnds = append(segmentEnds, sc.End())
	}

	var ends []int
	// Prefix obtained by stripping the final "collection/{id}" segment pair.
	if len(segmentEnds) >= 3 {
		ends = append(ends, segmentEnds[len(segmentEnds)-3])
	}
	// Prefix ending at the second-to-last variable, kept as a fallback for
	// patterns whose literal-segment prefix is not a registered resource.
	if len(variableEnds) >= 2 {
		end := variableEnds[len(variableEnds)-2]
		if len(ends) == 0 || ends[0] != end {
			ends = append(ends, end)
		}
	}
	return ends
}

// ParseFromMessage resolves a ParsedResource from a protogen message.
func ParseFromMessage(message *protogen.Message) (*ParsedResource, error) {
	pkg := message.Desc.ParentFile().Package()
	reg := GetOrCreateRegistry(pkg)
	messageType := string(message.Desc.FullName())
	resourceDescriptor, ok := reg.MessageTypeToResourceDescriptor[messageType]
	if !ok {
		return nil, fmt.Errorf("no resource descriptor found for message type %s", messageType)
	}
	return Parse(reg, resourceDescriptor)
}

// GetMessageByResourceType finds a message across all registries by resource type.
func GetMessageByResourceType(resourceType string) (*protogen.Message, error) {
	for _, registry := range PackageToRegistry {
		message, ok := registry.ResourceTypeToMessage[resourceType]
		if ok {
			return message, nil
		}
	}
	return nil, fmt.Errorf("could not find message %q", resourceType)
}

// LiteralSegmentCount returns the number of literal (non-variable) segments of the pattern.
func LiteralSegmentCount(pattern *ParsedPattern) int {
	return strings.Count(pattern.Value, "/") + 1 - len(pattern.Variables)
}

// SortPatternsBySpecificity orders patterns so a name matching several
// patterns hits the most specific one first: more literal segments first.
// Patterns with different segment counts never both match a name, so the
// sort is stable to otherwise preserve declaration order.
func SortPatternsBySpecificity(patterns []*ParsedPattern) []*ParsedPattern {
	sorted := make([]*ParsedPattern, len(patterns))
	copy(sorted, patterns)
	sort.SliceStable(sorted, func(i, j int) bool {
		return LiteralSegmentCount(sorted[i]) > LiteralSegmentCount(sorted[j])
	})
	return sorted
}
