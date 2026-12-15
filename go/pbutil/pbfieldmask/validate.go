package pbfieldmask

import (
	"fmt"
	"slices"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// validate validates that the paths in the provided field mask are syntactically valid and
// refer to known fields in the specified message type.
func validate(fm *fieldmaskpb.FieldMask, descriptor protoreflect.MessageDescriptor) error {
	if slices.Contains(fm.GetPaths(), WildcardPath) {
		if len(fm.GetPaths()) != 1 {
			return fmt.Errorf("invalid field path: '*' must not be used with other paths")
		}
		return nil
	}
	for _, path := range fm.GetPaths() {
		if err := validatePath(descriptor, path); err != nil {
			return err
		}
	}
	return nil
}

func validatePath(md protoreflect.MessageDescriptor, path string) error {
	segments, err := parsePathSegments(path)
	if err != nil {
		return fmt.Errorf("invalid field path: %s", path)
	}
	return validateSegments(md, segments, path)
}

func validateSegments(md protoreflect.MessageDescriptor, segments []pathSegment, path string) error {
	var previous protoreflect.FieldDescriptor
	for i, segment := range segments {
		// AIP-161: `*` addresses every element of the repeated message field before it.
		if segment.value == WildcardPath && !segment.quoted {
			if previous == nil || !previous.IsList() || previous.Message() == nil {
				return fmt.Errorf("invalid field path: %s: '*' must follow a repeated message field", path)
			}
			previous = nil
			continue
		}
		if md == nil || segment.quoted {
			return fmt.Errorf("invalid field path: %s", path)
		}

		fd := md.Fields().ByName(protoreflect.Name(segment.value))
		if fd == nil {
			// Could be a map key — check if the parent was a string-keyed map.
			// This case is handled below when we detect a map field and skip
			// validation of the key segment. If we reach here, it's invalid.
			return fmt.Errorf("invalid field path: %s", path)
		}
		previous = fd

		if fd.IsMap() && fd.MapKey().Kind() == protoreflect.StringKind {
			// Remaining segments after the map field name are map key + optional value subpaths.
			if i+1 >= len(segments) {
				// Path ends at the map field itself — valid (full replacement).
				return nil
			}
			// Next segment is treated as a map key (always valid for string keys).
			keyIdx := i + 1
			if keyIdx+1 >= len(segments) {
				// Path is "map_field.key" — valid.
				return nil
			}
			// Masks address "map_field.*" as the whole map, so no deeper path may follow it.
			if segments[keyIdx].value == WildcardPath && !segments[keyIdx].quoted {
				return fmt.Errorf("invalid field path: %s: '*' over map values is not supported", path)
			}
			// Deeper path into map value — value must be a message.
			valueMd := fd.MapValue().Message()
			if valueMd == nil {
				return fmt.Errorf("invalid field path: %s", path)
			}
			return validateSegments(valueMd, segments[keyIdx+1:], path)
		}

		// Advance into nested message.
		md = fd.Message()
		if fd.IsMap() {
			md = fd.MapValue().Message()
		}
	}
	return nil
}
