package pbutil

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
)

// ValidateNoNulBytes reports an error if any string value or map key in message
// contains a NUL byte (\x00). PostgreSQL rejects \x00 in TEXT (SQLSTATE 22021)
// and \u0000 in JSONB (SQLSTATE 22P05). Bytes fields are left unchecked because
// protojson base64-encodes them.
func ValidateNoNulBytes(message proto.Message) error {
	if message == nil {
		return nil
	}
	if path := findNulBytePath(message.ProtoReflect()); path != "" {
		return fmt.Errorf("%s contains a NUL byte", path)
	}
	return nil
}

func findNulBytePath(message protoreflect.Message) string {
	if !message.IsValid() {
		return ""
	}

	var found string
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		name := string(field.Name())
		switch {
		case field.IsMap():
			if subpath := findNulByteInMap(field, value.Map()); subpath != "" {
				found = name + subpath
				return false
			}
		case field.IsList():
			if subpath := findNulByteInList(field, value.List()); subpath != "" {
				found = name + subpath
				return false
			}
		case field.Kind() == protoreflect.StringKind:
			if strings.IndexByte(value.String(), 0) >= 0 {
				found = name
				return false
			}
		case field.Kind() == protoreflect.MessageKind:
			if subpath := findNulBytePath(value.Message()); subpath != "" {
				found = name + "." + subpath
				return false
			}
		}
		return true
	})
	if found != "" {
		return found
	}

	// protojson unpacks registered Any payloads into JSON objects, so NUL bytes
	// inside packed messages (e.g. google.rpc.Status.details) also trigger 22P05.
	if anyMessage, ok := message.Interface().(*anypb.Any); ok && bytes.IndexByte(anyMessage.GetValue(), 0) >= 0 {
		if inner, err := anyMessage.UnmarshalNew(); err == nil {
			if subpath := findNulBytePath(inner.ProtoReflect()); subpath != "" {
				return subpath
			}
		}
	}

	return ""
}

func findNulByteInMap(field protoreflect.FieldDescriptor, mapValue protoreflect.Map) string {
	keyIsString := field.MapKey().Kind() == protoreflect.StringKind
	valueKind := field.MapValue().Kind()

	var found string
	mapValue.Range(func(key protoreflect.MapKey, value protoreflect.Value) bool {
		if keyIsString && strings.IndexByte(key.String(), 0) >= 0 {
			found = fmt.Sprintf("[%q]", key.String())
			return false
		}
		switch valueKind {
		case protoreflect.StringKind:
			if strings.IndexByte(value.String(), 0) >= 0 {
				found = fmt.Sprintf("[%q]", key.String())
				return false
			}
		case protoreflect.MessageKind:
			if subpath := findNulBytePath(value.Message()); subpath != "" {
				found = fmt.Sprintf("[%q].%s", key.String(), subpath)
				return false
			}
		}
		return true
	})
	return found
}

func findNulByteInList(field protoreflect.FieldDescriptor, list protoreflect.List) string {
	switch field.Kind() {
	case protoreflect.StringKind:
		for i := range list.Len() {
			if strings.IndexByte(list.Get(i).String(), 0) >= 0 {
				return fmt.Sprintf("[%d]", i)
			}
		}
	case protoreflect.MessageKind:
		for i := range list.Len() {
			if subpath := findNulBytePath(list.Get(i).Message()); subpath != "" {
				return fmt.Sprintf("[%d].%s", i, subpath)
			}
		}
	}
	return ""
}

// StripNulBytes removes NUL bytes (\x00) from every string value and map key in
// message and reports whether any value was modified. Bytes fields (e.g. inline
// image/document data) are left untouched because protojson base64-encodes them.
func StripNulBytes(message proto.Message) bool {
	if message == nil {
		return false
	}
	return stripNulBytesReflect(message.ProtoReflect())
}

func stripNulBytesReflect(message protoreflect.Message) bool {
	if !message.IsValid() {
		return false
	}

	modified := false
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsMap():
			if stripNulBytesMap(field, value.Map()) {
				modified = true
			}
		case field.IsList():
			if stripNulBytesList(field, value.List()) {
				modified = true
			}
		case field.Kind() == protoreflect.StringKind:
			if cleaned, ok := stripStringNul(value.String()); ok {
				message.Set(field, protoreflect.ValueOfString(cleaned))
				modified = true
			}
		case field.Kind() == protoreflect.MessageKind:
			if stripNulBytesReflect(value.Message()) {
				modified = true
			}
		}
		return true
	})

	// protojson unpacks registered Any payloads into JSON objects, so NUL bytes
	// inside packed messages (e.g. google.rpc.Status.details) also trigger 22P05.
	if anyMessage, ok := message.Interface().(*anypb.Any); ok && bytes.IndexByte(anyMessage.GetValue(), 0) >= 0 {
		if inner, err := anyMessage.UnmarshalNew(); err == nil && stripNulBytesReflect(inner.ProtoReflect()) {
			if err := anypb.MarshalFrom(anyMessage, inner, proto.MarshalOptions{Deterministic: true}); err == nil {
				modified = true
			}
		}
	}

	return modified
}

func stripNulBytesMap(field protoreflect.FieldDescriptor, mapValue protoreflect.Map) bool {
	type rekeyedEntry struct {
		oldKey protoreflect.MapKey
		newKey protoreflect.MapKey
		value  protoreflect.Value
	}
	type updatedEntry struct {
		key   protoreflect.MapKey
		value protoreflect.Value
	}

	keyIsString := field.MapKey().Kind() == protoreflect.StringKind
	valueKind := field.MapValue().Kind()

	var modified bool
	var rekeyed []rekeyedEntry
	var updated []updatedEntry

	mapValue.Range(func(key protoreflect.MapKey, value protoreflect.Value) bool {
		updatedValue := value
		valueChanged := false
		switch valueKind {
		case protoreflect.StringKind:
			if cleaned, ok := stripStringNul(value.String()); ok {
				updatedValue = protoreflect.ValueOfString(cleaned)
				valueChanged = true
			}
		case protoreflect.MessageKind:
			if stripNulBytesReflect(value.Message()) {
				modified = true
			}
		}

		if keyIsString {
			if cleanedKey, ok := stripStringNul(key.String()); ok {
				rekeyed = append(rekeyed, rekeyedEntry{
					oldKey: key,
					newKey: protoreflect.ValueOfString(cleanedKey).MapKey(),
					value:  updatedValue,
				})
				return true
			}
		}

		if valueChanged {
			updated = append(updated, updatedEntry{key: key, value: updatedValue})
		}
		return true
	})

	for _, entry := range updated {
		mapValue.Set(entry.key, entry.value)
		modified = true
	}

	// Sort by oldKey and preserve existing clean keys so collisions are deterministic.
	slices.SortFunc(rekeyed, func(a, b rekeyedEntry) int {
		return cmp.Compare(a.oldKey.String(), b.oldKey.String())
	})
	for _, entry := range rekeyed {
		mapValue.Clear(entry.oldKey)
		modified = true
	}
	for _, entry := range rekeyed {
		if !mapValue.Has(entry.newKey) {
			mapValue.Set(entry.newKey, entry.value)
		}
	}

	return modified
}

func stripNulBytesList(field protoreflect.FieldDescriptor, list protoreflect.List) bool {
	modified := false
	switch field.Kind() {
	case protoreflect.StringKind:
		for i := range list.Len() {
			if cleaned, ok := stripStringNul(list.Get(i).String()); ok {
				list.Set(i, protoreflect.ValueOfString(cleaned))
				modified = true
			}
		}
	case protoreflect.MessageKind:
		for i := range list.Len() {
			if stripNulBytesReflect(list.Get(i).Message()) {
				modified = true
			}
		}
	}
	return modified
}

func stripStringNul(value string) (string, bool) {
	if strings.IndexByte(value, 0) < 0 {
		return value, false
	}
	return strings.ReplaceAll(value, "\x00", ""), true
}
