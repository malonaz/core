package ai_service

import (
	"bytes"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
)

// checkModelDeprecation validates that a model is not deprecated and returns an error if it is.
func checkModelDeprecation(model *aipb.Model) error {
	if model.DeprecateTime == nil {
		return nil
	}
	now := time.Now()
	deprecateTime := model.DeprecateTime.AsTime()
	if now.After(deprecateTime) {
		return fmt.Errorf("model %s has been deprecated as of %s", model.Name, deprecateTime.Format(time.RFC3339))
	}
	return nil
}

// stripNulBytes removes NUL bytes (\x00) from every string value and map key in
// message. PostgreSQL rejects \u0000 in JSONB (SQLSTATE 22P05) and \x00 in TEXT
// (SQLSTATE 22021). Bytes fields (e.g. inline image/document data) are left
// untouched because protojson base64-encodes them.
func stripNulBytes(message proto.Message) {
	if message == nil {
		return
	}
	stripNulBytesReflect(message.ProtoReflect())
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
			if err := anyMessage.MarshalFrom(inner); err == nil {
				modified = true
			}
		}
	}

	return modified
}

func stripNulBytesMap(field protoreflect.FieldDescriptor, m protoreflect.Map) bool {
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

	m.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		val := v
		valChanged := false
		switch valueKind {
		case protoreflect.StringKind:
			if cleaned, ok := stripStringNul(v.String()); ok {
				val = protoreflect.ValueOfString(cleaned)
				valChanged = true
			}
		case protoreflect.MessageKind:
			if stripNulBytesReflect(v.Message()) {
				modified = true
			}
		}

		if keyIsString {
			if cleanedKey, ok := stripStringNul(k.String()); ok {
				rekeyed = append(rekeyed, rekeyedEntry{
					oldKey: k,
					newKey: protoreflect.ValueOfString(cleanedKey).MapKey(),
					value:  val,
				})
				return true
			}
		}

		if valChanged {
			updated = append(updated, updatedEntry{key: k, value: val})
		}
		return true
	})

	for _, entry := range updated {
		m.Set(entry.key, entry.value)
		modified = true
	}
	for _, entry := range rekeyed {
		m.Clear(entry.oldKey)
	}
	for _, entry := range rekeyed {
		m.Set(entry.newKey, entry.value)
		modified = true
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
