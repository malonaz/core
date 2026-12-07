package pbjson

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/genproto/googleapis/type/decimal"
	"google.golang.org/genproto/googleapis/type/interval"
	"google.golang.org/genproto/googleapis/type/money"
	"google.golang.org/genproto/googleapis/type/timeofday"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/malonaz/core/go/pbutil/pbfieldmask"
)

const (
	responseReadMaskKey = "response_read_mask"
	// Namespaced to avoid clashing with genuine request fields named "title".
	titleKey = "tool_call_title"
	// Injected into long-running methods' schemas only.
	runInBackgroundKey = "run_in_background"
)

func (b *SchemaBuilder) BuildMessage(messageFullName protoreflect.FullName, args map[string]any) (*dynamicpb.Message, error) {
	msgDesc, err := b.findMessageDescriptor(messageFullName)
	if err != nil {
		return nil, err
	}
	return BuildMessage(msgDesc, args)
}

func (b *SchemaBuilder) NormalizeArguments(messageFullName protoreflect.FullName, args map[string]any) (map[string]any, error) {
	msgDesc, err := b.findMessageDescriptor(messageFullName)
	if err != nil {
		return nil, err
	}
	return NormalizeArguments(msgDesc, args), nil
}

func (b *SchemaBuilder) findMessageDescriptor(messageFullName protoreflect.FullName) (protoreflect.MessageDescriptor, error) {
	desc, err := b.schema.FindDescriptorByName(messageFullName)
	if err != nil {
		return nil, fmt.Errorf("message not found: %s", messageFullName)
	}
	msgDesc, ok := desc.(protoreflect.MessageDescriptor)
	if !ok {
		return nil, fmt.Errorf("descriptor is not a message: %s", messageFullName)
	}
	return msgDesc, nil
}

// NormalizeArguments returns a copy of args keyed by proto field names, as BuildMessage reads them.
// protojson accepts a field's JSON name too (coverMessage for cover_message) and models emit either,
// so JSON-name keys are renamed, recursively through nested messages; when both spellings are
// present the proto name wins. Messages, lists and maps a model emitted as JSON-encoded strings are
// decoded first, so their contents are normalized too. Keys naming no field are kept as is, and
// free-form values (Struct, Value, ListValue, map keys) are never touched.
func NormalizeArguments(desc protoreflect.MessageDescriptor, args map[string]any) map[string]any {
	fields := desc.Fields()
	normalized := make(map[string]any, len(args))
	for key, value := range args {
		field := fields.ByName(protoreflect.Name(key))
		if field == nil {
			if field = fields.ByJSONName(key); field != nil {
				if _, ok := args[string(field.Name())]; ok {
					continue
				}
				key = string(field.Name())
			}
		}
		if field != nil {
			value = normalizeFieldValue(field, value)
		}
		normalized[key] = value
	}
	return normalized
}

func normalizeFieldValue(field protoreflect.FieldDescriptor, value any) any {
	switch {
	case field.IsMap():
		entries, ok := asJSONValue[map[string]any](value)
		if !ok {
			return value
		}
		if field.MapValue().Kind() != protoreflect.MessageKind {
			return entries
		}
		normalized := make(map[string]any, len(entries))
		for key, entry := range entries {
			normalized[key] = normalizeMessageValue(field.MapValue().Message(), entry)
		}
		return normalized
	case field.IsList():
		items, ok := asJSONValue[[]any](value)
		if !ok {
			return value
		}
		if field.Kind() != protoreflect.MessageKind {
			return items
		}
		normalized := make([]any, len(items))
		for i, item := range items {
			normalized[i] = normalizeMessageValue(field.Message(), item)
		}
		return normalized
	case field.Kind() == protoreflect.MessageKind:
		return normalizeMessageValue(field.Message(), value)
	default:
		return value
	}
}

func normalizeMessageValue(desc protoreflect.MessageDescriptor, value any) any {
	switch desc.FullName() {
	case structFullName, valueFullName, listValueFullName:
		return value
	}
	nested, ok := asJSONValue[map[string]any](value)
	if !ok {
		return value
	}
	return NormalizeArguments(desc, nested)
}

// asJSONValue returns value as T, decoding it when a model emitted it as a JSON-encoded string.
func asJSONValue[T map[string]any | []any](value any) (T, bool) {
	if typed, ok := value.(T); ok {
		return typed, true
	}
	var decoded T
	s, ok := value.(string)
	// Most strings here are scalar forms (timestamps, money): keep them off the decoder.
	if !ok || (!strings.HasPrefix(s, "{") && !strings.HasPrefix(s, "[")) {
		return decoded, false
	}
	if err := json.Unmarshal([]byte(s), &decoded); err != nil {
		return decoded, false
	}
	return decoded, true
}

// BuildMessage builds desc from normalized args (see NormalizeArguments).
func BuildMessage(desc protoreflect.MessageDescriptor, args map[string]any) (*dynamicpb.Message, error) {
	msg := dynamicpb.NewMessage(desc)
	if err := populateMessage(msg, args); err != nil {
		return nil, err
	}
	return msg, nil
}

func GetResponseReadMask(args map[string]any) (*fieldmaskpb.FieldMask, bool) {
	val, ok := args[responseReadMaskKey]
	if !ok {
		return nil, false
	}
	s, ok := val.(string)
	if !ok || s == "" {
		return nil, false
	}
	return pbfieldmask.FromString(s).Proto(), true
}

// GetTitle extracts the injected `tool_call_title` argument, when the tool was built with WithTitle.
func GetTitle(args map[string]any) (string, bool) {
	return getStringArgument(args, titleKey)
}

// GetRunInBackground reports whether the injected `run_in_background` argument is true, when the tool was built with
// WithRunInBackground.
func GetRunInBackground(args map[string]any) bool {
	switch runInBackground := args[runInBackgroundKey].(type) {
	case bool:
		return runInBackground
	case string:
		// Some models emit every scalar argument as a string.
		parsed, _ := strconv.ParseBool(runInBackground)
		return parsed
	default:
		return false
	}
}

func getStringArgument(args map[string]any, key string) (string, bool) {
	val, ok := args[key]
	if !ok {
		return "", false
	}
	s, ok := val.(string)
	if !ok || s == "" {
		return "", false
	}
	return s, true
}

func populateMessage(msg *dynamicpb.Message, args map[string]any) error {
	fields := msg.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		val, ok := args[string(field.Name())]
		if !ok {
			continue
		}
		if err := setField(msg, field, val); err != nil {
			return err
		}
	}
	return nil
}

func setField(msg *dynamicpb.Message, field protoreflect.FieldDescriptor, val any) error {
	if field.IsMap() {
		return setMapField(msg, field, val)
	}

	if field.IsList() {
		arr, ok := val.([]any)
		if !ok {
			return fmt.Errorf("expected JSON array for %s, got %T", field.Name(), val)
		}
		list := msg.Mutable(field).List()
		for _, item := range arr {
			v, err := convertValue(field, item)
			if err != nil {
				return err
			}
			list.Append(v)
		}
		return nil
	}

	if field.Kind() == protoreflect.MessageKind {
		return setMessageField(msg, field, val)
	}

	v, err := convertValue(field, val)
	if err != nil {
		return err
	}
	msg.Set(field, v)
	return nil
}

func setMapField(msg *dynamicpb.Message, field protoreflect.FieldDescriptor, val any) error {
	m, ok := val.(map[string]any)
	if !ok {
		return fmt.Errorf("expected object for map field %s, got %T", field.Name(), val)
	}

	mapVal := msg.Mutable(field).Map()
	keyField := field.MapKey()
	valueField := field.MapValue()

	for k, v := range m {
		keyVal, err := convertMapKey(keyField, k)
		if err != nil {
			return fmt.Errorf("map field %s key: %w", field.Name(), err)
		}

		valueVal, err := convertValue(valueField, v)
		if err != nil {
			return fmt.Errorf("map field %s value: %w", field.Name(), err)
		}

		mapVal.Set(keyVal.MapKey(), valueVal)
	}
	return nil
}

func convertMapKey(field protoreflect.FieldDescriptor, key string) (protoreflect.Value, error) {
	switch field.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(key), nil
	case protoreflect.BoolKind:
		switch key {
		case "true":
			return protoreflect.ValueOfBool(true), nil
		case "false":
			return protoreflect.ValueOfBool(false), nil
		default:
			return protoreflect.Value{}, fmt.Errorf("invalid bool key: %s", key)
		}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		var i int32
		if _, err := fmt.Sscanf(key, "%d", &i); err != nil {
			return protoreflect.Value{}, fmt.Errorf("invalid int32 key: %s", key)
		}
		return protoreflect.ValueOfInt32(i), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		var i int64
		if _, err := fmt.Sscanf(key, "%d", &i); err != nil {
			return protoreflect.Value{}, fmt.Errorf("invalid int64 key: %s", key)
		}
		return protoreflect.ValueOfInt64(i), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		var i uint32
		if _, err := fmt.Sscanf(key, "%d", &i); err != nil {
			return protoreflect.Value{}, fmt.Errorf("invalid uint32 key: %s", key)
		}
		return protoreflect.ValueOfUint32(i), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		var i uint64
		if _, err := fmt.Sscanf(key, "%d", &i); err != nil {
			return protoreflect.Value{}, fmt.Errorf("invalid uint64 key: %s", key)
		}
		return protoreflect.ValueOfUint64(i), nil
	default:
		return protoreflect.Value{}, fmt.Errorf("unsupported map key kind: %v", field.Kind())
	}
}

func setMessageField(msg *dynamicpb.Message, field protoreflect.FieldDescriptor, val any) error {
	v, err := convertMessageValue(field.Message(), val)
	if err != nil {
		return fmt.Errorf("field %s: %w", field.Name(), err)
	}
	msg.Set(field, v)
	return nil
}

func convertValue(field protoreflect.FieldDescriptor, val any) (protoreflect.Value, error) {
	switch field.Kind() {
	case protoreflect.StringKind:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for field %s, got %T", field.Name(), val)
		}
		return protoreflect.ValueOfString(s), nil
	case protoreflect.BoolKind:
		b, ok := val.(bool)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected bool for field %s, got %T", field.Name(), val)
		}
		return protoreflect.ValueOfBool(b), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		i, err := asInt(field, val)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfInt32(int32(i)), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		i, err := asInt(field, val)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfInt64(i), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		u, err := asUint(field, val)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfUint32(uint32(u)), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		u, err := asUint(field, val)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfUint64(u), nil
	case protoreflect.FloatKind:
		f, err := asFloat(field, val)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfFloat32(float32(f)), nil
	case protoreflect.DoubleKind:
		f, err := asFloat(field, val)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfFloat64(f), nil
	case protoreflect.EnumKind:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for enum field %s, got %T", field.Name(), val)
		}
		enumVal := field.Enum().Values().ByName(protoreflect.Name(s))
		if enumVal == nil {
			return protoreflect.Value{}, fmt.Errorf("unknown enum value %q for field %s", s, field.Name())
		}
		return protoreflect.ValueOfEnum(enumVal.Number()), nil
	case protoreflect.MessageKind:
		return convertMessageValue(field.Message(), val)
	default:
		return protoreflect.Value{}, fmt.Errorf("unsupported field kind %v for field %s", field.Kind(), field.Name())
	}
}

// Numeric coercion helpers. JSON-decoded numbers arrive as float64, but
// LLM tool calls (and proto3 JSON for 64-bit ints) often encode numbers
// as strings, so we accept both.
func asInt(field protoreflect.FieldDescriptor, val any) (int64, error) {
	switch v := val.(type) {
	case float64:
		return int64(v), nil
	case string:
		i, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid integer %q for field %s", v, field.Name())
		}
		return i, nil
	default:
		return 0, fmt.Errorf("expected number for field %s, got %T", field.Name(), val)
	}
}

func asUint(field protoreflect.FieldDescriptor, val any) (uint64, error) {
	switch v := val.(type) {
	case float64:
		return uint64(v), nil
	case string:
		u, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid unsigned integer %q for field %s", v, field.Name())
		}
		return u, nil
	default:
		return 0, fmt.Errorf("expected number for field %s, got %T", field.Name(), val)
	}
}

func asFloat(field protoreflect.FieldDescriptor, val any) (float64, error) {
	switch v := val.(type) {
	case float64:
		return v, nil
	case string:
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid number %q for field %s", v, field.Name())
		}
		return f, nil
	default:
		return 0, fmt.Errorf("expected number for field %s, got %T", field.Name(), val)
	}
}

func convertMessageValue(msgDesc protoreflect.MessageDescriptor, val any) (protoreflect.Value, error) {
	switch msgDesc.FullName() {
	case structFullName:
		m, ok := val.(map[string]any)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected object for Struct, got %T", val)
		}
		s, err := structpb.NewStruct(m)
		if err != nil {
			return protoreflect.Value{}, fmt.Errorf("building Struct: %w", err)
		}
		return protoreflect.ValueOfMessage(s.ProtoReflect()), nil

	case valueFullName:
		v, err := structpb.NewValue(val)
		if err != nil {
			return protoreflect.Value{}, fmt.Errorf("building Value: %w", err)
		}
		return protoreflect.ValueOfMessage(v.ProtoReflect()), nil

	case listValueFullName:
		arr, ok := val.([]any)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected array for ListValue, got %T", val)
		}
		lv, err := structpb.NewList(arr)
		if err != nil {
			return protoreflect.Value{}, fmt.Errorf("building ListValue: %w", err)
		}
		return protoreflect.ValueOfMessage(lv.ProtoReflect()), nil

	case timestampFullName:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for timestamp, got %T", val)
		}
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return protoreflect.Value{}, fmt.Errorf("parsing timestamp: %w", err)
		}
		return protoreflect.ValueOfMessage(timestamppb.New(t).ProtoReflect()), nil

	case durationFullName:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for duration, got %T", val)
		}
		d, err := time.ParseDuration(s)
		if err != nil {
			return protoreflect.Value{}, fmt.Errorf("parsing duration: %w", err)
		}
		return protoreflect.ValueOfMessage(durationpb.New(d).ProtoReflect()), nil

	case fieldMaskFullName:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for field_mask, got %T", val)
		}
		fm := &fieldmaskpb.FieldMask{}
		if s != "" {
			fm.Paths = splitPaths(s)
		}
		return protoreflect.ValueOfMessage(fm.ProtoReflect()), nil

	case dateFullName:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for date, got %T", val)
		}
		t, err := time.Parse("2006-01-02", s)
		if err != nil {
			return protoreflect.Value{}, fmt.Errorf("parsing date: %w", err)
		}
		return protoreflect.ValueOfMessage((&date.Date{
			Year: int32(t.Year()), Month: int32(t.Month()), Day: int32(t.Day()),
		}).ProtoReflect()), nil

	case timeOfDayFullName:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for time_of_day, got %T", val)
		}
		t, err := time.Parse("15:04:05", s)
		if err != nil {
			return protoreflect.Value{}, fmt.Errorf("parsing time_of_day: %w", err)
		}
		return protoreflect.ValueOfMessage((&timeofday.TimeOfDay{
			Hours: int32(t.Hour()), Minutes: int32(t.Minute()), Seconds: int32(t.Second()),
		}).ProtoReflect()), nil

	case intervalFullName:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for interval, got %T", val)
		}
		iv, err := parseInterval(s)
		if err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfMessage(iv.ProtoReflect()), nil

	case decimalFullName:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for Decimal, got %T", val)
		}
		dec := &decimal.Decimal{Value: s}
		return protoreflect.ValueOfMessage(dec.ProtoReflect()), nil

	case moneyFullName:
		s, ok := val.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected string for Money, got %T", val)
		}
		parts := strings.SplitN(s, " ", 2)
		if len(parts) != 2 {
			return protoreflect.Value{}, fmt.Errorf("invalid Money format %q, expected '<currency> <amount>' e.g. 'USD 25.50'", s)
		}
		currencyCode := parts[0]
		amountStr := parts[1]
		negative := strings.HasPrefix(amountStr, "-")
		if negative {
			amountStr = amountStr[1:]
		}
		var whole int64
		var nanos int32
		if dotIdx := strings.Index(amountStr, "."); dotIdx == -1 {
			v, err := strconv.ParseInt(amountStr, 10, 64)
			if err != nil {
				return protoreflect.Value{}, fmt.Errorf("invalid Money amount %q: %w", parts[1], err)
			}
			whole = v
		} else {
			v, err := strconv.ParseInt(amountStr[:dotIdx], 10, 64)
			if err != nil {
				return protoreflect.Value{}, fmt.Errorf("invalid Money units %q: %w", parts[1], err)
			}
			whole = v
			fracStr := amountStr[dotIdx+1:]
			if len(fracStr) > 9 {
				fracStr = fracStr[:9]
			}
			n, err := strconv.ParseInt(fracStr, 10, 32)
			if err != nil {
				return protoreflect.Value{}, fmt.Errorf("invalid Money nanos %q: %w", parts[1], err)
			}
			for i := len(fracStr); i < 9; i++ {
				n *= 10
			}
			nanos = int32(n)
		}
		if negative {
			whole = -whole
			nanos = -nanos
		}
		m := &money.Money{
			CurrencyCode: currencyCode,
			Units:        whole,
			Nanos:        nanos,
		}
		return protoreflect.ValueOfMessage(m.ProtoReflect()), nil

	default:
		nested, ok := val.(map[string]any)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("expected JSON object for message, got %T", val)
		}
		nestedMsg := dynamicpb.NewMessage(msgDesc)
		if err := populateMessage(nestedMsg, nested); err != nil {
			return protoreflect.Value{}, err
		}
		return protoreflect.ValueOfMessage(nestedMsg), nil
	}
}

// parseInterval parses the flattened '<start>/<end>' form emitted by the interval schema. Either
// bound may be empty, which leaves that side of the interval unbounded.
func parseInterval(s string) (*interval.Interval, error) {
	startString, endString, ok := strings.Cut(s, "/")
	if !ok {
		return nil, fmt.Errorf("invalid interval format %q, expected '<start>/<end>' e.g. '2006-01-02T15:04:05Z/2006-01-03T15:04:05Z'", s)
	}
	iv := &interval.Interval{}
	if startString = strings.TrimSpace(startString); startString != "" {
		startTime, err := time.Parse(time.RFC3339, startString)
		if err != nil {
			return nil, fmt.Errorf("parsing interval start: %w", err)
		}
		iv.StartTime = timestamppb.New(startTime)
	}
	if endString = strings.TrimSpace(endString); endString != "" {
		endTime, err := time.Parse(time.RFC3339, endString)
		if err != nil {
			return nil, fmt.Errorf("parsing interval end: %w", err)
		}
		iv.EndTime = timestamppb.New(endTime)
	}
	if iv.StartTime == nil && iv.EndTime == nil {
		return nil, fmt.Errorf("invalid interval %q: at least one bound is required", s)
	}
	// A half-open range with start >= end can never match, so reject it rather than silently
	// returning nothing at query time.
	if iv.StartTime != nil && iv.EndTime != nil && !iv.StartTime.AsTime().Before(iv.EndTime.AsTime()) {
		return nil, fmt.Errorf("invalid interval %q: start must be before end", s)
	}
	return iv, nil
}

func splitPaths(s string) []string {
	var paths []string
	for p := range strings.SplitSeq(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			paths = append(paths, p)
		}
	}
	return paths
}

// StripTitle returns args without the injected `tool_call_title` argument, which no request carries.
func StripTitle(args map[string]any) map[string]any {
	return stripArgument(args, titleKey)
}

// StripRunInBackground returns args without the injected `run_in_background` argument, which no request carries.
func StripRunInBackground(args map[string]any) map[string]any {
	return stripArgument(args, runInBackgroundKey)
}

func stripArgument(args map[string]any, strippedKey string) map[string]any {
	if _, ok := args[strippedKey]; !ok {
		return args
	}
	stripped := make(map[string]any, len(args)-1)
	for key, value := range args {
		if key != strippedKey {
			stripped[key] = value
		}
	}
	return stripped
}
