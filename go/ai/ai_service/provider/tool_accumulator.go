package provider

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
	streamingjson "github.com/karminski/streaming-json-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	jsonpb "github.com/malonaz/core/genproto/json/v1"
	"github.com/malonaz/core/go/ai"
	"github.com/malonaz/core/go/grpc/status"
)

type ToolCallAccumulator struct {
	toolCallIDSeed       int64
	calls                map[int64]*toolCallEntry
	toolNameToJSONSchema map[string]*jsonpb.Schema
}

type toolCallEntry struct {
	id             string
	name           string
	args           strings.Builder
	structuredArgs map[string]any
	complete       bool
}

// NewToolCallAccumulator takes the tools a call may name: a tool's schema
// settles the argument paths a provider leaves ambiguous (see mergeMapKey).
func NewToolCallAccumulator(tools ...*aipb.Tool) *ToolCallAccumulator {
	toolNameToJSONSchema := make(map[string]*jsonpb.Schema, len(tools))
	for _, tool := range tools {
		toolNameToJSONSchema[tool.GetName()] = tool.GetJsonSchema()
	}
	return &ToolCallAccumulator{
		toolCallIDSeed:       time.Now().UnixNano(),
		calls:                make(map[int64]*toolCallEntry),
		toolNameToJSONSchema: toolNameToJSONSchema,
	}
}

func (a *ToolCallAccumulator) Has(index int64) bool {
	_, ok := a.calls[index]
	return ok
}

// IndexOf returns the index of the in-flight entry with the given call id —
// the authoritative routing key when the provider supplies one.
func (a *ToolCallAccumulator) IndexOf(id string) (int64, bool) {
	if id == "" {
		return 0, false
	}
	for index, entry := range a.calls {
		if entry.id == id {
			return index, true
		}
	}
	return 0, false
}

// Matches reports whether the entry at index could belong to the given call
// identity. Empty values match on either side: providers often omit the
// id/name on continuation chunks.
func (a *ToolCallAccumulator) Matches(index int64, id, name string) bool {
	entry, ok := a.calls[index]
	if !ok {
		return false
	}
	if id != "" && entry.id != "" && id != entry.id {
		return false
	}
	if name != "" && entry.name != "" && name != entry.name {
		return false
	}
	return true
}

func (a *ToolCallAccumulator) Start(index int64, id, name string) {
	a.completeOthers(index)
	a.calls[index] = &toolCallEntry{id: id, name: name}
}

func (a *ToolCallAccumulator) StartOrUpdate(index int64, id, name string) {
	entry, ok := a.calls[index]
	if !ok {
		a.completeOthers(index)
		entry = &toolCallEntry{id: id, name: name}
		a.calls[index] = entry
	}
	if id != "" {
		entry.id = id
	}
	if name != "" {
		entry.name = name
	}
}

// SetStructuredArgs replaces the entry's accumulated arguments with an
// authoritative full snapshot (e.g. Vertex's complete `args` map on the final
// chunk of a partial-args stream). The incrementally accumulated structured
// args may contain placeholder announcements (empty strings where objects
// belong), so the snapshot must win.
func (a *ToolCallAccumulator) SetStructuredArgs(index int64, args map[string]any) {
	entry, ok := a.calls[index]
	if !ok {
		return
	}
	entry.structuredArgs = args
	entry.args.Reset()
}

// HasStructuredArgs reports whether the entry accumulated per-path structured
// arguments (partial-args mode) rather than raw JSON deltas.
func (a *ToolCallAccumulator) HasStructuredArgs(index int64) bool {
	entry, ok := a.calls[index]
	return ok && entry.structuredArgs != nil
}

// completeOthers marks every other call complete: a provider streams one
// call at a time, so moving on to this one ends those before it.
func (a *ToolCallAccumulator) completeOthers(index int64) {
	for idx, entry := range a.calls {
		if idx != index {
			entry.complete = true
		}
	}
}

// Unfinished returns the name of the call the provider was still streaming,
// if any: its arguments stop wherever the stream did.
func (a *ToolCallAccumulator) Unfinished() (string, bool) {
	for _, entry := range a.calls {
		if !entry.complete {
			return entry.name, true
		}
	}
	return "", false
}

func (a *ToolCallAccumulator) AppendArgs(index int64, args string) {
	a.completeOthers(index)
	if entry, ok := a.calls[index]; ok {
		if args != "" {
			entry.args.WriteString(args)
		}
	}
}

func (a *ToolCallAccumulator) AppendArg(index int64, jsonPath string, value any) {
	a.completeOthers(index)
	entry, ok := a.calls[index]
	if !ok {
		return
	}
	if entry.structuredArgs == nil {
		entry.structuredArgs = make(map[string]any)
	}
	setJSONPath(entry.structuredArgs, a.toolNameToJSONSchema[entry.name], jsonPath, value)
}

func (a *ToolCallAccumulator) BuildPartial(index int64) (*aipb.Block, error) {
	entry, ok := a.calls[index]
	if !ok {
		return nil, status.Errorf(codes.Internal, "tool call with index %d not found", index).Err()
	}
	tc := &aipb.ToolCall{
		Id:      entry.id,
		Name:    entry.name,
		Partial: true,
	}
	if tc.Id == "" {
		tc.Id = fmt.Sprintf("call_%s_%d_%d", tc.Name, a.toolCallIDSeed, index)
	}

	if entry.structuredArgs != nil {
		var err error
		tc.Arguments, err = structpb.NewStruct(entry.structuredArgs)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "marshaling structured tool call arguments: %v", err).Err()
		}
	} else {
		lexer := streamingjson.NewLexer()
		// Best-effort: on a parse error the lexer still holds the prefix that
		// parsed, and healing that is preferable to killing a cosmetic
		// partial. The error is only surfaced if the healed output is unusable.
		appendErr := lexer.AppendString(entry.args.String())
		healed := lexer.CompleteJSON()
		if healed == "" {
			healed = "{}"
		}
		var err error
		tc.Arguments, err = unmarshalArguments(healed)
		if err != nil {
			if appendErr != nil {
				return nil, status.Errorf(codes.Internal, "parsing partial tool call arguments: %v", appendErr).
					WithErrorInfo(ai.ErrorInfoReasonToolCallArgumentUnmarshal, "toolAccumulator", map[string]string{"rawJson": healed}).Err()
			}
			return nil, status.Errorf(codes.Internal, "unmarshaling healed tool call arguments").
				WithErrorInfo(ai.ErrorInfoReasonToolCallArgumentUnmarshal, "toolAccumulator", map[string]string{"rawJson": healed}).Err()
		}
	}

	return &aipb.Block{
		Index: index,
		Content: &aipb.Block_PartialToolCall{
			PartialToolCall: tc,
		},
	}, nil
}

func (a *ToolCallAccumulator) Build(index int64) (*aipb.Block, error) {
	entry, ok := a.calls[index]
	if !ok {
		return nil, status.Errorf(codes.Internal, "tool call with index %d not found", index).Err()
	}
	tc := &aipb.ToolCall{
		Id:   entry.id,
		Name: entry.name,
	}
	if tc.Id == "" {
		tc.Id = fmt.Sprintf("call_%s_%d_%d", tc.Name, a.toolCallIDSeed, index)
	}

	if entry.structuredArgs != nil {
		var err error
		tc.Arguments, err = structpb.NewStruct(entry.structuredArgs)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "marshaling structured tool call arguments: %v", err).Err()
		}
	} else {
		rawJSON := entry.args.String()
		// Providers emit no argument deltas for a tool called with no
		// arguments (e.g. Anthropic sends zero input_json_delta events for a
		// `{}` input): an empty buffer means the empty object, not malformed
		// JSON. Mirrors BuildPartial's healing of an empty buffer.
		if strings.TrimSpace(rawJSON) == "" {
			rawJSON = "{}"
		}
		var err error
		tc.Arguments, err = unmarshalArguments(rawJSON)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "unmarshaling tool call arguments").
				WithErrorInfo(ai.ErrorInfoReasonToolCallArgumentUnmarshal, "toolAccumulator", map[string]string{
					"rawJson":  rawJSON,
					"toolName": entry.name,
					"toolId":   tc.Id,
				}).Err()
		}
	}

	delete(a.calls, index)
	return &aipb.Block{
		Index: index,
		Content: &aipb.Block_ToolCall{
			ToolCall: tc,
		},
	}, nil
}

// lastValueWins clears the value of a repeated key, which json would merge the next one into.
var lastValueWins = json.WithUnmarshalers(json.UnmarshalFromFunc(func(_ *jsontext.Decoder, value *any) error {
	*value = nil
	return errors.ErrUnsupported
}))

// unmarshalArguments decodes a call's JSON arguments. Models repeat a key now
// and then, which protojson refuses: the last value wins.
func unmarshalArguments(rawJSON string) (*structpb.Struct, error) {
	var value any
	if err := json.Unmarshal([]byte(rawJSON), &value, jsontext.AllowDuplicateNames(true), lastValueWins); err != nil {
		return nil, err
	}
	arguments, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("arguments are not a JSON object: %T", value)
	}
	return structpb.NewStruct(arguments)
}

func (a *ToolCallAccumulator) BuildComplete() ([]*aipb.Block, error) {
	var blocks []*aipb.Block
	for index, entry := range a.calls {
		if !entry.complete {
			continue
		}
		block, err := a.Build(index)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

func (a *ToolCallAccumulator) BuildRemaining() ([]*aipb.Block, error) {
	var blocks []*aipb.Block
	for index := range a.calls {
		block, err := a.Build(index)
		if err != nil {
			return nil, err
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

func setJSONPath(root map[string]any, schema *jsonpb.Schema, jsonPath string, value any) {
	// Vertex announces a new container with a value-less PartialArg whose
	// path carries a container suffix: "$.quote{}" (object) or "$.items[]"
	// (array). Rewrite the announcement into an empty-container write at the
	// bare path, so the suffix never leaks as a literal key ("quote{}": "")
	// and an array announcement is never misread as a write to index 0.
	if strings.HasSuffix(jsonPath, "{}") {
		jsonPath, value = strings.TrimSuffix(jsonPath, "{}"), map[string]any{}
	} else if strings.HasSuffix(jsonPath, "[]") {
		jsonPath, value = strings.TrimSuffix(jsonPath, "[]"), []any{}
	}
	segments := mergeMapKey(parseJSONPathSegments(jsonPath), schema)
	if len(segments) == 0 {
		return
	}
	setValueAtPath(root, segments, value)
}

// mergeMapKey rejoins a map key Vertex wrote unquoted, dots and all
// ("$.labels.onikisu.com/folder"): nothing nests under a map of scalars, so
// there the rest of the path is the key. Without a schema the path stands.
func mergeMapKey(segments []any, schema *jsonpb.Schema) []any {
	for i, segment := range segments {
		key, ok := segment.(string)
		if !ok {
			schema = schema.GetItems()
			continue
		}
		if property, ok := schema.GetProperties()[key]; ok {
			schema = property
			continue
		}
		schema = schema.GetAdditionalProperties()
		switch schema.GetType() {
		case "string", "number", "integer", "boolean":
		default:
			continue
		}
		keys := make([]string, 0, len(segments)-i)
		for _, keySegment := range segments[i:] {
			key, ok := keySegment.(string)
			if !ok {
				return segments
			}
			keys = append(keys, key)
		}
		return append(slices.Clone(segments[:i]), strings.Join(keys, "."))
	}
	return segments
}

func setValueAtPath(node map[string]any, segments []any, value any) {
	key, ok := segments[0].(string)
	if !ok {
		return
	}

	if len(segments) == 1 {
		// Container announcement (rewritten by setJSONPath): pre-create the
		// container, but never clobber one already being streamed into.
		switch value.(type) {
		case map[string]any, []any:
			if _, exists := node[key]; !exists {
				node[key] = value
			}
			return
		}
		if existing, ok := node[key].(string); ok {
			if strVal, ok := value.(string); ok {
				node[key] = existing + strVal
				return
			}
		}
		// A value-less PartialArg (container announcement) decodes as "".
		// Never let it clobber structure already built at this path.
		if value == "" {
			if _, ok := node[key].(map[string]any); ok {
				return
			}
			if _, ok := node[key].([]any); ok {
				return
			}
		}
		node[key] = value
		return
	}

	switch nextSegment := segments[1].(type) {
	case string:
		child, ok := node[key].(map[string]any)
		if !ok {
			child = make(map[string]any)
			node[key] = child
		}
		setValueAtPath(child, segments[1:], value)

	case int:
		arr, ok := node[key].([]any)
		if !ok {
			arr = make([]any, 0)
		}
		for len(arr) <= nextSegment {
			arr = append(arr, nil)
		}
		node[key] = arr

		if len(segments) == 2 {
			// Container announcement (see above): pre-create, never clobber.
			switch value.(type) {
			case map[string]any, []any:
				if arr[nextSegment] == nil {
					arr[nextSegment] = value
				}
				return
			}
			if existing, ok := arr[nextSegment].(string); ok {
				if strVal, ok := value.(string); ok {
					arr[nextSegment] = existing + strVal
					return
				}
			}
			// Container announcement (see above): keep the built structure.
			if value == "" {
				if _, ok := arr[nextSegment].(map[string]any); ok {
					return
				}
				if _, ok := arr[nextSegment].([]any); ok {
					return
				}
			}
			arr[nextSegment] = value
			return
		}

		child, ok := arr[nextSegment].(map[string]any)
		if !ok {
			child = make(map[string]any)
			arr[nextSegment] = child
		}
		setValueAtPath(child, segments[2:], value)
	}
}

func parseJSONPathSegments(path string) []any {
	path = strings.TrimPrefix(path, "$")
	var segments []any
	i := 0
	for i < len(path) {
		if path[i] == '.' {
			i++
			// Quoted key: $."rows" — scan to the closing quote (honoring
			// backslash escapes), never stopping at '.' or '[' inside it.
			// Vertex quotes keys inconsistently; treating the quote as part
			// of the key leaked it into the argument map (a literal `"rows`
			// key), which downstream consumers could never match.
			if i < len(path) && (path[i] == '"' || path[i] == '\'') {
				quote := path[i]
				i++
				j := i
				for j < len(path) && path[j] != quote {
					if path[j] == '\\' && j+1 < len(path) {
						j++
					}
					j++
				}
				// A dangling quote (no closer — e.g. a container suffix was
				// trimmed off `$."rows[]`) still yields the bare key.
				segments = append(segments, unescapeKey(path[i:j]))
				i = j + 1
				continue
			}
			j := i
			for j < len(path) && path[j] != '.' && path[j] != '[' {
				j++
			}
			if j > i {
				segments = append(segments, path[i:j])
			}
			i = j
		} else if path[i] == '[' {
			i++
			j := i
			for j < len(path) && path[j] != ']' {
				j++
			}
			content := path[i:j]
			// Bracketed string key: $["rows"]. Previously fell through
			// strconv.Atoi and silently became index 0.
			if len(content) > 0 && (content[0] == '"' || content[0] == '\'') {
				segments = append(segments, unescapeKey(strings.Trim(content, string(content[0]))))
			} else {
				idx, _ := strconv.Atoi(content)
				segments = append(segments, idx)
			}
			i = j + 1
		} else {
			i++
		}
	}
	return segments
}

// unescapeKey resolves backslash escapes inside a quoted JSONPath key.
func unescapeKey(key string) string {
	if !strings.Contains(key, "\\") {
		return key
	}
	var b strings.Builder
	for i := 0; i < len(key); i++ {
		if key[i] == '\\' && i+1 < len(key) {
			i++
		}
		b.WriteByte(key[i])
	}
	return b.String()
}
