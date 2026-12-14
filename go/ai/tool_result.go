package ai

import (
	"cmp"
	"errors"
	"slices"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	"github.com/malonaz/core/go/grpc/status"
	"github.com/malonaz/core/go/pbutil"
)

var imageFullName = (&aipb.Image{}).ProtoReflect().Descriptor().FullName()

// MessageImagesToolResult recursively walks response for populated malonaz.ai.v1.Image
// fields (singular fields, repeated lists, and map message values). When none are found
// it returns (nil, false, nil) so callers can keep the normal structured response path.
// Otherwise it clones response, clears every extracted image field on the clone,
// marshals the remaining metadata as compact JSON (enforcing maxTextBytes), and returns
// a validated multimodal ToolResult carrying the metadata text block (when non-empty)
// followed by each extracted image block in deterministic order.
func MessageImagesToolResult(
	toolName, toolCallID string,
	response proto.Message,
	maxTextBytes int,
	opts ...pbutil.JSONOption,
) (*aipb.ToolResult, bool, error) {
	if response == nil || !hasPopulatedImage(response.ProtoReflect()) {
		return nil, false, nil
	}
	if maxTextBytes <= 0 {
		maxTextBytes = MaxToolResultTextBytes
	}

	clonedResponse := proto.Clone(response)
	images, err := extractAndClearImages(clonedResponse.ProtoReflect())
	if err != nil {
		return nil, true, err
	}
	if len(images) == 0 {
		return nil, false, nil
	}

	metadataBytes, err := pbutil.JSONMarshal(clonedResponse, opts...)
	if err != nil {
		return nil, true, status.Errorf(codes.Internal, "marshaling response metadata: %v", err).Err()
	}
	metadataBytes, err = compact(metadataBytes)
	if err != nil {
		return nil, true, status.Errorf(codes.Internal, "compacting response metadata: %v", err).Err()
	}
	if len(metadataBytes) > maxTextBytes {
		return nil, true, status.Errorf(codes.ResourceExhausted, "the response is %d bytes, over the %d a tool result may hold", len(metadataBytes), maxTextBytes).Err()
	}

	blocks := make([]*aipb.ToolResultBlock, 0, len(images)+1)
	if len(metadataBytes) > 0 && string(metadataBytes) != "{}" {
		blocks = append(blocks, NewToolResultTextBlock(string(metadataBytes)))
	}
	for _, extractedImage := range images {
		blocks = append(blocks, NewToolResultImageBlock(extractedImage))
	}
	toolResult := NewContentBlocksToolResult(toolName, toolCallID, blocks...)

	if err := protovalidate.Validate(toolResult); err != nil {
		if isToolResultCapViolation(err) {
			return nil, true, status.Errorf(codes.ResourceExhausted, "%v", err).Err()
		}
		return nil, true, status.Errorf(codes.Internal, "validating tool result: %v", err).Err()
	}
	if err := ValidateToolResult(toolResult); err != nil {
		return nil, true, status.Errorf(codes.ResourceExhausted, "%v", err).Err()
	}
	return toolResult, true, nil
}

func hasPopulatedImage(message protoreflect.Message) bool {
	fields := message.Descriptor().Fields()
	for index := 0; index < fields.Len(); index++ {
		field := fields.Get(index)
		if !message.Has(field) {
			continue
		}
		switch {
		case field.IsMap():
			valueField := field.MapValue()
			if valueField.Kind() != protoreflect.MessageKind {
				continue
			}
			found := false
			message.Get(field).Map().Range(func(_ protoreflect.MapKey, value protoreflect.Value) bool {
				if valueField.Message().FullName() == imageFullName || hasPopulatedImage(value.Message()) {
					found = true
					return false
				}
				return true
			})
			if found {
				return true
			}
		case field.IsList():
			if field.Kind() != protoreflect.MessageKind {
				continue
			}
			list := message.Get(field).List()
			if field.Message().FullName() == imageFullName {
				if list.Len() > 0 {
					return true
				}
				continue
			}
			for itemIndex := 0; itemIndex < list.Len(); itemIndex++ {
				if hasPopulatedImage(list.Get(itemIndex).Message()) {
					return true
				}
			}
		case field.Kind() == protoreflect.MessageKind:
			if field.Message().FullName() == imageFullName {
				return true
			}
			if hasPopulatedImage(message.Get(field).Message()) {
				return true
			}
		}
	}
	return false
}

func extractAndClearImages(message protoreflect.Message) ([]*aipb.Image, error) {
	var images []*aipb.Image
	fields := message.Descriptor().Fields()
	for index := 0; index < fields.Len(); index++ {
		field := fields.Get(index)
		if !message.Has(field) {
			continue
		}
		switch {
		case field.IsMap():
			valueField := field.MapValue()
			if valueField.Kind() != protoreflect.MessageKind {
				continue
			}
			mapValue := message.Mutable(field).Map()
			sortedKeys := sortedMapKeys(mapValue, field.MapKey().Kind())
			if valueField.Message().FullName() == imageFullName {
				for _, key := range sortedKeys {
					extractedImage, err := toImage(mapValue.Get(key).Message().Interface())
					if err != nil {
						return nil, err
					}
					images = append(images, extractedImage)
				}
				message.Clear(field)
				continue
			}
			for _, key := range sortedKeys {
				nestedImages, err := extractAndClearImages(mapValue.Get(key).Message())
				if err != nil {
					return nil, err
				}
				images = append(images, nestedImages...)
			}
		case field.IsList():
			if field.Kind() != protoreflect.MessageKind {
				continue
			}
			list := message.Mutable(field).List()
			if field.Message().FullName() == imageFullName {
				for itemIndex := 0; itemIndex < list.Len(); itemIndex++ {
					extractedImage, err := toImage(list.Get(itemIndex).Message().Interface())
					if err != nil {
						return nil, err
					}
					images = append(images, extractedImage)
				}
				message.Clear(field)
				continue
			}
			for itemIndex := 0; itemIndex < list.Len(); itemIndex++ {
				nestedImages, err := extractAndClearImages(list.Get(itemIndex).Message())
				if err != nil {
					return nil, err
				}
				images = append(images, nestedImages...)
			}
		case field.Kind() == protoreflect.MessageKind:
			if field.Message().FullName() == imageFullName {
				extractedImage, err := toImage(message.Get(field).Message().Interface())
				if err != nil {
					return nil, err
				}
				images = append(images, extractedImage)
				message.Clear(field)
				continue
			}
			nestedImages, err := extractAndClearImages(message.Mutable(field).Message())
			if err != nil {
				return nil, err
			}
			images = append(images, nestedImages...)
		}
	}
	return images, nil
}

func sortedMapKeys(mapValue protoreflect.Map, keyKind protoreflect.Kind) []protoreflect.MapKey {
	keys := make([]protoreflect.MapKey, 0, mapValue.Len())
	mapValue.Range(func(key protoreflect.MapKey, _ protoreflect.Value) bool {
		keys = append(keys, key)
		return true
	})
	slices.SortFunc(keys, func(firstKey, secondKey protoreflect.MapKey) int {
		switch keyKind {
		case protoreflect.BoolKind:
			if firstKey.Bool() == secondKey.Bool() {
				return 0
			}
			if !firstKey.Bool() {
				return -1
			}
			return 1
		case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
			protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
			return cmp.Compare(firstKey.Int(), secondKey.Int())
		case protoreflect.Uint32Kind, protoreflect.Fixed32Kind,
			protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
			return cmp.Compare(firstKey.Uint(), secondKey.Uint())
		default:
			return cmp.Compare(firstKey.String(), secondKey.String())
		}
	})
	return keys
}

func toImage(message proto.Message) (*aipb.Image, error) {
	if existing, ok := message.(*aipb.Image); ok {
		return proto.CloneOf(existing), nil
	}
	imageBytes, err := proto.Marshal(message)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshaling image field: %v", err).Err()
	}
	extractedImage := &aipb.Image{}
	if err := proto.Unmarshal(imageBytes, extractedImage); err != nil {
		return nil, status.Errorf(codes.Internal, "unmarshaling image field: %v", err).Err()
	}
	return extractedImage, nil
}

func isToolResultCapViolation(err error) bool {
	validationError := &protovalidate.ValidationError{}
	if !errors.As(err, &validationError) || len(validationError.Violations) == 0 {
		return false
	}
	for _, violation := range validationError.Violations {
		switch violation.Proto.GetRuleId() {
		case "repeated.max_items",
			"tool_result_content_max_images",
			"tool_result_block_image_data_max_bytes",
			"tool_result_block_image_url_max_bytes",
			"tool_result_block_text_max_bytes":
		default:
			return false
		}
	}
	return true
}
