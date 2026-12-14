package ai

import (
	"bytes"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	aipb "github.com/malonaz/core/genproto/ai/v1"
	grpcrequire "github.com/malonaz/core/go/grpc/require"
)

func newTestImageResponseDescriptor(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	imageFile := (&aipb.Image{}).ProtoReflect().Descriptor().ParentFile()
	files := &protoregistry.Files{}
	require.NoError(t, files.RegisterFile(imageFile))

	fileDescriptorProto := &descriptorpb.FileDescriptorProto{
		Syntax:     proto.String("proto3"),
		Name:       proto.String("test/image_response.proto"),
		Package:    proto.String("test.v1"),
		Dependency: []string{imageFile.Path()},
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("Item"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:     proto.String("path"),
						Number:   proto.Int32(1),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
						JsonName: proto.String("path"),
					},
					{
						Name:     proto.String("image"),
						Number:   proto.Int32(2),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".malonaz.ai.v1.Image"),
						JsonName: proto.String("image"),
					},
				},
			},
			{
				Name: proto.String("ImageResponse"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:     proto.String("label"),
						Number:   proto.Int32(1),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
						JsonName: proto.String("label"),
					},
					{
						Name:     proto.String("primary"),
						Number:   proto.Int32(2),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".malonaz.ai.v1.Image"),
						JsonName: proto.String("primary"),
					},
					{
						Name:     proto.String("gallery"),
						Number:   proto.Int32(3),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".malonaz.ai.v1.Image"),
						JsonName: proto.String("gallery"),
					},
					{
						Name:     proto.String("items"),
						Number:   proto.Int32(4),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".test.v1.Item"),
						JsonName: proto.String("items"),
					},
					{
						Name:     proto.String("named_images"),
						Number:   proto.Int32(5),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".test.v1.ImageResponse.NamedImagesEntry"),
						JsonName: proto.String("namedImages"),
					},
					{
						Name:     proto.String("named_items"),
						Number:   proto.Int32(6),
						Label:    descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
						TypeName: proto.String(".test.v1.ImageResponse.NamedItemsEntry"),
						JsonName: proto.String("namedItems"),
					},
				},
				NestedType: []*descriptorpb.DescriptorProto{
					{
						Name:    proto.String("NamedImagesEntry"),
						Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
						Field: []*descriptorpb.FieldDescriptorProto{
							{
								Name:     proto.String("key"),
								Number:   proto.Int32(1),
								Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
								Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
								JsonName: proto.String("key"),
							},
							{
								Name:     proto.String("value"),
								Number:   proto.Int32(2),
								Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
								Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
								TypeName: proto.String(".malonaz.ai.v1.Image"),
								JsonName: proto.String("value"),
							},
						},
					},
					{
						Name:    proto.String("NamedItemsEntry"),
						Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
						Field: []*descriptorpb.FieldDescriptorProto{
							{
								Name:     proto.String("key"),
								Number:   proto.Int32(1),
								Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
								Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
								JsonName: proto.String("key"),
							},
							{
								Name:     proto.String("value"),
								Number:   proto.Int32(2),
								Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
								Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
								TypeName: proto.String(".test.v1.Item"),
								JsonName: proto.String("value"),
							},
						},
					},
				},
			},
		},
	}

	fileDescriptor, err := protodesc.NewFile(fileDescriptorProto, files)
	require.NoError(t, err)
	return fileDescriptor.Messages().ByName("ImageResponse")
}

func newDynamicImage(t *testing.T, image *aipb.Image) *dynamicpb.Message {
	t.Helper()
	imageBytes, err := proto.Marshal(image)
	require.NoError(t, err)
	dynamicImage := dynamicpb.NewMessage(image.ProtoReflect().Descriptor())
	require.NoError(t, proto.Unmarshal(imageBytes, dynamicImage))
	return dynamicImage
}

func TestMessageImagesToolResult(t *testing.T) {
	descriptor := newTestImageResponseDescriptor(t)
	itemDescriptor := descriptor.ParentFile().Messages().ByName("Item")

	primaryImage := NewImageFromData([]byte("\x89PNG\r\n\x1a\nprimary"), "image/png")
	galleryImage := NewImageFromData([]byte("\xff\xd8\xffgallery"), "image/jpeg")
	nestedItemImage := NewImageFromData([]byte("GIF89aitem"), "image/gif")
	mapAlphaImage := NewImageFromData([]byte("RIFF\x04\x00\x00\x00WEBP"), "image/webp")
	mapBetaImage := NewImageFromData([]byte("\x89PNG\r\n\x1a\nbeta"), "image/png")
	mapItemImage := NewImageFromData([]byte("\x89PNG\r\n\x1a\nmapitem"), "image/png")

	t.Run("no images returns ok false", func(t *testing.T) {
		message := dynamicpb.NewMessage(descriptor)
		message.Set(descriptor.Fields().ByName("label"), protoreflect.ValueOfString("text only"))
		item := dynamicpb.NewMessage(itemDescriptor)
		item.Set(itemDescriptor.Fields().ByName("path"), protoreflect.ValueOfString("notes.txt"))
		message.Mutable(descriptor.Fields().ByName("items")).List().Append(protoreflect.ValueOfMessage(item))

		toolResult, ok, err := MessageImagesToolResult("ReadFiles", "call-1", message, MaxToolResultTextBytes)
		require.NoError(t, err)
		require.False(t, ok)
		require.Nil(t, toolResult)
	})

	t.Run("extracts singular, repeated, nested, and map images deterministically without mutating input", func(t *testing.T) {
		message := dynamicpb.NewMessage(descriptor)
		message.Set(descriptor.Fields().ByName("label"), protoreflect.ValueOfString("batch"))
		message.Set(descriptor.Fields().ByName("primary"), protoreflect.ValueOfMessage(newDynamicImage(t, primaryImage)))
		message.Mutable(descriptor.Fields().ByName("gallery")).List().Append(protoreflect.ValueOfMessage(newDynamicImage(t, galleryImage)))

		nestedItem := dynamicpb.NewMessage(itemDescriptor)
		nestedItem.Set(itemDescriptor.Fields().ByName("path"), protoreflect.ValueOfString("anim.gif"))
		nestedItem.Set(itemDescriptor.Fields().ByName("image"), protoreflect.ValueOfMessage(newDynamicImage(t, nestedItemImage)))
		message.Mutable(descriptor.Fields().ByName("items")).List().Append(protoreflect.ValueOfMessage(nestedItem))

		namedImages := message.Mutable(descriptor.Fields().ByName("named_images")).Map()
		namedImages.Set(protoreflect.ValueOfString("beta").MapKey(), protoreflect.ValueOfMessage(newDynamicImage(t, mapBetaImage)))
		namedImages.Set(protoreflect.ValueOfString("alpha").MapKey(), protoreflect.ValueOfMessage(newDynamicImage(t, mapAlphaImage)))

		mapItem := dynamicpb.NewMessage(itemDescriptor)
		mapItem.Set(itemDescriptor.Fields().ByName("path"), protoreflect.ValueOfString("mapped.png"))
		mapItem.Set(itemDescriptor.Fields().ByName("image"), protoreflect.ValueOfMessage(newDynamicImage(t, mapItemImage)))
		message.Mutable(descriptor.Fields().ByName("named_items")).Map().Set(
			protoreflect.ValueOfString("first").MapKey(),
			protoreflect.ValueOfMessage(mapItem),
		)

		toolResult, ok, err := MessageImagesToolResult("ReadFiles", "call-2", message, MaxToolResultTextBytes)
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, protovalidate.Validate(toolResult))
		require.NoError(t, ValidateToolResult(toolResult))

		expected := NewContentBlocksToolResult(
			"ReadFiles",
			"call-2",
			NewToolResultTextBlock(`{"label":"batch","items":[{"path":"anim.gif"}],"named_items":{"first":{"path":"mapped.png"}}}`),
			NewToolResultImageBlock(primaryImage),
			NewToolResultImageBlock(galleryImage),
			NewToolResultImageBlock(nestedItemImage),
			NewToolResultImageBlock(mapAlphaImage),
			NewToolResultImageBlock(mapBetaImage),
			NewToolResultImageBlock(mapItemImage),
		)
		grpcrequire.Equal(t, expected, toolResult)

		// Original message was not mutated.
		require.True(t, message.Has(descriptor.Fields().ByName("primary")))
		require.Equal(t, 1, message.Get(descriptor.Fields().ByName("gallery")).List().Len())
		require.Equal(t, 2, message.Get(descriptor.Fields().ByName("named_images")).Map().Len())
	})

	t.Run("image-only response omits empty metadata text block", func(t *testing.T) {
		message := dynamicpb.NewMessage(descriptor)
		message.Set(descriptor.Fields().ByName("primary"), protoreflect.ValueOfMessage(newDynamicImage(t, primaryImage)))

		toolResult, ok, err := MessageImagesToolResult("Capture", "call-3", message, MaxToolResultTextBytes)
		require.NoError(t, err)
		require.True(t, ok)

		expected := NewContentBlocksToolResult(
			"Capture",
			"call-3",
			NewToolResultImageBlock(primaryImage),
		)
		grpcrequire.Equal(t, expected, toolResult)
	})

	t.Run("enforces image count, single image size, total image size, metadata size, and invalid image errors", func(t *testing.T) {
		// > 8 images -> ResourceExhausted.
		nineImagesMessage := dynamicpb.NewMessage(descriptor)
		gallery := nineImagesMessage.Mutable(descriptor.Fields().ByName("gallery")).List()
		for range 9 {
			gallery.Append(protoreflect.ValueOfMessage(newDynamicImage(t, primaryImage)))
		}
		_, ok, err := MessageImagesToolResult("ReadFiles", "call-4", nineImagesMessage, MaxToolResultTextBytes)
		require.True(t, ok)
		grpcrequire.Error(t, codes.ResourceExhausted, err)

		// Single image > 5 MiB -> ResourceExhausted.
		oversizedImageMessage := dynamicpb.NewMessage(descriptor)
		oversizedImageMessage.Set(
			descriptor.Fields().ByName("primary"),
			protoreflect.ValueOfMessage(newDynamicImage(t, NewImageFromData(bytes.Repeat([]byte{1}, MaxToolResultImageBytes+1), "image/png"))),
		)
		_, ok, err = MessageImagesToolResult("ReadFiles", "call-5", oversizedImageMessage, MaxToolResultTextBytes)
		require.True(t, ok)
		grpcrequire.Error(t, codes.ResourceExhausted, err)

		// Total inline images > 10 MiB -> ResourceExhausted.
		totalOversizedMessage := dynamicpb.NewMessage(descriptor)
		totalGallery := totalOversizedMessage.Mutable(descriptor.Fields().ByName("gallery")).List()
		for range 3 {
			totalGallery.Append(protoreflect.ValueOfMessage(newDynamicImage(t, NewImageFromData(bytes.Repeat([]byte{2}, 4<<20), "image/png"))))
		}
		_, ok, err = MessageImagesToolResult("ReadFiles", "call-6", totalOversizedMessage, MaxToolResultTextBytes)
		require.True(t, ok)
		grpcrequire.Error(t, codes.ResourceExhausted, err)

		// Oversized metadata -> ResourceExhausted.
		oversizedMetadataMessage := dynamicpb.NewMessage(descriptor)
		oversizedMetadataMessage.Set(descriptor.Fields().ByName("label"), protoreflect.ValueOfString(strings.Repeat("a", MaxToolResultTextBytes)))
		oversizedMetadataMessage.Set(descriptor.Fields().ByName("primary"), protoreflect.ValueOfMessage(newDynamicImage(t, primaryImage)))
		_, ok, err = MessageImagesToolResult("ReadFiles", "call-7", oversizedMetadataMessage, MaxToolResultTextBytes)
		require.True(t, ok)
		grpcrequire.Error(t, codes.ResourceExhausted, err)

		// Unsupported media type -> Internal.
		invalidMediaTypeMessage := dynamicpb.NewMessage(descriptor)
		invalidMediaTypeMessage.Set(
			descriptor.Fields().ByName("primary"),
			protoreflect.ValueOfMessage(newDynamicImage(t, NewImageFromData([]byte("BM"), "image/bmp"))),
		)
		_, ok, err = MessageImagesToolResult("ReadFiles", "call-8", invalidMediaTypeMessage, MaxToolResultTextBytes)
		require.True(t, ok)
		grpcrequire.Error(t, codes.Internal, err)
	})
}
