package pbreflection

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
)

// TestSourceInfo checks the comments read from a descriptor set against the source locations
// protodesc builds from the same set, for every descriptor of the library's files.
func TestSourceInfo(t *testing.T) {
	fileDescriptorProtos := fileDescriptorProtos(libraryservicepb.File_malonaz_test_library_library_service_v1_library_service_proto)
	for _, fileDescriptorProto := range fileDescriptorProtos {
		fileDescriptorProto.SourceCodeInfo = &descriptorpb.SourceCodeInfo{}
		commentEveryElement(fileDescriptorProto.SourceCodeInfo, fileDescriptorProto.ProtoReflect(), nil)
	}
	fileDescriptorSet, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: fileDescriptorProtos})
	require.NoError(t, err)
	sourceInfo, err := newSourceInfo(fileDescriptorSet)
	require.NoError(t, err)

	files, err := protodesc.NewFiles(&descriptorpb.FileDescriptorSet{File: fileDescriptorProtos})
	require.NoError(t, err)
	var count int
	files.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		visitDescriptors(file, func(descriptor protoreflect.Descriptor) {
			want := file.SourceLocations().ByDescriptor(descriptor)
			require.NotEmpty(t, want.LeadingComments, descriptor.FullName())
			require.Equal(t, want.LeadingComments, sourceInfo.location(descriptor).LeadingComments, descriptor.FullName())
			count++
		})
		return true
	})
	require.Greater(t, count, 100)
}

// commentEveryElement adds a location commented with its own path for every element of message
// that a descriptor stands for.
func commentEveryElement(sourceCodeInfo *descriptorpb.SourceCodeInfo, message protoreflect.Message, path []int32) {
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Kind() != protoreflect.MessageKind || !field.IsList() || field.Message().FullName() == "google.protobuf.DescriptorProto.ReservedRange" {
			return true
		}
		list := value.List()
		for i := 0; i < list.Len(); i++ {
			elementPath := append(append([]int32{}, path...), int32(field.Number()), int32(i))
			sourceCodeInfo.Location = append(sourceCodeInfo.Location, &descriptorpb.SourceCodeInfo_Location{
				Path:            elementPath,
				Span:            []int32{0, 0, 0},
				LeadingComments: proto.String(fmt.Sprint(elementPath)),
			})
			commentEveryElement(sourceCodeInfo, list.Get(i).Message(), elementPath)
		}
		return true
	})
}

func visitDescriptors(file protoreflect.FileDescriptor, visit func(protoreflect.Descriptor)) {
	var visitMessages func(protoreflect.MessageDescriptors)
	visitEnums := func(enums protoreflect.EnumDescriptors) {
		for i := 0; i < enums.Len(); i++ {
			visit(enums.Get(i))
			for j := 0; j < enums.Get(i).Values().Len(); j++ {
				visit(enums.Get(i).Values().Get(j))
			}
		}
	}
	visitExtensions := func(extensions protoreflect.ExtensionDescriptors) {
		for i := 0; i < extensions.Len(); i++ {
			visit(extensions.Get(i))
		}
	}
	visitMessages = func(messages protoreflect.MessageDescriptors) {
		for i := 0; i < messages.Len(); i++ {
			message := messages.Get(i)
			visit(message)
			for j := 0; j < message.Fields().Len(); j++ {
				visit(message.Fields().Get(j))
			}
			for j := 0; j < message.Oneofs().Len(); j++ {
				visit(message.Oneofs().Get(j))
			}
			visitMessages(message.Messages())
			visitEnums(message.Enums())
			visitExtensions(message.Extensions())
		}
	}
	visitMessages(file.Messages())
	visitEnums(file.Enums())
	visitExtensions(file.Extensions())
	for i := 0; i < file.Services().Len(); i++ {
		visit(file.Services().Get(i))
		for j := 0; j < file.Services().Get(i).Methods().Len(); j++ {
			visit(file.Services().Get(i).Methods().Get(j))
		}
	}
}
