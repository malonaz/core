package gateway

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestCheckProxyImported(t *testing.T) {
	files := new(protoregistry.Files)
	newFile := func(name string, dependencies []string, services ...*descriptorpb.ServiceDescriptorProto) protoreflect.FileDescriptor {
		file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
			Name:       proto.String(name),
			Package:    proto.String("test.v1"),
			Syntax:     proto.String("proto3"),
			Dependency: dependencies,
			MessageType: []*descriptorpb.DescriptorProto{
				{Name: proto.String(name[:len(name)-len(".proto")] + "Message")},
			},
			Service: services,
		}, files)
		require.NoError(t, err)
		require.NoError(t, files.RegisterFile(file))
		return file
	}
	service := &descriptorpb.ServiceDescriptorProto{
		Name: proto.String("Service"),
		Method: []*descriptorpb.MethodDescriptorProto{{
			Name:       proto.String("Get"),
			InputType:  proto.String(".test.v1.serviceMessage"),
			OutputType: proto.String(".test.v1.serviceMessage"),
		}},
	}
	newFile("service.proto", nil, service)
	newFile("middle.proto", []string{"service.proto"})
	importing := newFile("importing.proto", []string{"middle.proto"})
	unrelated := newFile("unrelated.proto", nil)

	require.NoError(t, checkProxyImported(importing, "test.v1.Service.Get"))
	require.ErrorContains(t, checkProxyImported(importing, "test.v1.Service.List"), "import the proto declaring service test.v1.Service")
	require.ErrorContains(t, checkProxyImported(unrelated, "test.v1.Service.Get"), "proxy test.v1.Service.Get is not a method of unrelated.proto or of a file it imports")
}
