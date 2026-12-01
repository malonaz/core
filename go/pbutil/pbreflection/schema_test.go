package pbreflection

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/emptypb"

	aippb "github.com/malonaz/core/genproto/codegen/aip/v1"
	gatewaypb "github.com/malonaz/core/genproto/codegen/gateway/v1"
	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
)

// fileDescriptorProtos returns fd and its transitive imports, as a reflection
// server would serve them.
func fileDescriptorProtos(fd protoreflect.FileDescriptor) []*descriptorpb.FileDescriptorProto {
	seen := map[string]bool{}
	var fdProtos []*descriptorpb.FileDescriptorProto
	var visit func(protoreflect.FileDescriptor)
	visit = func(fd protoreflect.FileDescriptor) {
		if seen[fd.Path()] {
			return
		}
		seen[fd.Path()] = true
		imports := fd.Imports()
		for i := 0; i < imports.Len(); i++ {
			visit(imports.Get(i).FileDescriptor)
		}
		fdProtos = append(fdProtos, protodesc.ToFileDescriptorProto(fd))
	}
	visit(fd)
	return fdProtos
}

func TestNewSchema_StandardMethodTypes(t *testing.T) {
	service := libraryservicepb.File_malonaz_test_library_library_service_v1_library_service_proto.Services().Get(0)
	schema, err := newSchema(&schemaData{
		FileDescriptors: fileDescriptorProtos(service.ParentFile()),
		ServiceSet:      []string{string(service.FullName())},
	})
	require.NoError(t, err)

	// Annotated methods must resolve to a type their name starts with, e.g. ExportBooks is Export.
	mismatches := map[protoreflect.Name]StandardMethodType{}
	methods := service.Methods()
	for i := 0; i < methods.Len(); i++ {
		method := methods.Get(i)
		if !proto.HasExtension(method.Options(), aippb.E_StandardMethod) {
			continue
		}
		methodType, err := schema.GetStandardMethodType(method.FullName())
		require.NoError(t, err)
		if methodType == StandardMethodTypeUnspecified || !strings.HasPrefix(string(method.Name()), string(methodType)) {
			mismatches[method.Name()] = methodType
		}
	}
	require.Empty(t, mismatches)
}

// TestNewSchema_ValidatesResolvedServices: a resolved schema refuses bad AIP metadata up front, while
// NewSchema leaves it out of the description it reads.
func TestNewSchema_ValidatesResolvedServices(t *testing.T) {
	service := libraryservicepb.File_malonaz_test_library_library_service_v1_library_service_proto.Services().Get(0)
	fileDescriptors := fileDescriptorProtos(service.ParentFile())
	serviceFile := fileDescriptors[len(fileDescriptors)-1]
	serviceFile.SourceCodeInfo = &descriptorpb.SourceCodeInfo{Location: []*descriptorpb.SourceCodeInfo_Location{{
		Path:            []int32{6, 0, 2, 0}, // The service's first method.
		Span:            []int32{0, 0, 0},
		LeadingComments: proto.String(" @comment(missing.Service.Method)"),
	}}}
	method := service.Methods().Get(0)

	_, err := newSchema(&schemaData{FileDescriptors: fileDescriptors, ServiceSet: []string{string(service.FullName())}})
	require.ErrorContains(t, err, "@comment(missing.Service.Method)")

	files, err := newFiles(fileDescriptors)
	require.NoError(t, err)
	schema, err := NewSchema(files, []string{string(service.FullName())})
	require.NoError(t, err)
	require.Equal(t, "@comment(missing.Service.Method)", schema.GetComment(method.FullName(), CommentStyleMultiline))
}

// TestGetStandardMethodType_ProxyNotFound: the gateway plugin requires a gateway to import what it
// proxies, so a proxy its files lack is an error rather than an unknown type.
func TestGetStandardMethodType_ProxyNotFound(t *testing.T) {
	methodOptions := &descriptorpb.MethodOptions{}
	proto.SetExtension(methodOptions, gatewaypb.E_Opts, &gatewaypb.HandlerOpts{Proxy: "missing.v1.Service.Get"})
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(emptypb.File_google_protobuf_empty_proto))
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:       proto.String("gateway.proto"),
		Package:    proto.String("gateway.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/empty.proto"},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("Gateway"),
			Method: []*descriptorpb.MethodDescriptorProto{{
				Name:       proto.String("Get"),
				InputType:  proto.String(".google.protobuf.Empty"),
				OutputType: proto.String(".google.protobuf.Empty"),
				Options:    methodOptions,
			}},
		}},
	}, files)
	require.NoError(t, err)
	require.NoError(t, files.RegisterFile(file))
	schema, err := NewSchema(files, []string{"gateway.v1.Gateway"})
	require.NoError(t, err)

	_, err = schema.GetStandardMethodType("gateway.v1.Gateway.Get")
	require.ErrorContains(t, err, "finding the method gateway.v1.Gateway.Get proxies")
}
