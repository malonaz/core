package pbreflection

import (
	"testing"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"

	libraryservicepb "github.com/malonaz/core/genproto/test/library/library_service/v1"
)

func TestLongRunning(t *testing.T) {
	libraryService := libraryservicepb.File_malonaz_test_library_library_service_v1_library_service_proto.Services().ByName("LibraryService")
	operationsService := longrunningpb.File_google_longrunning_operations_proto.Services().ByName("Operations")
	methods := []protoreflect.MethodDescriptor{
		libraryService.Methods().ByName("ImportBooks"),
		libraryService.Methods().ByName("ExportShelves"),
		libraryService.Methods().ByName("GetBook"),
		operationsService.Methods().ByName("GetOperation"),
		operationsService.Methods().ByName("WaitOperation"),
	}
	methodToLongRunning := map[protoreflect.Name]bool{}
	for _, method := range methods {
		methodToLongRunning[method.Name()] = LongRunning(method)
	}
	// The Operations service's methods return an operation but declare no operation_info.
	expectedMethodToLongRunning := map[protoreflect.Name]bool{
		"ImportBooks":   true,
		"ExportShelves": true,
		"GetBook":       false,
		"GetOperation":  false,
		"WaitOperation": false,
	}
	require.Equal(t, expectedMethodToLongRunning, methodToLongRunning)
}
