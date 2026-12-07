package pbjson

import (
	"testing"

	_ "cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	_ "github.com/malonaz/core/genproto/test/library/library_service/v1"
	"github.com/malonaz/core/go/pbutil/pbreflection"
)

func TestBuildSchema_OnlyLongRunningMethodsRunInBackground(t *testing.T) {
	schema, err := pbreflection.NewSchema(protoregistry.GlobalFiles, []string{
		"malonaz.test.library.library_service.v1.LibraryService",
		"google.longrunning.Operations",
	})
	require.NoError(t, err)
	schemaBuilder := NewSchemaBuilder(schema)
	methods := []protoreflect.FullName{
		"malonaz.test.library.library_service.v1.LibraryService.ImportBooks",
		"malonaz.test.library.library_service.v1.LibraryService.GetBook",
		"google.longrunning.Operations.GetOperation",
		"google.longrunning.Operations.WaitOperation",
	}
	methodToRunInBackground := map[protoreflect.FullName]bool{}
	for _, method := range methods {
		methodSchema, err := schemaBuilder.BuildSchema(method, WithRunInBackground("Run in the background."))
		require.NoError(t, err)
		_, ok := methodSchema.GetProperties()[runInBackgroundKey]
		methodToRunInBackground[method] = ok
	}
	// The Operations service's methods return an operation but are not long-running.
	expectedMethodToRunInBackground := map[protoreflect.FullName]bool{
		"malonaz.test.library.library_service.v1.LibraryService.ImportBooks": true,
		"malonaz.test.library.library_service.v1.LibraryService.GetBook":     false,
		"google.longrunning.Operations.GetOperation":                         false,
		"google.longrunning.Operations.WaitOperation":                        false,
	}
	require.Equal(t, expectedMethodToRunInBackground, methodToRunInBackground)
}
