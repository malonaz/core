package schema_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	annotationspb "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	modelpb "github.com/malonaz/core/genproto/codegen/model/v1"
	"github.com/malonaz/core/tools/protoc-gen-core/resource"
	"github.com/malonaz/core/tools/protoc-gen-core/schema"
)

func lazySingleton(t *testing.T, messageName protoreflect.FullName, fields ...field) (bool, error) {
	t.Helper()
	message := compileMessage(t, messageName, fields...)
	parsedResource, err := resource.ParseFromMessage(message)
	require.NoError(t, err)
	return schema.LazySingleton(message, parsedResource)
}

func lazySingletonWithPatterns(t *testing.T, messageName protoreflect.FullName, patterns ...string) (bool, []resource.UnionVariable, error) {
	t.Helper()
	message := compile(t, messageName, func(messageProto func(protoreflect.FullName) *descriptorpb.DescriptorProto) {
		desc := proto.GetExtension(messageProto(messageName).GetOptions(), annotationspb.E_Resource).(*annotationspb.ResourceDescriptor)
		desc.Pattern = patterns
		proto.SetExtension(messageProto(messageName).GetOptions(), annotationspb.E_Resource, desc)
	})
	parsedResource, err := resource.ParseFromMessage(message)
	require.NoError(t, err)
	unionVars, err := parsedResource.UnionVariables()
	if err != nil {
		return false, nil, err
	}
	lazy, err := schema.LazySingleton(message, parsedResource)
	return lazy, unionVars, err
}

func TestLazySingleton(t *testing.T) {
	const libraryConfig = "malonaz.test.library.v1.LibraryConfig"

	t.Run("SilentParent", func(t *testing.T) {
		lazy, err := lazySingleton(t, libraryConfig)
		require.NoError(t, err)
		require.True(t, lazy)
	})

	t.Run("PersistedParent", func(t *testing.T) {
		lazy, err := lazySingleton(t, "malonaz.test.library.v1.AuthorProfile")
		require.NoError(t, err)
		require.False(t, lazy)
	})

	t.Run("Collection", func(t *testing.T) {
		lazy, err := lazySingleton(t, "malonaz.test.library.v1.Author")
		require.NoError(t, err)
		require.False(t, lazy)
	})

	t.Run("DeleteTimeRejected", func(t *testing.T) {
		_, err := lazySingleton(t, libraryConfig,
			field{"delete_time", descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", &modelpb.FieldOpts{Nullable: true}, ""})
		require.ErrorContains(t, err, "cannot have a delete_time field")
	})

	t.Run("AggregateJoinRejected", func(t *testing.T) {
		_, err := lazySingleton(t, libraryConfig,
			field{"books", descriptorpb.FieldDescriptorProto_TYPE_INT64, "", aggregate(modelpb.Aggregate_FUNCTION_COUNT, "name", ""), ""})
		require.ErrorContains(t, err, "only reference joins")
	})

	t.Run("MultiPatternMixedParentsRejected", func(t *testing.T) {
		_, _, err := lazySingletonWithPatterns(t, libraryConfig,
			"organizations/{organization}/libraryConfig",
			"organizations/{organization}/authors/{author}/libraryConfig",
		)
		require.ErrorContains(t, err, "mixes persisted and silent parents")
	})

	t.Run("MultiPatternEagerRejected", func(t *testing.T) {
		_, _, err := lazySingletonWithPatterns(t, "malonaz.test.library.v1.AuthorProfile",
			"organizations/{organization}/authors/{author}/profile",
			"organizations/{organization}/shelves/{shelf}/profile",
		)
		require.ErrorContains(t, err, "multi-pattern eager singleton")
	})

	t.Run("MultiPatternMixedSingletonAndCollectionRejected", func(t *testing.T) {
		_, _, err := lazySingletonWithPatterns(t, libraryConfig,
			"organizations/{organization}/libraryConfig",
			"organizations/{organization}/libraryConfigs/{library_config}",
		)
		require.ErrorContains(t, err, "mixes singleton and collection patterns")
	})

	t.Run("MultiPatternSilentParentsAllowed", func(t *testing.T) {
		message := compile(t, libraryConfig, func(messageProto func(protoreflect.FullName) *descriptorpb.DescriptorProto) {
			// Strip model_opts from Author so it is a silent parent in this test.
			proto.ClearExtension(messageProto("malonaz.test.library.v1.Author").GetOptions(), modelpb.E_ModelOpts)
			desc := proto.GetExtension(messageProto(libraryConfig).GetOptions(), annotationspb.E_Resource).(*annotationspb.ResourceDescriptor)
			desc.Pattern = []string{
				"organizations/{organization}/libraryConfig",
				"organizations/{organization}/authors/{author}/libraryConfig",
			}
			proto.SetExtension(messageProto(libraryConfig).GetOptions(), annotationspb.E_Resource, desc)
		})
		parsedResource, err := resource.ParseFromMessage(message)
		require.NoError(t, err)
		unionVars, err := parsedResource.UnionVariables()
		require.NoError(t, err)
		require.Equal(t, []resource.UnionVariable{
			{Name: "organization", Shared: true},
			{Name: "author", Shared: false},
		}, unionVars)
		lazy, err := schema.LazySingleton(message, parsedResource)
		require.NoError(t, err)
		require.True(t, lazy)
	})
}
