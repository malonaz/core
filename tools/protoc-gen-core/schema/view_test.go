package schema_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	aippb "github.com/malonaz/core/genproto/codegen/aip/v1"
	"github.com/malonaz/core/tools/protoc-gen-core/schema"
)

func parseViews(t *testing.T, messageName protoreflect.FullName, viewOptions *aippb.ViewOptions) (*schema.ViewSet, error) {
	t.Helper()
	message := compile(t, messageName, func(messageProto func(protoreflect.FullName) *descriptorpb.DescriptorProto) {
		mutated := messageProto(messageName)
		if mutated.Options == nil {
			mutated.Options = &descriptorpb.MessageOptions{}
		}
		if viewOptions != nil {
			proto.SetExtension(mutated.Options, aippb.E_View, viewOptions)
		}
	})
	return schema.ParseViews(message)
}

func TestParseViews(t *testing.T) {
	const book = "malonaz.test.library.v1.Book"

	t.Run("NoOptionReturnsNil", func(t *testing.T) {
		viewSet, err := parseViews(t, book, nil)
		require.NoError(t, err)
		require.Nil(t, viewSet)
	})

	t.Run("ClassifiesSQLAndGoExclusions", func(t *testing.T) {
		viewSet, err := parseViews(t, book, &aippb.ViewOptions{
			Views: []*aippb.ViewOptions_View{
				{
					Name: "BOOK_VIEW_BASIC",
					ExcludePaths: []string{
						"isbn",              // scalar column -> OmitColumns
						"labels",            // nullable jsonb column -> OmitColumns
						"price",             // nullable decimal -> OmitColumns
						"metadata.summary",  // nested jsonb -> ColumnExprs
						"metadata.language", // second nested jsonb on same column -> chained ColumnExprs
						"duration",          // non-nullable message -> GoExcludePaths
						"shelf_external_id", // joined field -> GoExcludePaths
					},
				},
				{
					Name:         "BOOK_VIEW_COMPACT",
					ExcludePaths: []string{"metadata"}, // non-nullable as_json_bytes whole field -> GoExcludePaths
				},
				{
					Name: "BOOK_VIEW_FULL",
				},
			},
		})
		require.NoError(t, err)
		require.Equal(t, &schema.ViewSet{
			Views: []*schema.ResolvedView{
				{
					Name: "BOOK_VIEW_BASIC",
					ExcludePaths: []string{
						"isbn",
						"labels",
						"price",
						"metadata.summary",
						"metadata.language",
						"duration",
						"shelf_external_id",
					},
					OmitColumns: []string{"isbn", "labels", "price"},
					ColumnExprs: map[string]string{
						"metadata": "metadata #- '{summary}' #- '{language}' AS metadata",
					},
					GoExcludePaths: []string{"duration", "shelf_external_id"},
				},
				{
					Name:           "BOOK_VIEW_COMPACT",
					ExcludePaths:   []string{"metadata"},
					GoExcludePaths: []string{"metadata"},
				},
				{
					Name: "BOOK_VIEW_FULL",
				},
			},
		}, viewSet)
		require.True(t, viewSet.AnyGoExcludes())
		require.True(t, viewSet.ByName("BOOK_VIEW_BASIC").HasSQLProjection())
		require.False(t, viewSet.ByName("BOOK_VIEW_COMPACT").HasSQLProjection())
		require.False(t, viewSet.ByName("BOOK_VIEW_FULL").HasSQLProjection())
		require.Nil(t, viewSet.ByName("UNKNOWN"))
	})

	t.Run("ValidationErrors", func(t *testing.T) {
		cases := []struct {
			name    string
			options *aippb.ViewOptions
			errSub  string
		}{
			{
				name:    "EmptyViews",
				options: &aippb.ViewOptions{},
				errSub:  "repeated.min_items",
			},
			{
				name: "EmptyViewName",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: ""}},
				},
				errSub: "string.min_len",
			},
			{
				name: "DuplicateViewName",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{
						{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"isbn"}},
						{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"title"}},
					},
				},
				errSub: "duplicate view",
			},
			{
				name: "ExcludeIdentifier",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"name"}}},
				},
				errSub: "cannot exclude resource identifier",
			},
			{
				name: "ExcludeEtag",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"etag"}}},
				},
				errSub: "cannot exclude etag",
			},
			{
				name: "TraverseWellKnownLeafTopLevel",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"create_time.seconds"}}},
				},
				errSub: "cannot traverse through well-known leaf type google.protobuf.Timestamp",
			},
			{
				name: "TraverseWellKnownLeafNested",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"metadata.duration.seconds"}}},
				},
				errSub: "cannot traverse through well-known leaf type google.protobuf.Duration",
			},
			{
				name: "UnknownField",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"does_not_exist"}}},
				},
				errSub: "unknown field",
			},
			{
				name: "UnknownNestedField",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"metadata.nope"}}},
				},
				errSub: "unknown field",
			},
			{
				name: "TraverseScalar",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"title.sub"}}},
				},
				errSub: "cannot traverse through non-message field",
			},
			{
				name: "TraverseMap",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"labels.foo"}}},
				},
				errSub: "cannot traverse through non-message field",
			},
			{
				name: "DuplicateExcludePath",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"isbn", "isbn"}}},
				},
				errSub: "duplicate exclude path",
			},
			{
				name: "OverlappingExcludePaths",
				options: &aippb.ViewOptions{
					Views: []*aippb.ViewOptions_View{{Name: "BOOK_VIEW_BASIC", ExcludePaths: []string{"metadata", "metadata.summary"}}},
				},
				errSub: "overlapping exclude paths",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := parseViews(t, book, tc.options)
				require.ErrorContains(t, err, tc.errSub)
			})
		}
	})
}

func TestParseRequestView(t *testing.T) {
	const book = "malonaz.test.library.v1.Book"

	parseRequest := func(t *testing.T, viewField *descriptorpb.FieldDescriptorProto, defaultView string) (*schema.RequestView, error) {
		t.Helper()
		message := compile(t, book, func(messageProto func(protoreflect.FullName) *descriptorpb.DescriptorProto) {
			mutated := messageProto(book)
			if viewField != nil {
				mutated.Field = append(mutated.Field, viewField)
			}
			if defaultView != "" {
				if mutated.Options == nil {
					mutated.Options = &descriptorpb.MessageOptions{}
				}
				proto.SetExtension(mutated.Options, aippb.E_DefaultView, defaultView)
			}
		})
		return schema.ParseRequestView(message)
	}

	enumField := func(label descriptorpb.FieldDescriptorProto_Label) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{
			Name:     proto.String("view"),
			Number:   proto.Int32(99),
			Label:    label.Enum(),
			Type:     descriptorpb.FieldDescriptorProto_TYPE_ENUM.Enum(),
			TypeName: proto.String(".malonaz.test.library.v1.ShelfGenre"),
			JsonName: proto.String("view"),
		}
	}

	t.Run("NoViewNoDefaultReturnsNil", func(t *testing.T) {
		requestView, err := parseRequest(t, nil, "")
		require.NoError(t, err)
		require.Nil(t, requestView)
	})

	t.Run("Valid", func(t *testing.T) {
		requestView, err := parseRequest(t, enumField(descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL), "SHELF_GENRE_FICTION")
		require.NoError(t, err)
		require.NotNil(t, requestView)
		require.Equal(t, protoreflect.Name("view"), requestView.Field.Desc.Name())
		require.Equal(t, protoreflect.FullName("malonaz.test.library.v1.ShelfGenre"), requestView.Enum.Desc.FullName())
		require.Equal(t, protoreflect.Name("SHELF_GENRE_FICTION"), requestView.DefaultValue.Desc.Name())
	})

	t.Run("DefaultViewWithoutField", func(t *testing.T) {
		_, err := parseRequest(t, nil, "SHELF_GENRE_FICTION")
		require.ErrorContains(t, err, "has no view field")
	})

	t.Run("NonEnumViewField", func(t *testing.T) {
		stringField := &descriptorpb.FieldDescriptorProto{
			Name:     proto.String("view"),
			Number:   proto.Int32(99),
			Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			JsonName: proto.String("view"),
		}
		_, err := parseRequest(t, stringField, "SHELF_GENRE_FICTION")
		require.ErrorContains(t, err, "must be a singular enum field")
	})

	t.Run("RepeatedViewField", func(t *testing.T) {
		_, err := parseRequest(t, enumField(descriptorpb.FieldDescriptorProto_LABEL_REPEATED), "SHELF_GENRE_FICTION")
		require.ErrorContains(t, err, "must be a singular enum field")
	})

	t.Run("MissingDefaultView", func(t *testing.T) {
		_, err := parseRequest(t, enumField(descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL), "")
		require.ErrorContains(t, err, "must declare (malonaz.codegen.aip.v1.default_view)")
	})

	t.Run("ZeroDefaultView", func(t *testing.T) {
		_, err := parseRequest(t, enumField(descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL), "SHELF_GENRE_UNSPECIFIED")
		require.ErrorContains(t, err, "not a defined non-zero value")
	})

	t.Run("UnknownDefaultView", func(t *testing.T) {
		_, err := parseRequest(t, enumField(descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL), "SHELF_GENRE_NOPE")
		require.ErrorContains(t, err, "not a defined non-zero value")
	})
}
