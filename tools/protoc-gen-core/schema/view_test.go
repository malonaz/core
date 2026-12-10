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
