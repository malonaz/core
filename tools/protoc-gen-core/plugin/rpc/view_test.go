package rpc

import (
	"testing"

	"github.com/stretchr/testify/require"
	annotationspb "google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"

	aippb "github.com/malonaz/core/genproto/codegen/aip/v1"
	modelpb "github.com/malonaz/core/genproto/codegen/model/v1"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin"
	"github.com/malonaz/core/tools/protoc-gen-core/resource"
)

func buildViewTestPlugin(
	t *testing.T,
	viewOptions *aippb.ViewOptions,
	getEnumType string,
	getDefaultView string,
	listEnumType string,
	listDefaultView string,
) (*protogen.Plugin, *protogen.File) {
	t.Helper()

	resourceOpts := &descriptorpb.MessageOptions{}
	proto.SetExtension(resourceOpts, annotationspb.E_Resource, &annotationspb.ResourceDescriptor{
		Type:     "example.malonaz.com/Item",
		Pattern:  []string{"items/{item}"},
		Singular: "item",
		Plural:   "items",
	})
	proto.SetExtension(resourceOpts, modelpb.E_ModelOpts, &modelpb.ModelOpts{})
	if viewOptions != nil {
		proto.SetExtension(resourceOpts, aippb.E_View, viewOptions)
	}

	jsonFieldOpts := &descriptorpb.FieldOptions{}
	proto.SetExtension(jsonFieldOpts, modelpb.E_FieldOpts, &modelpb.FieldOpts{AsJsonBytes: true})

	nonNullableMsgOpts := &descriptorpb.FieldOptions{}
	proto.SetExtension(nonNullableMsgOpts, modelpb.E_FieldOpts, &modelpb.FieldOpts{AsProtoBytes: true})

	getReqOpts := &descriptorpb.MessageOptions{}
	if getDefaultView != "" {
		proto.SetExtension(getReqOpts, aippb.E_DefaultView, getDefaultView)
	}
	listReqOpts := &descriptorpb.MessageOptions{}
	proto.SetExtension(listReqOpts, aippb.E_Pagination, &aippb.PaginationOptions{DefaultPageSize: 50})
	proto.SetExtension(listReqOpts, aippb.E_Ordering, &aippb.OrderingOptions{Paths: []string{"*"}, Default: "title asc"})
	proto.SetExtension(listReqOpts, aippb.E_Filtering, &aippb.FilteringOptions{Paths: []string{"*"}})
	if listDefaultView != "" {
		proto.SetExtension(listReqOpts, aippb.E_DefaultView, listDefaultView)
	}

	getMethodOpts := &descriptorpb.MethodOptions{}
	proto.SetExtension(getMethodOpts, aippb.E_StandardMethod, &aippb.StandardMethod{Resource: "example.malonaz.com/Item"})
	listMethodOpts := &descriptorpb.MethodOptions{}
	proto.SetExtension(listMethodOpts, aippb.E_StandardMethod, &aippb.StandardMethod{Resource: "example.malonaz.com/Item"})

	getFields := []*descriptorpb.FieldDescriptorProto{
		{Name: proto.String("name"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("name")},
	}
	if getEnumType != "" {
		getFields = append(getFields, &descriptorpb.FieldDescriptorProto{
			Name: proto.String("view"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type: descriptorpb.FieldDescriptorProto_TYPE_ENUM.Enum(), TypeName: proto.String(getEnumType), JsonName: proto.String("view"),
		})
	}
	listFields := []*descriptorpb.FieldDescriptorProto{
		{Name: proto.String("parent"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("parent")},
		{Name: proto.String("filter"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("filter")},
		{Name: proto.String("order_by"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("orderBy")},
		{Name: proto.String("page_size"), Number: proto.Int32(4), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum(), JsonName: proto.String("pageSize")},
		{Name: proto.String("page_token"), Number: proto.Int32(5), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("pageToken")},
	}
	if listEnumType != "" {
		listFields = append(listFields, &descriptorpb.FieldDescriptorProto{
			Name: proto.String("view"), Number: proto.Int32(6), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type: descriptorpb.FieldDescriptorProto_TYPE_ENUM.Enum(), TypeName: proto.String(listEnumType), JsonName: proto.String("view"),
		})
	}

	fdp := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("example/v1/item.proto"),
		Package: proto.String("example.v1"),
		Syntax:  proto.String("proto3"),
		Options: &descriptorpb.FileOptions{GoPackage: proto.String("example.com/genproto/example/v1")},
		EnumType: []*descriptorpb.EnumDescriptorProto{
			{
				Name: proto.String("ItemView"),
				Value: []*descriptorpb.EnumValueDescriptorProto{
					{Name: proto.String("ITEM_VIEW_UNSPECIFIED"), Number: proto.Int32(0)},
					{Name: proto.String("ITEM_VIEW_BASIC"), Number: proto.Int32(1)},
					{Name: proto.String("ITEM_VIEW_FULL"), Number: proto.Int32(2)},
				},
			},
			{
				Name: proto.String("OtherView"),
				Value: []*descriptorpb.EnumValueDescriptorProto{
					{Name: proto.String("OTHER_VIEW_UNSPECIFIED"), Number: proto.Int32(0)},
					{Name: proto.String("OTHER_VIEW_BASIC"), Number: proto.Int32(1)},
					{Name: proto.String("OTHER_VIEW_FULL"), Number: proto.Int32(2)},
				},
			},
		},
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("ItemDetails"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("secret"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("secret")},
				},
			},
			{
				Name:    proto.String("Item"),
				Options: resourceOpts,
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("name"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("name")},
					{Name: proto.String("title"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("title")},
					{Name: proto.String("body"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("body")},
					{Name: proto.String("details"), Number: proto.Int32(4), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".example.v1.ItemDetails"), JsonName: proto.String("details"), Options: jsonFieldOpts},
					{Name: proto.String("blob"), Number: proto.Int32(5), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".example.v1.ItemDetails"), JsonName: proto.String("blob"), Options: nonNullableMsgOpts},
				},
			},
			{Name: proto.String("GetItemRequest"), Options: getReqOpts, Field: getFields},
			{Name: proto.String("ListItemsRequest"), Options: listReqOpts, Field: listFields},
			{
				Name: proto.String("ListItemsResponse"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("items"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".example.v1.Item"), JsonName: proto.String("items")},
					{Name: proto.String("next_page_token"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), JsonName: proto.String("nextPageToken")},
				},
			},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("ItemService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					{Name: proto.String("GetItem"), InputType: proto.String(".example.v1.GetItemRequest"), OutputType: proto.String(".example.v1.Item"), Options: getMethodOpts},
					{Name: proto.String("ListItems"), InputType: proto.String(".example.v1.ListItemsRequest"), OutputType: proto.String(".example.v1.ListItemsResponse"), Options: listMethodOpts},
				},
			},
		},
	}

	// Collect descriptor dependencies needed by protogen.
	deps := []*descriptorpb.FileDescriptorProto{}
	seen := map[string]bool{}
	var addDep func(fd protoreflect.FileDescriptor)
	addDep = func(fd protoreflect.FileDescriptor) {
		if seen[fd.Path()] {
			return
		}
		seen[fd.Path()] = true
		for i := 0; i < fd.Imports().Len(); i++ {
			addDep(fd.Imports().Get(i).FileDescriptor)
		}
		deps = append(deps, protodesc.ToFileDescriptorProto(fd))
	}
	addDep(annotationspb.File_google_api_resource_proto)
	addDep(aippb.File_malonaz_codegen_aip_v1_aip_proto)
	addDep(modelpb.File_malonaz_codegen_model_v1_model_proto)
	deps = append(deps, fdp)

	gen, err := protogen.Options{}.New(&pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{"example/v1/item.proto"},
		ProtoFile:      deps,
	})
	require.NoError(t, err)
	require.NoError(t, resource.RegisterAnnotations(gen.Files))

	var target *protogen.File
	for _, file := range gen.Files {
		if file.Desc.Path() == "example/v1/item.proto" {
			target = file
			break
		}
	}
	require.NotNil(t, target)
	return gen, target
}

func TestGenerateViews(t *testing.T) {
	t.Run("EmitsOmitColumnsColumnExprsAndGoExcludeMask", func(t *testing.T) {
		gen, file := buildViewTestPlugin(
			t,
			&aippb.ViewOptions{
				Views: []*aippb.ViewOptions_View{
					{
						Name:         "ITEM_VIEW_BASIC",
						ExcludePaths: []string{"body", "details.secret", "blob"},
					},
				},
			},
			".example.v1.ItemView", "ITEM_VIEW_FULL",
			".example.v1.ItemView", "ITEM_VIEW_BASIC",
		)
		g := gen.NewGeneratedFile("item_rpc.pb.go", "example.com/gengo/example/rpc")
		err := Generate(file, g, "rpc", &plugin.Opts{
			AdditionalGoImportPaths: map[string]protogen.GoImportPath{"model": "example.com/gengo/example/model"},
			Files:                   gen.Files,
		})
		require.NoError(t, err)

		content, err := g.Content()
		require.NoError(t, err)
		code := string(content)
		require.Contains(t, code, `postgres.ExceptColumns("body")`)
		require.Contains(t, code, `"details": "details #- '{secret}' AS details"`)
		require.Contains(t, code, `pbfieldmask.FromPaths("blob")`)
		require.Contains(t, code, `applyItemView(item, request.GetView(), v1.ItemView_ITEM_VIEW_FULL)`)
		require.Contains(t, code, `applyItemView(item, request.GetView(), v1.ItemView_ITEM_VIEW_BASIC)`)
	})

	t.Run("ViewFieldWithoutResourceOption", func(t *testing.T) {
		gen, file := buildViewTestPlugin(t, nil, ".example.v1.ItemView", "ITEM_VIEW_FULL", "", "")
		g := gen.NewGeneratedFile("item_rpc.pb.go", "example.com/gengo/example/rpc")
		err := Generate(file, g, "rpc", &plugin.Opts{
			AdditionalGoImportPaths: map[string]protogen.GoImportPath{"model": "example.com/gengo/example/model"},
			Files:                   gen.Files,
		})
		require.ErrorContains(t, err, "does not declare (malonaz.codegen.aip.v1.view)")
	})

	t.Run("UnknownViewNameInResourceOption", func(t *testing.T) {
		gen, file := buildViewTestPlugin(
			t,
			&aippb.ViewOptions{
				Views: []*aippb.ViewOptions_View{{Name: "ITEM_VIEW_TYPO", ExcludePaths: []string{"body"}}},
			},
			".example.v1.ItemView", "ITEM_VIEW_FULL", "", "",
		)
		g := gen.NewGeneratedFile("item_rpc.pb.go", "example.com/gengo/example/rpc")
		err := Generate(file, g, "rpc", &plugin.Opts{
			AdditionalGoImportPaths: map[string]protogen.GoImportPath{"model": "example.com/gengo/example/model"},
			Files:                   gen.Files,
		})
		require.ErrorContains(t, err, "not a defined non-zero value")
	})

	t.Run("MismatchedEnumsAcrossReadRPCs", func(t *testing.T) {
		gen, file := buildViewTestPlugin(
			t,
			&aippb.ViewOptions{
				Views: []*aippb.ViewOptions_View{{Name: "ITEM_VIEW_BASIC", ExcludePaths: []string{"body"}}},
			},
			".example.v1.ItemView", "ITEM_VIEW_FULL",
			".example.v1.OtherView", "OTHER_VIEW_BASIC",
		)
		g := gen.NewGeneratedFile("item_rpc.pb.go", "example.com/gengo/example/rpc")
		err := Generate(file, g, "rpc", &plugin.Opts{
			AdditionalGoImportPaths: map[string]protogen.GoImportPath{"model": "example.com/gengo/example/model"},
			Files:                   gen.Files,
		})
		require.ErrorContains(t, err, "use different view enums")
	})

	t.Run("MissingFullViewWhenGetHasView", func(t *testing.T) {
		gen, file := buildViewTestPlugin(
			t,
			&aippb.ViewOptions{
				Views: []*aippb.ViewOptions_View{
					{Name: "ITEM_VIEW_BASIC", ExcludePaths: []string{"body"}},
					{Name: "ITEM_VIEW_FULL", ExcludePaths: []string{"details.secret"}},
				},
			},
			".example.v1.ItemView", "ITEM_VIEW_FULL", "", "",
		)
		g := gen.NewGeneratedFile("item_rpc.pb.go", "example.com/gengo/example/rpc")
		err := Generate(file, g, "rpc", &plugin.Opts{
			AdditionalGoImportPaths: map[string]protogen.GoImportPath{"model": "example.com/gengo/example/model"},
			Files:                   gen.Files,
		})
		require.ErrorContains(t, err, "has no full view")
	})
}
