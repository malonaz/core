package rpc

import (
	"fmt"
	"sort"
	"strings"

	"google.golang.org/protobuf/compiler/protogen"

	"github.com/malonaz/core/tools/protoc-gen-core/goident"
	"github.com/malonaz/core/tools/protoc-gen-core/resource"
	"github.com/malonaz/core/tools/protoc-gen-core/schema"
)

var (
	pbfieldmaskPkg = protogen.GoImportPath("github.com/malonaz/core/go/pbutil/pbfieldmask")
)

// resourceViews holds the resolved AIP-157 view configuration for a resource
// across all of its standard read RPCs in a service.
type resourceViews struct {
	viewSet             *schema.ViewSet
	enum                *protogen.Enum
	fullValue           *protogen.EnumValue
	getHasView          bool
	methodToRequestView map[string]*schema.RequestView
}

func (rv *resourceViews) hasViews() bool {
	return rv != nil && rv.viewSet != nil
}

func (rv *resourceViews) anyGoExcludes() bool {
	return rv != nil && rv.viewSet.AnyGoExcludes()
}

func parseResourceViews(si *serviceInfo, pr *resource.ParsedResource, message *protogen.Message) (*resourceViews, error) {
	viewSet, err := schema.ParseViews(message)
	if err != nil {
		return nil, err
	}

	rv := &resourceViews{
		viewSet:             viewSet,
		methodToRequestView: map[string]*schema.RequestView{},
	}

	for _, method := range si.service.Methods {
		parsedRPC, err := resource.ParseRPC(method)
		if err != nil {
			return nil, fmt.Errorf("parsing rpc %s: %w", method.GoName, err)
		}
		if parsedRPC == nil || parsedRPC.ParsedResource.Desc.Singular != pr.Desc.Singular {
			continue
		}
		if !(parsedRPC.Get || parsedRPC.BatchGet || parsedRPC.List || parsedRPC.Search) {
			continue
		}

		requestView, err := schema.ParseRequestView(method.Input)
		if err != nil {
			return nil, err
		}
		if requestView == nil {
			continue
		}
		if viewSet == nil {
			return nil, fmt.Errorf("%s has a view field but resource %s does not declare (malonaz.codegen.aip.v1.view)",
				method.Input.GoIdent.GoName, pr.Desc.Type)
		}
		if rv.enum == nil {
			rv.enum = requestView.Enum
		} else if rv.enum.Desc.FullName() != requestView.Enum.Desc.FullName() {
			return nil, fmt.Errorf("read methods on %s use different view enums: %s and %s",
				pr.Desc.Type, rv.enum.Desc.FullName(), requestView.Enum.Desc.FullName())
		}
		rv.methodToRequestView[method.GoName] = requestView
		if parsedRPC.Get {
			rv.getHasView = true
		}
	}

	if rv.enum != nil {
		enumValueByName := make(map[string]*protogen.EnumValue, len(rv.enum.Values))
		for _, value := range rv.enum.Values {
			enumValueByName[string(value.Desc.Name())] = value
		}
		for _, view := range viewSet.Views {
			enumValue, ok := enumValueByName[view.Name]
			if !ok || enumValue.Desc.Number() == 0 {
				return nil, fmt.Errorf("view %q on %s is not a defined non-zero value of %s",
					view.Name, pr.Desc.Type, rv.enum.Desc.FullName())
			}
		}
		for _, value := range rv.enum.Values {
			if value.Desc.Number() == 0 {
				continue
			}
			resolved := viewSet.ByName(string(value.Desc.Name()))
			if resolved == nil || len(resolved.ExcludePaths) == 0 {
				rv.fullValue = value
				break
			}
		}
		if rv.getHasView && rv.fullValue == nil {
			return nil, fmt.Errorf("view enum %s on %s has no full view (a non-zero value with no exclude_paths)",
				rv.enum.Desc.FullName(), pr.Desc.Type)
		}
	}

	return rv, nil
}

func (mc *methodCtx) requestView() *schema.RequestView {
	if mc.views == nil {
		return nil
	}
	return mc.views.methodToRequestView[mc.mi.method.GoName]
}

// getFullViewField returns the struct literal field setting View to the full
// view for internal Get requests in Update/Delete/Undelete, or empty when
// GetRequest has no view field.
func (mc *methodCtx) getFullViewField() string {
	if mc.views == nil || !mc.views.getHasView {
		return ""
	}
	return fmt.Sprintf(", View: %s", mc.gen.qgi(mc.views.fullValue.GoIdent))
}

func (mc *methodCtx) viewColumnsFuncName() string {
	return goident.Var(mc.resourceGoName) + "ViewColumns"
}

func (mc *methodCtx) applyViewFuncName() string {
	return "apply" + mc.resourceGoName + "View"
}

func (mc *methodCtx) generateViewHelpers() {
	if mc.views == nil || mc.views.enum == nil {
		return
	}

	g := mc.g
	enumType := mc.gen.qgi(mc.views.enum.GoIdent)
	resourceVar := goident.Var(mc.resourceGoName)

	enumValueByName := make(map[string]*protogen.EnumValue, len(mc.views.enum.Values))
	for _, value := range mc.views.enum.Values {
		enumValueByName[string(value.Desc.Name())] = value
	}

	var sqlCases []struct {
		enumConst string
		varName   string
	}
	for _, view := range mc.views.viewSet.Views {
		if !view.HasSQLProjection() {
			continue
		}
		enumValue := enumValueByName[view.Name]
		varName := resourceVar + "_" + enumValue.GoIdent.GoName + "Columns"
		sqlCases = append(sqlCases, struct {
			enumConst string
			varName   string
		}{
			enumConst: mc.gen.qgi(enumValue.GoIdent),
			varName:   varName,
		})

		g.P(fmt.Sprintf("var %s = %s(", varName, mc.gen.ident(postgresPkg, "GetDBColumns")))
		g.P(fmt.Sprintf("  %s{},", mc.goTypeQgi))
		g.P(fmt.Sprintf("  %s(\"external\", \"true\"),", mc.gen.ident(postgresPkg, "ExceptTagMatch")))
		if len(view.OmitColumns) > 0 {
			quoted := make([]string, len(view.OmitColumns))
			for i, column := range view.OmitColumns {
				quoted[i] = fmt.Sprintf("%q", column)
			}
			g.P(fmt.Sprintf("  %s(%s),", mc.gen.ident(postgresPkg, "ExceptColumns"), strings.Join(quoted, ", ")))
		}
		if len(view.ColumnExprs) > 0 {
			keys := make([]string, 0, len(view.ColumnExprs))
			for k := range view.ColumnExprs {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			g.P(fmt.Sprintf("  %s(map[string]string{", mc.gen.ident(postgresPkg, "WithColumnExpressions")))
			for _, k := range keys {
				g.P(fmt.Sprintf("    %q: %q,", k, view.ColumnExprs[k]))
			}
			g.P("  }),")
		}
		g.P(")")
		g.P()
	}

	g.P(fmt.Sprintf("func %s(view %s, defaultView %s) []string {", mc.viewColumnsFuncName(), enumType, enumType))
	if len(sqlCases) == 0 {
		g.P("  return nil")
		g.P("}")
		g.P()
	} else {
		g.P("  if view == 0 {")
		g.P("    view = defaultView")
		g.P("  }")
		g.P("  switch view {")
		for _, c := range sqlCases {
			g.P(fmt.Sprintf("  case %s:", c.enumConst))
			g.P(fmt.Sprintf("    return %s", c.varName))
		}
		g.P("  default:")
		g.P("    return nil")
		g.P("  }")
		g.P("}")
		g.P()
	}

	if !mc.views.anyGoExcludes() {
		return
	}

	var goCases []struct {
		enumConst string
		varName   string
	}
	for _, view := range mc.views.viewSet.Views {
		if len(view.GoExcludePaths) == 0 {
			continue
		}
		enumValue := enumValueByName[view.Name]
		varName := resourceVar + "_" + enumValue.GoIdent.GoName + "ExcludeMask"
		goCases = append(goCases, struct {
			enumConst string
			varName   string
		}{
			enumConst: mc.gen.qgi(enumValue.GoIdent),
			varName:   varName,
		})
		quoted := make([]string, len(view.GoExcludePaths))
		for i, path := range view.GoExcludePaths {
			quoted[i] = fmt.Sprintf("%q", path)
		}
		g.P(fmt.Sprintf("var %s = %s(%s)", varName, mc.gen.ident(pbfieldmaskPkg, "FromPaths"), strings.Join(quoted, ", ")))
	}
	g.P()

	g.P(fmt.Sprintf("func %s(%s *%s, view %s, defaultView %s) {",
		mc.applyViewFuncName(), resourceVar, mc.protoType(), enumType, enumType))
	g.P("  if view == 0 {")
	g.P("    view = defaultView")
	g.P("  }")
	g.P("  switch view {")
	for _, c := range goCases {
		g.P(fmt.Sprintf("  case %s:", c.enumConst))
		g.P(fmt.Sprintf("    %s.ApplyInverse(%s)", c.varName, resourceVar))
	}
	g.P("  }")
	g.P("}")
	g.P()
}
