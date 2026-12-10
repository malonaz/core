package rpc

import (
	"fmt"
	"strings"

	"github.com/huandu/xstrings"

	"github.com/malonaz/core/tools/protoc-gen-core/goident"
)

func (mc *methodCtx) generateBatchGet() error {
	g := mc.g
	method := mc.mi.method
	pr := mc.pr
	resourceGoName := mc.resourceGoName

	g.P(fmt.Sprintf("func (s *%s) %s(ctx %s, request *%s) (*%s, error) {",
		mc.serverGoName, method.GoName, mc.gen.ident(contextPkg, "Context"), mc.inputType(), mc.outputType()))

	if mc.multiPattern {
		// Resolve which resource pattern the parent identifies (wildcard
		// segments allowed); each name under this parent must match that
		// pattern exactly. HasParent alone is a prefix check and would accept
		// names from deeper patterns.
		g.P("  var parentPatternValue string")
		g.P("  if request.Parent != \"\" {")
		g.P("    switch {")
		for _, pattern := range mc.parentedPatterns() {
			g.P(fmt.Sprintf("    case %s(\"%s\", request.Parent):", mc.gen.ident(resourcenamePkg, "Match"), pattern.Parent.Value))
			g.P(fmt.Sprintf("      parentPatternValue = \"%s\"", pattern.Value))
		}
		g.P("    default:")
		g.P(fmt.Sprintf("      return nil, %s(%s, \"invalid parent name %%q\", request.Parent).Err()",
			mc.statusErrorf(), mc.codes("InvalidArgument")))
		g.P("    }")
		g.P("  }")
		g.P()
	} else if mc.pattern.Parent != nil {
		parent := mc.pattern.Parent
		g.P(fmt.Sprintf("  var %s string", parent.VariableIDs(true)))
		g.P("  if request.Parent != \"\" {")
		g.P(fmt.Sprintf("    if err := %s(request.Parent, \"%s\", %s); err != nil {",
			mc.gen.ident(resourcenamePkg, "Sscan"), parent.Value, parent.VariableIDPtrs()))
		g.P(fmt.Sprintf("      return nil, %s(%s, \"invalid parent name: %%v\", err).Err()",
			mc.statusErrorf(), mc.codes("InvalidArgument")))
		g.P("    }")
		g.P("  }")
		g.P()
	}

	for _, varName := range mc.varNames() {
		g.P(fmt.Sprintf("  %sIds := make([]string, len(request.GetNames()))", varName))
	}
	g.P()

	g.P("  for i, name := range request.Names {")
	g.P(fmt.Sprintf("    if %s(name) {", mc.gen.ident(resourcenamePkg, "ContainsWildcard")))
	g.P(fmt.Sprintf("      return nil, %s(%s, \"name cannot contain wildcard\").Err()",
		mc.statusErrorf(), mc.codes("InvalidArgument")))
	g.P("    }")

	if mc.multiPattern {
		g.P("    if request.Parent != \"\" {")
		g.P(fmt.Sprintf("      if !%s(name, request.Parent) {", mc.gen.ident(resourcenamePkg, "HasParent")))
		g.P(fmt.Sprintf("        return nil, %s(%s, \"name %%q does not have parent %%q\", name, request.Parent).Err()",
			mc.statusErrorf(), mc.codes("InvalidArgument")))
		g.P("      }")
		g.P(fmt.Sprintf("      if !%s(parentPatternValue, name) {", mc.gen.ident(resourcenamePkg, "Match")))
		g.P(fmt.Sprintf("        return nil, %s(%s, \"name %%q is not a direct child of parent %%q\", name, request.Parent).Err()",
			mc.statusErrorf(), mc.codes("InvalidArgument")))
		g.P("      }")
		g.P("    }")
	} else if mc.pattern.Parent != nil {
		g.P("    if request.Parent != \"\" && !" + mc.gen.ident(resourcenamePkg, "HasParent") + "(name, request.Parent) {")
		g.P(fmt.Sprintf("      return nil, %s(%s, \"name %%q does not have parent %%q\", name, request.Parent).Err()",
			mc.statusErrorf(), mc.codes("InvalidArgument")))
		g.P("    }")
	}

	g.P(fmt.Sprintf("    %s, err := %s(name)", mc.idParams(), mc.parseName))
	g.P("    if err != nil {")
	g.P(fmt.Sprintf("      return nil, %s(%s, \"parsing name %%s: %%v\", name, err).Err()",
		mc.statusErrorf(), mc.codes("InvalidArgument")))
	g.P("    }")

	for _, varName := range mc.varNames() {
		g.P(fmt.Sprintf("    %sIds[i] = %sId", varName, varName))
	}

	g.P("  }")
	g.P()

	requestView := mc.requestView()
	var storeArgs []string
	storeArgs = append(storeArgs, "ctx")
	for _, varName := range mc.varNames() {
		storeArgs = append(storeArgs, varName+"Ids")
	}
	if mc.views.hasViews() {
		if requestView != nil {
			g.P(fmt.Sprintf("  dbColumns := %s(request.GetView(), %s)",
				mc.viewColumnsFuncName(), mc.gen.qgi(requestView.DefaultValue.GoIdent)))
			storeArgs = append(storeArgs, "dbColumns")
		} else {
			storeArgs = append(storeArgs, "nil")
		}
	}
	g.P(fmt.Sprintf("  db%s, err := s.store.BatchGet%s(%s)",
		pr.PluralGoName(), pr.PluralGoName(), strings.Join(storeArgs, ", ")))
	g.P("  if err != nil {")
	g.P(fmt.Sprintf("    return nil, %s(err, \"batch getting %s\").Err()",
		mc.statusFromError(), xstrings.ToSnakeCase(resourceGoName)))
	g.P("  }")
	// Unwritten lazy singletons are missing rows, filled in with their defaults below.
	if !mc.lazy {
		g.P(fmt.Sprintf("  if len(db%s) != len(request.Names) {", pr.PluralGoName()))
		g.P(fmt.Sprintf("    return nil, %s(%s, \"expected %%d %s, found %%d\", len(request.Names), len(db%s)).Err()",
			mc.statusErrorf(), mc.codes("NotFound"), pr.Desc.Plural, pr.PluralGoName()))
		g.P("  }")
	}
	g.P()

	g.P(fmt.Sprintf("  %sNameTo%s := make(map[string]*%s, len(request.Names))",
		xstrings.ToCamelCase(resourceGoName), resourceGoName, mc.protoType()))
	g.P(fmt.Sprintf("  for _, db%s := range db%s {", mc.modelGoName, pr.PluralGoName()))
	g.P(fmt.Sprintf("    %s, err := db%s.ToPb()", goident.Var(resourceGoName), mc.modelGoName))
	g.P("    if err != nil {")
	g.P(fmt.Sprintf("      return nil, %s(%s, \"converting %s from model to pb: %%v\", err).Err()",
		mc.statusErrorf(), mc.codes("Internal"), pr.Desc.Singular))
	g.P("    }")
	g.P(fmt.Sprintf("    %sNameTo%s[%s.Name] = %s",
		xstrings.ToCamelCase(resourceGoName), resourceGoName, goident.Var(resourceGoName), goident.Var(resourceGoName)))
	g.P("  }")
	g.P()

	g.P(fmt.Sprintf("  %s := make([]*%s, 0, len(db%s))",
		goident.Var(pr.PluralGoName()), mc.protoType(), pr.PluralGoName()))
	g.P("  for _, name := range request.Names {")
	g.P(fmt.Sprintf("    %s, ok := %sNameTo%s[name]",
		goident.Var(resourceGoName), xstrings.ToCamelCase(resourceGoName), resourceGoName))
	g.P("    if !ok {")
	if mc.lazy {
		g.P(fmt.Sprintf("      if %s, err = s.default%s(name); err != nil {", goident.Var(resourceGoName), resourceGoName))
		g.P("        return nil, err")
		g.P("      }")
	} else {
		g.P(fmt.Sprintf("      return nil, %s(%s, \"could not find %%q\", name).Err()",
			mc.statusErrorf(), mc.codes("NotFound")))
	}
	g.P("    }")
	if requestView != nil && mc.views.anyGoExcludes() {
		g.P(fmt.Sprintf("    %s(%s, request.GetView(), %s)",
			mc.applyViewFuncName(), goident.Var(resourceGoName), mc.gen.qgi(requestView.DefaultValue.GoIdent)))
	}
	g.P(fmt.Sprintf("    %s = append(%s, %s)",
		goident.Var(pr.PluralGoName()), goident.Var(pr.PluralGoName()), goident.Var(resourceGoName)))
	g.P("  }")
	g.P()

	g.P(fmt.Sprintf("  return &%s{", mc.gen.qgi(method.Output.GoIdent)))
	g.P(fmt.Sprintf("    %s: %s,", pr.PluralGoName(), goident.Var(pr.PluralGoName())))
	g.P("  }, nil")
	g.P("}")
	g.P()
	return nil
}
