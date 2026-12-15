package rpc

import (
	"fmt"
	"strings"

	"github.com/huandu/xstrings"

	"github.com/malonaz/core/tools/protoc-gen-core/goident"
)

func (mc *methodCtx) generateList() {
	g := mc.g
	method := mc.mi.method
	pr := mc.pr
	resourceGoName := mc.resourceGoName

	// List request parser.
	g.P(fmt.Sprintf("var %sParser = %s[*%s, *%s](%s(%s()), %s(%s()))",
		goident.Var(method.Input.GoIdent.GoName),
		mc.gen.ident(aipPkg, "MustNewListRequestParser"), mc.inputType(), mc.protoType(),
		mc.gen.ident(aipPkg, "WithFilteringOpts"),
		mc.gen.ident(aipPkg, "WithFQN"),
		mc.gen.ident(aipPkg, "WithOrderingOpts"),
		mc.gen.ident(aipPkg, "WithOrderingFQN"),
	))
	g.P()

	g.P(fmt.Sprintf("func (s *%s) %s(ctx %s, request *%s) (*%s, error) {",
		mc.serverGoName, method.GoName, mc.gen.ident(contextPkg, "Context"), mc.inputType(), mc.outputType()))

	mc.generateParseParent("request.Parent")

	g.P("  // Parse request")
	g.P(fmt.Sprintf("  parsedRequest, err := %sParser.Parse(request)",
		goident.Var(method.Input.GoIdent.GoName)))
	g.P("  if err != nil {")
	g.P(fmt.Sprintf("    return nil, %s(%s, \"%%v\", err).Err()",
		mc.statusErrorf(), mc.codes("InvalidArgument")))
	g.P("  }")
	g.P("  whereClause, whereParams := parsedRequest.GetSQLWhereClause()")
	requestView := mc.requestView()
	if requestView != nil {
		g.P(fmt.Sprintf("  dbColumns := %s(request.GetView(), %s)",
			mc.viewColumnsFuncName(), mc.gen.qgi(requestView.DefaultValue.GoIdent)))
	} else {
		g.P("  var dbColumns []string")
	}
	g.P()

	// Retrieve from the database.
	g.P("  // Retrieve from the database.")
	dbName := "db" + resourceGoName
	listArgs := "ctx, "
	if parentIDNames := mc.parentIDNames(); len(parentIDNames) > 0 {
		listArgs += strings.Join(parentIDNames, ", ") + ", "
	}
	if mc.softDeletable {
		listArgs += "request.ShowDeleted, "
	}
	listArgs += "whereClause, parsedRequest.GetSQLOrderByClause(), parsedRequest.GetSQLPaginationClause(), "
	if mc.pagesBeforeJoins {
		listArgs += "parsedRequest.ReadsJoinedFields(), "
	}
	listArgs += "dbColumns, whereParams..."
	g.P(fmt.Sprintf("  %ss, err := s.store.%s(%s)", dbName, method.GoName, listArgs))
	g.P("  if err != nil {")
	g.P(fmt.Sprintf("    return nil, %s(err, \"listing %s\").Err()",
		mc.statusFromError(), xstrings.ToSnakeCase(pr.PluralGoName())))
	g.P("  }")
	g.P(fmt.Sprintf("  nextPageToken := parsedRequest.GetNextPageToken(len(%ss))", dbName))
	g.P("  if nextPageToken != \"\" {")
	g.P(fmt.Sprintf("    %ss = %ss[:len(%ss)-1]", dbName, dbName, dbName))
	g.P("  }")
	g.P()

	// Convert back to proto.
	g.P("  // Convert back to proto.")
	g.P(fmt.Sprintf("  %s := make([]*%s, 0, len(%ss))",
		goident.Var(pr.PluralGoName()), mc.protoType(), dbName))
	g.P(fmt.Sprintf("  for _, %s := range %ss {", dbName, dbName))
	g.P(fmt.Sprintf("    %s, err := %s.ToPb()", goident.Var(resourceGoName), dbName))
	g.P("    if err != nil {")
	g.P(fmt.Sprintf("      return nil, %s(%s, \"converting model.%s to %s: %%v\", err).Err()",
		mc.statusErrorf(), mc.codes("Internal"), resourceGoName, resourceGoName))
	g.P("    }")
	if requestView != nil && mc.views.anyGoExcludes() {
		g.P(fmt.Sprintf("    %s(%s, request.GetView(), %s)",
			mc.applyViewFuncName(), goident.Var(resourceGoName), mc.gen.qgi(requestView.DefaultValue.GoIdent)))
	}
	g.P(fmt.Sprintf("    %s = append(%s, %s)",
		goident.Var(pr.PluralGoName()), goident.Var(pr.PluralGoName()), goident.Var(resourceGoName)))
	g.P("  }")
	g.P()

	// Return response.
	g.P("  // Create and return response.")
	g.P(fmt.Sprintf("  return &%s{", mc.gen.qgi(method.Output.GoIdent)))
	g.P(fmt.Sprintf("    %s: %s,", pr.PluralGoName(), goident.Var(pr.PluralGoName())))
	g.P("    NextPageToken: nextPageToken,")
	g.P("  }, nil")
	g.P("}")
	g.P()
}

// generateParseParent declares parentIDNames() and scans them out of the parent
// expression, returning `nil, InvalidArgument` from the enclosing function when
// it matches none of the resource's parent patterns.
func (mc *methodCtx) generateParseParent(parentExpr string) {
	g := mc.g
	if mc.multiPattern {
		// The parent can follow any of the resource's parent patterns; the
		// identifiers of the unmatched patterns stay empty and are not filtered on.
		parentIDNames := mc.parentIDNames()
		g.P("// Parse parent names")
		g.P(fmt.Sprintf("  var %s string", strings.Join(parentIDNames, ", ")))
		g.P("  switch {")
		if mc.rootPattern() != nil {
			g.P(fmt.Sprintf("  case %s == \"\":", parentExpr))
		}
		for _, parent := range mc.uniqueParentPatterns() {
			g.P(fmt.Sprintf("  case %s(\"%s\", %s):", mc.gen.ident(resourcenamePkg, "Match"), parent.Value, parentExpr))
			g.P(fmt.Sprintf("    if err := %s(%s, \"%s\", %s); err != nil {",
				mc.gen.ident(resourcenamePkg, "Sscan"), parentExpr, parent.Value, parent.VariableIDPtrs()))
			g.P(fmt.Sprintf("      return nil, %s(%s, \"invalid parent name: %%v\", err).Err()",
				mc.statusErrorf(), mc.codes("InvalidArgument")))
			g.P("    }")
		}
		g.P("  default:")
		g.P(fmt.Sprintf("    return nil, %s(%s, \"invalid parent name %%q\", %s).Err()",
			mc.statusErrorf(), mc.codes("InvalidArgument"), parentExpr))
		g.P("  }")
		g.P()
	} else if mc.pattern.Parent != nil {
		parent := mc.pattern.Parent
		g.P("// Parse parent names")
		g.P(fmt.Sprintf("  var %s string", parent.VariableIDs(true)))
		g.P(fmt.Sprintf("  if err := %s(%s, \"%s\", %s); err != nil {",
			mc.gen.ident(resourcenamePkg, "Sscan"), parentExpr, parent.Value, parent.VariableIDPtrs()))
		g.P(fmt.Sprintf("    return nil, %s(%s, \"invalid parent name: %%v\", err).Err()",
			mc.statusErrorf(), mc.codes("InvalidArgument")))
		g.P("  }")
		g.P()
	}
}
