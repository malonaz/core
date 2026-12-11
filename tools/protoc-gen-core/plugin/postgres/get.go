package postgres

import (
	"fmt"
)

func (mc *msgCtx) generateGet() {
	g := mc.g

	columnsParam := ""
	columnsExpr := mc.writeColumns()
	if mc.hasViews {
		columnsParam = ", columns []string"
		columnsExpr = "columns"
	}

	g.P(fmt.Sprintf("func (s *Store) Get%s(ctx context.Context, %s string%s) (*%s, error) {",
		mc.goType, mc.patternVarIDsGoTrue(), columnsParam, mc.goTypeFqi))

	if mc.hasViews {
		g.P("  if columns == nil {")
		g.P(fmt.Sprintf("    columns = %s", mc.writeColumns()))
		g.P("  }")
		g.P()
	}

	if mc.multiPattern {
		g.P(fmt.Sprintf("  conditions := make([]string, 0, %d)", len(mc.columnBindings)))
		g.P(fmt.Sprintf("  params := make([]any, 0, %d)", len(mc.columnBindings)))
		mc.emitIDConditionAppends("  ", idParamName)
		g.P(fmt.Sprintf("  query := %s + \" WHERE \" + %s(conditions, \" AND \")", mc.selectExpr(columnsExpr), mc.stringsI("Join")))
		g.P("  rows, err := s.client.Query(ctx, query, params...)")
	} else {
		g.P(fmt.Sprintf("  query := %s + ` WHERE %s`", mc.selectExpr(columnsExpr), mc.qualifiedPlaceholderDecls()))
		g.P(fmt.Sprintf("  rows, err := s.client.Query(ctx, query, %s)", mc.patternVarIDsGoTrue()))
	}

	g.P("  if err != nil {")
	g.P(fmt.Sprintf("    return nil, %s(\"getting %s: %%w\", err)", mc.fmtI("Errorf"), mc.goName))
	g.P("  }")
	g.P(fmt.Sprintf("  row, err := %s(rows, %s[%s])", mc.pgx("CollectOneRow"), mc.pgx("RowToAddrOfStructByNameLax"), mc.goTypeFqi))
	g.P("  if err != nil {")
	g.P(fmt.Sprintf("    if err == %s {", mc.pgx("ErrNoRows")))
	g.P(fmt.Sprintf("      return nil, %s", mc.errNotExist))
	g.P("    }")
	g.P(fmt.Sprintf("    return nil, %s(\"collecting row: %%w\", err)", mc.fmtI("Errorf")))
	g.P("  }")
	g.P("  return row, nil")
	g.P("}")
	g.P()
}
