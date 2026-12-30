// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

const (
	QueryPublicationTablesFunction  = "mo_query_publication_tables"
	QueryPublicationColumnsFunction = "mo_query_publication_columns"
)

type queryPublicationMetadataProvider interface {
	CanReadQueryPublicationMetadata() bool
}

// Only a catalog-resolved information_schema system view can request these rows.
// The persisted SELECT retains its original columns and ordinary catalog rows.
func (builder *QueryBuilder) appendQueryPublicationMetadata(source *tree.Select, def *TableDef, obj *ObjectRef, snapshot *Snapshot) (*tree.Select, func(), error) {
	noCleanup := func() {}
	if snapshot != nil || obj == nil || obj.PubInfo != nil || def.TableType != catalog.SystemViewRel || !strings.EqualFold(obj.SchemaName, "information_schema") {
		return source, noCleanup, nil
	}
	view := strings.ToLower(obj.ObjName)
	if view != "tables" && view != "columns" {
		return source, noCleanup, nil
	}
	provider, ok := builder.compCtx.(queryPublicationMetadataProvider)
	if !ok || !provider.CanReadQueryPublicationMetadata() {
		return source, noCleanup, nil
	}
	builder.qry.HasQueryPublicationMetadata = true
	selectSQL := queryPublicationMetadataSQL(view, def)
	rows, err := mysql.ParseOne(builder.GetContext(), selectSQL, 1)
	if err != nil {
		return nil, noCleanup, err
	}
	if selectRows, ok := rows.(*tree.Select); ok {
		left := &tree.ParenSelect{Select: source}
		right := &tree.ParenSelect{Select: selectRows}
		return tree.NewSelect(tree.NewUnionClause(tree.UNION, left, right, true), nil, nil), rows.Free, nil
	}
	rows.Free()
	return source, noCleanup, nil
}

func queryPublicationMetadataSQL(view string, def *TableDef) string {
	fields := map[string]string{
		"TABLE_CATALOG": "'def'", "TABLE_SCHEMA": "sub_db", "TABLE_NAME": "export_name",
	}
	functionName := QueryPublicationTablesFunction
	if view == "tables" {
		fields["TABLE_TYPE"] = "'VIEW'"
		fields["ROW_FORMAT"] = "'Compressed'"
		fields["TABLE_COLLATION"] = "'utf8mb4_0900_ai_ci'"
		fields["TABLE_COMMENT"] = "''"

	} else {
		fields["COLUMN_NAME"] = "col_name"
		fields["ORDINAL_POSITION"] = "cast(ord as int)"
		fields["IS_NULLABLE"] = "if(is_required=1,'NO','YES')"
		columnType := queryPublicationColumnTypeSQL("type_bin", "members")
		fields["DATA_TYPE"] = sysview.InformationSchemaColumnDataTypeSQL("type_bin", "members")
		fields["COLUMN_TYPE"] = columnType
		fields["SRS_ID"] = "(case when upper(mo_show_visible_bin(type_bin,3)) like '% SRID %' " +
			"then cast(split_part(upper(mo_show_visible_bin(type_bin,3)), ' SRID ', 2) as bigint) else NULL end)"
		fields["CHARACTER_MAXIMUM_LENGTH"] = "internal_char_length(type_bin, members)"
		fields["CHARACTER_OCTET_LENGTH"] = "internal_char_size(type_bin, members)"
		fields["NUMERIC_PRECISION"] = "internal_numeric_precision(type_bin, members)"
		fields["NUMERIC_SCALE"] = "internal_numeric_scale(type_bin, members)"
		fields["DATETIME_PRECISION"] = "internal_datetime_scale(type_bin)"
		fields["CHARACTER_SET_NAME"] = sysview.InformationSchemaColumnCharacterSetSQL("type_bin")
		fields["COLLATION_NAME"] = sysview.ColumnCollationSQL("type_bin", true)
		fields["COLUMN_KEY"] = "''"
		fields["EXTRA"] = "''"
		fields["PRIVILEGES"] = "'select'"
		fields["COLUMN_COMMENT"] = "''"
		fields["GENERATION_EXPRESSION"] = "''"
		functionName = QueryPublicationColumnsFunction
	}
	projection := make([]string, 0, len(def.Cols))
	for _, col := range def.Cols {
		if col.Hidden {
			continue
		}
		name := col.GetOriginCaseName()
		expression := fields[strings.ToUpper(name)]
		if expression == "" {
			expression = "NULL"
		}
		projection = append(projection, expression+" AS "+sqlquote.Ident(name))
	}
	return "select " + strings.Join(projection, ",") + " from " + functionName + "() as query_publication_metadata"
}

func queryPublicationColumnTypeSQL(typ, members string) string {
	return fmt.Sprintf("coalesce(mo_show_visible_bin_enum(%s,%s),mo_show_visible_bin(%s,3))", typ, members, typ)
}

func (builder *QueryBuilder) buildQueryPublicationMetadataFunction(name string, ctx *BindContext, exprs []*Expr) (int32, error) {
	if len(exprs) != 0 {
		return 0, moerr.NewInvalidInput(builder.GetContext(), "query publication metadata takes no arguments")
	}
	tp := Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	cols := []*ColDef{{Name: "sub_db", Typ: tp}, {Name: "export_name", Typ: tp}}
	if name == QueryPublicationColumnsFunction {
		cols = append(cols,
			&ColDef{Name: "col_name", Typ: tp}, &ColDef{Name: "ord", Typ: Type{Id: int32(types.T_int32)}},
			&ColDef{Name: "type_bin", Typ: Type{Id: int32(types.T_varbinary), Width: 128}}, &ColDef{Name: "members", Typ: tp},
			&ColDef{Name: "is_required", Typ: Type{Id: int32(types.T_int32)}})
	}
	builder.qry.HasQueryPublicationMetadata = true
	return builder.appendNode(&Node{
		NodeType: planpb.Node_FUNCTION_SCAN, Stats: &planpb.Stats{},
		TableDef:    &TableDef{TableType: "func_table", TblFunc: &planpb.TableFunction{Name: name}, Cols: cols},
		BindingTags: []int32{builder.genNewBindTag()},
	}, ctx), nil
}

// Keep the public predicate above the UNION. Only a text equality on one of
// its two catalog keys is also applied inside the independent branches.
func (builder *QueryBuilder) pushQueryPublicationMetadataKeys(barrier *Node, filters []*Expr, separateNonEquiConds bool) {
	if len(filters) == 0 || len(barrier.Children) != 1 || barrier.Limit != nil || barrier.Offset != nil {
		return
	}
	view := builder.qry.Nodes[barrier.Children[0]]
	if !queryPublicationMetadataProject(view) {
		return
	}
	set := builder.qry.Nodes[view.Children[0]]
	if set.NodeType != planpb.Node_UNION_ALL || len(set.Children) != 2 || len(set.BindingTags) != 1 ||
		set.Limit != nil || set.Offset != nil {
		return
	}
	ordinary := builder.qry.Nodes[set.Children[0]]
	publication := builder.qry.Nodes[set.Children[1]]
	if !queryPublicationMetadataProject(ordinary) || !queryPublicationMetadataProject(publication) {
		return
	}
	scan := builder.qry.Nodes[publication.Children[0]]
	name := scan.GetTableDef().GetTblFunc().GetName()
	if scan.NodeType != planpb.Node_FUNCTION_SCAN || len(scan.Children) != 0 || len(scan.BindingTags) != 1 ||
		(name != QueryPublicationTablesFunction && name != QueryPublicationColumnsFunction) {
		return
	}

	headings := builder.ctxByNode[barrier.NodeId].headings
	var ordinaryFilters []*Expr
	for _, filter := range filters {
		column, value := queryPublicationMetadataEquality(filter)
		if column == nil || column.RelPos != view.BindingTags[0] || column.ColPos < 0 ||
			int(column.ColPos) >= len(headings) || int(column.ColPos) >= len(view.ProjectList) {
			continue
		}
		position := view.ProjectList[column.ColPos].GetCol()
		if position == nil || position.RelPos != set.BindingTags[0] || position.ColPos < 0 ||
			int(position.ColPos) >= len(ordinary.ProjectList) || int(position.ColPos) >= len(publication.ProjectList) {
			continue
		}
		var key int32
		switch strings.ToLower(headings[column.ColPos]) {
		case "table_schema":
			key = 0
		case "table_name":
			key = 1
		default:
			continue
		}
		projection := queryPublicationMetadataStringSource(publication.ProjectList[position.ColPos])
		if col := projection.GetCol(); col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos != key {
			continue
		}
		if len(scan.TblFuncExprList) == 0 {
			scan.TblFuncExprList = []*Expr{MakePlan2NullTextConstExprWithType(""), MakePlan2NullTextConstExprWithType("")}
		}
		if !isNullLiteralExpr(scan.TblFuncExprList[key]) {
			continue
		}
		scan.TblFuncExprList[key] = DeepCopyExpr(value)

		// Bind against the ordinary arm's own input column. A VARCHAR
		// widening from UNION binding can be stripped for byte equality.
		projection = queryPublicationMetadataStringSource(ordinary.ProjectList[position.ColPos])
		if projection.GetCol() == nil {
			continue
		}
		rebound, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{DeepCopyExpr(projection), DeepCopyExpr(value)})
		if err == nil {
			ordinaryFilters = append(ordinaryFilters, rebound)
		}
	}
	if len(ordinaryFilters) > 0 {
		child, residual := builder.pushdownFilters(ordinary.Children[0], ordinaryFilters, separateNonEquiConds)
		if len(residual) > 0 {
			child = builder.appendNode(&Node{NodeType: planpb.Node_FILTER, Children: []int32{child}, FilterList: residual}, nil)
		}
		ordinary.Children[0] = child
	}
}

func queryPublicationMetadataProject(node *Node) bool {
	return node.NodeType == planpb.Node_PROJECT && len(node.Children) == 1 && len(node.BindingTags) == 1 &&
		node.Limit == nil && node.Offset == nil
}

func queryPublicationMetadataEquality(expr *Expr) (*planpb.ColRef, *Expr) {
	fn := expr.GetF()
	if !hasNonNilFunctionArgs(fn, 2) {
		return nil, nil
	}
	id, overload := function.DecodeOverloadID(fn.Func.Obj)
	if id != function.EQUAL || overload != 0 {
		return nil, nil
	}
	left, right := fn.Args[0], fn.Args[1]
	column := queryPublicationMetadataStringSource(left).GetCol()
	if column == nil {
		column = queryPublicationMetadataStringSource(right).GetCol()
		right = left
	}
	if column == nil {
		return nil, nil
	}
	// DATABASE() is stable within a statement, but USE can change it between
	// executions of a prepared plan. Push the call itself, not its value.
	if db := right.GetF(); db != nil && db.GetFunc().GetObj() == function.EncodeOverloadID(function.DATABASE, 0) && len(db.Args) == 0 {
		return column, right
	}
	if queryPublicationMetadataStringSource(right).GetP() != nil {
		return column, right
	}
	// Preserve the comparison binder's implicit TEXT-to-VARCHAR conversion
	// for prepared values. A bounded VARCHAR can change the supplied bytes.
	arg := queryPublicationMetadataImplicitStringCastInput(right)
	if arg.GetP() != nil && types.T(arg.Typ.Id) == types.T_text && types.T(right.Typ.Id) == types.T_varchar {
		return column, right
	}
	right = queryPublicationMetadataStringSource(right)
	if lit := right.GetLit(); lit != nil && !lit.Isnull && !lit.IsBin && lit.Src == nil {
		if _, ok := lit.Value.(*planpb.Literal_Sval); ok {
			return column, right
		}
	}
	return nil, nil
}

// The admitted types use byte equality. Follow only widening implicit casts
// that preserve the bytes of a VARCHAR (or a text literal/parameter).
func queryPublicationMetadataStringSource(expr *Expr) *Expr {
	if expr == nil {
		return nil
	}
	switch types.T(expr.Typ.Id) {
	case types.T_char, types.T_varchar, types.T_text:
	default:
		return nil
	}
	if expr.GetF() == nil {
		return expr
	}
	source := queryPublicationMetadataImplicitStringCastInput(expr)
	if source == nil {
		return nil
	}
	from, to := types.T(source.Typ.Id), types.T(expr.Typ.Id)
	if (from == types.T_varchar || from == types.T_char && source.GetLit() != nil) &&
		(to == types.T_text || (to == types.T_varchar && expr.Typ.Width >= source.Typ.Width)) {
		return queryPublicationMetadataStringSource(source)
	}
	return nil
}

func queryPublicationMetadataImplicitStringCastInput(expr *Expr) *Expr {
	fn := expr.GetF()
	if !hasNonNilFunctionArgs(fn, 2) || fn.Args[1].GetT() == nil {
		return nil
	}
	id, overload := function.DecodeOverloadID(fn.Func.Obj)
	if id != function.CAST || overload != 0 || !makeTypeByPlan2Expr(expr).Eq(makeTypeByPlan2Expr(fn.Args[1])) {
		return nil
	}
	return fn.Args[0]
}

// 4.2 records the owning view in OriginViews, including account-qualified
// privilege keys. Only discard the local lookup in the innermost TABLES view.
func inInformationSchemaTables(node *Node) bool {
	if len(node.OriginViews) == 0 {
		return false
	}
	key := node.OriginViews[len(node.OriginViews)-1]
	db, view, _, _, qualified, err := ParseViewPrivilegeKey(key)
	if !qualified {
		db, view, _, err = ParseViewDependencyKey(key)
	}
	return err == nil && strings.EqualFold(db, INFORMATION_SCHEMA) && strings.EqualFold(view, "tables")
}
