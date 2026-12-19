// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func (builder *QueryBuilder) buildChangeWatermark(
	_ *tree.TableFunction,
	ctx *BindContext,
	exprs []*plan.Expr,
	children []int32,
) (int32, error) {
	if len(exprs) != 0 {
		return 0, moerr.NewInvalidArg(
			builder.GetContext(),
			"change_watermark function has invalid input args length",
			len(exprs),
		)
	}
	return builder.appendNode(newChangeFunctionScan(
		builder,
		"change_watermark",
		children,
		exprs,
		changeWatermarkColDefs(),
	), ctx), nil
}

func (builder *QueryBuilder) buildTableChanges(
	_ *tree.TableFunction,
	ctx *BindContext,
	exprs []*plan.Expr,
	children []int32,
) (int32, error) {
	if len(exprs) != 4 {
		return 0, moerr.NewInvalidArg(
			builder.GetContext(),
			"table_changes function has invalid input args length",
			len(exprs),
		)
	}
	databaseName, ok := stringLiteral(exprs[0])
	if !ok || strings.TrimSpace(databaseName) == "" {
		return 0, moerr.NewInvalidInput(
			builder.GetContext(),
			"table_changes database name must be a non-empty string literal",
		)
	}
	tableName, ok := stringLiteral(exprs[1])
	if !ok || strings.TrimSpace(tableName) == "" {
		return 0, moerr.NewInvalidInput(
			builder.GetContext(),
			"table_changes table name must be a non-empty string literal",
		)
	}

	objectRef, sourceDef, err := builder.resolveTableChangesSource(databaseName, tableName)
	if err != nil {
		return 0, err
	}
	// The function's output schema is synthetic. Cached and prepared plans
	// both depend on the underlying table's catalog identity and version.
	builder.qry.CatalogDependencies = appendPrepareSchemas(
		builder.qry.CatalogDependencies, prepareSchemaRef(objectRef, sourceDef))

	cols := tableChangesOutputColDefs(sourceDef)

	node := newChangeFunctionScan(
		builder,
		"table_changes",
		children,
		exprs,
		cols,
	)
	// Keep the resolved source on the function scan so authorization can apply
	// the same SELECT privilege check as a normal table scan. The executor opens
	// the relation directly, so tenant filtering alone is not an authorization
	// boundary.
	node.ObjRef = objectRef
	if sourceDef.TableType == catalog.SystemClusterRel ||
		(strings.EqualFold(databaseName, catalog.MO_CATALOG) &&
			(strings.EqualFold(tableName, catalog.MO_DATABASE) ||
				strings.EqualFold(tableName, catalog.MO_TABLES))) {
		// Shared physical tables must be opened under the system account before
		// the transaction relation cache is populated. The executor still
		// filters every returned row to the SQL caller's account.
		node.TableDef.TblFunc.Param = []byte{1}
	}
	return builder.appendNode(node, ctx), nil
}

// resolveTableChangesSource is also used for the pagination heading proof.
// Use the actual function's explicit source database/table and current catalog
// (not the lexical CTE's names or the query's inherited historical snapshot).
// The real bind remains responsible for dependencies and authorization.
func (builder *QueryBuilder) resolveTableChangesSource(databaseName, tableName string) (*plan.ObjectRef, *plan.TableDef, error) {
	objectRef, sourceDef, err := builder.compCtx.Resolve(databaseName, tableName, nil, nil)
	if err != nil {
		return nil, nil, err
	}
	if err := catalog.ValidateTableChangesSource(objectRef, sourceDef); err != nil {
		return nil, nil, err
	}
	return objectRef, sourceDef, nil
}

// tableChangesOutputColDefs is the authoritative synthetic schema used by
// both FUNCTION_SCAN and the names-only inference. Never mutate catalog cols.
func tableChangesOutputColDefs(sourceDef *plan.TableDef) []*plan.ColDef {
	cols := []*plan.ColDef{
		varcharChangeColumn(catalog.TableChangesAttrChangeType),
		varcharChangeColumn(catalog.TableChangesAttrCommitTS),
		{
			Name: catalog.TableChangesAttrTableID,
			Typ:  plan.Type{Id: int32(types.T_uint64)},
		},
		{
			Name: catalog.TableChangesAttrSchemaVersion,
			Typ:  plan.Type{Id: int32(types.T_uint32)},
		},
	}
	for _, sourceCol := range sourceDef.Cols {
		if sourceCol.Hidden {
			continue
		}
		col := *sourceCol
		col.Typ.NotNullable = false
		cols = append(cols, &col)
	}

	return cols
}

// tableChangesDeclaredColDefs proves the dynamic heading only for the
// literal source arguments admitted by the actual binder. There is no
// data scan, argument evaluation, plan mutation or dependency publication.
func (builder *QueryBuilder) tableChangesDeclaredColDefs(tbl *tree.TableFunction) []*plan.ColDef {
	if builder == nil || builder.compCtx == nil || tbl == nil || tbl.Func == nil || len(tbl.Func.Exprs) != 4 {
		return nil
	}
	name := func(expr tree.Expr) (string, bool) {
		lit, ok := stripNameConstParens(expr).(*tree.NumVal)
		if !ok || lit.ValType != tree.P_char {
			return "", false
		}
		value := lit.String()
		return value, strings.TrimSpace(value) != ""
	}
	db, ok := name(tbl.Func.Exprs[0])
	if !ok {
		return nil
	}
	table, ok := name(tbl.Func.Exprs[1])
	if !ok {
		return nil
	}
	_, def, err := builder.resolveTableChangesSource(db, table)
	if err != nil {
		return nil
	}
	for _, col := range def.Cols {
		if col == nil {
			return nil
		}
	}
	return tableChangesOutputColDefs(def)
}

func stringLiteral(expr *plan.Expr) (string, bool) {
	if expr == nil || expr.GetLit() == nil || expr.GetLit().Isnull {
		return "", false
	}
	return expr.GetLit().GetSval(), expr.Typ.Id == int32(types.T_varchar) ||
		expr.Typ.Id == int32(types.T_char) ||
		expr.Typ.Id == int32(types.T_text)
}

func newChangeFunctionScan(
	builder *QueryBuilder,
	name string,
	children []int32,
	exprs []*plan.Expr,
	cols []*plan.ColDef,
) *plan.Node {
	return &plan.Node{
		NodeType: plan.Node_FUNCTION_SCAN,
		Stats:    &plan.Stats{},
		TableDef: &plan.TableDef{
			TableType: "func_table",
			TblFunc:   &plan.TableFunction{Name: name},
			Cols:      cols,
		},
		BindingTags:     []int32{builder.genNewBindTag()},
		Children:        children,
		TblFuncExprList: exprs,
	}
}

func varcharChangeColumn(name string) *plan.ColDef {
	return &plan.ColDef{
		Name: name,
		Typ: plan.Type{
			Id:    int32(types.T_varchar),
			Width: types.MaxVarcharLen,
		},
	}
}

func changeWatermarkColDefs() []*plan.ColDef { return []*plan.ColDef{varcharChangeColumn("watermark")} }
