// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	derivedTableName                   = "_t"
	defaultmaxRowThenUnusePkFilterExpr = 1024
)

type dmlSelectInfo struct {
	tblInfo *dmlTableInfo
	rootId  int32
}

type dmlTableInfo struct {
	typ            string
	objRef         []*ObjectRef
	tableDefs      []*TableDef
	isClusterTable []bool
	haveConstraint bool
	isMulti        bool
	needAggFilter  bool
	updateKeys     []map[string]tree.Expr // This slice index correspond to tableDefs
	oldColPosMap   []map[string]int       // origin table values to their position in derived table
	newColPosMap   []map[string]int       // insert/update values to their position in derived table
	nameToIdx      map[string]int         // Mapping of table full path name to tableDefs index，such as： 'tpch.nation -> 0'
	idToName       map[uint64]string      // Mapping of tableId to full path name of table
	alias          map[string]int         // Mapping of table aliases to tableDefs array index,If there is no alias, replace it with the original name of the table
}

// deleteSource distinguishes explicit aliases from implicit table names when
// validating a qualified DELETE target, without losing the source's CTE scope.
type deleteSource struct {
	schema, table string
	explicitAlias bool
}

// resolveDeleteTargetAliases validates writable identity before either DELETE
// planner resolves catalog tables. CTE names belong to the FROM source scope,
// not to the target alias scope; keep source qualification until after that check.
func resolveDeleteTargetAliases(ctx CompilerContext, stmt *tree.Delete) (map[string]deleteSource, error) {
	aliases := make(map[string]deleteSource)
	for _, source := range stmt.TableRefs {
		collectDeleteSourceNames(source, "", aliases)
	}
	var ctes map[string]bool
	if stmt.With != nil {
		ctes = make(map[string]bool, len(stmt.With.CTEs))
		for _, cte := range stmt.With.CTEs {
			ctes[string(cte.Name.Alias)] = true
		}
	}
	for _, target := range stmt.Tables {
		if aliased, ok := target.(*tree.AliasedTableExpr); ok {
			target = aliased.Expr
		}
		name, ok := target.(*tree.TableName)
		if !ok {
			return nil, moerr.NewInvalidInput(ctx.GetContext(), "unsupported DELETE target")
		}
		dbName, tableName := string(name.SchemaName), string(name.ObjectName)
		source := deleteSource{schema: dbName, table: tableName}
		if len(stmt.TableRefs) != 0 {
			var found bool
			source, found = aliases[tableName]
			if !found {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "missing FROM-clause entry for table '%s'", tableName)
			}
		}
		if source.schema == "" && ctes[source.table] {
			return nil, moerr.NewInvalidInputf(ctx.GetContext(), "cannot delete from CTE %s", source.table)
		}
		if dbName != "" && !source.explicitAlias {
			sourceDB := source.schema
			if sourceDB == "" {
				sourceDB = ctx.DefaultDatabase()
			}
			if dbName != sourceDB || tableName != source.table {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "DELETE target %s.%s does not match its source", dbName, tableName)
			}
		}
	}
	return aliases, nil
}

func collectDeleteSourceNames(expr tree.TableExpr, alias string, aliases map[string]deleteSource) {
	switch t := expr.(type) {
	case *tree.TableName:
		source := deleteSource{schema: string(t.SchemaName), table: string(t.ObjectName), explicitAlias: alias != ""}
		if alias == "" {
			alias = source.table
		}
		aliases[alias] = source
	case *tree.AliasedTableExpr:
		if t.As.Alias != "" {
			alias = string(t.As.Alias)
		}
		collectDeleteSourceNames(t.Expr, alias, aliases)
	case *tree.ParenTableExpr:
		collectDeleteSourceNames(t.Expr, alias, aliases)
	case *tree.ApplyTableExpr:
		if alias == "" {
			collectDeleteSourceNames(t.Left, "", aliases)
		}
	case *tree.JoinTableExpr:
		// A group alias never identifies an individual writable table.
		if alias == "" {
			collectDeleteSourceNames(t.Left, "", aliases)
			collectDeleteSourceNames(t.Right, "", aliases)
		}
	}
}

func appendCheckConstraintPlan(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	lastNodeID int32,
	inputTag int32,
	colName2Idx map[string]int32,
	ignoreMode bool, ordinal ...*plan.Expr,
) (int32, error) {
	return appendCheckConstraintPlanWithColLookup(builder, bindCtx, tableDef, lastNodeID, inputTag,
		func(name string, _ int32) (int32, bool) {
			pos, ok := colName2Idx[tableDef.Name+"."+name]
			return pos, ok
		}, ignoreMode, ordinal...)
}

func appendCheckConstraintPlanWithColLookup(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	lastNodeID int32,
	inputTag int32,
	lookupColPos func(name string, tablePos int32) (int32, bool),
	ignoreMode bool, ordinal ...*plan.Expr,
) (int32, error) {
	if len(tableDef.EnforcedChecks()) == 0 {
		return lastNodeID, nil
	}
	tableColProjList := make([]*plan.Expr, len(tableDef.Cols))
	for i, col := range tableDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		colPos, ok := lookupColPos(col.Name, int32(i))
		if !ok {
			return 0, moerr.NewInternalErrorf(
				builder.GetContext(),
				"cannot find column %s.%s for check constraint",
				tableDef.Name,
				col.Name,
			)
		}
		tableColProjList[i] = &plan.Expr{
			Typ: col.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: inputTag,
					ColPos: colPos,
					Name:   col.Name,
				},
			},
		}
	}

	filterList, err := buildCheckConstraintExprs(builder, tableDef, tableColProjList, ignoreMode, ordinal...)
	if err != nil {
		return 0, err
	}
	return builder.appendRowBoundFilter(bindCtx, lastNodeID, filterList, getProjectionByLastNodeIfAvailable(builder, lastNodeID)), nil
}

func requireCheckConstraintProtocol(ctx context.Context, proc *process.Process) error {
	if proc == nil {
		return nil
	}
	value, ok := moruntime.ServiceRuntime(proc.GetService()).
		GetGlobalVariables(moruntime.MOProtocolVersion)
	version, valid := value.(int64)
	if !ok || !valid || version < defines.MORPCVersion7 {
		return moerr.NewNotSupported(
			ctx,
			"CHECK constraints require all CNs to support protocol version 7",
		)
	}
	return nil
}

func getProjectionByLastNodeIfAvailable(builder *QueryBuilder, lastNodeID int32) []*Expr {
	visited := make(map[int32]struct{})
	for {
		if _, ok := visited[lastNodeID]; ok {
			return nil
		}
		visited[lastNodeID] = struct{}{}
		lastNode := builder.qry.Nodes[lastNodeID]
		if len(lastNode.ProjectList) > 0 {
			return getProjectionByLastNode(builder, lastNodeID)
		}
		if len(lastNode.Children) == 0 {
			return nil
		}
		lastNodeID = lastNode.Children[0]
	}
}

func getUpdateTableInfo(ctx CompilerContext, stmt *tree.Update) (*dmlTableInfo, error) {
	tblInfo, err := getDmlTableInfo(ctx, stmt.Tables, stmt.With, nil, "update")
	if err != nil {
		return nil, err
	}

	// A PostgreSQL-style UPDATE ... FROM may match a single target row from
	// multiple source rows. Mark it for dedup so the planner does not
	// produce duplicate-row writes.
	if stmt.From != nil && len(stmt.From.Tables) > 0 {
		tblInfo.needAggFilter = true
	}

	// check update field and set updateKeys
	usedTbl := make(map[string]map[string]tree.Expr)
	allColumns := make(map[string]map[string]struct{})
	for alias, idx := range tblInfo.alias {
		allColumns[alias] = make(map[string]struct{})
		for _, col := range tblInfo.tableDefs[idx].Cols {
			allColumns[alias][col.Name] = struct{}{}
		}
	}

	// checkSetGeneratedCol returns skip=true when the SET assigns DEFAULT to a
	// stored generated column (which should be silently dropped so the base
	// column's recomputation fills it), or an error when a non-DEFAULT value
	// is assigned to any generated column. Mirrors bind_update.go's behaviour.
	checkSetGeneratedCol := func(alias, column string, expr tree.Expr) (bool, error) {
		idx, ok := tblInfo.alias[alias]
		if !ok {
			return false, nil
		}
		tableDef := tblInfo.tableDefs[idx]
		for _, col := range tableDef.Cols {
			if col.Name != column || col.GeneratedCol == nil {
				continue
			}
			if _, ok := expr.(*tree.DefaultVal); ok {
				return true, nil
			}
			return false, moerr.NewGeneratedColumnValue(ctx.GetContext(), column, tableDef.Name)
		}
		return false, nil
	}

	appendToTbl := func(table, column string, expr tree.Expr) {
		if _, exists := usedTbl[table]; !exists {
			usedTbl[table] = make(map[string]tree.Expr)
		}
		usedTbl[table][column] = expr
	}

	for _, updateExpr := range stmt.Exprs {
		if len(updateExpr.Names) > 1 {
			return nil, moerr.NewNYI(ctx.GetContext(), "unsupport expr")
		}
		parts := updateExpr.Names[0]
		expr := updateExpr.Expr
		if parts.NumParts > 1 {
			colName := parts.ColName()
			tblName := parts.TblName()
			if idx, tblExists := tblInfo.alias[tblName]; tblExists {
				if err := checkUpdateTargetDatabase(ctx, parts, tblInfo.objRef[idx]); err != nil {
					return nil, err
				}
				if _, colExists := allColumns[tblName][colName]; colExists {
					skip, err := checkSetGeneratedCol(tblName, colName, expr)
					if err != nil {
						return nil, err
					}
					if !skip {
						appendToTbl(tblName, colName, expr)
					}
				} else {
					return nil, moerr.NewInternalErrorf(ctx.GetContext(), "column '%v' not found in table %s", parts.ColNameOrigin(), parts.TblNameOrigin())
				}
			} else {
				return nil, moerr.NewNoSuchTable(ctx.GetContext(), "", parts.TblNameOrigin())
			}
		} else {
			colName := parts.ColName()
			tblName := ""
			found := false
			for alias, columns := range allColumns {
				if _, colExists := columns[colName]; colExists {
					if tblName != "" {
						return nil, moerr.NewInternalErrorf(ctx.GetContext(), "Column '%v' in field list is ambiguous", parts.ColNameOrigin())
					}
					found = true
					skip, err := checkSetGeneratedCol(alias, colName, expr)
					if err != nil {
						return nil, err
					}
					if !skip {
						appendToTbl(alias, colName, expr)
					}
				}
			}
			if !found && stmt.With != nil {
				var str string
				for i, c := range stmt.With.CTEs {
					if i > 0 {
						str += ", "
					}
					str += string(c.Name.Alias)
				}
				return nil, moerr.NewInternalErrorf(ctx.GetContext(), "column '%v' not found in table or the target table %s of the UPDATE is not updatable", parts.ColNameOrigin(), str)
			} else if !found {
				return nil, moerr.NewInternalErrorf(ctx.GetContext(), "column '%v' not found in table %s", parts.ColNameOrigin(), tblName)
			}
		}
	}

	// remove unused table
	newTblInfo := &dmlTableInfo{
		nameToIdx:     make(map[string]int),
		idToName:      make(map[uint64]string),
		alias:         make(map[string]int),
		isMulti:       tblInfo.isMulti,
		needAggFilter: tblInfo.needAggFilter,
	}
	// Preserve the original target-table order from tblInfo. Iterating
	// usedTbl directly would randomize order across runs (Go map
	// iteration), which makes the fallback UPDATE planner emit the
	// per-target column blocks in a non-deterministic layout.
	aliasByIdx := make([]string, len(tblInfo.tableDefs))
	for alias, idx := range tblInfo.alias {
		aliasByIdx[idx] = alias
	}
	for _, alias := range aliasByIdx {
		columns, ok := usedTbl[alias]
		if !ok {
			continue
		}
		idx := tblInfo.alias[alias]
		tblDef := tblInfo.tableDefs[idx]
		newTblInfo.objRef = append(newTblInfo.objRef, tblInfo.objRef[idx])
		newTblInfo.tableDefs = append(newTblInfo.tableDefs, tblDef)
		newTblInfo.isClusterTable = append(newTblInfo.isClusterTable, tblInfo.isClusterTable[idx])
		newTblInfo.alias[alias] = len(newTblInfo.tableDefs) - 1
		newTblInfo.updateKeys = append(newTblInfo.updateKeys, columns)

		if !newTblInfo.haveConstraint {
			if len(tblDef.RefChildTbls) > 0 {
				newTblInfo.haveConstraint = true
			} else if len(tblDef.Fkeys) > 0 {
				newTblInfo.haveConstraint = true
			} else {
				for _, indexdef := range tblDef.Indexes {
					if indexdef.Unique {
						newTblInfo.haveConstraint = true
						break
					}
				}
			}
		}
	}
	for idx, ref := range newTblInfo.objRef {
		key := ref.SchemaName + "." + ref.ObjName
		newTblInfo.idToName[newTblInfo.tableDefs[idx].TblId] = key
		newTblInfo.nameToIdx[key] = idx
	}

	return newTblInfo, nil
}

func checkTableType(ctx context.Context, tableDef *TableDef, op string) error {
	if tableDef.TableType == catalog.SystemSourceRel {
		return moerr.NewInvalidInput(ctx, "cannot insert/update/delete from source")
	} else if tableDef.TableType == catalog.SystemExternalRel {
		isIceberg, err := IsIcebergTableDef(ctx, tableDef)
		if err != nil {
			return err
		}
		if isIceberg {
			if op == "insert" {
				return nil
			}
			return moerr.NewInvalidInput(ctx, "cannot update/delete from Iceberg table mapping in P1 append phase")
		}
		// A writable external table (created with WRITE_FILE_PATTERN) accepts
		// INSERT/LOAD; everything else on an external table is rejected.
		if op == "insert" {
			if _, ok := GetWriteFilePattern(getExternParamFromTableDef(tableDef)); ok {
				return nil
			}
		}
		return moerr.NewInvalidInput(ctx, "cannot insert/update/delete from external table")
	} else if tableDef.TableType == catalog.SystemViewRel {
		return moerr.NewInvalidInput(ctx, "cannot insert/update/delete from view")
	} else if tableDef.TableType == catalog.SystemSequenceRel && ctx.Value(defines.BgKey{}) == nil {
		return moerr.NewInvalidInput(ctx, "Cannot insert/update/delete from sequence")
	}
	return nil
}

func setTableExprToDmlTableInfo(ctx CompilerContext, tbl tree.TableExpr, tblInfo *dmlTableInfo, aliasMap map[string]deleteSource, withMap map[string]struct{}) error {
	var tblName, dbName, alias string

	if aliasTbl, ok := tbl.(*tree.AliasedTableExpr); ok {
		alias = string(aliasTbl.As.Alias)
		tbl = aliasTbl.Expr
	}

	if joinTbl, ok := tbl.(*tree.JoinTableExpr); ok {
		tblInfo.needAggFilter = true
		err := setTableExprToDmlTableInfo(ctx, joinTbl.Left, tblInfo, aliasMap, withMap)
		if err != nil {
			return err
		}
		if joinTbl.Right != nil {
			return setTableExprToDmlTableInfo(ctx, joinTbl.Right, tblInfo, aliasMap, withMap)
		}
		return nil
	}

	if baseTbl, ok := tbl.(*tree.TableName); ok {
		tblName = string(baseTbl.ObjectName)
		dbName = string(baseTbl.SchemaName)
	}

	if _, exist := withMap[tblName]; exist {
		return nil
	}

	if aliasNames, exist := aliasMap[tblName]; exist {
		alias = tblName // work in delete statement
		dbName = aliasNames.schema
		tblName = aliasNames.table
	}

	if tblName == "" {
		return nil
	}

	if dbName == "" {
		dbName = ctx.DefaultDatabase()
	}

	obj, tableDef, err := ctx.Resolve(dbName, tblName, nil)
	if err != nil {
		return err
	}
	if tableDef == nil {
		return moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}

	if err := checkTableType(ctx.GetContext(), tableDef, tblInfo.typ); err != nil {
		return err
	}

	var newCols []*ColDef
	for _, col := range tableDef.Cols {
		if col.Hidden && tblInfo.typ == "insert" {
			if col.Name == catalog.FakePrimaryKeyColName {
				// fake pk is auto increment, need to fill.
				// TODO(fagongzi): we need to use a separate tag to mark the columns
				// for these behaviors, instead of using column names, which needs to
				// be changed after 0.8
				newCols = append(newCols, col)
			}
		} else {
			newCols = append(newCols, col)
		}
	}
	// note: the `rowId` column has been excluded from `TableDef` in the `insert` statement
	tableDef.Cols = newCols

	isClusterTable := util.TableIsClusterTable(tableDef.GetTableType())
	accountId, err := ctx.GetAccountId()
	if err != nil {
		return err
	}
	if isClusterTable && accountId != catalog.System_Account {
		return moerr.NewInternalError(ctx.GetContext(), "only the sys account can insert/update/delete the cluster table")
	}

	if util.TableIsClusterTable(tableDef.GetTableType()) && accountId != catalog.System_Account {
		return moerr.NewInternalErrorf(ctx.GetContext(), "only the sys account can insert/update/delete the cluster table %s", tableDef.GetName())
	}
	if obj.PubInfo != nil {
		return moerr.NewInternalError(ctx.GetContext(), "cannot insert/update/delete from public table")
	}

	if !tblInfo.haveConstraint {
		if len(tableDef.RefChildTbls) > 0 {
			tblInfo.haveConstraint = true
		} else if len(tableDef.Fkeys) > 0 {
			tblInfo.haveConstraint = true
		} else {
			for _, indexdef := range tableDef.Indexes {
				if indexdef.Unique {
					tblInfo.haveConstraint = true
					break
				}
			}
		}
	}

	nowIdx := len(tblInfo.tableDefs)
	tblInfo.isClusterTable = append(tblInfo.isClusterTable, isClusterTable)
	objName := tblName
	if obj != nil && obj.ObjName != "" {
		// Use resolved object name in DML refs so INSERT/UPDATE/DELETE share
		// the same physical-name view (especially for temporary tables).
		objName = obj.ObjName
	}
	tblInfo.objRef = append(tblInfo.objRef, &ObjectRef{
		Obj:        int64(tableDef.TblId),
		SchemaName: dbName,
		ObjName:    objName,
	})
	tblInfo.tableDefs = append(tblInfo.tableDefs, tableDef)
	key := dbName + "." + tblName
	tblInfo.nameToIdx[key] = nowIdx
	tblInfo.idToName[tableDef.TblId] = key
	if alias == "" {
		alias = tblName
	}
	// For temporary tables or aliased tables, we need to preserve the original name used in the query
	// so that binding logic can find it later.
	tableDef.OriginalName = alias
	tblInfo.alias[alias] = nowIdx

	return nil
}

func getDmlTableInfo(ctx CompilerContext, tableExprs tree.TableExprs, with *tree.With, aliasMap map[string]deleteSource, typ string) (*dmlTableInfo, error) {
	tblInfo := &dmlTableInfo{
		typ:       typ,
		nameToIdx: make(map[string]int),
		idToName:  make(map[uint64]string),
		alias:     make(map[string]int),
	}

	cteMap := make(map[string]struct{})
	if with != nil {
		for _, cte := range with.CTEs {
			cteMap[string(cte.Name.Alias)] = struct{}{}
		}
	}

	for _, tbl := range tableExprs {
		err := setTableExprToDmlTableInfo(ctx, tbl, tblInfo, aliasMap, cteMap)
		if err != nil {
			return nil, err
		}
	}
	tblInfo.isMulti = len(tblInfo.objRef) > 1
	tblInfo.needAggFilter = tblInfo.needAggFilter || tblInfo.isMulti

	return tblInfo, nil
}

func initInsertStmt(builder *QueryBuilder, bindCtx *BindContext, stmt *tree.Insert, info *dmlSelectInfo) (bool, map[string]bool, map[string]bool, error) {
	var err error
	var syntaxHasColumnNames bool
	// var uniqueCheckOnAutoIncr string
	var insertColumns []string
	tableDef := info.tblInfo.tableDefs[0]
	colToIdx := make(map[string]int)
	oldColPosMap := make(map[string]int)
	tableDef.Name2ColIndex = make(map[string]int32)
	for i, col := range tableDef.Cols {
		colToIdx[col.Name] = i
		oldColPosMap[col.Name] = i
		tableDef.Name2ColIndex[col.Name] = int32(i)
	}
	info.tblInfo.oldColPosMap = append(info.tblInfo.oldColPosMap, oldColPosMap)
	info.tblInfo.newColPosMap = append(info.tblInfo.newColPosMap, oldColPosMap)

	// dbName := string(stmt.Table.(*tree.TableName).SchemaName)
	// if dbName == "" {
	// 	dbName = builder.compCtx.DefaultDatabase()
	// }

	existAutoPkCol := false

	insertWithoutUniqueKeyMap := make(map[string]bool)
	var ifInsertFromUniqueColMap map[string]bool
	if insertColumns, err = getInsertColsFromStmt(builder.GetContext(), stmt, tableDef); err != nil {
		return false, nil, nil, err
	}
	if stmt.Columns != nil {
		syntaxHasColumnNames = true
	}

	var astSlt *tree.Select
	var selectBindCtx *BindContext
	switch slt := stmt.Rows.Select.(type) {
	// rewrite 'insert into tbl values (1,1)' to 'insert into tbl select * from (values row(1,1))'
	case *tree.ValuesClause:
		isAllDefault := false
		if slt.Rows[0] == nil {
			isAllDefault = true
		}
		if isAllDefault {
			for j, row := range slt.Rows {
				if row != nil {
					return false, nil, nil, moerr.NewWrongValueCountOnRow(builder.GetContext(), j+1)
				}
			}
		} else {
			colCount := len(insertColumns)
			for j, row := range slt.Rows {
				if len(row) != colCount {
					return false, nil, nil, moerr.NewWrongValueCountOnRow(builder.GetContext(), j+1)
				}
			}
		}

		// example1:insert into a values ();
		// but it does not work at the case:
		// insert into a(a) values (); insert into a values (0),();
		if isAllDefault && syntaxHasColumnNames {
			return false, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "insert values does not match the number of columns")
		}
		err = buildValueScan(isAllDefault, info, builder, bindCtx, tableDef, slt, insertColumns, colToIdx)
		if err != nil {
			return false, nil, nil, err
		}

	case *tree.SelectClause, *tree.UnionClause:
		astSlt = stmt.Rows

		subCtx := NewBindContext(builder, bindCtx)
		selectBindCtx = subCtx
		subCtx.numericProjectionTypes = insertProjectionTypes(insertColumns, tableDef)
		info.rootId, err = builder.bindSelect(astSlt, subCtx, false)
		if err != nil {
			return false, nil, nil, err
		}
		ifInsertFromUniqueColMap = make(map[string]bool)

	case *tree.ParenSelect:
		astSlt = slt.Select

		subCtx := NewBindContext(builder, bindCtx)
		selectBindCtx = subCtx
		subCtx.numericProjectionTypes = insertProjectionTypes(insertColumns, tableDef)
		info.rootId, err = builder.bindSelect(astSlt, subCtx, false)
		if err != nil {
			return false, nil, nil, err
		}
		// ifInsertFromUniqueColMap = make(map[string]bool)

	default:
		return false, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "insert has unknown select statement")
	}

	if err = builder.addBinding(info.rootId, tree.AliasClause{Alias: derivedTableName}, bindCtx); err != nil {
		return false, nil, nil, err
	}

	lastNode := builder.qry.Nodes[info.rootId]
	if len(insertColumns) != len(lastNode.ProjectList) {
		return false, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "insert values does not match the number of columns")
	}

	var findTableDefFromSource func(node *plan.Node) *plan.TableDef
	findTableDefFromSource = func(node *plan.Node) *plan.TableDef {
		if node == nil {
			return nil
		}
		if node.NodeType == plan.Node_TABLE_SCAN {
			return node.TableDef
		} else {
			if len(node.Children) == 0 {
				return nil
			}
			return findTableDefFromSource(builder.qry.Nodes[node.Children[0]])
		}
	}

	getUniqueColMap := func(tableDef *plan.TableDef) map[string]struct{} {
		result := make(map[string]struct{})
		if tableDef != nil {
			if tableDef.Pkey != nil {
				for _, name := range tableDef.Pkey.Names {
					if name != catalog.FakePrimaryKeyColName {
						result[name] = struct{}{}
					}
				}
			}
			for _, index := range tableDef.Indexes {
				if index.Unique {
					for _, name := range index.Parts {
						result[name] = struct{}{}
					}
				}
			}
		}
		return result
	}
	var fromUniqueCols map[string]struct{}
	if ifInsertFromUniqueColMap != nil {
		tableDef := findTableDefFromSource(lastNode)
		fromUniqueCols = getUniqueColMap(tableDef)
	}

	tag := builder.qry.Nodes[info.rootId].BindingTags[0]
	oldProject := append([]*Expr{}, lastNode.ProjectList...)

	insertColToExpr := make(map[string]*Expr)
	var distinctInputs map[int32]struct{}
	for i, column := range insertColumns {
		colIdx := colToIdx[column]
		target := tableDef.Cols[colIdx].Typ
		projExpr := &plan.Expr{
			Typ: oldProject[i].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tag,
					ColPos: int32(i),
				},
			},
		}
		projExpr, err = builder.projectedEnumForAssignment(projExpr, target, selectBindCtx, int32(i), info.rootId, &distinctInputs)
		if err != nil {
			return false, nil, nil, err
		}
		projExpr, err = builder.forceProjectedAssignmentCastExpr(
			projExpr, oldProject[i], target, builder.isInsertIgnore, column)
		if err != nil {
			return false, nil, nil, err
		}
		insertColToExpr[column] = projExpr
		if ifInsertFromUniqueColMap != nil {
			col := lastNode.ProjectList[i].GetCol()
			if col != nil {
				if _, ok := fromUniqueCols[col.Name]; ok {
					ifInsertFromUniqueColMap[column] = true
				}
			}
		}
	}

	// create table t(a int, b int unique key);
	// insert into t(a) values (1);  -> isInsertWithoutUniqueKey = true,  then we do not need a plan to insert unique_key_hidden_table;
	// create table t(a int, b int unique key auto_increment)	-> isInsertWithoutUniqueKey is allways false
	// create table t(a int, b int unique key default 10) 		-> isInsertWithoutUniqueKey is allways false
	for _, idx := range tableDef.Indexes {
		if idx.Unique {
			withoutUniqueCol := true
			for _, name := range idx.Parts {
				_, ok := insertColToExpr[name]
				if ok {
					withoutUniqueCol = false
					break
				} else {
					// insert without unique
					// then need check col is not auto_incr & default is not null
					col := tableDef.Cols[tableDef.Name2ColIndex[name]]
					if col.Typ.AutoIncr || (col.Default.Expr != nil && !isNullExpr(col.Default.Expr)) {
						withoutUniqueCol = false
						break
					}
				}
			}
			insertWithoutUniqueKeyMap[idx.IndexName] = withoutUniqueCol
		}
	}

	// have tables : t1(a default 0, b int, pk(a,b)) ,  t2(j int,k int)
	// rewrite 'insert into t1 select * from t2' to
	// select 'select _t.j, _t.k from (select * from t2) _t(j,k)
	// --------
	// rewrite 'insert into t1(b) values (1)' to
	// select 'select 0, _t.column_0 from (select * from values (1)) _t(column_0)
	projectList := make([]*Expr, 0, len(tableDef.Cols))
	pkCols := make(map[string]struct{})
	// External tables have no primary key (not even a fake hidden one).
	if tableDef.Pkey != nil {
		for _, name := range tableDef.Pkey.Names {
			pkCols[name] = struct{}{}
		}
	}
	for _, col := range tableDef.Cols {
		if oldExpr, exists := insertColToExpr[col.Name]; exists {
			projectList = append(projectList, oldExpr)
			// if col.Typ.AutoIncr {
			// if _, ok := pkCols[col.Name]; ok {
			// 	uniqueCheckOnAutoIncr, err = builder.compCtx.GetDbLevelConfig(dbName, "unique_check_on_autoincr")
			// 	if err != nil {
			// 		return false, nil, err
			// 	}
			// 	if uniqueCheckOnAutoIncr == "Error" {
			// 		return false, nil, moerr.NewInvalidInput(builder.GetContext(), "When unique_check_on_autoincr is set to error, insertion of the specified value into auto-incr pk column is not allowed.")
			// 	}
			// }
			// }
		} else {
			defExpr, err := assignmentDefault(builder.GetContext(), col, builder.isInsertIgnore)
			if err != nil {
				return false, nil, nil, err
			}

			if col.Typ.AutoIncr {
				if _, ok := pkCols[col.Name]; ok {
					existAutoPkCol = true
				}
			}

			projectList = append(projectList, defExpr)
		}
	}

	// append ProjectNode
	projectCtx := NewBindContext(builder, bindCtx)
	lastTag := builder.genNewBindTag()
	info.rootId = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projectList,
		Children:    []int32{info.rootId},
		BindingTags: []int32{lastTag},
	}, projectCtx)

	return existAutoPkCol, insertWithoutUniqueKeyMap, ifInsertFromUniqueColMap, nil
}

func deleteToSelect(builder *QueryBuilder, bindCtx *BindContext, node *tree.Delete, haveConstraint bool, tblInfo *dmlTableInfo) (int32, []map[string]int32, error) {
	var selectList []tree.SelectExpr
	fromTables := &tree.From{}
	colName2Idx := make([]map[string]int32, len(tblInfo.tableDefs))

	getResolveExpr := func(alias string) {
		var ret *tree.UnresolvedName
		defIdx := tblInfo.alias[alias]
		colName2Idx[defIdx] = make(map[string]int32)
		if haveConstraint {
			for _, col := range tblInfo.tableDefs[defIdx].Cols {
				colName2Idx[defIdx][col.Name] = int32(len(selectList))
				ret = tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(col.Name, 1))
				selectList = append(selectList, tree.SelectExpr{
					Expr: ret,
				})
			}
		} else {
			colName2Idx[defIdx][catalog.Row_ID] = int32(len(selectList))
			ret = tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(catalog.Row_ID, 1))
			selectList = append(selectList, tree.SelectExpr{
				Expr: ret,
			})
			pkName := getTablePriKeyName(tblInfo.tableDefs[defIdx].Pkey)
			if pkName != "" {
				colName2Idx[defIdx][pkName] = int32(len(selectList))
				ret = tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(pkName, 1))
				selectList = append(selectList, tree.SelectExpr{
					Expr: ret,
				})
			}
		}
	}

	for _, tbl := range node.Tables {
		if aliasTbl, ok := tbl.(*tree.AliasedTableExpr); ok {
			alias := string(aliasTbl.As.Alias)
			if alias != "" {
				getResolveExpr(alias)
			} else {
				astTbl := aliasTbl.Expr.(*tree.TableName)
				getResolveExpr(string(astTbl.ObjectName))
			}
		} else if astTbl, ok := tbl.(*tree.TableName); ok {
			getResolveExpr(string(astTbl.ObjectName))
		}
	}

	if node.TableRefs != nil {
		fromTables.Tables = node.TableRefs
	} else {
		fromTables.Tables = node.Tables
	}

	astSelect := &tree.Select{
		Select: &tree.SelectClause{
			Distinct: false,
			Exprs:    selectList,
			From:     fromTables,
			Where:    node.Where,
		},
		OrderBy: node.OrderBy,
		Limit:   node.Limit,
		With:    node.With,
	}
	// ftCtx := tree.NewFmtCtx(dialectType)
	// astSelect.Format(ftCtx)
	// sql := ftCtx.String()
	// fmt.Print(sql)

	lastNodeID, err := builder.bindSelect(astSelect, bindCtx, false)
	return lastNodeID, colName2Idx, err
}

func checkNotNull(ctx context.Context, expr *Expr, tableDef *TableDef, col *ColDef) error {
	isConstantNull := false
	if ef, ok := expr.Expr.(*plan.Expr_Lit); ok {
		isConstantNull = ef.Lit.Isnull
	}
	if !isConstantNull {
		return nil
	}
	if col.Default != nil && !col.Default.NullAbility {
		return moerr.NewBadNullError(ctx, col.Name)
	}

	// if col.NotNull {
	// 	return moerr.NewBadNullError(ctx, col.Name)
	// }

	// if (col.Primary && !col.Typ.AutoIncr) ||
	// 	(col.Default != nil && !col.Default.NullAbility) {
	// 	return moerr.NewBadNullError(ctx, col.Name)
	// }

	// if tableDef.Pkey != nil && len(tableDef.Pkey.Names) > 1 {
	// 	names := tableDef.Pkey.Names
	// 	for _, name := range names {
	// 		if name == col.Name {
	// 			return moerr.NewBadNullError(ctx, name)
	// 		}
	// 	}
	// }

	return nil
}

var ForceCastExpr = forceCastExpr

var ForceAssignmentCastExpr = forceAssignmentCastExpr

func useAssignmentStrictCast(targetType Type) bool {
	switch targetType.Id {
	case int32(types.T_char), int32(types.T_varchar), int32(types.T_date), int32(types.T_datetime), int32(types.T_timestamp), int32(types.T_year):
		return true
	default:
		return false
	}
}

func forceCastExpr(ctx context.Context, expr *Expr, targetType Type) (*Expr, error) {
	return forceCastExprWithName(ctx, expr, targetType, "cast")
}

func forceAssignmentCastExpr(ctx context.Context, expr *Expr, targetType Type) (*Expr, error) {
	return forceAssignmentCastExprWithIgnore(ctx, expr, targetType, false)
}

func assignmentCastFunctionName(targetType Type, isIgnore bool, proc *process.Process) string {
	if targetType.Id == int32(types.T_year) {
		if isIgnore {
			return "cast_ignore"
		}
		return "cast_assign"
	}
	// Even without a process, defer strict TINYINT(1) overflow checks until after filtering.
	tinyTarget := !isIgnore && targetType.Id == int32(types.T_int8) && targetType.Width == 1
	binaryTarget := targetType.Id == int32(types.T_binary) || targetType.Id == int32(types.T_varbinary)
	integerTarget := tinyTarget || (proc != nil && types.T(targetType.Id).IsInteger())
	if targetType.Id != int32(types.T_char) && targetType.Id != int32(types.T_varchar) && !binaryTarget && !integerTarget {
		if useAssignmentStrictCast(targetType) {
			return "cast_strict"
		}
		return "cast"
	}
	if proc != nil {
		version, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.MOProtocolVersion)
		protocolVersion, valid := version.(int64)
		if !ok || !valid || protocolVersion < defines.MORPCVersion5 {
			// cast_strict has no BINARY or VARBINARY target overload.
			if isIgnore || binaryTarget || integerTarget {
				return "cast"
			}
			return "cast_strict"
		}
	}
	if isIgnore {
		return "cast_ignore"
	}
	return "cast_assign"
}

// forceAssignmentCastExprWithIgnore builds the assignment cast for a DML write.
// For CHAR/VARCHAR targets it normally uses cast_assign (sql_mode-gated width
// check). When isIgnore is true (INSERT IGNORE or UPDATE IGNORE), over-length
// writes are downgraded to truncation regardless of sql_mode and warning 1265
// is recorded.
func forceAssignmentCastExprWithIgnore(ctx context.Context, expr *Expr, targetType Type, isIgnore bool) (*Expr, error) {
	return forceAssignmentCastExprWithProcess(ctx, expr, targetType, isIgnore, nil)
}

func forceAssignmentCastExprWithProcess(
	ctx context.Context,
	expr *Expr,
	targetType Type,
	isIgnore bool,
	proc *process.Process,
	column ...string,
) (*Expr, error) {
	// An ENUM ordinal only has meaning in its ordered member domain. A
	// physical type equality check can skip the remap between two columns.
	if isEnumPlanType(&targetType) {
		return funcCastForEnumType(ctx, expr, targetType)
	}
	if isSetPlanType(&targetType) {
		return funcCastForSetType(ctx, expr, targetType)
	}
	name := assignmentCastFunctionName(targetType, isIgnore, proc)
	// Internal INSERTs implement operations such as ALTER COPY and index
	// backfill. Preserve their original integer conversion contract.
	if types.T(targetType.Id).IsInteger() && executor.InternalInsertFromContext(ctx) != nil {
		name = "cast"
	}
	// A proven in-range integer literal cannot produce a diagnostic.
	// Keep it foldable for the ordinary insert/update planning paths.
	if (name == "cast_assign" || name == "cast_ignore") && integerLiteralFitsAssignmentTarget(expr, targetType) {
		name = "cast"
	}
	converted, err := forceCastExprWithName(ctx, expr, targetType, name)
	if err != nil {
		return nil, err
	}
	return integerAssignmentColumn(converted, column...), nil
}

// integerAssignmentColumn attaches diagnostic metadata only to the integer
// assignment at the write boundary. Existing stored/two-argument expressions
// continue to use their type as the diagnostic fallback.
func integerAssignmentColumn(expr *Expr, column ...string) *Expr {
	if len(column) == 0 || column[0] == "" || !types.T(expr.Typ.Id).IsInteger() {
		return expr
	}
	if f := expr.GetF(); f != nil && len(f.Args) == 2 &&
		(f.Func.GetObjName() == "cast_assign" || f.Func.GetObjName() == "cast_ignore") {
		f.Args = append(f.Args, MakePlan2StringConstExprWithType(column[0]))
	}
	return expr
}

func integerLiteralFitsAssignmentTarget(expr *Expr, targetType Type) bool {
	target := types.T(targetType.Id)
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || !target.IsInteger() {
		return false
	}
	var signedValue int64
	var magnitude uint64
	switch value := lit.Value.(type) {
	case *plan.Literal_I8Val:
		signedValue = int64(value.I8Val)
	case *plan.Literal_I16Val:
		signedValue = int64(value.I16Val)
	case *plan.Literal_I32Val:
		signedValue = int64(value.I32Val)
	case *plan.Literal_I64Val:
		signedValue = value.I64Val
	case *plan.Literal_U8Val:
		magnitude = uint64(value.U8Val)
	case *plan.Literal_U16Val:
		magnitude = uint64(value.U16Val)
	case *plan.Literal_U32Val:
		magnitude = uint64(value.U32Val)
	case *plan.Literal_U64Val:
		magnitude = value.U64Val
	default:
		return false
	}
	bits := uint(target.ToType().Size) * 8
	if signedValue < 0 {
		return target.IsSignedInt() && uint64(-(signedValue+1))+1 <= uint64(1)<<(bits-1)
	}
	if signedValue > 0 {
		magnitude = uint64(signedValue)
	}
	if target.IsSignedInt() {
		bits--
	}
	return magnitude <= math.MaxUint64>>(64-bits)
}

func (builder *QueryBuilder) forceAssignmentCastExpr(expr *Expr, targetType Type, isIgnore bool, column ...string) (*Expr, error) {
	return forceAssignmentCastExprWithProcess(
		builder.GetContext(),
		expr,
		targetType,
		isIgnore,
		builder.compCtx.GetProcess(),
		column...,
	)
}

// projectedEnumForAssignment retains a proven ENUM ordinal for consumers that
// use it numerically. String expressions and set operations that coerce the
// result to text remain on the display-value path.
func (builder *QueryBuilder) projectedEnumForAssignment(
	expr *Expr,
	target Type,
	selectCtx *BindContext,
	pos, rootID int32,
	distinctInputs *map[int32]struct{},
) (*Expr, error) {
	if !isEnumPlanType(&target) &&
		(selectCtx == nil || !usesMySQLSpecialStorageOnAssignment(target) || isSetPlanType(&target)) {
		return expr, nil
	}
	if selectCtx != nil && !isEnumPlanType(selectCtx.mysqlSpecialOrderTypeForProject(pos)) {
		return expr, nil
	}
	if *distinctInputs == nil {
		*distinctInputs = builder.specialStorageEqualityBoundaries(rootID, false)
	}
	var sourceDomain *plan.Type
	compatibleSource := func(display *Expr) bool {
		display = unwrapSpecialDisplayWidening(display)
		if isNullLiteralExpr(display) {
			return true
		}
		if !isEnumDisplayValueExpr(display) {
			return false
		}
		typ := &display.GetF().Args[1].Typ
		if sourceDomain == nil {
			sourceDomain = typ
			return true
		}
		return sameTypeMemberDomain(sourceDomain, typ)
	}
	// DISTINCT groups the whole input projection. A hidden ordinal can cross
	// it only when the visible value uniquely determines its storage value.
	crossesDistinct := false
	acceptNode := func(node *plan.Node, _ int32) bool {
		if _, isDistinctInput := (*distinctInputs)[node.NodeId]; isDistinctInput {
			crossesDistinct = true
		}
		switch node.NodeType {
		case plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
			return false
		case plan.Node_UNION:
			return selectCtx != nil
		default:
			return true
		}
	}
	if !builder.projectedExprMatches(expr, compatibleSource, true, acceptNode, nil) || sourceDomain == nil {
		// A grouped projection may retain only the display value in the plan
		// while its binding still proves the ENUM domain. Recover it only if
		// that display value uniquely identifies the original ordinal.
		if selectCtx != nil && !isEnumPlanType(&target) && types.T(expr.Typ.Id).IsMySQLString() {
			if value, ok, err := storedMySQLSpecialNumericProject(builder.GetContext(), selectCtx, expr, pos); err != nil || ok {
				return value, err
			}
		}
		return expr, nil
	}
	var boundary *specialStorageBoundary
	if crossesDistinct && !mysqlSpecialOrderTypeReversible(sourceDomain) {
		boundary = &specialStorageBoundary{nodes: *distinctInputs, enumType: sourceDomain}
	}
	raw, ok, err := builder.materializeProjectedMySQLSpecialStorage(expr, nil, boundary, sourceDomain)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, moerr.NewInternalError(builder.GetContext(), "failed to materialize proven ENUM storage projection")
	}
	return raw, nil
}

func (builder *QueryBuilder) forceProjectedAssignmentCastExpr(
	expr, sourceExpr *Expr,
	targetType Type,
	isIgnore bool,
	column ...string,
) (*Expr, error) {
	if builder.isPrepareStatement && types.T(targetType.Id).IsInteger() && !isSetPlanType(&targetType) {
		if value, matched, err := builder.projectedIntegerParamAssignment(expr, targetType, isIgnore, column...); matched || err != nil {
			return value, err
		}
	}
	if builder.isPrepareStatement && (isEnumOrSetPlanType(&targetType) || types.T(targetType.Id).IsInteger()) {
		// A projection can drop a parameter's runtime numeric kind. The
		// projected value must still supply NULLs introduced by an outer join.
		var param *Expr
		forwardsParam := builder.projectedExprMatches(sourceExpr, func(source *Expr) bool {
			if isNullLiteralExpr(source) {
				return true
			}
			ref := source.GetP()
			if ref == nil {
				return false
			}
			if param == nil {
				param = source
				return true
			}
			return param.GetP().Pos == ref.Pos && param.Typ.Id == source.Typ.Id
		}, true, nil, nil)
		if forwardsParam && param != nil {
			if types.T(targetType.Id).IsInteger() && !isSetPlanType(&targetType) {
				// Preserve the NULLs supplied by the projected row (for
				// example an outer join). Evaluate the original marker at
				// the assignment boundary, where its numeric kind is known.
				condition, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*Expr{expr})
				if err != nil {
					return nil, err
				}
				converted, err := builder.forceAssignmentCastExpr(DeepCopyExpr(param), targetType, isIgnore, column...)
				if err != nil {
					return nil, err
				}
				null := makePlan2NullConstExprWithType()
				null.Typ = targetType
				null.Typ.NotNullable = false
				return BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*Expr{condition, null, converted})
			}
			return builder.forceProjectedParamAssignment(expr, param, targetType, isIgnore)
		}
	}
	if expr.Typ.Id == int32(types.T_enum) && targetType.Id == int32(types.T_bit) {
		var err error
		expr, err = appendCastBeforeExpr(builder.GetContext(), expr, Type{Id: int32(types.T_uint64)})
		if err != nil {
			return nil, err
		}
	}
	if isEnumPlanType(&targetType) && expr.Typ.Id == int32(types.T_enum) && !isEnumPlanType(&expr.Typ) {
		if sourceType, ok := builder.projectedEnumConversionType(sourceExpr); ok {
			projected := *expr
			projected.Typ.Enumvalues = sourceType.Enumvalues
			projected.Typ.EnumEncoding = sourceType.EnumEncoding
			projected.Typ.EnumCollation = sourceType.EnumCollation
			expr = &projected
		}
	}
	if isGeometryPlanType(&targetType) {
		return funcCastForGeometryType(builder.GetContext(), expr, targetType)
	}
	var err error
	var rewritten bool
	expr, rewritten, err = builder.rewriteProjectedMySQLSpecialTypeDisplayCast(expr, sourceExpr, targetType)
	if err != nil || rewritten {
		return expr, err
	}
	return builder.forceAssignmentCastExpr(expr, targetType, isIgnore, column...)
}

// forceProjectedParamAssignment reads values and nulls from the projection,
// while obtaining the original parameter kind from the bare parameter.
func (builder *QueryBuilder) forceProjectedParamAssignment(expr, param *Expr, target Type, isIgnore bool) (*Expr, error) {
	converted, err := builder.forceAssignmentCastExpr(expr, target, isIgnore)
	if err != nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return converted, err
	}
	fn := converted.GetF()
	if fn == nil || fn.Func == nil || (fn.Func.ObjName != moEnumCastValueToIndexFun && fn.Func.ObjName != moSetCastValueToIndexFun) {
		return nil, moerr.NewInternalError(builder.GetContext(), "expected a string-to-ENUM/SET assignment conversion")
	}
	// This argument supplies metadata only. Avoid a string cast, which would
	// discard the parameter kind before the assignment converter reads it.
	marker := DeepCopyExpr(param)
	marker.Typ.Id = int32(types.T_varchar)
	args := append([]*Expr(nil), fn.Args...)
	if fn.Func.ObjName == moSetCastValueToIndexFun && len(args) > 2 {
		// The optional collation remains after the parameter-kind marker.
		args = append(args[:2], marker, args[2])
	} else {
		args = append(args, marker)
	}
	converted, err = BindFuncExprImplByPlanExpr(builder.GetContext(), fn.Func.ObjName, args)
	if err != nil {
		return nil, err
	}
	converted.Typ = target
	return converted, nil
}

func (builder *QueryBuilder) rewriteProjectedMySQLSpecialTypeDisplayCast(expr, sourceExpr *Expr, targetType Type) (*Expr, bool, error) {
	if builder == nil || expr == nil || sourceExpr == nil {
		return expr, false, nil
	}
	var setSourceType *plan.Type
	if usesMySQLSpecialStorageOnAssignment(targetType) || isSetPlanType(&targetType) {
		setSourceType = builder.projectedSetStorageType(expr)
	}
	if setSourceType != nil {
		var bitmap *Expr
		var ok bool
		var err error
		if builder.isGroupedSetProjection(expr) {
			// The aggregate has already merged equal display values, so use
			// the canonical bitmap of that result rather than adding a group key.
			bitmap, err = funcCastForSetType(builder.GetContext(), expr, *setSourceType)
			if err != nil {
				return nil, false, err
			}
			bitmap.Typ.Enumvalues = ""
			bitmap.Typ.EnumEncoding = 0
			bitmap.Typ.EnumCollation = 0
			ok = true
		} else {
			var boundary *specialStorageBoundary
			if col := expr.GetCol(); col != nil && !mysqlSpecialOrderTypeReversible(setSourceType) {
				if rootID, found := builder.tag2NodeID[col.RelPos]; found {
					nodes := builder.specialStorageEqualityBoundaries(rootID, true)
					if len(nodes) > 0 {
						boundary = &specialStorageBoundary{nodes: nodes, setType: setSourceType}
					}
				}
			}
			bitmap, ok, err = builder.materializeProjectedMySQLSpecialStorage(expr, nil, boundary, &Type{Id: int32(types.T_uint64)})
			if err != nil {
				return nil, false, err
			}
		}
		if !ok {
			return nil, false, moerr.NewInternalError(builder.GetContext(), "failed to materialize proven SET bitmap projection")
		}
		if isSetPlanType(&targetType) {
			bitmap.Typ.Enumvalues = setSourceType.Enumvalues
			bitmap.Typ.EnumEncoding = setSourceType.EnumEncoding
			bitmap.Typ.EnumCollation = setSourceType.EnumCollation
		}
		return bitmap, false, nil
	}
	if targetType.Id != int32(types.T_json) || sourceExpr.Typ.Id == int32(types.T_enum) {
		return expr, false, nil
	}
	if builder.isProjectedEnumOrSetDisplayValueExpr(sourceExpr, nil) {
		quoted, err := quoteEnumOrSetDisplayValueAsJSON(builder.GetContext(), expr)
		return quoted, err == nil, err
	}
	return expr, false, nil
}

func (builder *QueryBuilder) isGroupedSetProjection(expr *Expr) bool {
	// Reconstruct only after grouping or set equality: adding a hidden bitmap
	// before either boundary could change which rows are considered equal.
	grouped := func(value *Expr) bool {
		value = unwrapSpecialDisplayWidening(value)
		if isNullLiteralExpr(value) {
			return true
		}
		col := value.GetCol()
		if col == nil {
			return false
		}
		nodeID, ok := builder.tag2NodeID[col.RelPos]
		if !ok || nodeID < 0 || int(nodeID) >= len(builder.ctxByNode) {
			return false
		}
		ctx := builder.ctxByNode[nodeID]
		if ctx != nil && ctx.groupTag == col.RelPos && col.ColPos >= 0 && int(col.ColPos) < len(ctx.groups) {
			return true
		}
		if ctx == nil || ctx.projectTag != col.RelPos || col.ColPos < 0 || int(col.ColPos) >= len(ctx.projects) {
			return false
		}
		groupCol := ctx.projects[col.ColPos].GetCol()
		return groupCol != nil && groupCol.RelPos == ctx.groupTag && groupCol.ColPos >= 0 && int(groupCol.ColPos) < len(ctx.groups)
	}
	return builder.projectedExprMatches(expr, grouped, true, nil, nil)
}

// Use the bound projection's resolved type. The inputs of a set operation can
// have a SET domain even when the output is an ordinary string.
func (builder *QueryBuilder) projectedSetStorageType(expr *Expr) *plan.Type {
	col := expr.GetCol()
	if col == nil {
		return nil
	}
	nodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok || nodeID < 0 || int(nodeID) >= len(builder.ctxByNode) {
		return nil
	}
	ctx := builder.ctxByNode[nodeID]
	// DISTINCT, ORDER BY, or LIMIT can add a result projection under a new
	// tag while retaining the same visible column positions and types.
	if ctx == nil || (ctx.projectTag != col.RelPos && ctx.resultTag != col.RelPos) {
		return nil
	}
	if typ := ctx.mysqlSpecialOrderTypeForProject(col.ColPos); isSetPlanType(typ) {
		return typ
	}
	return nil
}

func (builder *QueryBuilder) isProjectedEnumOrSetDisplayValueExpr(expr *Expr, visited map[[2]int32]struct{}) bool {
	return builder.projectedExprMatches(expr, isEnumOrSetDisplayValueExpr, false, nil, visited)
}

func (builder *QueryBuilder) projectedExprMatches(
	expr *Expr,
	matches func(*Expr) bool,
	requireAllSetInputs bool,
	acceptNode func(*plan.Node, int32) bool,
	visited map[[2]int32]struct{},
) bool {
	if matches(expr) {
		return true
	}
	col := expr.GetCol()
	if col == nil {
		return false
	}
	nodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return false
	}
	return builder.projectedExprAtNodeMatches(nodeID, col.ColPos, matches, requireAllSetInputs, acceptNode, visited)
}

func (builder *QueryBuilder) projectedExprAtNodeMatches(
	nodeID, colPos int32,
	matches func(*Expr) bool,
	requireAllSetInputs bool,
	acceptNode func(*plan.Node, int32) bool,
	visited map[[2]int32]struct{},
) bool {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	key := [2]int32{nodeID, colPos}
	if visited == nil {
		visited = make(map[[2]int32]struct{})
	}
	if _, ok := visited[key]; ok {
		return false
	}
	visited[key] = struct{}{}
	defer delete(visited, key)

	node := builder.qry.Nodes[nodeID]
	if colPos < 0 || int(colPos) >= len(node.ProjectList) {
		return false
	}
	if acceptNode != nil && !acceptNode(node, colPos) {
		return false
	}
	switch node.NodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL,
		plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
		if !requireAllSetInputs && node.NodeType != plan.Node_UNION && node.NodeType != plan.Node_UNION_ALL {
			if len(node.Children) == 0 || node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) {
				return false
			}
			return builder.projectedExprAtNodeMatches(node.Children[0], colPos, matches, requireAllSetInputs, acceptNode, visited)
		}
		if len(node.Children) == 0 {
			return false
		}
		for _, childID := range node.Children {
			if !builder.projectedExprAtNodeMatches(childID, colPos, matches, requireAllSetInputs, acceptNode, visited) {
				return false
			}
		}
		return true
	}

	return builder.projectedExprMatches(node.ProjectList[colPos], matches, requireAllSetInputs, acceptNode, visited)
}

// specialStorageEqualityBoundaries identifies nodes where adding a hidden
// value can change row equality. Set operations are boundaries for SET display
// values when their bitmap cannot be recovered uniquely from the label.
func (builder *QueryBuilder) specialStorageEqualityBoundaries(rootID int32, includeSetOperations bool) map[int32]struct{} {
	boundaries := make(map[int32]struct{})
	seen := make(map[int32]struct{})
	pending := []int32{rootID}
	for len(pending) > 0 {
		last := len(pending) - 1
		nodeID := pending[last]
		pending = pending[:last]
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			continue
		}
		if _, ok := seen[nodeID]; ok {
			continue
		}
		seen[nodeID] = struct{}{}
		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_DISTINCT && len(node.Children) == 1 {
			boundaries[node.Children[0]] = struct{}{}
		}
		if includeSetOperations {
			switch node.NodeType {
			case plan.Node_UNION, plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
				boundaries[nodeID] = struct{}{}
			}
		}
		pending = append(pending, node.Children...)
		for _, step := range node.SourceStep {
			if step >= 0 && int(step) < len(builder.qry.Steps) {
				pending = append(pending, builder.qry.Steps[step])
			}
		}
	}
	return boundaries
}

type specialStorageBoundary struct {
	nodes    map[int32]struct{}
	enumType *plan.Type
	setType  *plan.Type
}

// canonicalValue recovers storage from a visible equality-boundary output
// without introducing that storage as an extra grouping key.
func (boundary *specialStorageBoundary) canonicalValue(builder *QueryBuilder, expr *Expr) (*Expr, error) {
	if boundary.enumType == nil {
		if boundary.setType == nil {
			return nil, moerr.NewInternalError(builder.GetContext(), "missing SET domain for equality output")
		}
		value, err := funcCastForSetType(builder.GetContext(), DeepCopyExpr(expr), *boundary.setType)
		if err != nil {
			return nil, err
		}
		value.Typ.Enumvalues = ""
		value.Typ.EnumEncoding = 0
		value.Typ.EnumCollation = 0
		return value, nil
	}
	value, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "_enum_display_to_index", []*Expr{
		makePlan2StringConstExprWithType(boundary.enumType.Enumvalues),
		DeepCopyExpr(expr),
		makePlan2Int64ConstExprWithType(int64(boundary.enumType.EnumEncoding)),
	})
	if err != nil {
		return nil, err
	}
	value.Typ = *boundary.enumType
	return value, nil
}

// unwrapSpecialDisplayWidening removes the lossless VARCHAR-to-TEXT cast that
// set-operation type coercion inserts around a special-type display slot.
func unwrapSpecialDisplayWidening(expr *Expr) *Expr {
	if expr == nil || expr.Typ.Id != int32(types.T_text) {
		return expr
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) != 2 ||
		fn.Args[0] == nil || fn.Args[1] == nil || fn.Args[1].GetT() == nil ||
		!types.T(fn.Args[0].Typ.Id).IsMySQLString() {
		return expr
	}
	return fn.Args[0]
}

// materializeProjectedMySQLSpecialStorage carries proven storage values through
// existing hidden projection slots. Callers first prove every set-operation input;
// enum assignments additionally require one logical source domain across inputs.
func (builder *QueryBuilder) materializeProjectedMySQLSpecialStorage(
	expr *Expr,
	visited map[[2]int32]struct{},
	boundary *specialStorageBoundary,
	nullType *plan.Type,
) (*Expr, bool, error) {
	if nullType != nil {
		expr = unwrapSpecialDisplayWidening(expr)
	}
	if nullType != nil && isNullLiteralExpr(expr) {
		result := DeepCopyExpr(expr)
		result.Typ = *DeepCopyType(nullType)
		result.Typ.NotNullable = false
		return result, true, nil
	}
	// A result projection may already expose the typed SET value. Its
	// bitmap slot has no display wrapper to follow or reconstruct.
	if expr.GetCol() != nil && isSetPlanType(&expr.Typ) {
		return setStorageBitmap(expr), true, nil
	}
	if storage, ok := storedMySQLSpecialTypeExpr(expr); ok {
		return storage, true, nil
	}
	col := expr.GetCol()
	if col == nil {
		return expr, false, nil
	}
	nodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return expr, false, nil
	}
	if boundary != nil {
		if _, isBoundary := boundary.nodes[nodeID]; isBoundary {
			value, err := boundary.canonicalValue(builder, expr)
			return value, err == nil, err
		}
	}
	return builder.materializeProjectedMySQLSpecialStorageAtNode(nodeID, col.ColPos, col.RelPos, visited, boundary, nullType)
}

func (builder *QueryBuilder) materializeProjectedMySQLSpecialStorageAtNode(
	nodeID, colPos, outputTag int32,
	visited map[[2]int32]struct{},
	boundary *specialStorageBoundary,
	nullType *plan.Type,
) (*Expr, bool, error) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nil, false, nil
	}
	key := [2]int32{nodeID, colPos}
	node := builder.qry.Nodes[nodeID]
	if colPos < 0 || int(colPos) >= len(node.ProjectList) {
		return nil, false, nil
	}
	if boundary != nil {
		if _, isBoundary := boundary.nodes[nodeID]; isBoundary {
			// Conversion needs a projection above the equality boundary; a
			// hidden column inside it would change the grouped rows.
			return nil, false, nil
		}
	}
	if pos, ok := builder.mysqlSpecialStorageByDisplayNode[key]; ok {
		if nullType != nil && !mysqlSpecialOrderTypesCompatible(&node.ProjectList[pos].Typ, nullType) {
			return nil, false, nil
		}
		return GetColExpr(node.ProjectList[pos].Typ, outputTag, pos), true, nil
	}
	if visited == nil {
		visited = make(map[[2]int32]struct{})
	}
	if _, ok := visited[key]; ok {
		return nil, false, nil
	}
	visited[key] = struct{}{}
	defer delete(visited, key)

	if node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_UNION_ALL ||
		node.NodeType == plan.Node_MINUS || node.NodeType == plan.Node_MINUS_ALL ||
		node.NodeType == plan.Node_INTERSECT || node.NodeType == plan.Node_INTERSECT_ALL {
		if len(node.Children) == 0 {
			return nil, false, nil
		}
		pos := int32(len(node.ProjectList))
		var storageType plan.Type
		for i, childID := range node.Children {
			if childID < 0 || int(childID) >= len(builder.qry.Nodes) {
				return nil, false, nil
			}
			child := builder.qry.Nodes[childID]
			if len(child.BindingTags) == 0 {
				return nil, false, nil
			}
			if boundary != nil {
				if _, atBoundary := boundary.nodes[childID]; atBoundary {
					// Reconstruct the value in a projection above the equality
					// operation, never as another input to its equality key.
					childTag := child.BindingTags[0]
					projectTag := builder.genNewBindTag()
					projects := make([]*Expr, len(child.ProjectList))
					for pos, project := range child.ProjectList {
						projects[pos] = GetColExpr(project.Typ, childTag, int32(pos))
					}
					childID = builder.appendNode(&plan.Node{
						NodeType: plan.Node_PROJECT, Children: []int32{childID},
						BindingTags: []int32{projectTag}, ProjectList: projects,
					}, nil)
					node.Children[i] = childID
					if i == 0 {
						for _, project := range node.ProjectList {
							replaceColRefTag(project, childTag, projectTag)
						}
					}
					child = builder.qry.Nodes[childID]
				}
			}
			storage, found, err := builder.materializeProjectedMySQLSpecialStorageAtNode(childID, colPos, child.BindingTags[0], visited, boundary, nullType)
			if err != nil {
				return nil, false, err
			}
			if !found || storage.GetCol() == nil || storage.GetCol().ColPos != pos {
				return nil, false, nil
			}
			if i == 0 {
				storageType = storage.Typ
			}
		}
		leftTag := builder.qry.Nodes[node.Children[0]].BindingTags[0]
		storageType.NotNullable = node.ProjectList[colPos].Typ.NotNullable
		node.ProjectList = append(node.ProjectList, GetColExpr(storageType, leftTag, pos))
		builder.mysqlSpecialStorageByDisplayNode[key] = pos
		return GetColExpr(node.ProjectList[pos].Typ, outputTag, pos), true, nil
	}

	storage, found, err := builder.materializeProjectedMySQLSpecialStorage(node.ProjectList[colPos], visited, boundary, nullType)
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	pos := int32(len(node.ProjectList))
	storage.Typ.NotNullable = node.ProjectList[colPos].Typ.NotNullable
	node.ProjectList = append(node.ProjectList, storage)
	builder.mysqlSpecialStorageByDisplayNode[key] = pos
	return GetColExpr(node.ProjectList[pos].Typ, outputTag, pos), true, nil
}

func forceCastExprWithName(ctx context.Context, expr *Expr, targetType Type, funcName string) (*Expr, error) {
	if targetType.Id == 0 {
		return expr, nil
	}
	var err error
	var rewritten bool
	expr, rewritten, err = rewriteMySQLSpecialTypeDisplayCast(ctx, expr, targetType)
	if err != nil {
		return nil, err
	}
	if rewritten {
		return expr, nil
	}
	if isTypedArrayPlanType(&targetType) {
		return funcCastForTypedArrayType(ctx, expr, targetType)
	}
	t1, t2 := makeTypeByPlan2Expr(expr), makeTypeByPlan2Type(targetType)
	if t1.Eq(t2) {
		return expr, nil
	}

	targetType.NotNullable = expr.Typ.NotNullable
	fGet, err := function.GetFunctionByName(ctx, funcName, []types.Type{t1, t2})
	if err != nil {
		return nil, err
	}
	t := &plan.Expr{
		Typ: targetType,
		Expr: &plan.Expr_T{
			T: &plan.TargetType{},
		},
	}
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &ObjectRef{Obj: fGet.GetEncodedOverloadID(), ObjName: funcName},
				Args: []*Expr{expr, t},
			},
		},
		Typ: targetType,
	}, nil
}

// The parser keeps a leading minus outside fractional literals. Fold
// only that sign for TINYINT(1), leaving general expressions to the binder.
func insertNumericLiteral(expr tree.Expr, typ *types.Type) *tree.NumVal {
	if n, ok := expr.(*tree.NumVal); ok {
		return n
	}
	if typ.Oid != types.T_int8 || typ.Width != 1 {
		return nil
	}
	expr = unwrapParenExpr(expr)
	neg := false
	for {
		u, ok := expr.(*tree.UnaryExpr)
		if !ok {
			break
		}
		switch u.Op {
		case tree.UNARY_MINUS:
			neg = !neg
		case tree.UNARY_PLUS:
		default:
			return nil
		}
		expr = unwrapParenExpr(u.Expr)
	}
	n, ok := expr.(*tree.NumVal)
	if !ok || (n.ValType != tree.P_float64 && n.ValType != tree.P_decimal) {
		return nil
	}
	if !neg {
		return n
	}
	if n.ValType == tree.P_decimal {
		return tree.NewNumVal("-"+n.String(), "-"+n.String(), true, tree.P_decimal)
	}
	v, _ := n.Float64()
	return tree.NewNumVal(-v, "-"+n.String(), true, tree.P_float64)
}

// Round exact decimal tokens at the first fractional digit. Converting
// 0.49999999999999999 to float64 first would turn it into a tie.
func tinyIntOneLiteral(n *tree.NumVal) (int8, bool) {
	token := n.String()
	if token == "" || strings.ContainsAny(token, "eE") {
		v, ok := n.Float64()
		rounded := math.Round(v)
		if !ok || rounded < math.MinInt8 || rounded > math.MaxInt8 {
			return 0, false
		}
		return int8(rounded), true
	}
	magnitude, negative := strings.CutPrefix(token, "-")
	whole, fraction, _ := strings.Cut(magnitude, ".")
	if whole == "" {
		whole = "0"
	}
	v, err := strconv.ParseUint(whole, 10, 8)
	if err != nil {
		return 0, false
	}
	if len(fraction) > 0 && fraction[0] >= '5' {
		v++
	}
	signed := int64(v)
	if negative {
		signed = -signed
	}
	if signed < math.MinInt8 || signed > math.MaxInt8 {
		return 0, false
	}
	return int8(signed), true
}

func MakeInsertValueConstExpr(proc *process.Process, numVal *tree.NumVal, colType *types.Type, isIgnore bool) (*plan.Expr, error) {
	return makeInsertValueConstExprWithMode(proc, numVal, colType, isIgnore, function.StrictSqlModeForAssignment(proc))
}

func makeInsertValueConstExprWithMode(proc *process.Process, numVal *tree.NumVal, colType *types.Type, isIgnore, strict bool, column ...string) (*plan.Expr, error) {
	// Preserve the exact TINYINT(1) rounding fast path for fitting
	// fractional literals. Overflow still belongs to the assignment cast.
	if colType.Oid == types.T_int8 && colType.Width == 1 &&
		(numVal.ValType == tree.P_float64 || numVal.ValType == tree.P_decimal) {
		if rounded, ok := tinyIntOneLiteral(numVal); ok {
			return MakePlan2Int8ConstExprWithType(rounded), nil
		}
		if strict && !isIgnore {
			return nil, moerr.NewOutOfRange(proc.Ctx, "tinyint", numVal.String())
		}
	}
	if colType.Oid.IsInteger() && (isIgnore || !strict) {
		switch numVal.ValType {
		case tree.P_null, tree.P_nulltext, tree.P_int64, tree.P_uint64, tree.P_bool, tree.P_hexnum, tree.P_bit:
			expr, err := makeInsertValueConstExprLegacy(proc, numVal, colType, isIgnore)
			if err == nil || (!moerr.IsMoErrCode(err, moerr.ErrOutOfRange) && !errors.Is(err, strconv.ErrRange)) {
				return expr, err
			}
		}
		// A diagnostic belongs to execution, even for a literal. Bind the
		// original source type before creating the volatile assignment cast.
		binder := NewDefaultBinder(proc.Ctx, nil, nil, Type{}, nil)
		expr, err := binder.BindExpr(numVal, 0, true)
		if err != nil {
			return nil, err
		}
		return forceAssignmentCastExprWithProcess(proc.Ctx, expr, makePlan2Type(colType), isIgnore, proc, column...)
	}
	return makeInsertValueConstExprLegacy(proc, numVal, colType, isIgnore)
}

func makeInsertValueConstExprLegacy(proc *process.Process, numVal *tree.NumVal, colType *types.Type, isIgnore bool) (*plan.Expr, error) {
	if numVal.ValType == tree.P_null || numVal.ValType == tree.P_nulltext {
		return makePlan2NullConstExprWithType(), nil
	}
	switch colType.Oid {
	case types.T_bool:
		canInsert, num, err := util.SetInsertValueBool(proc, numVal)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2BoolConstExprWithType(num), err

	case types.T_bit:
		canInsert, num, err := util.SetInsertValueBit(proc, numVal, colType, isIgnore)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Uint64ConstExprWithType(num), err
	case types.T_int8:
		canInsert, num, err := util.SetInsertValueNumber[int8](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Int8ConstExprWithType(num), err
	case types.T_int16:
		canInsert, num, err := util.SetInsertValueNumber[int16](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Int16ConstExprWithType(num), err
	case types.T_int32:
		canInsert, num, err := util.SetInsertValueNumber[int32](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Int32ConstExprWithType(num), err
	case types.T_int64:
		canInsert, num, err := util.SetInsertValueNumber[int64](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Int64ConstExprWithType(num), err
	case types.T_uint8:
		canInsert, num, err := util.SetInsertValueNumber[uint8](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Uint8ConstExprWithType(num), err
	case types.T_uint16:
		canInsert, num, err := util.SetInsertValueNumber[uint16](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Uint16ConstExprWithType(num), err
	case types.T_uint32:
		canInsert, num, err := util.SetInsertValueNumber[uint32](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Uint32ConstExprWithType(num), err
	case types.T_uint64:
		canInsert, num, err := util.SetInsertValueNumber[uint64](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Uint64ConstExprWithType(num), err
	case types.T_float32:
		canInsert, num, err := util.SetInsertValueNumber[float32](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Float32ConstExprWithType(num), err
	case types.T_float64:
		canInsert, num, err := util.SetInsertValueNumber[float64](proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2Float64ConstExprWithType(num), err
	case types.T_decimal64:
		canInsert, num, err := util.SetInsertValueDecimal64(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		planType := MakePlan2TypeValue(colType)
		return MakePlan2Decimal64ExprWithType(num, &planType), err
	case types.T_decimal128:
		canInsert, num, err := util.SetInsertValueDecimal128(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		planType := MakePlan2TypeValue(colType)
		return MakePlan2Decimal128ExprWithType(num, &planType), err
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary:
		literalType := *colType
		binaryTarget := literalType.Oid == types.T_binary || literalType.Oid == types.T_varbinary
		if binaryTarget && assignmentCastFunctionName(makePlan2Type(colType), isIgnore, proc) == "cast" {
			// Preserve the pre-v5 conversion, including fixed-width hex padding
			// and the legacy plan-time checks. The caller applies the ordinary cast.
			canInsert, num, err := util.SetInsertValueString(proc, numVal, colType)
			if err != nil || !canInsert {
				return nil, err
			}
			return MakePlan2StringConstExprWithType(string(num)), nil
		}
		decodedHex := binaryTarget && numVal.ValType == tree.P_hexnum
		// Keep decoding and fixed-width padding for fitting hex literals. The
		// decoder rounds an odd digit count up to a byte. Oversized literals
		// must reach the runtime assignment cast so SQL mode can govern them.
		hexFits := decodedHex && (literalType.Width == 0 ||
			len(numVal.String())-2 <= 2*int(literalType.Width))
		if binaryTarget && !hexFits {
			literalType.Width = 0
		}
		canInsert, num, err := util.SetInsertValueString(proc, numVal, &literalType)
		if err != nil || !canInsert {
			return nil, err
		}
		if hexFits {
			return MakePlan2StringConstExprWithType(string(num)), nil
		}
		expr := MakePlan2StringConstExprWithType(string(num))
		if decodedHex {
			expr = makePlan2VarBinaryConstExprWithType(string(num))
		}
		return forceAssignmentCastExprWithProcess(proc.Ctx, expr, makePlan2Type(colType), isIgnore, proc)
	case types.T_blob, types.T_text, types.T_datalink, types.T_geometry,
		types.T_array_float32, types.T_array_float64:
		canInsert, num, err := util.SetInsertValueString(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		expr := MakePlan2StringConstExprWithType(string(num))
		if colType.Oid == types.T_geometry {
			return appendCastBeforeExpr(proc.Ctx, expr, MakePlan2TypeValue(colType))
		}
		return expr, err
	case types.T_json:
		canInsert, num, err := util.SetInsertValueJSON(proc, numVal)
		if err != nil || !canInsert {
			return nil, err
		}
		return MakePlan2StringConstExprWithType(string(num)), err
		/* 	case types.T_uuid:
		canInsert, num, err := setInsertValueUuid(proc, numVal) */
	case types.T_time:
		canInsert, isnull, num, err := util.SetInsertValueTime(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		if isnull {
			return makePlan2NullConstExprWithType(), nil
		}
		return MakePlan2TimeConstExprWithType(int64(num)), err
	case types.T_date:
		canInsert, isnull, num, err := util.SetInsertValueDate(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		if isnull {
			return makePlan2NullConstExprWithType(), nil
		}

		return MakePlan2DateConstExprWithType(int32(num)), err
	case types.T_datetime:
		canInsert, isnull, num, err := util.SetInsertValueDateTime(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		if isnull {
			return makePlan2NullConstExprWithType(), nil
		}
		return MakePlan2DateTimeConstExprWithType(int64(num)), err
	case types.T_timestamp:
		canInsert, isnull, num, err := util.SetInsertValueTimeStamp(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		if isnull {
			return makePlan2NullConstExprWithType(), nil
		}
		return MakePlan2TimestampConstExprWithType(int64(num)), err

	case types.T_enum:
		return nil, nil
	}

	return nil, nil
}

func buildValueScan(
	isAllDefault bool,
	info *dmlSelectInfo,
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	slt *tree.ValuesClause,
	updateColumns []string,
	colToIdx map[string]int,
) error {
	var err error

	proc := builder.compCtx.GetProcess()
	strictMode := !builder.isPrepareStatement && function.StrictSqlModeForAssignment(proc)
	lastTag := builder.genNewBindTag()
	colCount := len(updateColumns)
	rowsetData := &plan.RowsetData{
		Cols: make([]*plan.ColData, colCount),
	}
	for i := 0; i < colCount; i++ {
		rowsetData.Cols[i] = new(plan.ColData)
	}
	valueScanTableDef := &plan.TableDef{
		TblId: 0,
		Name:  "",
		Cols:  make([]*plan.ColDef, colCount),
	}
	projectList := make([]*Expr, colCount)

	for i, colName := range updateColumns {
		col := tableDef.Cols[colToIdx[colName]]
		colTyp := makeTypeByPlan2Type(col.Typ)
		var defExpr *Expr
		if isAllDefault {
			defExpr, err := assignmentDefault(builder.GetContext(), col, builder.isInsertIgnore)
			if err != nil {
				return err
			}
			defExpr, err = builder.forceAssignmentCastExpr(defExpr, col.Typ, builder.isInsertIgnore, col.Name)
			if err != nil {
				return err
			}
			rowsetData.Cols[i].Data = make([]*plan.RowsetExpr, len(slt.Rows))
			for j := range slt.Rows {
				rowsetData.Cols[i].Data[j] = &plan.RowsetExpr{
					Expr: defExpr,
				}
			}
		} else {
			legacyBinder := NewDefaultBinder(builder.GetContext(), builder, nil, col.Typ, nil)
			binder := legacyBinder
			if colTyp.Oid.IsInteger() {
				binder = NewDefaultBinder(builder.GetContext(), builder, nil, Type{}, nil)
			}
			for _, r := range slt.Rows {
				if nv, ok := r[i].(*tree.NumVal); ok && builder.isInsertIgnore {
					expr, handled, err := makeInsertIgnoreMySQLSpecialTypeConstExpr(nv, col.Typ)
					if err != nil {
						return err
					}
					if handled {
						rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{Expr: expr})
						continue
					}
				}
				if nv := insertNumericLiteral(r[i], &colTyp); nv != nil && !isEnumOrSetPlanType(&col.Typ) && !isTypedArrayPlanType(&col.Typ) {
					expr, err := makeInsertValueConstExprWithMode(proc, nv, &colTyp, builder.isInsertIgnore, strictMode, col.Name)
					if err != nil {
						return err
					}
					if expr != nil {
						rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{
							Expr: expr,
						})
						continue
					}
				}

				if _, ok := r[i].(*tree.DefaultVal); ok {
					defExpr, err = assignmentDefault(builder.GetContext(), col, builder.isInsertIgnore)
					if err != nil {
						return err
					}
				} else {
					valueBinder := binder
					if valuesUseLegacyIntegerCast(builder.GetContext(), r[i], col.Typ) {
						valueBinder = legacyBinder
					}
					defExpr, err = valueBinder.BindExpr(r[i], 0, true)
					if err != nil {
						return err
					}
					if isSetPlanType(&col.Typ) {
						defExpr, err = funcCastForSetType(builder.GetContext(), defExpr, col.Typ)
						if err != nil {
							return err
						}
					} else if isGeometryPlanType(&col.Typ) {
						defExpr, err = funcCastForGeometryType(builder.GetContext(), defExpr, col.Typ)
						if err != nil {
							return err
						}
					}
				}
				defExpr, err = builder.forceAssignmentCastExpr(defExpr, col.Typ, builder.isInsertIgnore, col.Name)
				if err != nil {
					return err
				}
				rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{
					Expr: defExpr,
				})
			}
		}
		colName := fmt.Sprintf("column_%d", i) // like MySQL
		valueScanTableDef.Cols[i] = &plan.ColDef{
			ColId: 0,
			Name:  colName,
			Typ:   col.Typ,
		}
		expr := &plan.Expr{
			Typ: col.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: lastTag,
					ColPos: int32(i),
				},
			},
		}
		projectList[i] = expr
	}

	rowsetData.RowCount = int32(len(slt.Rows))
	nodeId, _ := uuid.NewV7()
	scanNode := &plan.Node{
		NodeType:    plan.Node_VALUE_SCAN,
		RowsetData:  rowsetData,
		TableDef:    valueScanTableDef,
		BindingTags: []int32{lastTag},
		Uuid:        nodeId[:],
	}

	info.rootId = builder.appendNode(scanNode, bindCtx)
	if err = builder.addBinding(info.rootId, tree.AliasClause{Alias: "_valuescan"}, bindCtx); err != nil {
		return err
	}

	lastTag = builder.genNewBindTag()
	info.rootId = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projectList,
		Children:    []int32{info.rootId},
		BindingTags: []int32{lastTag},
	}, bindCtx)
	return nil
}

// if table have fk. then append join node & filter node
// sink_scan -> join -> filter
func appendForeignConstrantPlan(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	objRef *ObjectRef,
	sourceStep int32,
	isFkRecursionCall bool,
) error {
	enabled, err := IsForeignKeyChecksEnabled(builder.compCtx)
	if err != nil {
		return err
	}

	if enabled && !isFkRecursionCall && len(tableDef.Fkeys) > 0 {
		lastNodeId := appendSinkScanNode(builder, bindCtx, sourceStep)

		lastNodeId, err := appendJoinNodeForParentFkCheck(builder, bindCtx, objRef, tableDef, lastNodeId)
		if err != nil {
			return err
		}

		// if the all fk are fk self refer, the lastNodeId is -1.
		// skip fk self refer here
		if lastNodeId >= 0 {
			lastNode := builder.qry.Nodes[lastNodeId]
			beginIdx := len(lastNode.ProjectList) - len(tableDef.Fkeys)

			// get filter exprs
			rowIdTyp := types.T_Rowid.ToType()
			filters := make([]*Expr, len(tableDef.Fkeys))
			errExpr := makePlan2StringConstExprWithType("Cannot add or update a child row: a foreign key constraint fails")
			for i := range tableDef.Fkeys {
				colExpr := &plan.Expr{
					Typ: makePlan2Type(&rowIdTyp),
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							ColPos: int32(beginIdx + i),
							// Name:   catalog.Row_ID,
						},
					},
				}
				nullCheckExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{colExpr})
				if err != nil {
					return err
				}
				filterExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{
					nullCheckExpr, errExpr, makePlan2StringConstExprWithType(foreignKeyNoReferencedRowAssert),
				})
				if err != nil {
					return err
				}
				filters[i] = filterExpr
			}

			// append filter node
			filterNode := &Node{
				NodeType:    plan.Node_FILTER,
				Children:    []int32{lastNodeId},
				FilterList:  filters,
				ProjectList: getProjectionByLastNode(builder, lastNodeId),
			}
			lastNodeId = builder.appendNode(filterNode, bindCtx)

			builder.appendStep(lastNodeId)
		}
	}
	return nil
}

// sink_scan -> Fuzzyfilter
// table_scan -----^
// there will be some cases that no need to check
//
//	case 1: For SQL that contains on duplicate update
//	case 2: the only primary key is auto increment type
func appendPrimaryConstraintPlan(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	objRef *ObjectRef,
	partitionExpr *Expr,
	pkFilterExprs []*Expr,
	indexSourceColTypes []*plan.Type,
	sourceStep int32,
	isUpdate bool,
	updatePkCol bool,
	ifInsertFromUnique bool,
	fuzzymessage *OriginTableMessageForFuzzy,
) error {
	sid := builder.compCtx.GetProcess().GetService()

	var lastNodeId int32
	var err error

	// Hidden UNIQUE tables have a single packed column. Their source
	// types, when present, describe the original key parts.
	packed := tableDef.Pkey != nil && len(tableDef.Pkey.Names) > 1 && hasFloatPart(tableDef, tableDef.Pkey.Names)
	if isUpdate && len(indexSourceColTypes) > 1 {
		for _, typ := range indexSourceColTypes {
			packed = packed || types.T(typ.Id).IsFloat()
		}
	}

	// we should not checkInsertPkDup any more, insert into t values (1) checkInsertPkDup is false, however it may still conflict with pk already exists
	if pkPos, pkTyp := getPkPos(tableDef, true); pkPos != -1 {
		// needCheck := true
		needCheck := !builder.qry.LoadTag
		useFuzzyFilter := config.CNPrimaryCheck.Load()
		if isUpdate {
			needCheck = updatePkCol
			useFuzzyFilter = false
		}

		// insert stmt or update pk col, we need check insert pk dup
		if needCheck && !useFuzzyFilter {
			// make plan: sink_scan -> group_by -> filter  //check if pk is unique in rows
			lastNodeId = appendSinkScanNode(builder, bindCtx, sourceStep)
			pkColExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						ColPos: int32(pkPos),
						Name:   tableDef.Pkey.PkeyColName,
					},
				},
			}
			pkColExpr, err = bindPrimaryKeyIdentityExpr(builder, foldConstraintKey(pkColExpr, packed), pkTyp)
			if err != nil {
				return err
			}
			lastNodeId, err = appendAggCountGroupByColExpr(builder, bindCtx, lastNodeId, pkColExpr)
			if err != nil {
				return err
			}

			countType := types.T_int64.ToType()
			countColExpr := &plan.Expr{
				Typ: makePlan2TypeValue(&countType),
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						Name: tableDef.Pkey.PkeyColName,
					},
				},
			}

			eqCheckExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{MakePlan2Int64ConstExprWithType(1), countColExpr})
			if err != nil {
				return err
			}
			// The group key is the exact identity expression. FLOAT/DOUBLE keys
			// therefore arrive here as serial(...) bytes; recover the original
			// value for the user-facing duplicate-entry message without changing
			// the bit-preserving grouping semantics.
			displayExpr := &Expr{
				Typ: pkColExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{ColPos: 1, Name: tableDef.Cols[pkPos].Name},
				},
			}
			pkType := types.T(pkTyp.Id)
			if pkType == types.T_float32 || pkType == types.T_float64 {
				displayExpr, err = MakeSerialExtractExpr(builder.GetContext(), displayExpr, pkTyp, 0)
				if err != nil {
					return err
				}
			}
			varcharType := types.T_varchar.ToType()
			varcharExpr, err := makePlan2CastExpr(builder.GetContext(), displayExpr, makePlan2Type(&varcharType))
			if err != nil {
				return err
			}
			colTypes := string("")
			for i := range indexSourceColTypes {
				if types.T(indexSourceColTypes[i].Id).IsDecimal() {
					colTypes = colTypes + string(byte(indexSourceColTypes[i].Scale))
				} else {
					colTypes = colTypes + "0"
				}
			}
			filterExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{eqCheckExpr, varcharExpr, makePlan2StringConstExprWithType(tableDef.Cols[pkPos].Name), makePlan2StringConstExprWithType(colTypes)})
			if err != nil {
				return err
			}
			filterNode := &Node{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{lastNodeId},
				FilterList: []*Expr{filterExpr},
				IsEnd:      true,
			}
			lastNodeId = builder.appendNode(filterNode, bindCtx)
			builder.appendStep(lastNodeId)
		}

		if needCheck && useFuzzyFilter {
			rfTag := builder.genNewMsgTag()
			probeExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						Name:   tableDef.Pkey.PkeyColName,
						ColPos: int32(pkPos),
					},
				},
			}
			probeExpr, err = bindPrimaryKeyIdentityExpr(builder, probeExpr, pkTyp)
			if err != nil {
				return err
			}
			sourcePKExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						ColPos: int32(pkPos),
						Name:   tableDef.Pkey.PkeyColName,
					},
				},
			}
			sourcePKExpr, err = bindPrimaryKeyIdentityExpr(builder, sourcePKExpr, pkTyp)
			if err != nil {
				return err
			}
			// sink_scan
			sinkScanNode := &Node{
				NodeType:    plan.Node_SINK_SCAN,
				Stats:       &plan.Stats{},
				SourceStep:  []int32{sourceStep},
				ProjectList: []*Expr{sourcePKExpr},
			}
			lastNodeId = builder.appendNode(sinkScanNode, bindCtx)

			pkNameMap := make(map[string]int)
			for i, n := range tableDef.Pkey.Names {
				pkNameMap[n] = i
			}
			pkSize := len(tableDef.Pkey.Names)
			if pkSize > 1 {
				pkSize++
			}
			scanTableDef := CloneTableDefForPlan(tableDef, false)
			scanTableDef.Cols = make([]*ColDef, pkSize)
			for _, col := range tableDef.Cols {
				if i, ok := pkNameMap[col.Name]; ok {
					scanTableDef.Cols[i] = col
				} else if col.Name == scanTableDef.Pkey.PkeyColName {
					scanTableDef.Cols[pkSize-1] = col
					break
				}
			}

			scanPKExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						ColPos: int32(len(scanTableDef.Cols) - 1),
						Name:   tableDef.Pkey.PkeyColName,
					},
				},
			}
			scanPKExpr, err = bindPrimaryKeyIdentityExpr(builder, scanPKExpr, pkTyp)
			if err != nil {
				return err
			}
			scanNode := &plan.Node{
				NodeType:    plan.Node_TABLE_SCAN,
				Stats:       &plan.Stats{},
				ObjRef:      objRef,
				TableDef:    scanTableDef,
				ProjectList: []*Expr{scanPKExpr},
			}

			if builder.isRestore {
				scanNode.Stats = DefaultHugeStats()
			}

			var tableScanId int32

			if len(pkFilterExprs) > 0 {
				var blockFilterList []*Expr
				scanNode.FilterList = pkFilterExprs
				blockFilterList = make([]*Expr, len(pkFilterExprs))
				for i, e := range pkFilterExprs {
					blockFilterList[i] = DeepCopyExpr(e)
				}
				tableScanId = builder.appendNode(scanNode, bindCtx)
				scanNode.BlockFilterList = blockFilterList
				scanNode.RuntimeFilterProbeList = nil // can not use both
			} else {
				tableScanId = builder.appendNode(scanNode, bindCtx)
			}

			// fuzzy_filter
			fuzzyFilterNode := &Node{
				NodeType:           plan.Node_FUZZY_FILTER,
				Children:           []int32{tableScanId, lastNodeId}, // trying to build on smaller child
				TableDef:           tableDef,
				ObjRef:             objRef,
				IfInsertFromUnique: ifInsertFromUnique,
			}

			if fuzzymessage != nil {
				fuzzyFilterNode.Fuzzymessage = &plan.OriginTableMessageForFuzzy{
					ParentTableName:  fuzzymessage.ParentTableName,
					ParentUniqueCols: fuzzymessage.ParentUniqueCols,
				}
			}

			if len(pkFilterExprs) == 0 {
				buildExpr := &plan.Expr{
					Typ: scanPKExpr.Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: 0,
							ColPos: 0,
						},
					},
				}
				probeSpec, buildSpec, ok := builder.makeExactRuntimeFilterPair(
					rfTag,
					false,
					GetInFilterCardLimitOnPK(sid, scanNode.Stats.TableCnt),
					probeExpr,
					buildExpr,
					false,
				)
				if ok {
					scanNode.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{probeSpec}
					fuzzyFilterNode.RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{buildSpec}
				}
			}

			lastNodeId = builder.appendNode(fuzzyFilterNode, bindCtx)
			builder.appendStep(lastNodeId)
		}
	}

	// The refactor that using fuzzy filter has not been completely finished, Update type Insert cannot directly use fuzzy filter for duplicate detection.
	//  so the original logic is retained. should be deleted later
	// make plan: sink_scan -> join -> filter	// check if pk is unique in rows & snapshot
	if config.CNPrimaryCheck.Load() {
		if pkPos, pkTyp := getPkPos(tableDef, true); pkPos != -1 {
			rfTag := builder.genNewMsgTag()

			if isUpdate && updatePkCol { // update stmt && pk included in update cols
				lastNodeId = appendSinkScanNode(builder, bindCtx, sourceStep)
				scanTableDef := CloneTableDefForPlan(tableDef, false)

				rowIdIdx := len(tableDef.Cols)
				rowIdDef := MakeRowIdColDef()
				tableDef.Cols = append(tableDef.Cols, rowIdDef)

				scanTableDef.Cols = []*plan.ColDef{tableDef.Cols[pkPos], rowIdDef}

				scanPkExpr := &Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &ColRef{
							Name: tableDef.Pkey.PkeyColName,
						},
					},
				}
				scanRowIdExpr := &Expr{
					Typ: rowIdDef.Typ,
					Expr: &plan.Expr_Col{
						Col: &ColRef{
							ColPos: 1,
							Name:   rowIdDef.Name,
						},
					},
				}

				probeExpr := &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							Name: tableDef.Pkey.PkeyColName,
						},
					},
				}
				scanNode := &Node{
					NodeType:    plan.Node_TABLE_SCAN,
					Stats:       &plan.Stats{},
					ObjRef:      objRef,
					TableDef:    scanTableDef,
					ProjectList: []*Expr{scanPkExpr, scanRowIdExpr},
				}
				rightId := builder.appendNode(scanNode, bindCtx)

				pkColExpr := &Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &ColRef{
							RelPos: 1,
							ColPos: int32(pkPos),
							Name:   tableDef.Pkey.PkeyColName,
						},
					},
				}
				rightExpr := &Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							Name: tableDef.Pkey.PkeyColName,
						},
					},
				}
				condExpr, err := bindStoredKeyEquality(builder, foldConstraintKey(pkColExpr, packed), foldConstraintKey(rightExpr, packed), pkTyp)
				if err != nil {
					return err
				}
				rightRowIdExpr := &Expr{
					Typ: rowIdDef.Typ,
					Expr: &plan.Expr_Col{
						Col: &ColRef{
							ColPos: 1,
							Name:   rowIdDef.Name,
						},
					},
				}
				rowIdExpr := &Expr{
					Typ: rowIdDef.Typ,
					Expr: &plan.Expr_Col{
						Col: &ColRef{
							RelPos: 1,
							ColPos: int32(rowIdIdx),
							Name:   rowIdDef.Name,
						},
					},
				}

				buildExpr := &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: 0,
							ColPos: 0,
						},
					},
				}
				probeSpec, buildSpec, hasRuntimeFilter := builder.makeExactRuntimeFilterPair(
					rfTag,
					false,
					GetInFilterCardLimitOnPK(sid, scanNode.Stats.TableCnt),
					probeExpr,
					buildExpr,
					false,
				)
				hasRuntimeFilter = hasRuntimeFilter && !packed && !types.T(pkTyp.Id).IsFloat()
				if hasRuntimeFilter {
					scanNode.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{probeSpec}
				}
				joinNode := &plan.Node{
					NodeType:    plan.Node_JOIN,
					Children:    []int32{rightId, lastNodeId},
					JoinType:    plan.Node_RIGHT,
					IsRightJoin: true,
					OnList:      []*Expr{condExpr},
					ProjectList: []*Expr{rowIdExpr, rightRowIdExpr, pkColExpr},
				}
				if hasRuntimeFilter {
					joinNode.RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{buildSpec}
				}
				lastNodeId = builder.appendNode(joinNode, bindCtx)
				if hasRuntimeFilter {
					recalcStatsByRuntimeFilter(scanNode, joinNode, builder)
				}

				// append agg node.
				aggGroupBy := []*Expr{
					{
						Typ: rowIdExpr.Typ,
						Expr: &plan.Expr_Col{
							Col: &ColRef{
								ColPos: 0,
								Name:   catalog.Row_ID,
							},
						}},
					{
						Typ: rowIdExpr.Typ,
						Expr: &plan.Expr_Col{
							Col: &ColRef{
								ColPos: 1,
								Name:   catalog.Row_ID,
							},
						}},
					{
						Typ: pkColExpr.Typ,
						Expr: &plan.Expr_Col{
							Col: &ColRef{
								ColPos: 2,
								Name:   tableDef.Pkey.PkeyColName,
							},
						}},
				}
				aggProject := []*Expr{
					{
						Typ: rowIdExpr.Typ,
						Expr: &plan.Expr_Col{
							Col: &ColRef{
								RelPos: -1,
								ColPos: 0,
								Name:   catalog.Row_ID,
							},
						}},
					{
						Typ: rowIdExpr.Typ,
						Expr: &plan.Expr_Col{
							Col: &ColRef{
								RelPos: -1,
								ColPos: 1,
								Name:   catalog.Row_ID,
							},
						}},
					{
						Typ: pkColExpr.Typ,
						Expr: &plan.Expr_Col{
							Col: &ColRef{
								RelPos: -1,
								ColPos: 2,
								Name:   tableDef.Pkey.PkeyColName,
							},
						}},
				}
				aggNode := &Node{
					NodeType:    plan.Node_AGG,
					Children:    []int32{lastNodeId},
					GroupBy:     aggGroupBy,
					ProjectList: aggProject,
					SpillMem:    builder.aggSpillMem,
				}
				lastNodeId = builder.appendNode(aggNode, bindCtx)

				// append filter node
				filterExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "not_in_rows", []*Expr{
					{
						Typ: rowIdExpr.Typ,
						Expr: &plan.Expr_Col{
							Col: &ColRef{ColPos: 1, Name: catalog.Row_ID},
						},
					},
					{
						Typ: rowIdExpr.Typ,
						Expr: &plan.Expr_Col{
							Col: &ColRef{ColPos: 0, Name: catalog.Row_ID},
						},
					},
				})
				if err != nil {
					return err
				}
				colExpr := &Expr{
					Typ: rowIdDef.Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							Name: rowIdDef.Name,
						},
					},
				}

				lastNodeId = builder.appendNode(&Node{
					NodeType:   plan.Node_FILTER,
					Children:   []int32{lastNodeId},
					FilterList: []*Expr{filterExpr},
					ProjectList: []*Expr{
						colExpr,
						{
							Typ: tableDef.Cols[pkPos].Typ,
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{ColPos: 2, Name: tableDef.Cols[pkPos].Name},
							},
						},
					},
				}, bindCtx)

				// append assert node
				isEmptyExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isempty", []*Expr{colExpr})
				if err != nil {
					return err
				}

				varcharType := types.T_varchar.ToType()
				varcharExpr, err := makePlan2CastExpr(builder.GetContext(), &Expr{
					Typ: tableDef.Cols[pkPos].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{ColPos: 1, Name: tableDef.Cols[pkPos].Name},
					},
				}, makePlan2Type(&varcharType))
				if err != nil {
					return err
				}
				colTypes := string("")
				for i := range indexSourceColTypes {
					if types.T(indexSourceColTypes[i].Id).IsDecimal() {
						colTypes = colTypes + string(byte(indexSourceColTypes[i].Scale))
					} else {
						colTypes = colTypes + "0"
					}
				}
				assertExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", []*Expr{isEmptyExpr, varcharExpr, makePlan2StringConstExprWithType(tableDef.Cols[pkPos].Name), makePlan2StringConstExprWithType(colTypes)})
				if err != nil {
					return err
				}
				lastNodeId = builder.appendNode(&Node{
					NodeType:   plan.Node_FILTER,
					Children:   []int32{lastNodeId},
					FilterList: []*Expr{assertExpr},
					IsEnd:      true,
				}, bindCtx)
				builder.appendStep(lastNodeId)
			}
		}
	}

	return nil
}

func bindPrimaryKeyIdentityExpr(builder *QueryBuilder, expr *Expr, typ plan.Type) (*Expr, error) {
	pkType := types.T(typ.Id)
	if pkType != types.T_float32 && pkType != types.T_float64 {
		return expr, nil
	}
	// Preserve physical identity, including NaN payloads. Admission callers
	// fold signed zero before serialization; old-row probes must not.
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", []*Expr{expr})
}

func buildCheckConstraintExprs(builder *QueryBuilder, tableDef *TableDef, tableColProjList []*plan.Expr, ignoreMode bool, ordinal ...*plan.Expr) ([]*plan.Expr, error) {
	if len(tableDef.Checks) > 0 {
		if err := requireCheckConstraintProtocol(builder.GetContext(), builder.compCtx.GetProcess()); err != nil {
			return nil, err
		}
	}
	filterList := make([]*plan.Expr, 0, len(tableDef.Checks))
	for _, check := range tableDef.EnforcedChecks() {
		if check == nil || check.Check == nil {
			return nil, moerr.NewInternalError(builder.GetContext(), "missing CHECK expression")
		}
		for _, pos := range collectRefColPos(check.Check) {
			if pos < 0 || int(pos) >= len(tableColProjList) || tableColProjList[pos] == nil {
				return nil, moerr.NewInternalError(builder.GetContext(), "invalid CHECK column reference")
			}
		}
		checkExpr := substituteColRefsInExpr(check.Check, tableColProjList, 0)
		passExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"coalesce",
			[]*plan.Expr{checkExpr, makePlan2BoolConstExprWithType(true)},
		)
		if err != nil {
			return nil, err
		}
		errMsg := makePlan2StringConstExprWithType(
			fmt.Sprintf("Check constraint '%s' is violated", check.Name),
		)
		assertExpr, err := bindCheckAssertion(builder, passExpr, errMsg, ignoreMode, ordinal...)
		if err != nil {
			return nil, err
		}
		filterList = append(filterList, assertExpr)
	}

	return filterList, nil
}

func bindCheckAssertion(builder *QueryBuilder, pass, message *plan.Expr, ignore bool, ordinal ...*plan.Expr) (*plan.Expr, error) {
	args := []*plan.Expr{pass, message}
	if ignore {
		args = append(args, makePlan2BoolConstExprWithType(true))
		if len(ordinal) != 0 && ordinal[0] != nil {
			args = append(args, DeepCopyExpr(ordinal[0]))
		}
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "_check_constraint_assert", args)
}
