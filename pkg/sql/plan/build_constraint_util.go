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
	"math/big"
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
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

const (
	derivedTableName                   = "_t"
	defaultmaxRowThenUnusePkFilterExpr = 1024
)

type dmlSelectInfo struct {
	typ string

	projectList []*Expr
	tblInfo     *dmlTableInfo
	idx         int32
	rootId      int32

	onDuplicateIdx  []int32
	onDuplicateExpr map[string]*Expr
}

type dmlTableInfo struct {
	typ            string
	objRef         []*ObjectRef
	tableDefs      []*TableDef
	isClusterTable []bool
	isMulti        bool
	needAggFilter  bool
	alias          map[string]int // Mapping of table aliases to tableDefs array index,If there is no alias, replace it with the original name of the table
}

func appendCheckConstraintPlan(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	lastNodeID int32,
	inputTag int32,
	colName2Idx map[string]int32,
	ignoreMode bool,
) (int32, error) {
	return appendCheckConstraintPlanWithColLookup(
		builder,
		bindCtx,
		tableDef,
		lastNodeID,
		inputTag,
		func(colName string) (int32, bool) {
			colPos, ok := colName2Idx[tableDef.Name+"."+colName]
			return colPos, ok
		},
		ignoreMode,
	)
}

func appendCheckConstraintPlanWithColLookup(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	lastNodeID int32,
	inputTag int32,
	lookupColPos func(string) (int32, bool),
	ignoreMode bool,
) (int32, error) {
	return appendCheckConstraintPlanWithColLookupAndEligibility(
		builder,
		bindCtx,
		tableDef,
		lastNodeID,
		inputTag,
		lookupColPos,
		ignoreMode,
		nil,
	)
}

func appendCheckConstraintPlanWithColLookupAndEligibility(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	lastNodeID int32,
	inputTag int32,
	lookupColPos func(string) (int32, bool),
	ignoreMode bool,
	targetEligible *plan.Expr,
) (int32, error) {
	filterList, err := bindRowCheckPredicates(builder, tableDef, inputTag, lookupColPos, targetEligible)
	if err != nil {
		return 0, err
	}

	if len(filterList) == 0 {
		return lastNodeID, nil
	}
	nodeType := plan.Node_ASSERT
	if ignoreMode {
		nodeType = plan.Node_FILTER
	}
	return builder.appendNode(&plan.Node{
		NodeType:        nodeType,
		Children:        []int32{lastNodeID},
		FilterList:      filterList,
		ProjectList:     getProjectionByLastNodeIfAvailable(builder, lastNodeID),
		FilterIsBarrier: ignoreMode,
	}, bindCtx), nil
}

func bindRowCheckPredicates(builder *QueryBuilder, tableDef *TableDef, inputTag int32,
	lookupColPos func(string) (int32, bool), targetEligible *plan.Expr,
) ([]*plan.Expr, error) {
	if len(tableDef.Checks) == 0 {
		return nil, nil
	}
	if err := requireCheckConstraintProtocol(builder.GetContext(), builder.compCtx.GetProcess()); err != nil {
		return nil, err
	}
	tableColProjList := make([]*plan.Expr, len(tableDef.Cols))
	for i, col := range tableDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		colPos, ok := lookupColPos(col.Name)
		if !ok {
			return nil, moerr.NewInternalErrorf(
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

	filterList := make([]*plan.Expr, 0, len(tableDef.Checks))
	for _, check := range tableDef.Checks {
		checkExpr := substituteColRefsInExpr(check.Check, tableColProjList, 0)
		passExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"coalesce",
			[]*plan.Expr{checkExpr, makePlan2BoolConstExprWithType(true)},
		)
		if err != nil {
			return nil, err
		}
		passExpr, err = guardConstraintByEligibility(
			builder.GetContext(), passExpr, targetEligible)
		if err != nil {
			return nil, err
		}
		errMsg := makePlan2StringConstExprWithType(
			fmt.Sprintf("Check constraint '%s' is violated", check.Name),
		)
		assertExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"_check_constraint_assert",
			[]*plan.Expr{passExpr, errMsg},
		)
		if err != nil {
			return nil, err
		}
		filterList = append(filterList, assertExpr)
	}

	return filterList, nil
}

// guardConstraintByEligibility makes a row outside a constraint's mutation
// domain pass without weakening validation for eligible rows. DML operators
// use this when their data flow must retain non-writing rows for accounting or
// routing even though those rows must not be revalidated as updates.
func guardConstraintByEligibility(
	ctx context.Context,
	constraintOK *plan.Expr,
	targetEligible *plan.Expr,
) (*plan.Expr, error) {
	if targetEligible == nil {
		return constraintOK, nil
	}
	notEligible, err := BindFuncExprImplByPlanExpr(
		ctx, "not", []*plan.Expr{DeepCopyExpr(targetEligible)})
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(
		ctx, "or", []*plan.Expr{notEligible, constraintOK})
}

func requireCheckConstraintProtocol(ctx context.Context, proc *process.Process) error {
	if proc == nil {
		return nil
	}
	rt := moruntime.ServiceRuntime(proc.GetService())
	if rt == nil {
		return moerr.NewNotSupported(
			ctx,
			"CHECK constraints require all CNs to support protocol version 7",
		)
	}
	value, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	version, valid := value.(int64)
	if !ok || !valid || version < defines.MORPCVersion7 {
		return moerr.NewNotSupported(
			ctx,
			"CHECK constraints require all CNs to support protocol version 7",
		)
	}
	return nil
}

// requireInformationSchemaCheckConstraintsProtocol protects the persisted
// information_schema views that reference mo_check_constraints.  A rolling
// upgrade may leave an older CN in the same version-offset window; the view
// must not be installed until the deployment-wide protocol rollout has made
// the table-function contract available to every receiver.
func requireInformationSchemaCheckConstraintsProtocol(ctx context.Context, proc *process.Process) error {
	if proc == nil {
		return nil
	}
	rt := moruntime.ServiceRuntime(proc.GetService())
	if rt == nil {
		return moerr.NewNotSupported(
			ctx,
			"information_schema CHECK_CONSTRAINTS requires all CNs to support protocol version 16",
		)
	}
	value, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	version, valid := value.(int64)
	if !ok || !valid || version < defines.MORPCVersion16 {
		return moerr.NewNotSupported(
			ctx,
			"information_schema CHECK_CONSTRAINTS requires all CNs to support protocol version 16",
		)
	}
	return nil
}

// requirePrefixIndexV2Protocol uses the deployment-managed common protocol
// version. The orchestrator raises it only after every participating CN can
// decode the lossless prefix_lengths_v2 catalog representation.
func requirePrefixIndexV2Protocol(ctx context.Context, proc *process.Process, columnName string) error {
	if !strings.ContainsAny(columnName, ":,") || proc == nil {
		return nil
	}
	value, ok := moruntime.ServiceRuntime(proc.GetService()).
		GetGlobalVariables(moruntime.MOProtocolVersion)
	version, valid := value.(int64)
	if !ok || !valid || version < defines.MORPCVersion13 {
		return moerr.NewNotSupported(
			ctx,
			"prefix indexes on column names containing ':' or ',' require all CNs to support protocol version 13",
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
	var tableNode *tree.TableName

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
		tableNode = baseTbl
		tblName = string(baseTbl.ObjectName)
		dbName = string(baseTbl.SchemaName)
	}

	if _, exist := withMap[tblName]; exist {
		return nil
	}

	dbName, tblName, alias = ResolveDMLTargetName(dbName, tblName, alias, aliasMap)

	if tblName == "" {
		return nil
	}

	if dbName == "" {
		dbName = ctx.DefaultDatabase()
	}

	obj, tableDef, err := resolveIndexMaintenanceSource(ctx, tableNode, dbName, tblName, nil, nil)
	if err != nil {
		return err
	}
	if tableDef == nil {
		return moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}
	if err := checkCatalogDMLTarget(ctx.GetContext(), obj, false); err != nil {
		return err
	}
	if err := validateTableIndexDefinitions(tableDef); err != nil {
		return err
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
		typ:   typ,
		alias: make(map[string]int),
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
	tableObjRef := info.tblInfo.objRef[0]
	colToIdx := make(map[string]int)
	tableDef.Name2ColIndex = make(map[string]int32)
	for i, col := range tableDef.Cols {
		colToIdx[col.Name] = i
		tableDef.Name2ColIndex[col.Name] = int32(i)
	}

	// Generated-column DEFAULT values are removed from the executable source by
	// the same local rewrite used by the modern INSERT builder. Never mutate the
	// statement AST: an unsupported modern ODKU route retries this exact AST in
	// the legacy fallback, and its source columns and value rows must remain
	// aligned for that retry.
	effectiveRows := stmt.Rows
	effectiveColumns := stmt.Columns
	if stmt.Columns != nil {
		effectiveRows = cloneInsertRowsForGeneratedRewrite(stmt.Rows)
		if effectiveColumns, effectiveRows, err = builder.stripGeneratedDefaultCols(stmt.Columns, effectiveRows, tableDef); err != nil {
			return false, nil, nil, err
		}
	} else if values, ok := stmt.Rows.Select.(*tree.ValuesClause); ok {
		implicitColumns, _, hasGenerated := implicitInsertValueColumns(tableDef)
		if hasGenerated && len(values.Rows) > 0 && values.Rows[0] != nil {
			// Keep the implicit VALUES positions long enough to validate and strip
			// generated-column DEFAULTs. The legacy fallback otherwise compares the
			// original tuple with only the writable columns and rejects a valid row.
			effectiveRows = cloneInsertRowsForGeneratedRewrite(stmt.Rows)
			if effectiveColumns, effectiveRows, err = builder.stripGeneratedDefaultCols(implicitColumns, effectiveRows, tableDef); err != nil {
				return false, nil, nil, err
			}
		}
	}

	// dbName := string(stmt.Table.(*tree.TableName).SchemaName)
	// if dbName == "" {
	// 	dbName = builder.compCtx.DefaultDatabase()
	// }

	existAutoPkCol := false

	insertWithoutUniqueKeyMap := make(map[string]bool)
	var ifInsertFromUniqueColMap map[string]bool
	var aliasInsertColumns []string
	if stmt.RowAlias != nil {
		// The row-alias namespace is defined by the legal INSERT source columns.
		// The legacy helper predates this contract and includes non-user-visible
		// hidden columns for an implicit column list, so use the same filtered
		// identity resolver as the modern path before building the fallback scan.
		if aliasInsertColumns, err = builder.getInsertColsForRowAlias(stmt.Columns, tableDef); err != nil {
			return false, nil, nil, err
		}
		insertColumns = aliasInsertColumns
		if stmt.Columns == nil {
			// The alias keeps every visible identity, but the executable source
			// contains only writable columns. In particular, VALUES() must not
			// supply a NULL default for a generated slot: the final projection
			// materializes that slot from its dependencies instead.
			_, insertColumns, _ = implicitInsertValueColumns(tableDef)
		}
		if effectiveColumns != nil {
			effectiveStmt := *stmt
			effectiveStmt.Columns = effectiveColumns
			effectiveStmt.Rows = effectiveRows
			if insertColumns, err = getInsertColsFromStmt(builder.GetContext(), &effectiveStmt, tableDef); err != nil {
				return false, nil, nil, err
			}
		}
	} else {
		effectiveStmt := *stmt
		effectiveStmt.Columns = effectiveColumns
		effectiveStmt.Rows = effectiveRows
		if insertColumns, err = getInsertColsFromStmt(builder.GetContext(), &effectiveStmt, tableDef); err != nil {
			return false, nil, nil, err
		}
	}
	if stmt.RowAlias != nil {
		if effectiveRows == nil {
			return false, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "INSERT row alias has no input rows")
		}
		values, ok := effectiveRows.Select.(*tree.ValuesClause)
		if !ok {
			return false, nil, nil, moerr.NewInvalidInput(builder.GetContext(),
				"INSERT row aliases are supported only for VALUES or SET")
		}
		if values.HasRowWord {
			return false, nil, nil, moerr.NewInvalidInput(builder.GetContext(),
				"VALUES ROW(...) does not support an INSERT row alias")
		}
		targetDBName := string(stmt.TargetDatabaseName)
		if targetDBName == "" {
			targetDBName = tableObjRef.SchemaName
		}
		targetTableName := string(stmt.TargetTableName)
		if targetTableName == "" {
			targetTableName = tableDef.Name
		}
		if _, err = validateInsertRowAlias(
			builder.GetContext(), stmt.RowAlias, aliasInsertColumns, tableDef,
			targetDBName, targetTableName, builder.compCtx.GetLowerCaseTableNames(),
		); err != nil {
			return false, nil, nil, err
		}
		if err = validateOndupUpdateTargets(
			builder.GetContext(), stmt.OnDuplicateUpdate, tableDef,
			targetDBName, targetTableName, builder.compCtx.GetLowerCaseTableNames(),
		); err != nil {
			return false, nil, nil, err
		}
	}
	if stmt.Columns != nil {
		syntaxHasColumnNames = true
	}

	var astSlt *tree.Select
	switch slt := effectiveRows.Select.(type) {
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
		var valueScanColumns []string
		valueScanColumns, err = buildValueScan(isAllDefault, info, builder, bindCtx, tableDef, slt, insertColumns, colToIdx, stmt.OnDuplicateUpdate, stmt.RowAlias)
		if err != nil {
			return false, nil, nil, err
		}
		insertColumns = valueScanColumns

	case *tree.SelectClause, *tree.UnionClause:
		astSlt = stmt.Rows

		subCtx := NewBindContext(builder, bindCtx)
		subCtx.numericProjectionTypes = insertProjectionTypes(insertColumns, tableDef, builder.isInsertIgnore)
		info.rootId, err = builder.bindSelect(astSlt, subCtx, false)
		if err != nil {
			return false, nil, nil, err
		}
		ifInsertFromUniqueColMap = make(map[string]bool)

	case *tree.ParenSelect:
		astSlt = slt.Select

		subCtx := NewBindContext(builder, bindCtx)
		subCtx.numericProjectionTypes = insertProjectionTypes(insertColumns, tableDef, builder.isInsertIgnore)
		info.rootId, err = builder.bindSelect(astSlt, subCtx, false)
		if err != nil {
			return false, nil, nil, err
		}
		// ifInsertFromUniqueColMap = make(map[string]bool)

	default:
		return false, nil, nil, moerr.NewInvalidInput(builder.GetContext(), "insert has unknown select statement")
	}

	if err = builder.addBinding(info.rootId, tree.AliasClause{Alias: derivedTableName}, bindCtx, ""); err != nil {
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
	for i, column := range insertColumns {
		colIdx := colToIdx[column]
		projExpr := &plan.Expr{
			Typ: oldProject[i].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tag,
					ColPos: int32(i),
				},
			},
		}
		if isEnumPlanType(&tableDef.Cols[colIdx].Typ) {
			projExpr, err = funcCastForEnumType(builder.GetContext(), projExpr, tableDef.Cols[colIdx].Typ)
			if err != nil {
				return false, nil, nil, err
			}
		} else if isSetPlanType(&tableDef.Cols[colIdx].Typ) {
			projExpr, err = funcCastForSetType(builder.GetContext(), projExpr, tableDef.Cols[colIdx].Typ)
			if err != nil {
				return false, nil, nil, err
			}
		} else if isGeometryPlanType(&tableDef.Cols[colIdx].Typ) {
			projExpr, err = funcCastForGeometryType(builder.GetContext(), projExpr, tableDef.Cols[colIdx].Typ)
			if err != nil {
				return false, nil, nil, err
			}
		} else {
			projExpr, err = builder.insertDecimalRadixAssignment(info.rootId, i, projExpr, tableDef.Cols[colIdx].Typ)
			if err != nil {
				return false, nil, nil, err
			}
			projExpr, err = builder.forceProjectedAssignmentCastExpr(
				projExpr, oldProject[i], tableDef.Cols[colIdx].Typ, builder.isInsertIgnore, tableDef.Cols[colIdx].Name)
			if err != nil {
				return false, nil, nil, err
			}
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
	colIdxToProjPos := make(map[int32]int32, len(tableDef.Cols))
	generatedColIdxs := make([]int, 0)
	pkCols := make(map[string]struct{})
	// External tables have no primary key (not even a fake hidden one).
	if tableDef.Pkey != nil {
		for _, name := range tableDef.Pkey.Names {
			pkCols[name] = struct{}{}
		}
	}
	columnExprs := make(map[int32]*plan.Expr, len(tableDef.Cols))
	materializeCols := make(map[int32]bool, len(tableDef.Cols))
	materializeOrder := make([]int32, 0, len(tableDef.Cols))
	for tableIdx, col := range tableDef.Cols {
		colIdx := int32(len(projectList))
		if oldExpr, exists := insertColToExpr[col.Name]; exists {
			colIdxToProjPos[int32(tableIdx)] = colIdx
			projectList = append(projectList, oldExpr)
			columnExprs[int32(colIdx)] = oldExpr
			if exprHasLocalColumnRef(oldExpr) {
				materializeCols[int32(colIdx)] = true
				materializeOrder = append(materializeOrder, int32(colIdx))
			}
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
		} else if col.GeneratedCol != nil {
			// Generated columns are omitted from the source value scan, including
			// the no-key ODKU fallback. Materialize them here from the complete
			// target projection so the legacy writer receives the same final row
			// image as the modern INSERT path.
			generatedColIdxs = append(generatedColIdxs, tableIdx)
			projectList = append(projectList, nil)
		} else {
			defExpr, err := getDefaultExprForAssignment(builder.GetContext(), col, tableDef.DbName, builder.compCtx.GetProcess(), builder.isInsertIgnore)
			if err != nil {
				return false, nil, nil, err
			}

			if col.Typ.AutoIncr {
				if _, ok := pkCols[col.Name]; ok {
					existAutoPkCol = true
				}
			}

			colIdxToProjPos[int32(tableIdx)] = colIdx
			projectList = append(projectList, defExpr)
			columnExprs[int32(colIdx)] = defExpr
			if exprHasLocalColumnRef(defExpr) {
				materializeCols[int32(colIdx)] = true
				materializeOrder = append(materializeOrder, int32(colIdx))
			}
		}
	}
	for _, projectPos := range generatedColIdxs {
		col := tableDef.Cols[projectPos]
		genExpr, err := builder.applyGeneratedColumnAssignmentCast(
			DeepCopyExpr(col.GeneratedCol.Expr), builder.isInsertIgnore)
		if err != nil {
			return false, nil, nil, err
		}
		// Keep the raw generated expression for the materialization helper. The
		// projected copy is inlined for the legacy row image, but replacing the
		// raw expression itself would hide volatile default dependencies.
		columnExprs[int32(projectPos)] = genExpr
		projectExpr := DeepCopyExpr(genExpr)
		inlineGeneratedColExpr(projectExpr, colIdxToProjPos, projectList)
		projectList[projectPos] = projectExpr
		// Publish the generated column only after its expression is materialized.
		// This preserves the order for chained generated columns and avoids
		// inlining a placeholder nil expression into a later generated column.
		colIdxToProjPos[int32(projectPos)] = int32(projectPos)
	}

	// append ProjectNode
	projectCtx := NewBindContext(builder, bindCtx)
	lastTag := builder.genNewBindTag()
	projectionPositions := make(map[int32]int32, len(projectList))
	for i := range projectList {
		projectionPositions[int32(i)] = int32(i)
	}
	info.rootId, lastTag, err = builder.appendMaterializedExprProjections(
		projectCtx,
		info.rootId,
		lastTag,
		projectList,
		projectionPositions,
		columnExprs,
		materializeCols,
		materializeOrder,
	)
	if err != nil {
		return false, nil, nil, err
	}

	info.projectList = make([]*Expr, 0, len(projectList))
	for i, e := range projectList {
		info.projectList = append(info.projectList, &plan.Expr{
			Typ: e.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: lastTag,
					ColPos: int32(i),
				},
			},
		})
	}
	info.idx = int32(len(info.projectList))

	// if insert with on duplicate key . need append a join node
	// create table t1 (a int primary key, b int unique key, c int);
	// insert into t1 values (1,1,3),(2,2,3) on duplicate key update a=a+1, b=b-2;
	// rewrite to : select _t.*, t1.a, t1.b，t1.c, t1.row_id from
	//				(select * from values (1,1,3),(2,2,3)) _t(a,b,c) left join t1 on _t.a=t1.a or _t.b=t1.b
	onDuplicateUpdate := stmt.GetOnDuplicateUpdate()
	if stmt.RowAlias == nil && len(onDuplicateUpdate) > 0 {

		rightTableDef := CloneTableDefForPlan(tableDef, true)
		rightObjRef := DeepCopyObjectRef(tableObjRef)
		uniqueCols, uniqueColNames := GetUniqueColAndIdxFromTableDef(rightTableDef)
		if rightTableDef.Pkey != nil && rightTableDef.Pkey.PkeyColName == catalog.CPrimaryKeyColName {
			// rightTableDef.Cols = append(rightTableDef.Cols, MakeHiddenColDefByName(catalog.CPrimaryKeyColName))
			rightTableDef.Cols = append(rightTableDef.Cols, rightTableDef.Pkey.CompPkeyCol)
		}
		if rightTableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(rightTableDef.ClusterBy.Name) {
			// rightTableDef.Cols = append(rightTableDef.Cols, MakeHiddenColDefByName(rightTableDef.ClusterBy.Name))
			rightTableDef.Cols = append(rightTableDef.Cols, rightTableDef.ClusterBy.CompCbkeyCol)
		}
		rightTableDef.Cols = append(rightTableDef.Cols, MakeRowIdColDef())
		rightTableDef.Name2ColIndex = map[string]int32{}
		for i, col := range rightTableDef.Cols {
			rightTableDef.Name2ColIndex[col.Name] = int32(i)
		}

		// if table have unique columns, we do the rewrite. if not, do nothing(do not throw error)
		if len(uniqueCols) > 0 {

			joinCtx := NewBindContext(builder, bindCtx)
			rightCtx := NewBindContext(builder, joinCtx)
			rightId := builder.appendNode(&plan.Node{
				NodeType:    plan.Node_TABLE_SCAN,
				ObjRef:      rightObjRef,
				TableDef:    rightTableDef,
				BindingTags: []int32{builder.genNewBindTag()},
			}, rightCtx)
			rightTag := builder.qry.Nodes[rightId].BindingTags[0]
			baseNodeTag := builder.qry.Nodes[info.rootId].BindingTags[0]

			// get update cols
			updateCols := make(map[string]tree.Expr)
			for _, updateExpr := range onDuplicateUpdate {
				col := updateExpr.Names[0].ColName()
				updateCols[col] = updateExpr.Expr
				if _, ok := uniqueColNames[col]; ok {
					return false, nil, nil, moerr.NewInternalError(builder.GetContext(), "do not support update primary key/unique key for on duplicate key update")
				}
			}

			var defExpr *Expr
			idxs := make([]int32, len(rightTableDef.Cols))
			updateExprs := make(map[string]*Expr)
			binder := NewUpdateBinder(builder.GetContext(), builder, nil, rightTableDef.Cols)
			for i, col := range rightTableDef.Cols {
				info.idx = info.idx + 1
				idxs[i] = info.idx
				if updateExpr, exists := updateCols[col.Name]; exists {
					if _, ok := updateExpr.(*tree.DefaultVal); ok {
						defExpr, err = getDefaultExprForAssignment(builder.GetContext(), col, tableDef.DbName, builder.compCtx.GetProcess(), builder.isInsertIgnore)
						if err != nil {
							return false, nil, nil, err
						}
						rowValues := make(map[int32]*plan.Expr, len(tableDef.Cols))
						for colIdx, rowCol := range tableDef.Cols {
							if colIdx < len(rightTableDef.Cols) {
								rowValues[int32(colIdx)] = &plan.Expr{
									Typ: rowCol.Typ,
									Expr: &plan.Expr_Col{Col: &plan.ColRef{
										RelPos: rightTag,
										ColPos: int32(colIdx),
									}},
								}
							}
						}
						defExpr, err = expandDefaultExprWithColumnExprs(
							builder.GetContext(), defExpr, rowValues,
						)
						if err != nil {
							return false, nil, nil, err
						}
					} else {
						defExpr, err = binder.BindExpr(updateExpr, 0, true)
						if err != nil {
							return false, nil, nil, err
						}
						if radix := boundDecimalRadixAssignmentSource(defExpr, col.Typ); radix != nil {
							defExpr = radix
						}
					}
					defExpr, err = builder.forceAssignmentCastExpr(defExpr, col.Typ, builder.isInsertIgnore, col.Name)
					if err != nil {
						return false, nil, nil, err
					}
					updateExprs[col.Name] = defExpr
				}
				info.projectList = append(info.projectList, &plan.Expr{
					Typ: col.Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: rightTag,
							ColPos: int32(i),
						},
					},
				})
			}

			// get join condition
			var joinConds *Expr
			joinIdx := 0
			for _, uniqueColMap := range uniqueCols {
				var condExpr *Expr
				condIdx := int(0)
				for _, colIdx := range uniqueColMap {
					col := rightTableDef.Cols[colIdx]
					leftExpr := &Expr{
						Typ: col.Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: baseNodeTag,
								ColPos: int32(colIdx),
							},
						},
					}
					rightExpr := &plan.Expr{
						Typ: col.Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: rightTag,
								ColPos: int32(colIdx),
							},
						},
					}
					eqExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{leftExpr, rightExpr})
					if err != nil {
						return false, nil, nil, err
					}
					if condIdx == 0 {
						condExpr = eqExpr
					} else {
						condExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*Expr{condExpr, eqExpr})
						if err != nil {
							return false, nil, nil, err
						}
					}
					condIdx++
				}

				if joinIdx == 0 {
					joinConds = condExpr
				} else {
					joinConds, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*Expr{joinConds, condExpr})
					if err != nil {
						return false, nil, nil, err
					}
				}
				joinIdx++
			}

			// append join node
			leftCtx := builder.ctxByNode[info.rootId]
			err = joinCtx.mergeContexts(builder.GetContext(), leftCtx, rightCtx)
			if err != nil {
				return false, nil, nil, err
			}
			newRootId := builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: []int32{info.rootId, rightId},
				JoinType: plan.Node_LEFT,
				OnList:   []*Expr{joinConds},
			}, joinCtx)
			bindCtx.binder = NewTableBinder(builder, bindCtx)
			info.rootId = newRootId
			info.onDuplicateIdx = idxs
			info.onDuplicateExpr = updateExprs

			// append ProjectNode
			info.rootId = builder.appendNode(&plan.Node{
				NodeType:    plan.Node_PROJECT,
				ProjectList: info.projectList,
				Children:    []int32{info.rootId},
				BindingTags: []int32{builder.genNewBindTag()},
			}, bindCtx)
			bindCtx.results = info.projectList
		}
	}

	return existAutoPkCol, insertWithoutUniqueKeyMap, ifInsertFromUniqueColMap, nil
}

func deleteToSelect(builder *QueryBuilder, bindCtx *BindContext, node *tree.Delete, tblInfo *dmlTableInfo) (int32, []map[string]int32, error) {
	var selectList []tree.SelectExpr
	fromTables := &tree.From{}
	colName2Idx := make([]map[string]int32, len(tblInfo.tableDefs))

	getResolveExpr := func(alias string) {
		var ret *tree.UnresolvedName
		defIdx := tblInfo.alias[alias]
		colName2Idx[defIdx] = make(map[string]int32)
		for _, col := range tblInfo.tableDefs[defIdx].Cols {
			colName2Idx[defIdx][col.Name] = int32(len(selectList))
			ret = tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(col.Name, 1))
			bindCtx.markDMLPhysicalRef(ret)
			if bindCtx.dmlPhysicalRefs != nil && col.GeneratedCol != nil {
				if bindCtx.physicalGeneratedRefs == nil {
					bindCtx.physicalGeneratedRefs = make(map[*tree.UnresolvedName]struct{})
				}
				bindCtx.physicalGeneratedRefs[ret] = struct{}{}
			}
			selectList = append(selectList, tree.SelectExpr{Expr: ret})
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
		OrderBy:       node.OrderBy,
		Limit:         node.Limit,
		With:          node.With,
		RewriteOption: node.RewriteOption,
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
		return moerr.NewConstraintViolation(ctx, fmt.Sprintf("Column '%s' cannot be null", col.Name))
	}

	// if col.NotNull {
	// 	return moerr.NewConstraintViolation(ctx, fmt.Sprintf("Column '%s' cannot be null", col.Name))
	// }

	// if (col.Primary && !col.Typ.AutoIncr) ||
	// 	(col.Default != nil && !col.Default.NullAbility) {
	// 	return moerr.NewConstraintViolation(ctx, fmt.Sprintf("Column '%s' cannot be null", col.Name))
	// }

	return nil
}

var ForceCastExpr = forceCastExpr

var ForceAssignmentCastExpr = forceAssignmentCastExpr

func useAssignmentStrictCast(targetType Type) bool {
	if isMediumIntPlanType(targetType) {
		return true
	}
	switch targetType.Id {
	case int32(types.T_char), int32(types.T_varchar), int32(types.T_binary), int32(types.T_varbinary), int32(types.T_date), int32(types.T_time), int32(types.T_datetime), int32(types.T_timestamp), int32(types.T_year):
		return true
	case int32(types.T_blob), int32(types.T_text):
		return true
	default:
		return false
	}
}

func useSqlModeStringAssignmentCast(targetType Type) bool {
	return targetType.Id == int32(types.T_char) ||
		targetType.Id == int32(types.T_varchar) ||
		targetType.Id == int32(types.T_binary) ||
		targetType.Id == int32(types.T_varbinary) ||
		targetType.Id == int32(types.T_blob) ||
		targetType.Id == int32(types.T_text)
}

func useSqlModeAssignmentCast(targetType Type) bool {
	return usesUnconditionalAssignmentCast(targetType) ||
		useSqlModeStringAssignmentCast(targetType) ||
		types.T(targetType.Id).IsFloat() ||
		isMediumIntPlanType(targetType) ||
		targetType.Id == int32(types.T_year) ||
		targetType.Id == int32(types.T_time)
}

func usesUnconditionalAssignmentCast(target Type) bool {
	oid := types.T(target.Id)
	return (oid.IsInteger() && !isMediumIntPlanType(target)) || oid.IsDecimal() ||
		oid == types.T_date || oid == types.T_binary || oid == types.T_varbinary
}

func isMediumIntPlanType(targetType Type) bool {
	return (targetType.Id == int32(types.T_int32) || targetType.Id == int32(types.T_uint32)) && targetType.Width == 24
}

// assignmentCastFamilyNames enumerates the planner-owned assignment-cast
// wrapper names emitted by makePlan2AssignmentCastExpr /
// forceAssignmentCastExprWithName (make.go) around catalog default
// expressions and assignment targets: the plain "cast" plus the strict,
// sql-mode and ignore variants chosen by assignmentCastFunctionName.
var assignmentCastFamilyNames = [4]string{"cast", "cast_strict", "cast_assign", "cast_ignore"}

// IsAssignmentCastFamilyName reports whether name is one of the planner's
// assignment-cast wrapper names. Consumers that must see through a
// planner-owned wrapper to the wrapped value (generated-column replay,
// sequence-default classification in DATA BRANCH MERGE reconciliation)
// share this boundary so a new variant is recognized everywhere at once.
// Deliberate subsets (e.g. build_util.go's non-plain assignment set) keep
// their own enumerations.
func IsAssignmentCastFamilyName(name string) bool {
	for _, family := range assignmentCastFamilyNames {
		if name == family {
			return true
		}
	}
	return false
}

// useIgnoreConversionAssignmentCast identifies conversions whose lexical
// failure is adjusted by INSERT/UPDATE IGNORE. Keep this separate from
// useSqlModeAssignmentCast: ordinary assignments to these types must retain
// their existing cast/cast_strict selection, while the IGNORE runtime needs
// the assignment-ignore mode to distinguish lexical failures from range and
// execution errors.
func useIgnoreConversionAssignmentCast(targetType Type) bool {
	switch targetType.Id {
	case int32(types.T_int8), int32(types.T_int16), int32(types.T_int32), int32(types.T_int64),
		int32(types.T_uint8), int32(types.T_uint16), int32(types.T_uint32), int32(types.T_uint64),
		int32(types.T_decimal64), int32(types.T_decimal128), int32(types.T_decimal256),
		int32(types.T_date), int32(types.T_datetime), int32(types.T_timestamp):
		return true
	default:
		return false
	}
}

func assignmentCastProtocolSupported(proc *process.Process) bool {
	if proc == nil {
		return true
	}
	rt := moruntime.ServiceRuntime(proc.GetService())
	if rt == nil {
		return false
	}
	version, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	protocolVersion, valid := version.(int64)
	return ok && valid && protocolVersion >= defines.MORPCVersion5
}

// isAttributedDecimalPlanType reports whether a DECIMAL plan type carries a
// numeric attribute mask. After authoring normalization any nonzero mask has
// the UNSIGNED bit set, so bit 0 is the enforcement gate.
func isAttributedDecimalPlanType(t Type) bool {
	return types.T(t.Id).IsDecimal() &&
		t.NumericAttributes&types.NumericAttributeUnsigned != 0
}

const (
	unsignedDecimalAdmissionName       = "unsigned_decimal_admission"
	unsignedDecimalAdmissionStrictName = "unsigned_decimal_admission_strict"
	unsignedDecimalAdmissionIgnoreName = "unsigned_decimal_admission_ignore"
)

// unsignedDecimalAdmissionFunctionName selects the admission entry on the
// build-time ignore axis, mirroring assignmentCastFunctionName. The strict
// entry is selected by name only inside the authoring-time strict-validation
// composition.
func unsignedDecimalAdmissionFunctionName(isIgnore bool) string {
	if isIgnore {
		return unsignedDecimalAdmissionIgnoreName
	}
	return unsignedDecimalAdmissionName
}

// forceUnsignedDecimalAdmissionExpr wraps expr in the unsigned DECIMAL domain
// admission step for an attributed DECIMAL target. The admission preserves the
// source type: the shape (0x02 = ignore entry) is decided at build time while
// sql_mode strictness resolves at execution time inside the entry. The third
// argument is a constant carrying the destination column name, which the
// execution-time 1264 diagnostics report verbatim.
func forceUnsignedDecimalAdmissionExpr(
	ctx context.Context,
	expr *Expr,
	targetType Type,
	admissionFuncName string,
	columnName string,
) (*Expr, error) {
	t1 := makeTypeByPlan2Expr(expr)
	t2 := makeTypeByPlan2Type(targetType)
	nameType := types.T_varchar.ToType()
	fGet, err := function.GetFunctionByName(ctx, admissionFuncName, []types.Type{t1, t2, nameType})
	if err != nil {
		return nil, err
	}
	resultType := expr.Typ
	if function.IsBinaryCharacterType(t1) {
		// Admission renders the coefficient as text. The outer cast must
		// parse that text without applying the byte interpretation again.
		resultType.Charset = uint32(types.CharsetUTF8)
	}
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &ObjectRef{Obj: fGet.GetEncodedOverloadID(), ObjName: admissionFuncName},
				Args: []*Expr{expr, &plan.Expr{
					Typ:  targetType,
					Expr: &plan.Expr_T{T: &plan.TargetType{}},
				}, {
					Typ: plan.Type{
						Id:          int32(types.T_varchar),
						NotNullable: true,
						Width:       int32(len(columnName)),
					},
					Expr: &plan.Expr_Lit{Lit: &plan.Literal{
						Isnull:      false,
						LiteralForm: plan.StringLiteralForm_STRING_LITERAL_TEXT,
						Value:       &plan.Literal_Sval{Sval: columnName},
					}},
				}},
			},
		},
		Typ: resultType,
	}, nil
}

// unsignedDecimalAssignmentCastName selects the outer assignment cast for an
// attributed DECIMAL target. IGNORE replays use cast_ignore so both layers of
// the boundary carry the statement policy; other assignments use cast_assign
// so sql_mode resolves at execution time.
func unsignedDecimalAssignmentCastName(targetType Type, isIgnore bool, proc *process.Process) string {
	if isIgnore && useIgnoreConversionAssignmentCast(targetType) && assignmentCastProtocolSupported(proc) {
		return "cast_ignore"
	}
	if assignmentCastProtocolSupported(proc) {
		return "cast_assign"
	}
	return "cast"
}

// unsignedDecimalNullIdentitySource reports sources that are NULL by
// construction: a NULL literal or an ANY-typed expression (scalar null). A
// NULL passes every domain check, so composing the admission over it adds
// nothing but a spurious ANY-typed runtime dispatch; the boundary degrades to
// the plain cast wrapper, byte-identical to the unattributed shape (I4).
func unsignedDecimalNullIdentitySource(expr *Expr) bool {
	if lit := expr.GetLit(); lit != nil && lit.GetIsnull() {
		return true
	}
	return types.T(expr.Typ.Id) == types.T_any
}

// forceUnsignedDecimalAssignmentComposition builds the complete attributed
// DECIMAL assignment boundary outerName(admission(src), target). The nullary
// guard keeps unattributed plans byte-identical. NULL-by-construction sources
// take only the plain cast wrapper: they have no domain to police and must
// not leave an ANY-typed admission node in the persisted boundary.
func forceUnsignedDecimalAssignmentComposition(
	ctx context.Context,
	expr *Expr,
	targetType Type,
	outerName string,
	columnName string,
) (*Expr, error) {
	if unsignedDecimalNullIdentitySource(expr) {
		return forceCastExprWithNameAndAssignment(ctx, expr, targetType, "cast", true, true)
	}
	inner, err := forceUnsignedDecimalAdmissionExpr(
		ctx, expr, targetType, unsignedDecimalAdmissionFunctionName(outerName == "cast_ignore"), columnName)
	if err != nil {
		return nil, err
	}
	return forceCastExprWithNameAndAssignment(ctx, inner, targetType, outerName, true, true)
}

// isUnsignedDecimalAdmissionName reports the plan-owned admission entries.
// Function names from user SQL arrive in the caller's spelling, so the
// comparison folds case.
func isUnsignedDecimalAdmissionName(name string) bool {
	switch strings.ToLower(name) {
	case unsignedDecimalAdmissionName,
		unsignedDecimalAdmissionStrictName,
		unsignedDecimalAdmissionIgnoreName:
		return true
	}
	return false
}

// matchUnsignedDecimalAssignmentComposition recognizes a persisted attributed
// DECIMAL assignment boundary by typed shape: an assignment-cast-family outer
// node (the name set the existing consumers already match) whose arg0 is the
// plan-owned admission node feeding the same attributed target. User-written
// CASTs or subexpressions inside the source are never matched; the admission
// arg1 must be the target-type carrier for the identical attributed type.
func matchUnsignedDecimalAssignmentComposition(expr *plan.Expr) (src *plan.Expr, columnName string, ok bool) {
	if expr == nil {
		return nil, "", false
	}
	if !isAttributedDecimalPlanType(expr.Typ) {
		return nil, "", false
	}
	f := expr.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 2 {
		return nil, "", false
	}
	switch f.Func.ObjName {
	case "cast", "cast_assign", "cast_strict", "cast_ignore":
	default:
		return nil, "", false
	}
	inner := f.Args[0].GetF()
	if inner == nil || inner.Func == nil || !isUnsignedDecimalAdmissionName(inner.Func.ObjName) {
		return nil, "", false
	}
	// The three-argument shape carries the destination column name; the
	// two-argument shape predates it and replays with the label fallback.
	if len(inner.Args) != 2 && len(inner.Args) != 3 {
		return nil, "", false
	}
	carrier := inner.Args[1]
	if carrier == nil || carrier.GetT() == nil || !isAttributedDecimalPlanType(carrier.Typ) {
		return nil, "", false
	}
	if carrier.Typ.Id != expr.Typ.Id || carrier.Typ.Width != expr.Typ.Width ||
		carrier.Typ.Scale != expr.Typ.Scale ||
		carrier.Typ.NumericAttributes != expr.Typ.NumericAttributes {
		return nil, "", false
	}
	name := ""
	if len(inner.Args) == 3 {
		if lit, isLit := inner.Args[2].Expr.(*plan.Expr_Lit); isLit && lit.Lit != nil {
			if sval, isSval := lit.Lit.Value.(*plan.Literal_Sval); isSval {
				name = sval.Sval
			}
		}
	}
	return inner.Args[0], name, true
}

// rePoliceUnsignedDecimalAssignmentBoundary restores the complete assignment
// boundary of a persisted attributed DECIMAL expression under the current
// statement policy: IGNORE switches BOTH layers to the ignore entries,
// non-IGNORE to cast_assign plus the mode-resolved admission entry. Anything
// outside the typed boundary shape passes through byte-identically. The
// rewrite is idempotent under a fixed policy, and an IGNORE -> non-IGNORE
// sequence reproduces the DDL-authored boundary.
func rePoliceUnsignedDecimalAssignmentBoundary(
	ctx context.Context,
	expr *plan.Expr,
	isIgnore bool,
	proc *process.Process,
) (*plan.Expr, error) {
	src, columnName, ok := matchUnsignedDecimalAssignmentComposition(expr)
	if !ok {
		return expr, nil
	}
	return forceUnsignedDecimalAssignmentComposition(ctx, src, expr.Typ,
		unsignedDecimalAssignmentCastName(expr.Typ, isIgnore, proc), columnName)
}

// needsSameTypeAssignmentCast 判断相同规划器类型是否仍需要赋值检查。
// DECIMAL、BLOB/TEXT 和扩展 TIME 可能携带超出目标列范围的值。
// 固定维度向量的实际载荷长度也可能不符合其声明宽度。
// 这些类型都不能仅根据元数据相等省略赋值检查。
func needsSameTypeAssignmentCast(targetType Type) bool {
	return isMediumIntPlanType(targetType) ||
		types.T(targetType.Id).IsDecimal() ||
		targetType.Id == int32(types.T_binary) ||
		targetType.Id == int32(types.T_varbinary) ||
		targetType.Id == int32(types.T_blob) ||
		targetType.Id == int32(types.T_text) ||
		targetType.Id == int32(types.T_time) ||
		(types.T(targetType.Id).IsArray() && targetType.Width > 0 && targetType.Width != types.MaxArrayDimension)
}

func forceCastExpr2(ctx context.Context, expr *Expr, t2 types.Type, targetType *plan.Expr, columnName ...string) (*Expr, error) {
	return forceCastExpr2WithIgnore(ctx, expr, t2, targetType, false, columnName...)
}

// forceCastExpr2WithIgnore builds the assignment cast for a DML write when the
// target plan.Expr is already known. SQL-mode-sensitive targets normally use
// cast_assign so width-constrained strings, YEAR values, and TIME range checks
// can apply strict, non-strict, and IGNORE semantics at runtime. The optional
// columnName is reported verbatim by the attributed-DECIMAL admission
// boundary's 1264 diagnostics.
func forceCastExpr2WithIgnore(ctx context.Context, expr *Expr, t2 types.Type, targetType *plan.Expr, isIgnore bool, columnName ...string) (*Expr, error) {
	return forceCastExpr2WithProcess(ctx, expr, t2, targetType, isIgnore, nil, columnName...)
}

func forceCastExpr2WithProcess(
	ctx context.Context,
	expr *Expr,
	t2 types.Type,
	targetType *plan.Expr,
	isIgnore bool,
	proc *process.Process,
	columnName ...string,
) (*Expr, error) {
	if targetType.Typ.Id == 0 {
		return expr, nil
	}
	admissionColumnName := ""
	if len(columnName) > 0 {
		admissionColumnName = columnName[0]
	}
	if err := requireMediumIntProtocolForAuthoring(ctx, proc, targetType.Typ); err != nil {
		return nil, err
	}
	var err error
	var rewritten bool
	expr, rewritten, err = rewriteMySQLSpecialTypeDisplayCast(ctx, expr, targetType.Typ)
	if err != nil {
		return nil, err
	}
	if rewritten {
		return expr, nil
	}
	if isTypedArrayPlanType(&targetType.Typ) {
		return funcCastForTypedArrayType(ctx, expr, targetType.Typ)
	}
	t1 := makeTypeByPlan2Expr(expr)
	if t1.Eq(t2) && (!needsSameTypeAssignmentCast(targetType.Typ) || validatedDecimalLiteralFitsAssignmentTarget(expr, targetType.Typ)) &&
		!alterCopyBinaryAssignment(ctx, targetType.Typ) {
		return expr, nil
	}
	if isAttributedDecimalPlanType(targetType.Typ) {
		// An already-composed admission boundary (for example a persisted
		// DEFAULT replay) is re-policed under this statement's policy instead
		// of nesting a second composition around it.
		if _, _, ok := matchUnsignedDecimalAssignmentComposition(expr); ok {
			return rePoliceUnsignedDecimalAssignmentBoundary(ctx, expr, isIgnore, proc)
		}
		// Attributed DECIMAL targets route through the shared NULL-aware
		// assignment composition: admission(src) keeps the source type, so a
		// scalar-NULL (ANY) source would otherwise leave an ANY-typed
		// admission node the executor's result allocation cannot represent.
		return forceUnsignedDecimalAssignmentComposition(ctx, expr, targetType.Typ,
			unsignedDecimalAssignmentCastName(targetType.Typ, isIgnore, proc), admissionColumnName)
	}

	targetType.Typ.NotNullable = expr.Typ.NotNullable
	// SQL-mode-sensitive assignments use the protocol-gated runtime assignment
	// cast. Other temporal assignments retain cast_strict behavior, while the
	// remaining conversions continue to use the generic cast.
	funcName := assignmentCastFunctionNameForSource(ctx, expr, targetType.Typ, isIgnore, proc)
	fGet, err := function.GetFunctionByName(ctx, funcName, []types.Type{t1, t2})
	if err != nil {
		return nil, err
	}
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &ObjectRef{Obj: fGet.GetEncodedOverloadID(), ObjName: funcName},
				Args: []*Expr{expr, targetType},
			},
		},
		Typ: targetType.Typ,
	}, nil
}

func (builder *QueryBuilder) forceCastExpr2(
	expr *Expr,
	t2 types.Type,
	targetType *plan.Expr,
	isIgnore bool,
	columnName ...string,
) (*Expr, error) {
	return forceCastExpr2WithProcess(
		builder.GetContext(),
		expr,
		t2,
		targetType,
		isIgnore,
		builder.compCtx.GetProcess(),
		columnName...,
	)
}

func forceCastExpr(ctx context.Context, expr *Expr, targetType Type) (*Expr, error) {
	return forceCastExprWithName(ctx, expr, targetType, "cast")
}

func forceAssignmentCastExpr(ctx context.Context, expr *Expr, targetType Type) (*Expr, error) {
	return forceAssignmentCastExprWithIgnore(ctx, expr, targetType, false)
}

func assignmentCastFunctionName(targetType Type, isIgnore bool, proc *process.Process) string {
	// These assignments are authored for a same-version cluster.
	if usesUnconditionalAssignmentCast(targetType) {
		if isIgnore {
			return "cast_ignore"
		}
		return "cast_assign"
	}
	if isIgnore && useIgnoreConversionAssignmentCast(targetType) && assignmentCastProtocolSupported(proc) {
		return "cast_ignore"
	}
	if !useSqlModeAssignmentCast(targetType) {
		if useAssignmentStrictCast(targetType) {
			return "cast_strict"
		}
		return "cast"
	}
	if !assignmentCastProtocolSupported(proc) {
		if isIgnore {
			return "cast"
		}
		return "cast_strict"
	}
	if isIgnore {
		return "cast_ignore"
	}
	return "cast_assign"
}

// forceAssignmentCastExprWithIgnore builds the assignment cast for a DML write.
// SQL-mode-sensitive targets normally use cast_assign; IGNORE paths use
// cast_ignore so invalid writes are adjusted regardless of sql_mode.
func forceAssignmentCastExprWithIgnore(ctx context.Context, expr *Expr, targetType Type, isIgnore bool, columnName ...string) (*Expr, error) {
	return forceAssignmentCastExprWithProcess(ctx, expr, targetType, isIgnore, nil, columnName...)
}

func forceAssignmentCastExprWithProcess(
	ctx context.Context,
	expr *Expr,
	targetType Type,
	isIgnore bool,
	proc *process.Process,
	columnName ...string,
) (*Expr, error) {
	if err := requireMediumIntProtocolForAuthoring(ctx, proc, targetType); err != nil {
		return nil, err
	}
	if isAttributedDecimalPlanType(targetType) {
		name := ""
		if len(columnName) > 0 {
			name = columnName[0]
		}
		return forceUnsignedDecimalAssignmentComposition(ctx, expr, targetType,
			unsignedDecimalAssignmentCastName(targetType, isIgnore, proc), name)
	}
	return forceAssignmentCastExprWithName(ctx, expr, targetType,
		assignmentCastFunctionNameForSource(ctx, expr, targetType, isIgnore, proc))
}

func requireMediumIntProtocolForAuthoring(ctx context.Context, proc *process.Process, targetType Type) error {
	if proc == nil || (!isMediumIntPlanType(targetType) && !typedArrayTypeHasMediumInt(&targetType)) {
		return nil
	}
	return RequirePersistedProtocolVersionForAuthoring(ctx, proc, defines.MORPCVersion110)
}

// The existing private COPY scope owns the target write. Check final binary
// values at that assignment boundary, including recomputed generated columns;
// ordinary DML and explicit CAST retain their released selection policy.
func alterCopyBinaryAssignment(ctx context.Context, target Type) bool {
	if target.Id != int32(types.T_binary) && target.Id != int32(types.T_varbinary) {
		return false
	}
	option, ok := ctx.Value(defines.AlterCopyOpt{}).(*plan.AlterCopyOpt)
	return ok && option != nil && option.TargetTableName != ""
}

func assignmentCastFunctionNameForSource(ctx context.Context, expr *Expr, targetType Type, isIgnore bool, proc *process.Process) string {
	// Numeric-to-DATE is unsupported by the cast registry. Keep the legacy
	// strict-cast diagnostic instead of exposing the new assignment-cast name.
	if targetType.Id == int32(types.T_date) && types.T(expr.Typ.Id).IsInteger() {
		return "cast_strict"
	}
	if alterCopyBinaryAssignment(ctx, targetType) {
		return "cast_strict"
	}
	if integerLiteralFitsAssignmentTarget(expr, targetType) || validatedDecimalLiteralFitsAssignmentTarget(expr, targetType) {
		return "cast"
	}
	return assignmentCastFunctionName(targetType, isIgnore, proc)
}

func validatedDecimalLiteralFitsAssignmentTarget(expr *Expr, targetType Type) bool {
	if expr.GetLit() == nil || !types.T(targetType.Id).IsDecimal() ||
		isAttributedDecimalPlanType(targetType) || expr.Typ.Id != targetType.Id {
		return false
	}
	if expr.Typ.Scale != targetType.Scale || expr.Typ.Width > targetType.Width {
		return false
	}
	switch value := expr.GetLit().Value.(type) {
	case *plan.Literal_Decimal64Val:
		if targetType.Id != int32(types.T_decimal64) || value.Decimal64Val == nil {
			return false
		}
		coefficient := types.Decimal64(value.Decimal64Val.A).Format(0)
		return len(strings.TrimPrefix(coefficient, "-")) <= int(targetType.Width)
	case *plan.Literal_Decimal128Val:
		if targetType.Id != int32(types.T_decimal128) || value.Decimal128Val == nil {
			return false
		}
		decimal := types.Decimal128{B0_63: uint64(value.Decimal128Val.A), B64_127: uint64(value.Decimal128Val.B)}
		return len(strings.TrimPrefix(decimal.Format(0), "-")) <= int(targetType.Width)
	}
	return false
}

func integerLiteralFitsAssignmentTarget(expr *Expr, targetType Type) bool {
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || !types.T(targetType.Id).IsInteger() || isMediumIntPlanType(targetType) {
		return false
	}
	var negative bool
	var magnitude uint64
	switch v := lit.Value.(type) {
	case *plan.Literal_I8Val:
		negative, magnitude = signedPlanLiteralMagnitude(int64(v.I8Val))
	case *plan.Literal_I16Val:
		negative, magnitude = signedPlanLiteralMagnitude(int64(v.I16Val))
	case *plan.Literal_I32Val:
		negative, magnitude = signedPlanLiteralMagnitude(int64(v.I32Val))
	case *plan.Literal_I64Val:
		negative, magnitude = signedPlanLiteralMagnitude(v.I64Val)
	case *plan.Literal_U8Val:
		magnitude = uint64(v.U8Val)
	case *plan.Literal_U16Val:
		magnitude = uint64(v.U16Val)
	case *plan.Literal_U32Val:
		magnitude = uint64(v.U32Val)
	case *plan.Literal_U64Val:
		magnitude = v.U64Val
	default:
		return false
	}
	var bits uint
	signed := types.T(targetType.Id).IsSignedInt()
	switch types.T(targetType.Id) {
	case types.T_int8, types.T_uint8:
		bits = 8
	case types.T_int16, types.T_uint16:
		bits = 16
	case types.T_int32, types.T_uint32:
		bits = 32
	case types.T_int64, types.T_uint64:
		bits = 64
	default:
		return false
	}
	if signed {
		limit := uint64(1) << (bits - 1)
		if negative {
			return magnitude <= limit
		}
		return magnitude < limit
	}
	if negative {
		return magnitude == 0
	}
	if bits == 64 {
		return true
	}
	return magnitude < uint64(1)<<bits
}

func signedPlanLiteralMagnitude(value int64) (bool, uint64) {
	if value < 0 {
		return true, uint64(-(value + 1)) + 1
	}
	return false, uint64(value)
}

func (builder *QueryBuilder) forceAssignmentCastExpr(expr *Expr, targetType Type, isIgnore bool, columnName ...string) (*Expr, error) {
	return forceAssignmentCastExprWithProcess(
		builder.GetContext(),
		expr,
		targetType,
		isIgnore,
		builder.compCtx.GetProcess(),
		columnName...,
	)
}

func (builder *QueryBuilder) forceProjectedAssignmentCastExpr(
	expr, sourceExpr *Expr,
	targetType Type,
	isIgnore bool,
	columnName ...string,
) (*Expr, error) {
	if err := requireMediumIntProtocolForAuthoring(
		builder.GetContext(), builder.compCtx.GetProcess(), targetType,
	); err != nil {
		return nil, err
	}
	if radix := boundDecimalRadixAssignmentSource(sourceExpr, targetType); radix != nil {
		expr = radix
	}
	var err error
	var rewritten bool
	expr, rewritten, err = builder.rewriteProjectedMySQLSpecialTypeDisplayCast(expr, sourceExpr, targetType)
	if err != nil || rewritten {
		return expr, err
	}
	if alterCopyBinaryAssignment(builder.GetContext(), targetType) && sourceExpr.GetCol() != nil &&
		makeTypeByPlan2Expr(sourceExpr).Eq(makeTypeByPlan2Type(targetType)) {
		// A direct, same-domain source column carries its stored value unchanged.
		// Key/index-only COPY must not reinterpret historical binary payloads.
		// New expressions/type changes and recomputed generated columns still
		// pass through their strict destination-assignment owners.
		return expr, nil
	}
	if types.T(targetType.Id).IsDecimal() &&
		!isAttributedDecimalPlanType(targetType) &&
		makeTypeByPlan2Expr(expr).Eq(makeTypeByPlan2Type(targetType)) &&
		builder.isStoredDecimalAssignmentSource(sourceExpr, makeTypeByPlan2Type(targetType)) {
		// A stored DECIMAL column has already passed its declared precision
		// boundary. Preserve the direct projection when DML carries it forward.
		return expr, nil
	}
	if types.T(targetType.Id).IsInteger() && preparedExprContainsParam(sourceExpr) &&
		makeTypeByPlan2Expr(expr).Eq(makeTypeByPlan2Type(targetType)) {
		return forceCastExprWithNameAndAssignment(
			builder.GetContext(), expr, targetType,
			assignmentCastFunctionName(targetType, isIgnore, builder.compCtx.GetProcess()), true, true)
	}
	return builder.forceAssignmentCastExpr(expr, targetType, isIgnore, columnName...)
}

func (builder *QueryBuilder) isStoredDecimalAssignmentSource(expr *Expr, target types.Type) bool {
	nextNodeID := int32(len(builder.qry.Nodes))
	for expr != nil && makeTypeByPlan2Expr(expr).Eq(target) {
		col := expr.GetCol()
		if col == nil || col.ColPos < 0 {
			return false
		}
		nodeID, ok := builder.tag2NodeID[col.RelPos]
		if !ok || nodeID < 0 || nodeID >= nextNodeID {
			return false
		}
		node := builder.qry.Nodes[nodeID]
		switch node.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN:
			if node.NodeType == plan.Node_EXTERNAL_SCAN {
				iceberg, err := IsIcebergTableDef(builder.GetContext(), node.TableDef)
				if err != nil || !iceberg {
					return false
				}
			}
			cols := node.TableDef.GetCols()
			return int(col.ColPos) < len(cols) && makeTypeByPlan2Type(cols[col.ColPos].Typ).Eq(target)
		case plan.Node_PROJECT:
			if int(col.ColPos) >= len(node.ProjectList) {
				return false
			}
			expr = node.ProjectList[col.ColPos]
			nextNodeID = nodeID
		default:
			return false
		}
	}
	return false
}

func (builder *QueryBuilder) rewriteProjectedMySQLSpecialTypeDisplayCast(expr, sourceExpr *Expr, targetType Type) (*Expr, bool, error) {
	if builder == nil || expr == nil || sourceExpr == nil {
		return expr, false, nil
	}
	if makeTypeByPlan2Type(targetType).IsNumeric() && !isSetPlanType(&targetType) {
		if col := expr.GetCol(); col != nil {
			if nodeID, ok := builder.tag2NodeID[col.RelPos]; ok && nodeID >= 0 && int(nodeID) < len(builder.ctxByNode) {
				if owner := builder.ctxByNode[nodeID]; owner != nil {
					if typ := owner.mysqlSpecialCanonicalTypeForExpr(expr); isSetPlanType(typ) {
						value, err := makeCanonicalSetValue(builder.GetContext(), expr, typ)
						return value, false, err
					}
				}
			}
		}
		if raw, ok := builder.materializeTransparentMySQLSpecialValue(expr); ok {
			return raw, false, nil
		}
	}
	if types.T(targetType.Id).IsInteger() && !isSetPlanType(&targetType) &&
		builder.isProjectedDisplayValueExpr(expr, isSetDisplayValueExpr, true, nil) {
		bitmap, ok := builder.materializeProjectedSetBitmap(expr, nil)
		if !ok {
			return nil, false, moerr.NewInternalError(builder.GetContext(), "failed to materialize proven SET bitmap projection")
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

func (builder *QueryBuilder) isProjectedEnumOrSetDisplayValueExpr(expr *Expr, visited map[[2]int32]struct{}) bool {
	return builder.isProjectedDisplayValueExpr(expr, isEnumOrSetDisplayValueExpr, false, visited)
}

func (builder *QueryBuilder) isProjectedDisplayValueExpr(
	expr *Expr,
	isDisplayValue func(*Expr) bool,
	requireAllSetInputs bool,
	visited map[[2]int32]struct{},
) bool {
	if isDisplayValue(expr) {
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
	return builder.isProjectedDisplayValueAtNode(nodeID, col.ColPos, isDisplayValue, requireAllSetInputs, visited)
}

func (builder *QueryBuilder) isProjectedDisplayValueAtNode(
	nodeID, colPos int32,
	isDisplayValue func(*Expr) bool,
	requireAllSetInputs bool,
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
	switch node.NodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL,
		plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
		if !requireAllSetInputs && node.NodeType != plan.Node_UNION && node.NodeType != plan.Node_UNION_ALL {
			if len(node.Children) == 0 || node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) {
				return false
			}
			return builder.isProjectedDisplayValueAtNode(node.Children[0], colPos, isDisplayValue, requireAllSetInputs, visited)
		}
		if len(node.Children) == 0 {
			return false
		}
		hasDisplayValue := false
		for _, childID := range node.Children {
			if builder.isProjectedDisplayValueAtNode(childID, colPos, isDisplayValue, requireAllSetInputs, visited) {
				hasDisplayValue = true
				continue
			}
			// A NULL branch is neutral only for a SET proof that has at least
			// one real SET display branch. Do not let an all-NULL expression or
			// an unrelated integer assignment enter the SET materializer.
			if requireAllSetInputs && builder.isProjectedNullValueAtNode(childID, colPos, nil) {
				continue
			}
			return false
		}
		return hasDisplayValue
	}

	return builder.isProjectedDisplayValueExpr(node.ProjectList[colPos], isDisplayValue, requireAllSetInputs, visited)
}

// isProjectedNullValueAtNode follows a projection boundary to prove that an
// output column is a NULL literal. It is used only to admit a neutral NULL
// branch alongside a separately proven SET display branch; an all-NULL set
// operation must not acquire SET provenance by itself.
func (builder *QueryBuilder) isProjectedNullValueAtNode(
	nodeID, colPos int32,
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
	expr := node.ProjectList[colPos]
	if isNullLiteralExpr(expr) {
		return true
	}
	col := expr.GetCol()
	if col == nil {
		return false
	}
	childNodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return false
	}
	return builder.isProjectedNullValueAtNode(childNodeID, col.ColPos, visited)
}

// materializeTransparentMySQLSpecialValue carries storage identity only through
// row-preserving projections. Prove the relational path before changing any
// projection: following tags alone can jump below an untagged DISTINCT or LIMIT.
func (builder *QueryBuilder) materializeTransparentMySQLSpecialValue(expr *Expr) (*Expr, bool) {
	if !builder.proveTransparentMySQLSpecialValue(expr, make(map[[2]int32]bool)) {
		return nil, false
	}
	return builder.materializeTransparentMySQLSpecialValueImpl(expr), true
}

func (builder *QueryBuilder) proveTransparentMySQLSpecialValue(expr *Expr, visiting map[[2]int32]bool) bool {
	if expr == nil {
		return false
	}
	if _, ok := storedMySQLSpecialTypeExpr(expr); ok {
		return true
	}
	col := expr.GetCol()
	if col == nil {
		return false
	}
	nodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok || nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	key := [2]int32{nodeID, col.ColPos}
	if visiting[key] || node.NodeType != plan.Node_PROJECT || col.ColPos < 0 || int(col.ColPos) >= len(node.ProjectList) {
		return false
	}
	if int(nodeID) < len(builder.ctxByNode) {
		owner := builder.ctxByNode[nodeID]
		if owner != nil && (owner.isDistinct || len(owner.groups) != 0 || len(owner.aggregates) != 0) {
			return false
		}
	}
	if !builder.mysqlSpecialRowPreservingInput(nodeID, make(map[int32]bool)) {
		return false
	}
	visiting[key] = true
	defer delete(visiting, key)
	return builder.proveTransparentMySQLSpecialValue(node.ProjectList[col.ColPos], visiting)
}

func (builder *QueryBuilder) mysqlSpecialRowPreservingInput(nodeID int32, visiting map[int32]bool) bool {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || visiting[nodeID] {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	if node.Limit != nil || node.Offset != nil {
		return false
	}
	switch node.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_VALUE_SCAN:
		return true
	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT:
		if len(node.Children) != 1 {
			return false
		}
		visiting[nodeID] = true
		defer delete(visiting, nodeID)
		return builder.mysqlSpecialRowPreservingInput(node.Children[0], visiting)
	default:
		return false
	}
}

func (builder *QueryBuilder) materializeTransparentMySQLSpecialValueImpl(expr *Expr) *Expr {
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
		return raw
	}
	col := expr.GetCol()
	nodeID := builder.tag2NodeID[col.RelPos]
	node := builder.qry.Nodes[nodeID]
	key := [2]int32{nodeID, col.ColPos}
	// Share SET slots already carried for casts/FIND_IN_SET. ENUM slots use the
	// same position cache, retaining their type until the numeric consumer casts.
	if pos, ok := builder.setBitmapByDisplayNode[key]; ok {
		return GetColExpr(node.ProjectList[pos].Typ, col.RelPos, pos)
	}
	raw := builder.materializeTransparentMySQLSpecialValueImpl(node.ProjectList[col.ColPos])
	pos := int32(len(node.ProjectList))
	node.ProjectList = append(node.ProjectList, raw)
	builder.setBitmapByDisplayNode[key] = pos
	return GetColExpr(raw.Typ, col.RelPos, pos)
}

// materializeProjectedSetBitmap carries a proven SET bitmap through projection
// boundaries. Set-operation inputs are materialized at the same hidden position
// so the node can expose one physical uint64 output. The proof phase above runs
// first, therefore mixed SET/VARCHAR operations are never mutated here.
func (builder *QueryBuilder) materializeProjectedSetBitmap(
	expr *Expr,
	visited map[[2]int32]struct{},
) (*Expr, bool) {
	if bitmap, ok := storedSetBitmapExpr(expr); ok {
		return bitmap, true
	}
	col := expr.GetCol()
	if col == nil {
		return expr, false
	}
	nodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return expr, false
	}
	return builder.materializeProjectedSetBitmapAtNode(nodeID, col.ColPos, col.RelPos, visited)
}

func (builder *QueryBuilder) materializeProjectedSetBitmapAtNode(
	nodeID, colPos, outputTag int32,
	visited map[[2]int32]struct{},
) (*Expr, bool) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nil, false
	}
	key := [2]int32{nodeID, colPos}
	node := builder.qry.Nodes[nodeID]
	if colPos < 0 || int(colPos) >= len(node.ProjectList) {
		return nil, false
	}
	bitmapType := plan.Type{Id: int32(types.T_uint64), NotNullable: node.ProjectList[colPos].Typ.NotNullable}
	if pos, ok := builder.setBitmapByDisplayNode[key]; ok {
		return GetColExpr(bitmapType, outputTag, pos), true
	}
	if visited == nil {
		visited = make(map[[2]int32]struct{})
	}
	if _, ok := visited[key]; ok {
		return nil, false
	}
	visited[key] = struct{}{}
	defer delete(visited, key)

	if node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_UNION_ALL ||
		node.NodeType == plan.Node_MINUS || node.NodeType == plan.Node_MINUS_ALL ||
		node.NodeType == plan.Node_INTERSECT || node.NodeType == plan.Node_INTERSECT_ALL {
		if len(node.Children) == 0 {
			return nil, false
		}
		pos := int32(len(node.ProjectList))
		for _, childID := range node.Children {
			if childID < 0 || int(childID) >= len(builder.qry.Nodes) {
				return nil, false
			}
			child := builder.qry.Nodes[childID]
			if len(child.BindingTags) == 0 {
				return nil, false
			}
			bitmap, found := builder.materializeProjectedSetBitmapAtNode(childID, colPos, child.BindingTags[0], visited)
			if !found || bitmap.GetCol() == nil || bitmap.GetCol().ColPos != pos {
				return nil, false
			}
		}
		leftTag := builder.qry.Nodes[node.Children[0]].BindingTags[0]
		node.ProjectList = append(node.ProjectList, GetColExpr(bitmapType, leftTag, pos))
		builder.setBitmapByDisplayNode[key] = pos
		return GetColExpr(bitmapType, outputTag, pos), true
	}

	displayExpr := node.ProjectList[colPos]
	// A pure NULL UNION branch has no stored SET bitmap, but it must still
	// contribute a nullable hidden bitmap column so that the set operation keeps
	// NULL rows NULL while non-NULL branches retain their original bitmaps.
	if isNullLiteralExpr(displayExpr) {
		bitmap := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_uint64)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		}
		pos := int32(len(node.ProjectList))
		node.ProjectList = append(node.ProjectList, bitmap)
		builder.setBitmapByDisplayNode[key] = pos
		return GetColExpr(bitmap.Typ, outputTag, pos), true
	}

	bitmap, found := builder.materializeProjectedSetBitmap(displayExpr, visited)
	if !found {
		return nil, false
	}
	pos := int32(len(node.ProjectList))
	node.ProjectList = append(node.ProjectList, bitmap)
	bitmapType = bitmap.Typ
	bitmapType.Enumvalues = ""
	builder.setBitmapByDisplayNode[key] = pos
	return GetColExpr(bitmapType, outputTag, pos), true
}

func forceCastExprWithName(ctx context.Context, expr *Expr, targetType Type, funcName string) (*Expr, error) {
	return forceCastExprWithNameAndAssignment(ctx, expr, targetType, funcName, false, false)
}

func forceAssignmentCastExprWithName(ctx context.Context, expr *Expr, targetType Type, funcName string) (*Expr, error) {
	return forceCastExprWithNameAndAssignment(ctx, expr, targetType, funcName, true, alterCopyBinaryAssignment(ctx, targetType))
}

func forceCastExprWithNameAndAssignment(
	ctx context.Context,
	expr *Expr,
	targetType Type,
	funcName string,
	isAssignment bool,
	forceSameType bool,
) (*Expr, error) {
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
	if t1.Eq(t2) && !forceSameType && !(isAssignment && needsSameTypeAssignmentCast(targetType) &&
		!validatedDecimalLiteralFitsAssignmentTarget(expr, targetType)) {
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

// Keep ordinary in-range VALUES literals on their established typed-constant
// path. Only an adjustment candidate needs its wider source at runtime.
func insertDecimalLiteralNeedsAdjustment(proc *process.Process, numVal *tree.NumVal, colType *types.Type) bool {
	if function.DecimalAssignmentLosesScale(numVal.String(), colType.Scale) {
		return true
	}
	var canInsert bool
	var err error
	switch colType.Oid {
	case types.T_decimal64:
		canInsert, _, err = util.SetInsertValueDecimal64(proc, numVal, colType)
	case types.T_decimal128:
		canInsert, _, err = util.SetInsertValueDecimal128(proc, numVal, colType)
	default:
		return false
	}
	return err != nil || !canInsert
}

// boundDecimalRadixAssignmentSource normalizes only syntax-owned radix
// literals. Binary data and persisted column expressions keep their decoding.
func boundDecimalRadixAssignmentSource(source *Expr, target Type) *Expr {
	if !types.T(target.Id).IsDecimal() || !isBinaryNumericLiteral(source) {
		return nil
	}
	lit := source.GetLit()
	if lit.Isnull || lit.Src != nil {
		return nil
	}
	value, ok := lit.Value.(*plan.Literal_Sval)
	if !ok {
		return nil
	}
	raw := strings.TrimLeft(value.Sval, "\x00")
	if len(raw) > 32 {
		return MakePlan2StringConstExprWithType("1e77")
	}
	var magnitude big.Int
	return MakePlan2StringConstExprWithType(magnitude.SetBytes([]byte(raw)).String())
}

// decimalRadixAssignmentSource serves VALUES before binding their literals.
// Bound the expansion to DECIMAL's range without narrowing to uint64.
func decimalRadixAssignmentSource(ast tree.Expr) *plan.Expr {
	num, ok := unwrapParenExpr(ast).(*tree.NumVal)
	if !ok {
		return nil
	}
	var base, limit int
	switch num.ValType {
	case tree.P_hexnum:
		base, limit = 16, 64
	case tree.P_bit:
		base, limit = 2, 256
	default:
		return nil
	}
	digits := strings.TrimLeft(num.String()[2:], "0")
	if len(digits) > limit {
		return MakePlan2StringConstExprWithType("1e77")
	}
	var magnitude big.Int
	if digits != "" {
		if _, ok = magnitude.SetString(digits, base); !ok {
			return nil
		}
	}
	return MakePlan2StringConstExprWithType(magnitude.String())
}

// Use the same checked conversion to decide whether a fast-path integer
// constant fits. Only overflowing values in an adjusting mode need a cast.
func makeIntegerAssignmentLiteral[T constraints.Integer](
	proc *process.Process, numVal *tree.NumVal, colType *types.Type, isIgnore bool,
	makeConst func(T) *plan.Expr,
) (*plan.Expr, error) {
	canInsert, value, err := util.SetInsertValueNumber[T](proc, numVal, colType)
	if err == nil && canInsert {
		return makeConst(value), nil
	}
	overflow := moerr.IsMoErrCode(err, moerr.ErrOutOfRange) || errors.Is(err, strconv.ErrRange)
	if overflow && (isIgnore || !function.StrictSqlModeForAssignment(proc)) {
		switch numVal.ValType {
		case tree.P_int64, tree.P_uint64, tree.P_hexnum, tree.P_bit:
			return bindIntegerAssignmentLiteral(proc, numVal, colType, isIgnore)
		}
	}
	return nil, err
}

func bindIntegerAssignmentLiteral(
	proc *process.Process, numVal *tree.NumVal, colType *types.Type, isIgnore bool,
) (*plan.Expr, error) {
	binder := NewDefaultBinder(proc.Ctx, nil, nil, plan.Type{}, nil)
	source, err := binder.BindExpr(numVal, 0, true)
	if err != nil {
		return nil, err
	}
	return forceAssignmentCastExprWithProcess(proc.Ctx, source, makePlan2Type(colType), isIgnore, proc)
}

func MakeInsertValueConstExpr(proc *process.Process, numVal *tree.NumVal, colType *types.Type, isIgnore bool) (*plan.Expr, error) {
	return makeInsertValueConstExprWithMode(proc, numVal, colType, isIgnore, function.StrictSqlModeForAssignment(proc))
}

// All literal cells in one VALUES plan use the same SQL mode. The caller
// resolves it once so a large VALUES list does not repeatedly query the session.
func makeInsertValueConstExprWithMode(proc *process.Process, numVal *tree.NumVal, colType *types.Type, isIgnore, strictMode bool) (*plan.Expr, error) {
	if numVal.ValType == tree.P_null || numVal.ValType == tree.P_nulltext {
		return makePlan2NullConstExprWithType(), nil
	}
	decimalTarget := colType.Oid.IsDecimal()
	lenient := decimalTarget && (isIgnore || !strictMode)
	scaleLoss := decimalTarget && !lenient && function.DecimalAssignmentLosesScale(numVal.String(), colType.Scale)
	if decimalTarget {
		if source := decimalRadixAssignmentSource(numVal); source != nil {
			return forceAssignmentCastExprWithProcess(proc.Ctx, source, makePlan2Type(colType), isIgnore, proc)
		}
	}
	if decimalTarget && (lenient || scaleLoss) &&
		(numVal.ValType == tree.P_decimal || numVal.ValType == tree.P_int64 ||
			numVal.ValType == tree.P_uint64 || numVal.ValType == tree.P_float64) &&
		insertDecimalLiteralNeedsAdjustment(proc, numVal, colType) {
		binder := NewDefaultBinder(proc.Ctx, nil, nil, plan.Type{}, nil)
		source, err := binder.BindExpr(numVal, 0, true)
		if err != nil {
			return nil, err
		}
		return forceAssignmentCastExprWithProcess(proc.Ctx, source, makePlan2Type(colType), isIgnore, proc)
	}
	// Do not parse adjustment-eligible string assignments to numeric/temporal columns while
	// building the plan. The runtime assignment cast owns the adjustment and
	// warning so INSERT ... VALUES, INSERT ... SELECT, UPDATE, and prepared
	// executions share one contract and diagnostics are emitted per logical row.
	if numVal.ValType == tree.P_char &&
		useIgnoreConversionAssignmentCast(makePlan2Type(colType)) &&
		(isIgnore || colType.Oid == types.T_date || scaleLoss ||
			(useSqlModeAssignmentCast(makePlan2Type(colType)) && !strictMode)) {
		expr := MakePlan2StringConstExprWithType(numVal.String())
		return forceAssignmentCastExprWithProcess(proc.Ctx, expr, makePlan2Type(colType), isIgnore, proc)
	}
	// Preserve the source before conversion whenever the physical constant
	// would lose fractional information or bypass a logical column bound.
	if colType.Oid.IsInteger() && (colType.IsMediumInt() ||
		numVal.ValType == tree.P_decimal || numVal.ValType == tree.P_float64) {
		return bindIntegerAssignmentLiteral(proc, numVal, colType, isIgnore)
	}
	// typeswitch:partial only float32/64 and vecf32/vecf64 have this literal
	// fast path; low-precision floats and other vectors use generic binding.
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
		return makeIntegerAssignmentLiteral(proc, numVal, colType, isIgnore, MakePlan2Int8ConstExprWithType)
	case types.T_int16:
		return makeIntegerAssignmentLiteral(proc, numVal, colType, isIgnore, MakePlan2Int16ConstExprWithType)
	case types.T_int32:
		return makeIntegerAssignmentLiteral(proc, numVal, colType, isIgnore, MakePlan2Int32ConstExprWithType)
	case types.T_int64:
		return makeIntegerAssignmentLiteral(proc, numVal, colType, isIgnore, MakePlan2Int64ConstExprWithType)
	case types.T_uint8:
		return makeIntegerAssignmentLiteral(proc, numVal, colType, isIgnore, MakePlan2Uint8ConstExprWithType)
	case types.T_uint16:
		return makeIntegerAssignmentLiteral(proc, numVal, colType, isIgnore, MakePlan2Uint16ConstExprWithType)
	case types.T_uint32:
		return makeIntegerAssignmentLiteral(proc, numVal, colType, isIgnore, MakePlan2Uint32ConstExprWithType)
	case types.T_uint64:
		return makeIntegerAssignmentLiteral(proc, numVal, colType, isIgnore, makePlan2Uint64ConstExprWithType)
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
		canInsert, num, err := util.SetInsertValueString(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		expr := MakePlan2StringConstExprWithType(string(num))
		// The plan-time width check in SetInsertValueString no longer rejects
		// over-length text or binary strings (defer to sql_mode). Enforce width
		// at runtime via the assignment cast (cast_assign / lenient for IGNORE).
		return forceAssignmentCastExprWithProcess(proc.Ctx, expr, makePlan2Type(colType), isIgnore, proc)
	case types.T_blob, types.T_text, types.T_datalink, types.T_geometry,
		types.T_array_float32, types.T_array_float64:
		// A BIT literal is the one origin kind in this case whose payload can
		// bypass array parsing: SetInsertValueString's P_bit arm returns
		// DecodeBinaryString bytes directly, while every other arm (bool,
		// numeric, char, hexnum) is routed through the array parser with its
		// fixed/dynamic dimension checks and those carriers are genuinely
		// pre-parsed vector payloads. An array destination must not receive the
		// raw bits as a fast-path constant: downstream re-emit as an
		// array-domain constant reaches the float decoder with an unaligned
		// payload (panic, skipping assignment validation) or, when aligned,
		// silently decodes unvalidated bits as element floats. Return no
		// fast-path expression so the row falls to the generic binder and its
		// assignment cast keeps the checked string-to-array conversion.
		if colType.Oid.IsArray() && numVal.ValType == tree.P_bit {
			return nil, nil
		}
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
		// Keep syntactically valid TIME literals outside MatrixOne's internal
		// representation as text until the assignment cast executes. Parsing
		// them here would turn a column-range violation into an unrelated
		// invalid-input error before the statement's strict/IGNORE policy and
		// warning sink are available.
		if numVal.ValType == tree.P_char {
			expr := MakePlan2StringConstExprWithType(numVal.String())
			return forceAssignmentCastExprWithProcess(proc.Ctx, expr, makePlan2Type(colType), isIgnore, proc)
		}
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
		if numVal.ValType == tree.P_char {
			expr := MakePlan2StringConstExprWithType(numVal.String())
			return forceAssignmentCastExprWithProcess(proc.Ctx, expr, makePlan2Type(colType), isIgnore, proc)
		}
		canInsert, isnull, num, err := util.SetInsertValueDateTime(proc, numVal, colType)
		if err != nil || !canInsert {
			return nil, err
		}
		if isnull {
			return makePlan2NullConstExprWithType(), nil
		}
		return MakePlan2DateTimeConstExprWithType(int64(num)), err
	case types.T_timestamp:
		if numVal.ValType == tree.P_char {
			expr := MakePlan2StringConstExprWithType(numVal.String())
			return forceAssignmentCastExprWithProcess(proc.Ctx, expr, makePlan2Type(colType), isIgnore, proc)
		}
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
	OnDuplicateUpdate tree.UpdateExprs,
	rowAlias *tree.AliasClause,
) ([]string, error) {
	var err error
	effectiveColumns := append([]string(nil), updateColumns...)

	proc := builder.compCtx.GetProcess()
	strictMode := function.StrictSqlModeForAssignment(proc)
	lastTag := builder.genNewBindTag()
	colCount := len(updateColumns)
	rowsetData := &plan.RowsetData{
		Cols: make([]*plan.ColData, colCount),
	}
	hasLocalDefaultRefs := false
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
		targetTyp := &plan.Expr{
			Typ: col.Typ,
			Expr: &plan.Expr_T{
				T: &plan.TargetType{},
			},
		}
		var defExpr *Expr
		if isAllDefault {
			defExpr, err := getDefaultExprForAssignment(builder.GetContext(), col, tableDef.DbName, builder.compCtx.GetProcess(), builder.isInsertIgnore)
			if err != nil {
				return nil, err
			}
			defExpr, err = builder.forceCastExpr2(defExpr, colTyp, targetTyp, builder.isInsertIgnore, col.Name)
			if err != nil {
				return nil, err
			}
			hasLocalDefaultRefs = hasLocalDefaultRefs || exprHasLocalColumnRef(defExpr)
			rowsetData.Cols[i].Data = make([]*plan.RowsetExpr, len(slt.Rows))
			for j := range slt.Rows {
				rowsetData.Cols[i].Data[j] = &plan.RowsetExpr{
					Expr: defExpr,
				}
			}
		} else {
			sourceType := col.Typ
			// Attributed decimals join integers on the target-free route: raw
			// string sources keep their text so unsigned-domain admission
			// applies the string prefix grammar (including IGNORE
			// retained-prefix truncation) instead of a context-typed early
			// conversion.
			if types.T(col.Typ.Id).IsInteger() || isAttributedDecimalPlanType(col.Typ) {
				sourceType = plan.Type{}
			}
			binder := NewDefaultBinder(builder.GetContext(), nil, nil, sourceType, nil)
			binder.builder = builder
			for _, r := range slt.Rows {
				// Keep legacy implicit TIMESTAMP NULL semantics consistent with
				// the main INSERT value-scan path. This must run before the
				// literal fast path, which otherwise materializes a NULL value.
				if isNullAstExpr(r[i]) {
					defExpr, err = buildLegacyTimestampNullAssignment(builder.compCtx, col)
					if err != nil {
						return nil, err
					}
					if defExpr != nil {
						hasLocalDefaultRefs = hasLocalDefaultRefs || exprHasLocalColumnRef(defExpr)
						rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{Expr: defExpr})
						continue
					}
				}
				if nv, ok := r[i].(*tree.NumVal); ok && builder.isInsertIgnore {
					expr, handled, err := makeInsertIgnoreMySQLSpecialTypeConstExpr(builder.GetContext(), nv, col.Typ)
					if err != nil {
						return nil, err
					}
					if handled {
						hasLocalDefaultRefs = hasLocalDefaultRefs || exprHasLocalColumnRef(expr)
						rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{Expr: expr})
						continue
					}
				}
				if isAttributedDecimalPlanType(col.Typ) {
					if source := decimalRadixAssignmentSource(r[i]); source != nil {
						expr, err := builder.forceCastExpr2(source, colTyp, targetTyp, builder.isInsertIgnore, col.Name)
						if err != nil {
							return nil, err
						}
						rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{Expr: expr})
						continue
					}
				}
				// An attributed decimal literal must bind in its natural type
				// and pass through unsigned-domain admission; the const fast
				// path materializes the target type directly and would bypass
				// the admission composition.
				literal := r[i]
				if colTyp.Oid.IsDecimal() || colTyp.Oid.IsInteger() {
					literal = unwrapParenExpr(literal)
				}
				if nv, ok := literal.(*tree.NumVal); ok && !isEnumOrSetPlanType(&col.Typ) && !isTypedArrayPlanType(&col.Typ) && !isAttributedDecimalPlanType(col.Typ) {
					expr, err := makeInsertValueConstExprWithMode(proc, nv, &colTyp, builder.isInsertIgnore, strictMode)
					if err != nil {
						return nil, err
					}
					if expr != nil {
						hasLocalDefaultRefs = hasLocalDefaultRefs || exprHasLocalColumnRef(expr)
						rowsetData.Cols[i].Data = append(rowsetData.Cols[i].Data, &plan.RowsetExpr{
							Expr: expr,
						})
						continue
					}
				}

				if _, ok := r[i].(*tree.DefaultVal); ok {
					defExpr, err = getDefaultExprForAssignment(builder.GetContext(), col, tableDef.DbName, builder.compCtx.GetProcess(), builder.isInsertIgnore)
					if err != nil {
						return nil, err
					}
				} else {
					defExpr, err = binder.BindExpr(r[i], 0, true)
					if err != nil {
						return nil, err
					}
					if isEnumPlanType(&col.Typ) {
						defExpr, err = funcCastForEnumType(builder.GetContext(), defExpr, col.Typ)
						if err != nil {
							return nil, err
						}
					} else if isSetPlanType(&col.Typ) {
						defExpr, err = funcCastForSetType(builder.GetContext(), defExpr, col.Typ)
						if err != nil {
							return nil, err
						}
					} else if isGeometryPlanType(&col.Typ) {
						defExpr, err = funcCastForGeometryType(builder.GetContext(), defExpr, col.Typ)
						if err != nil {
							return nil, err
						}
					}
				}
				defExpr, err = builder.forceCastExpr2(defExpr, colTyp, targetTyp, builder.isInsertIgnore, col.Name)
				if err != nil {
					return nil, err
				}
				hasLocalDefaultRefs = hasLocalDefaultRefs || exprHasLocalColumnRef(defExpr)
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
	if hasLocalDefaultRefs {
		effectiveColumns, err = valueScanColumnsWithDefaultDependencies(
			builder.GetContext(), tableDef, effectiveColumns, rowsetData,
		)
		if err != nil {
			return nil, err
		}
		for i := colCount; i < len(effectiveColumns); i++ {
			colName := effectiveColumns[i]
			colIdx, ok := tableDef.Name2ColIndex[colName]
			if !ok {
				for j, candidate := range tableDef.Cols {
					if candidate != nil && strings.EqualFold(candidate.Name, colName) {
						colIdx = int32(j)
						ok = true
						break
					}
				}
			}
			if !ok || colIdx < 0 || int(colIdx) >= len(tableDef.Cols) || tableDef.Cols[colIdx] == nil {
				return nil, moerr.NewInvalidInputf(builder.GetContext(),
					"insert column '%s' does not exist", colName)
			}
			col := tableDef.Cols[colIdx]
			colTyp := makeTypeByPlan2Type(col.Typ)
			targetTyp := &plan.Expr{Typ: col.Typ, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
			defExpr, err := getDefaultExprForAssignment(builder.GetContext(), col, tableDef.DbName, builder.compCtx.GetProcess(), builder.isInsertIgnore)
			if err != nil {
				return nil, err
			}
			defExpr, err = builder.forceCastExpr2(defExpr, colTyp, targetTyp, builder.isInsertIgnore, col.Name)
			if err != nil {
				return nil, err
			}
			data := make([]*plan.RowsetExpr, len(slt.Rows))
			for row := range data {
				data[row] = &plan.RowsetExpr{Expr: defExpr}
			}
			rowsetData.Cols = append(rowsetData.Cols, &plan.ColData{Data: data})
			valueScanTableDef.Cols = append(valueScanTableDef.Cols, &plan.ColDef{
				ColId: 0,
				Name:  fmt.Sprintf("column_%d", len(valueScanTableDef.Cols)),
				Typ:   col.Typ,
			})
			projectList = append(projectList, &plan.Expr{
				Typ: col.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: lastTag,
					ColPos: int32(len(projectList)),
				}},
			})
		}
		if err := expandDefaultExprsInValueScan(
			builder.GetContext(), tableDef, effectiveColumns, rowsetData,
		); err != nil {
			return nil, err
		}
	}

	onUpdateExprs := make([]*plan.Expr, 0)
	if builder.isPrepareStatement && len(OnDuplicateUpdate) > 0 {
		// The no-key fallback does not execute the ODKU action, but its complete
		// expression still has to be bound so every parameter marker is retained.
		// The fallback value scan has no FROM binding for target-table references;
		// the row-alias path therefore records parameter offsets directly, while
		// the legacy path uses the ODKU binder for expressions it does bind.
		var odkuBinder *OndupUpdateBinder
		if rowAlias == nil {
			odkuBinder = NewOndupUpdateBinder(
				builder.GetContext(), builder, bindCtx, 0, 0, tableDef,
				tableDef.DbName, tableDef.Name, builder.compCtx.GetLowerCaseTableNames(),
			)
		}
		textTyp := types.T_text.ToType()
		paramExprType := makePlan2Type(&textTyp)
		for _, update := range OnDuplicateUpdate {
			if update == nil || len(update.Names) == 0 || update.Names[0] == nil || update.Expr == nil || !checkExprHasParamExpr([]tree.Expr{update.Expr}) {
				continue
			}
			if rowAlias != nil {
				if _, ok := colToIdx[update.Names[0].ColName()]; !ok {
					return nil, moerr.NewBadFieldErrorf(builder.GetContext(),
						"invalid input: column '%s' does not exist", update.Names[0].ColNameOrigin())
				}
				for _, offset := range collectParamExprOffsets(update.Expr) {
					onUpdateExprs = append(onUpdateExprs, &plan.Expr{
						Typ:  paramExprType,
						Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: int32(offset)}},
					})
				}
				continue
			}
			col := tableDef.Cols[colToIdx[update.Names[0].ColName()]]
			// The update action is intentionally discarded by the no-key
			// fallback, but every marker in its RHS still belongs to the
			// prepared statement. Bind the complete expression so a binary
			// expression contributes parameters from both operands, in lexical
			// order, rather than retaining only the right operand.
			updateExpr, err := odkuBinder.BindAssignmentExpr(update.Expr, col.Typ)
			if err != nil {
				return nil, err
			}
			onUpdateExprs = append(onUpdateExprs, updateExpr)
		}
	}
	rowsetData.RowCount = int32(len(slt.Rows))
	nodeId, _ := uuid.NewV7()
	scanNode := &plan.Node{
		NodeType:      plan.Node_VALUE_SCAN,
		RowsetData:    rowsetData,
		TableDef:      valueScanTableDef,
		BindingTags:   []int32{lastTag},
		Uuid:          nodeId[:],
		OnUpdateExprs: onUpdateExprs,
	}

	info.rootId = builder.appendNode(scanNode, bindCtx)
	if err = builder.addBinding(info.rootId, tree.AliasClause{Alias: "_valuescan"}, bindCtx, ""); err != nil {
		return nil, err
	}

	lastTag = builder.genNewBindTag()
	info.rootId = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projectList,
		Children:    []int32{info.rootId},
		BindingTags: []int32{lastTag},
	}, bindCtx)
	return effectiveColumns, nil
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
	isUpdate bool,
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
				// the typed assert reports ErrFKNoReferencedRow2 for both
				// insert and update so the client receives MySQL errno 1452
				// (ER_NO_REFERENCED_ROW_2) instead of an internal error
				assertArgs := []*Expr{nullCheckExpr, errExpr,
					makePlan2StringConstExprWithType(foreignKeyNoReferencedRowAssert)}
				filterExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "assert", assertArgs)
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

	// need more comments here to explain checkCondition, for example, why updatePkCol is needed
	// we should not checkInsertPkDup any more, insert into t values (1) checkInsertPkDup is false, however it may still conflict with pk already exists
	if pkPos, pkTyp := getPkPos(tableDef, true); pkPos != -1 {
		needCheck := !builder.qry.LoadTag || builder.checkLoadPrimaryKey
		// The legacy LOAD fallback must check both input and snapshot keys,
		// including when CNPrimaryCheck selects a different path for other DML.
		useFuzzyFilter := config.CNPrimaryCheck.Load() || builder.checkLoadPrimaryKey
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
			pkColExpr, err = bindPrimaryKeyIdentityExpr(builder, pkColExpr, pkTyp)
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
				condExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{pkColExpr, rightExpr})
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
	// FLOAT/DOUBLE primary-key identity is bit-preserving. Feed serial()
	// encodings to duplicate-check paths so NaN payloads and signed zero are
	// neither collapsed nor matched inconsistently by scalar-key hash joins.
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", []*Expr{expr})
}
