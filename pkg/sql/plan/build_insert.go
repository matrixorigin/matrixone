// Copyright 2021 - 2022 Matrix Origin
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
	"context"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	icebergapi "github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func buildInsert(stmt *tree.Insert, ctx CompilerContext, isReplace bool, isPrepareStmt bool) (p *Plan, err error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildInsertHistogram.Observe(time.Since(start).Seconds())
	}()
	if isReplace {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "Not support replace statement")
	}

	tbl := stmt.Table.(*tree.TableName)
	dbName := string(tbl.SchemaName)
	tblName := string(tbl.ObjectName)
	if len(dbName) == 0 {
		dbName = ctx.DefaultDatabase()
	}
	_, t, err := resolveIndexMaintenanceSource(ctx, tbl, dbName, tblName, nil, nil)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return nil, moerr.NewNoSuchTable(ctx.GetContext(), dbName, tblName)
	}
	if IsMaterializedViewStateTableDef(t) && !mvdefinition.CanWrite(ctx.GetContext(), t) {
		return nil, moerr.NewUnsupportedDML(ctx.GetContext(), "insert into materialized view internal state")
	}
	qualifierDB := string(stmt.TargetDatabaseName)
	if qualifierDB == "" {
		qualifierDB = dbName
	}
	qualifierTable := string(stmt.TargetTableName)
	if qualifierTable == "" {
		qualifierTable = tblName
	}
	if err = validateInsertColumnQualifiers(
		ctx.GetContext(), stmt.ColumnNames, qualifierDB, qualifierTable, ctx.GetLowerCaseTableNames(),
	); err != nil {
		return nil, err
	}
	if t.TableType == catalog.SystemSourceRel {
		return nil, moerr.NewNYIf(ctx.GetContext(), "insert stream %s", tblName)
	}
	if IsPropertyGraph(t) {
		return nil, propertyGraphNotTable(ctx.GetContext(), t.DbName, tblName)
	}

	tblInfo, err := getDmlTableInfo(ctx, tree.TableExprs{stmt.Table}, nil, nil, "insert")
	if err != nil {
		return nil, err
	}
	rewriteInfo := &dmlSelectInfo{
		typ:     "insert",
		rootId:  -1,
		tblInfo: tblInfo,
	}
	if len(tblInfo.tableDefs) != 1 {
		return nil, moerr.NewInvalidInput(ctx.GetContext(), "INSERT requires one physical target table")
	}
	tableDef := tblInfo.tableDefs[0]
	if (IsMaterializedViewTableDef(tableDef) || IsMaterializedViewStateTableDef(tableDef)) && !mvdefinition.CanWrite(ctx.GetContext(), tableDef) {
		return nil, moerr.NewUnsupportedDML(ctx.GetContext(), "insert into materialized view")
	}
	// clusterTable, err := getAccountInfoOfClusterTable(ctx, stmt.Accounts, tableDef, tblInfo.isClusterTable[0])
	// if err != nil {
	// 	return nil, err
	// }
	// if len(stmt.OnDuplicateUpdate) > 0 && clusterTable.IsClusterTable {
	// 	return nil, moerr.NewNotSupported(ctx.GetContext(), "INSERT ... ON DUPLICATE KEY UPDATE ... for cluster table")
	// }
	if err = rejectLegacyCRC32GeneratedFallback(ctx.GetContext(), tableDef); err != nil {
		return nil, err
	}

	builder := NewQueryBuilder(plan.Query_SELECT, ctx, isPrepareStmt, false)
	builder.zeroScalarPolicy = zeroScalarRetainOnly
	// INSERT IGNORE is a statement-level conversion policy and may coexist with
	// an executable ODKU assignment list.
	builder.isInsertIgnore = stmt.IsIgnore()
	// This fallback is itself an INSERT write: the statement's write
	// conversion policy must apply before any value or ODKU assignment
	// expression binds (the no-unique-key ODKU route rides the same owner),
	// so a radix literal keeps the established loose clip-with-warning and
	// strict typed rejection instead of the scalar query semantics. The
	// ignore provenance above stays the route's own statement-level policy.
	builder.isBindingDMLWrite = true
	if stmt.IsRestore {
		builder.isRestore = true
		if stmt.IsRestoreByTs {
			builder.isRestoreByTs = true
		}
		oldSnapshot := builder.compCtx.GetSnapshot()
		builder.compCtx.SetSnapshot(&Snapshot{
			Tenant: &plan.SnapshotTenant{
				TenantName: "xxx",
				TenantID:   stmt.FromDataTenantID,
			},
		})
		defer func() {
			builder.compCtx.SetSnapshot(oldSnapshot)
		}()
	}

	bindCtx := NewBindContext(builder, nil)

	if err = builder.prepareInsertSourceScope(stmt, bindCtx); err != nil {
		return nil, err
	}

	if tableDef.TableType == catalog.SystemExternalRel {
		// External targets reach this planner before the modern planner binds the alias.
		if _, err := builder.bindInsertRowAlias(stmt, tableDef, qualifierDB, qualifierTable); err != nil {
			return nil, err
		}
	}

	ifExistAutoPkCol, insertWithoutUniqueKeyMap, ifInsertFromUniqueColMap, err := initInsertStmt(builder, bindCtx, stmt, rewriteInfo)
	if err != nil {
		return nil, err
	}
	isIcebergMapping := false
	if tableDef.TableType == catalog.SystemExternalRel {
		isIceberg, err := IsIcebergTableDef(ctx.GetContext(), tableDef)
		if err != nil {
			return nil, err
		}
		if isIceberg {
			isIcebergMapping = true
		} else if _, ok := GetWriteFilePattern(getExternParamFromTableDef(tableDef)); !ok {
			return nil, moerr.NewNotSupportedf(ctx.GetContext(), "insert into read-only external table %s", tblName)
		}
		if len(stmt.GetOnDuplicateUpdate()) > 0 {
			if isIcebergMapping {
				return nil, moerr.NewNotSupported(ctx.GetContext(), "ON DUPLICATE KEY UPDATE on Iceberg table mapping")
			}
			return nil, moerr.NewNotSupported(ctx.GetContext(), "ON DUPLICATE KEY UPDATE on external table")
		}
		if stmt.Overwrite && !isIcebergMapping {
			return nil, moerr.NewNotSupported(ctx.GetContext(), "INSERT OVERWRITE on non-Iceberg external table")
		}
	} else if stmt.Overwrite {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "INSERT OVERWRITE currently supports Iceberg table mappings")
	}
	if stmt.Overwrite && len(stmt.PartitionNames) > 0 {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "Iceberg INSERT OVERWRITE PARTITION name syntax cannot express an Iceberg partition tuple")
	}
	if len(stmt.PartitionValues) > 0 && (!stmt.Overwrite || !isIcebergMapping) {
		return nil, moerr.NewNotSupported(ctx.GetContext(), "INSERT PARTITION value syntax currently supports Iceberg INSERT OVERWRITE only")
	}

	replaceStmt := getRewriteToReplaceStmt(tableDef, stmt, rewriteInfo, isPrepareStmt)
	if replaceStmt != nil {
		return bindAndOptimizeReplaceQuery(ctx, replaceStmt, isPrepareStmt, false)
	}
	lastNodeId := rewriteInfo.rootId
	sourceStep := builder.appendStep(lastNodeId)
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}
	if query.Correlation == nil {
		// CTE finalization may have compacted producer steps during createQuery.
		sourceStep = query.MainOutputStep()
		builder.qry.Steps = append(builder.qry.Steps[:sourceStep], builder.qry.Steps[sourceStep+1:]...)
	}

	objRef := tblInfo.objRef[0]
	if len(rewriteInfo.onDuplicateIdx) > 0 {
		// ON DUPLICATE KEY UPDATE is fully handled by the modern insert path
		// and must never reach the legacy builder.
		return nil, moerr.NewInternalError(ctx.GetContext(), "ON DUPLICATE KEY UPDATE should be handled by the modern insert path")
	}
	if tableDef.TableType == catalog.SystemExternalRel {
		if isIcebergMapping {
			extraOptions := ""
			if stmt.Overwrite {
				extraOptions, err = icebergOverwritePlanExtraOptions(ctx.GetContext(), stmt)
				if err != nil {
					return nil, err
				}
			}
			if err = appendIcebergInsertPlan(builder, bindCtx, objRef, tableDef, rewriteInfo.rootId, extraOptions); err != nil {
				return nil, err
			}
		} else {
			// Writable external table: minimal plan, no preinsert/lock/pk-dedup/index.
			if err = appendExternalInsertPlan(builder, bindCtx, objRef, tableDef, rewriteInfo.rootId); err != nil {
				return nil, err
			}
		}
		query.StmtType = plan.Query_INSERT
	} else {
		err = buildInsertPlans(ctx, builder, bindCtx, stmt, objRef, tableDef, rewriteInfo.rootId, ifExistAutoPkCol, insertWithoutUniqueKeyMap, ifInsertFromUniqueColMap, false)
		if err != nil {
			return nil, err
		}
		query.StmtType = plan.Query_INSERT
	}
	if len(tableDef.Fkeys) > 0 {
		// Legacy INSERT plans depend on foreign_key_checks too. In particular,
		// no-real-key ODKU falls back here before the modern builder can mark the
		// query, so keep every FK child plan sensitive in either session state.
		query.HasForeignKeyAction = true
	}
	sqls, err := genSqlsForCheckFKSelfRefer(ctx.GetContext(),
		dbName, tableDef.Name, tableDef.Cols, tableDef.Fkeys)
	if err != nil {
		return nil, err
	}
	query.DetectSqls = sqls
	builder.replaceLegacyDMLSourceStep(sourceStep)
	reduceSinkSinkScanNodes(query)
	builder.tempOptimizeForDML()
	applyLockTableFallback(builder)
	if err = builder.refreshCorrelationBindings(); err != nil {
		return nil, err
	}
	if err = query.ValidateCorrelation(); err != nil {
		return nil, err
	}

	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

func icebergOverwritePlanExtraOptions(ctx context.Context, stmt *tree.Insert) (string, error) {
	if stmt == nil || len(stmt.PartitionValues) == 0 {
		return icebergapi.DMLOverwritePlanExtraOptions, nil
	}
	partition, err := icebergStaticPartitionTuple(ctx, stmt.PartitionValues)
	if err != nil {
		return "", err
	}
	return icebergapi.EncodeDMLOverwritePartitionPlanExtraOptions(partition)
}

func icebergStaticPartitionTuple(ctx context.Context, values tree.PartitionValues) (map[string]any, error) {
	partition := make(map[string]any, len(values))
	for _, value := range values {
		name := strings.TrimSpace(string(value.Name))
		if name == "" {
			return nil, moerr.NewInvalidInput(ctx, "Iceberg INSERT OVERWRITE PARTITION requires a non-empty partition field name")
		}
		key := strings.ToLower(name)
		if _, found := partition[key]; found {
			return nil, moerr.NewInvalidInputf(ctx, "duplicate Iceberg INSERT OVERWRITE PARTITION field: %s", name)
		}
		literal, err := icebergStaticPartitionValue(ctx, value.Expr)
		if err != nil {
			return nil, err
		}
		partition[key] = literal
	}
	return partition, nil
}

func icebergStaticPartitionValue(ctx context.Context, expr tree.Expr) (any, error) {
	switch v := expr.(type) {
	case nil:
		return nil, moerr.NewInvalidInput(ctx, "Iceberg INSERT OVERWRITE PARTITION requires a literal value")
	case *tree.NumVal:
		switch v.ValType {
		case tree.P_null:
			return nil, nil
		case tree.P_bool:
			return v.Bool(), nil
		case tree.P_int64:
			i, _ := v.Int64()
			return i, nil
		case tree.P_uint64:
			u, _ := v.Uint64()
			return u, nil
		case tree.P_float64:
			f, _ := v.Float64()
			return f, nil
		default:
			return v.String(), nil
		}
	case *tree.StrVal:
		return v.String(), nil
	case tree.Datum:
		if v == tree.DNull {
			return nil, nil
		}
	}
	return nil, moerr.NewNotSupported(ctx, "Iceberg INSERT OVERWRITE PARTITION requires static literal values")
}

// appendIcebergInsertPlan appends the dedicated append-write intent for an
// Iceberg persistent mapping. The TableDef carries the Iceberg envelope in
// Createsql; compile detects that envelope and dispatches to icebergwrite
// instead of the writable-external ToExternal path.
func appendIcebergInsertPlan(builder *QueryBuilder, bindCtx *BindContext, objRef *ObjectRef, tableDef *TableDef, lastNodeId int32, extraOptions string) error {
	return appendExternalInsertPlanWithExtraOptions(builder, bindCtx, objRef, tableDef, lastNodeId, extraOptions)
}

// getExternParamFromTableDef deserializes the external-table ExternParam stored
// in the catalog (TableDef.Createsql) for an external table. Returns an empty
// param if there is nothing to parse.
func getExternParamFromTableDef(tableDef *TableDef) *tree.ExternParam {
	param := &tree.ExternParam{}
	if tableDef == nil {
		return param
	}
	_ = json.Unmarshal([]byte(tableDef.Createsql), param)
	return param
}

// appendExternalInsertPlan appends a minimal INSERT node for a writable external
// table. The source (lastNodeId) has already been bound, cast to the table
// column types and projected by initInsertStmt, so we only attach the INSERT.
func appendExternalInsertPlan(builder *QueryBuilder, bindCtx *BindContext, objRef *ObjectRef, tableDef *TableDef, lastNodeId int32) error {
	return appendExternalInsertPlanWithExtraOptions(builder, bindCtx, objRef, tableDef, lastNodeId, "")
}

func appendExternalInsertPlanWithExtraOptions(builder *QueryBuilder, bindCtx *BindContext, objRef *ObjectRef, tableDef *TableDef, lastNodeId int32, extraOptions string) error {
	insertProjection := getProjectionByLastNode(builder, lastNodeId)
	if len(insertProjection) > len(tableDef.Cols) {
		insertProjection = insertProjection[:len(tableDef.Cols)]
	}
	insertNode := &Node{
		NodeType: plan.Node_INSERT,
		Children: []int32{lastNodeId},
		ObjRef:   objRef,
		TableDef: tableDef,
		InsertCtx: &plan.InsertCtx{
			Ref:             objRef,
			AddAffectedRows: true,
			TableDef:        tableDef,
		},
		ProjectList:  insertProjection,
		ExtraOptions: extraOptions,
	}
	lastNodeId = builder.appendNode(insertNode, bindCtx)
	builder.appendStep(lastNodeId)
	return nil
}

// ------------------- pk filter relatived -------------------

// isAuthorizedMaterializedViewHiddenColumn admits explicit internal state
// columns only for the matching MV identity. Row IDs remain storage-owned.
func isAuthorizedMaterializedViewHiddenColumn(ctx context.Context, tableDef *TableDef, col *ColDef) bool {
	return col != nil && col.Name != catalog.Row_ID &&
		(IsMaterializedViewTableDef(tableDef) || IsMaterializedViewStateTableDef(tableDef)) &&
		mvdefinition.CanWrite(ctx, tableDef)
}

// getInsertColsFromStmt retrieves the list of column names to be inserted into a table
// based on the given INSERT statement and table definition.
// The legacy planner supplies a filtered schema; its implicit list omits the
// fake primary key retained for automatic generation.
// If the INSERT statement specifies the columns, it validates the column names against the table definition
// and returns an error if any of the column names are invalid.
// The function returns the list of insert columns and an error, if any.
func getInsertColsFromStmt(ctx context.Context, stmt *tree.Insert, tableDef *TableDef) ([]string, error) {
	var insertColsName []string
	colToIdx := make(map[string]int32)
	for i, col := range tableDef.Cols {
		colToIdx[col.Name] = int32(i)
	}
	tableDef.Name2ColIndex = colToIdx
	if stmt.Columns == nil {
		for _, col := range tableDef.Cols {
			if col.Name != catalog.FakePrimaryKeyColName {
				insertColsName = append(insertColsName, col.Name)
			}
		}
	} else {
		for _, column := range stmt.Columns {
			colName := strings.ToLower(string(column))
			idx, ok := colToIdx[colName]
			if !ok || (tableDef.Cols[idx].Hidden &&
				!isAuthorizedMaterializedViewHiddenColumn(ctx, tableDef, tableDef.Cols[idx]) &&
				!isAlterCopyFakePrimaryKey(ctx, tableDef, tableDef.Cols[idx])) {
				return nil, moerr.NewBadFieldError(ctx, colName, tableDef.Name)
			}
			insertColsName = append(insertColsName, colName)
		}
	}
	return insertColsName, nil
}

func validateInsertColumnQualifiers(
	ctx context.Context,
	columnNames []*tree.UnresolvedName,
	dbName string,
	tableName string,
	lowerCaseTableNames int64,
) error {
	dbName = tree.NewCStr(dbName, lowerCaseTableNames).Compare()
	tableName = tree.NewCStr(tableName, lowerCaseTableNames).Compare()
	for _, columnName := range columnNames {
		if columnName == nil {
			continue
		}
		if qualifier := columnName.TblName(); qualifier != "" && qualifier != tableName {
			return moerr.NewBadFieldError(ctx, qualifiedInsertColumnName(columnName), "field list")
		}
		if qualifier := columnName.DbName(); qualifier != "" && qualifier != dbName {
			return moerr.NewBadFieldError(ctx, qualifiedInsertColumnName(columnName), "field list")
		}
	}
	return nil
}

func qualifiedInsertColumnName(columnName *tree.UnresolvedName) string {
	switch columnName.NumParts {
	case 3:
		return columnName.DbNameOrigin() + "." + columnName.TblNameOrigin() + "." + columnName.ColNameOrigin()
	case 2:
		return columnName.TblNameOrigin() + "." + columnName.ColNameOrigin()
	default:
		return columnName.ColNameOrigin()
	}
}

// canUsePkFilter checks if the primary key filter can be used for the given insert statement.
// It returns true if the primary key filter can be used, otherwise it returns false.
// The primary key filter can be used if the following conditions are met:
// NOTE : For hidden tables created by UNIQUE INDEX, the situation is more subtle.
//  0. CNPrimaryCheck is true.
//  1. The insert statement is INSERT VALUES type
//  2. table contains primary key
//  3. for auto-incr primary key, must contain corresponding columns, and values must not contain nil.
//  4. performance constraints: (maybe outdated)
//     4.1 for single priamry key and the type of pk is number type, the number of rows being inserted is less than or equal to 20_000
//     4.2 otherwise : the number of rows being inserted is less than or equal to defaultmaxRowThenUnusePkFilterExpr
//
// NOTE : For hidden tables created by UNIQUE INDEX, the situation is more subtle.
//  5. for hidden table created by unique index, need to contain the inserted data column
//     for 3 and 5, after valuescan refactor, insert batch is construct in compile , so we can't get batch  here, return false directly
//
// Otherwise, the primary key filter cannot be used.
func canUsePkFilter(builder *QueryBuilder, ctx CompilerContext, stmt *tree.Insert, tableDef *TableDef, insertColsName []string, uniqueIndexDef *IndexDef) bool {
	var isCompound bool
	var used4UniqueIndex bool // mark if this pkfilter is used for hidden table created by unique index

	if uniqueIndexDef != nil {
		if !uniqueIndexDef.Unique {
			panic("should never happen")
		}
		used4UniqueIndex = true
	}

	if used4UniqueIndex {
		isCompound = len(uniqueIndexDef.Parts) > 1
	} else {
		isCompound = len(tableDef.Pkey.Names) > 1
	}

	if !config.CNPrimaryCheck.Load() {
		return false // break condition 0
	}

	if builder.qry.Nodes[0].NodeType != plan.Node_VALUE_SCAN {
		return false // break condition 1
	}

	// hack, should be removed soon
	if builder.qry.Nodes[0].NodeType == plan.Node_VALUE_SCAN && builder.qry.Nodes[1].NodeType == plan.Node_FUNCTION_SCAN {
		return false // break condition 1
	}

	if used4UniqueIndex {
		return false
	} else {
		// check for auto increment primary key
		pkPos, pkTyp := getPkPos(tableDef, true)
		if pkPos == -1 {
			if tableDef.Pkey.PkeyColName != catalog.CPrimaryKeyColName {
				return false // break condition 2
			}

			pkNameMap := make(map[string]int)
			for pkIdx, pkName := range tableDef.Pkey.Names {
				pkNameMap[pkName] = pkIdx
			}

			autoIncIdx := -1
			for _, col := range tableDef.Cols {
				if _, ok := pkNameMap[col.Name]; ok {
					if col.Typ.AutoIncr {
						foundInStmt := false
						for i, name := range insertColsName {
							if name == col.Name {
								foundInStmt = true
								autoIncIdx = i
								break
							}
						}
						if !foundInStmt {
							// one of pk cols is auto incr col and this col was not in values, break condition 3
							return false
						}
					}
				}
			}

			if autoIncIdx != -1 {
				return false
			}
		} else if pkTyp.AutoIncr { // single auto incr primary key
			return false
		}
	}

	switch slt := stmt.Rows.Select.(type) {
	case *tree.ValuesClause:
		if !isCompound {

			var toCheckColName string
			if !used4UniqueIndex {
				toCheckColName = tableDef.Pkey.PkeyColName
			} else {
				toCheckColName = uniqueIndexDef.Parts[0]
			}

			for i, col := range tableDef.Cols {
				if col.Name == toCheckColName {
					typ := tableDef.Cols[i].Typ
					switch typ.Id {
					case int32(types.T_int8), int32(types.T_int16), int32(types.T_int32), int32(types.T_int64), int32(types.T_int128):
						if len(slt.Rows) > 20_000 {
							return false // break condition 4.1
						}
					case int32(types.T_uint8), int32(types.T_uint16), int32(types.T_uint32), int32(types.T_uint64), int32(types.T_uint128), int32(types.T_bit):
						if len(slt.Rows) > 20_000 {
							return false // break condition 4.1
						}
					default:
						if len(slt.Rows) > defaultmaxRowThenUnusePkFilterExpr {
							return false // break condition 4.2
						}
					}
				}
			}
		} else {
			if len(slt.Rows) > defaultmaxRowThenUnusePkFilterExpr {
				return false // break condition 4.2
			}
		}
	default:
		// TODO(jensenojs):need to support more type, such as load or update ?
		return false
	}

	return true
}

type orderAndIdx struct {
	order int // pkOrder is the order(ignore non-pk cols) in tableDef.Pkey.Names
	index int // pkIndex is the index of the primary key columns in tableDef.Cols
}

type locationMap struct {
	m        map[string]orderAndIdx
	isUnique bool
}

// need to check if the primary key filter can be used before calling this function.
// also need to consider both origin table and hidden table for unique key
func newLocationMap(tableDef *TableDef, uniqueIndexDef *IndexDef) *locationMap {
	if uniqueIndexDef != nil && !uniqueIndexDef.Unique {
		panic("uniqueIndexDef.Unique must be true")
	}

	m := make(map[string]orderAndIdx)
	name2Order := make(map[string]int)
	name2Indx := make(map[string]int)

	if uniqueIndexDef != nil {
		for o, n := range uniqueIndexDef.Parts {
			name2Order[n] = o
		}
	} else {
		for o, n := range tableDef.Pkey.Names {
			name2Order[n] = o
		}
	}

	for i, col := range tableDef.Cols {
		if _, ok := name2Order[col.Name]; ok {
			name2Indx[col.Name] = i
		}
	}
	for name := range name2Indx {
		m[name] = orderAndIdx{name2Order[name], name2Indx[name]}
	}
	return &locationMap{
		m:        m,
		isUnique: uniqueIndexDef != nil,
	}
}

func getPkValueExpr(builder *QueryBuilder, ctx CompilerContext, tableDef *TableDef, lmap *locationMap, insertColsNameFromStmt []string) (pkFilterExprs []*Expr, err error) {
	var pkLocationInfo orderAndIdx
	var ok bool
	var col *ColDef
	proc := ctx.GetProcess()
	node := builder.qry.Nodes[0]
	isCompound := len(lmap.m) > 1
	forUniqueHiddenTable := lmap.isUnique

	// insert pk col with default value, skip build pk filter expr
	insertColMap := make(map[string]bool)
	for _, name := range insertColsNameFromStmt {
		insertColMap[name] = true
	}
	for col := range lmap.m {
		if _, ok := insertColMap[col]; !ok {
			return nil, nil
		}
	}

	// colExprs will store the constant value expressions (or UUID value) for each primary key column by the order in insert value SQL
	// that is, the key part of pkPosInValues, more info see the comment of func getPkOrderInValues
	colExprs := make([][]*Expr, len(lmap.m))
	rowsCount := len(node.RowsetData.Cols[0].Data)
	// If the expression is nil, it creates a constant expression with either the UUID value or a constant value.
	for idx, name := range insertColsNameFromStmt {
		if pkLocationInfo, ok = lmap.m[name]; !ok {
			continue
		}

		col = tableDef.Cols[tableDef.Name2ColIndex[name]]
		valExprs := make([]*Expr, rowsCount)

		for i, data := range node.RowsetData.Cols[idx].Data {
			rowExpr := DeepCopyExpr(data.Expr)
			e, err := builder.forceAssignmentCastExpr(rowExpr, col.Typ, builder.isInsertIgnore, col.Name)
			if err != nil {
				return nil, err
			}
			valExprs[i] = e
		}

		colExprs[pkLocationInfo.order] = valExprs
	}

	var filterExpr *plan.Expr

	if !isCompound {
		var colName string
		for n := range lmap.m {
			colName = n
			break
		}
		if forUniqueHiddenTable {
			colName = catalog.IndexTableIndexColName
		}

		pkExpr := &plan.Expr{
			Typ: col.Typ,
			Expr: &plan.Expr_Col{
				Col: &ColRef{
					ColPos: 0,
					Name:   colName,
				},
			},
		}

		if rowsCount == 1 {
			// pk = a1 or pk = a2 or pk = a3
			filterExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
				pkExpr,
				colExprs[0][0],
			})
		} else {
			// pk in (a1, a2, a3)
			// args in list must be constant
			filterExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "in", []*Expr{
				pkExpr,
				{
					Typ: pkExpr.Typ,
					Expr: &plan.Expr_List{
						List: &plan.ExprList{
							List: colExprs[0],
						},
					},
				},
			})
		}
	} else {
		var colName string
		var colPos int32
		if forUniqueHiddenTable {
			colName = catalog.IndexTableIndexColName
			colPos = 0
		} else {
			colName = catalog.CPrimaryKeyColName
			colPos = int32(len(tableDef.Pkey.Names))
		}

		pkExpr := &plan.Expr{
			Typ: makeHiddenColTyp(),
			Expr: &plan.Expr_Col{
				Col: &ColRef{
					ColPos: colPos,
					Name:   colName,
				},
			},
		}

		if rowsCount == 1 {
			// ppk1 = a1 and ppk2 = a2 or ppk1 = b1 and ppk2 = b2 or ppk1 = c1 and ppk2 = c2
			serialArgs := make([]*plan.Expr, len(colExprs))
			for i := range colExprs {
				serialArgs[i] = colExprs[i][0]
			}

			serialExpr, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", serialArgs)
			filterExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
				pkExpr,
				serialExpr,
			})
		} else {
			inArgs := make([]*plan.Expr, rowsCount)
			for i := range inArgs {
				serialArgs := make([]*plan.Expr, len(colExprs))
				for j := range colExprs {
					serialArgs[j] = colExprs[j][i]
				}

				inArgs[i], _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", serialArgs)
			}
			filterExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), "in", []*Expr{
				pkExpr,
				{
					Typ: pkExpr.Typ,
					Expr: &plan.Expr_List{
						List: &plan.ExprList{
							List: inArgs,
						},
					},
				},
			})
		}
	}

	filterExpr, err = ConstantFold(batch.EmptyForConstFoldBatch, filterExpr, proc, false, true)
	if err != nil {
		return nil, nil
	}

	return []*Expr{filterExpr}, nil
}

func getRewriteToReplaceStmt(tableDef *TableDef, stmt *tree.Insert, info *dmlSelectInfo, isPrepareStmt bool) *tree.Replace {
	// INSERT IGNORE + ODKU has a distinct action policy and affected-row
	// contract; it must not be collapsed into REPLACE even when every assignment
	// is a VALUES(self) no-op.
	if stmt.IsIgnore() || len(info.onDuplicateIdx) == 0 {
		return nil
	}
	if _, ok := stmt.Rows.Select.(*tree.ValuesClause); !ok {
		return nil
	}
	if isPrepareStmt {
		return nil
	}
	canUpdateCols := make([]string, 0, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col.Hidden {
			continue
		}
		canUpdateCols = append(canUpdateCols, col.Name)
	}
	if len(info.onDuplicateExpr) != len(canUpdateCols) {
		return nil
	}

	for colName, colExpr := range info.onDuplicateExpr {
		isUpdateSelf := false
		if expr, ok := colExpr.Expr.(*plan.Expr_F); ok {
			if expr.F.Func.GetObjName() == "values" {
				if cExpr, ok := expr.F.Args[0].Expr.(*plan.Expr_Col); ok {
					if cExpr.Col.Name == colName {
						isUpdateSelf = true
					}
				}
			}
		}
		if !isUpdateSelf {
			return nil
		}
	}

	replaceStmt := &tree.Replace{
		Table:              stmt.Table,
		TargetDatabaseName: stmt.TargetDatabaseName,
		TargetTableName:    stmt.TargetTableName,
		PartitionNames:     stmt.PartitionNames,
		Columns:            stmt.Columns,
		ColumnNames:        stmt.ColumnNames,
		Rows:               stmt.Rows,
	}
	return replaceStmt
}
