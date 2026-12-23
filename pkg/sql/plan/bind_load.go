// Copyright 2021 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// prepareLoadScan applies prescan and serializes the final scan parameters.
func prepareLoadScan(param *tree.ExternParam, noCompress bool, ctx CompilerContext, tableDef *plan.TableDef) (int64, error) {
	var offset int64
	var err error
	// A pattern that survived checkFileExist matched more than one file, so the
	// load fans out whole files and never splits one by byte offset.  The
	// prescan exists only to seed that split: it would stamp one file's header
	// length onto FileStartOff for every file and zero Tail.IgnoredLines, where
	// the CSV reader instead re-applies IGNORE n LINES on each file it opens.
	if param.Tail.IgnoredLines > 0 && param.Parallel && noCompress &&
		!param.Local && !LoadFilepathHasGlob(param) {
		offset, err = IgnoredLines(param, ctx)
		if err != nil {
			return 0, err
		}
		param.FileStartOff = offset
	}
	param.ArrowMatchByPosition = param.Format == tree.ARROW &&
		param.Tail != nil && len(param.Tail.ColumnList) > 0
	applyLoadParallelAdmission(param, offset, ctx.GetProcess().GetService())

	// Serialize the reader-visible scan parameters through the copy-based
	// transport helper so file-backed and INLINE loads use the same channel.
	// The caller's binding state (column list, assignments) stays intact:
	// PREPARE retains the AST and a rebuilt plan re-derives the scan column
	// list and the assignment projection from it. marshalLoadSourceParam
	// strips those consumed trees on the copy it serializes.
	createsql, err := marshalLoadSourceParam(param)
	if err != nil {
		return 0, err
	}
	tableDef.Createsql = createsql
	return offset, nil
}

func (builder *QueryBuilder) bindLoad(stmt *tree.Load, bindCtx *BindContext) (int32, error) {
	// LOAD never carries INSERT's duplicate-key ignore policy. Reset the
	// statement-local flag in case a QueryBuilder is reused across DML binds.
	builder.isInsertIgnore = false
	builder.checkLoadPrimaryKey = false
	assignmentIgnore := loadAssignmentIgnore(stmt)
	dmlCtx := NewDMLContext()
	builder.qry.LoadTag = true
	lastNodeID, insertColToExpr, err := builder.bindExternalScan(stmt, bindCtx, dmlCtx, assignmentIgnore)
	if err != nil {
		return -1, err
	}

	// Capture irregular (IVF/fulltext) indexes before appendNodesForInsertStmt
	// strips them from the 1:1 dedup+MULTI_UPDATE plan; LOAD maintains them with
	// the same modern sink-fanout the INSERT path uses (see bindInsert).
	tableDef := dmlCtx.tableDefs[0]
	builder.checkLoadPrimaryKey, err = loadPrimaryKeyCheckEnabled(builder.compCtx, stmt, tableDef)
	if err != nil {
		return -1, err
	}

	// Capture irregular (IVF/fulltext/master) indexes before appendNodesForInsertStmt
	// strips them. HNSW/CAGRA/IVF-PQ are cron-maintained and ride the modern path.
	irregularIndexes := getIrregularIndexes(tableDef)

	lastNodeID, colName2Idx, skipUniqueIdx, autoIncrementGeneratedColumn, err := builder.appendNodesForInsertStmt(bindCtx, lastNodeID, tableDef, dmlCtx.objRefs[0], insertColToExpr, assignmentIgnore)
	if err != nil {
		return -1, err
	}

	// LOAD never carries ON DUPLICATE KEY UPDATE, so the irregular-index
	// maintenance source is the pre-dedup new-row image set up inside
	// appendDedupAndMultiUpdateNodesForBindInsert (insert-only, no old-row delete).
	return builder.appendDedupAndMultiUpdateNodesForBindInsert(bindCtx, dmlCtx, lastNodeID, colName2Idx, skipUniqueIdx, nil, irregularIndexes, autoIncrementGeneratedColumn, tree.IsIgnoreStatement(stmt))
}

func (builder *QueryBuilder) bindExternalScan(
	stmt *tree.Load,
	bindCtx *BindContext,
	dmlCtx *DMLContext,
	assignmentIgnore bool) (int32, map[string]*plan.Expr, error) {
	externalScanTag := builder.genNewBindTag()
	err := dmlCtx.resolveTables(builder.compCtx, tree.TableExprs{stmt.Table}, nil, nil, foreignKeyResolveDeferred, false)
	if err != nil {
		return -1, nil, err
	}

	builder.qry.HasForeignKeyAction = len(dmlCtx.tableDefs[0].Fkeys) > 0

	// Self references still need legacy LOAD's post-execution DetectSqls.
	// Decide before file/column binding mutates the LOAD AST used by fallback.
	for _, fk := range dmlCtx.tableDefs[0].Fkeys {
		if fk == nil {
			return -1, nil, moerr.NewInternalError(builder.GetContext(), "malformed foreign-key metadata")
		}
		if fk.ForeignTbl == 0 {
			enabled, err := IsForeignKeyChecksEnabled(builder.compCtx)
			if err != nil {
				return -1, nil, err
			}
			if enabled {
				return -1, nil, moerr.NewUnsupportedDML(builder.GetContext(), foreignKeyUnsupportedDMLCause)
			}
		}
	}

	ctx := builder.compCtx
	stmt.Param.Local = stmt.Local
	fileName, err := checkFileExist(stmt.Param, ctx)
	if err != nil {
		return -1, nil, err
	}
	if err := validateLoadSetAssignments(stmt.Param, ctx, dmlCtx.tableDefs[0]); err != nil {
		return -1, nil, err
	}
	userVariableAssignments, err := loadUserVariableNullIfAssignments(stmt.Param, ctx)
	if err != nil {
		return -1, nil, err
	}

	if err := InitNullMap(stmt.Param, ctx); err != nil {
		return -1, nil, err
	}
	if err := validateLoadColumnarOptions(stmt.Param, ctx); err != nil {
		return -1, nil, err
	}
	defaultParquetLoadParallel(stmt.Param, ctx)

	originTableDef := dmlCtx.tableDefs[0]
	tableDef := DeepCopyTableDef(originTableDef, true)
	objRef := dmlCtx.objRefs[0]

	// load with columnlist will copy a new tableDef
	tbColToDataCol := make(map[string]int32)
	insertColToExpr := make(map[string]*plan.Expr)
	if stmt.Param.ScanType != tree.INLINE || len(stmt.Param.Tail.ColumnList) > 0 {
		if len(stmt.Param.Tail.ColumnList) > 0 {
			colToIndex := make(map[string]int32, 0)
			var newCols []*ColDef
			colPos := 0

			for i, col := range stmt.Param.Tail.ColumnList {
				switch realCol := col.(type) {
				case *tree.UnresolvedName:
					colName := realCol.ColName()
					tbColIdx, ok := tableDef.Name2ColIndex[colName]
					if !ok || tableDef.Cols[tbColIdx].Hidden {
						return -1, nil, moerr.NewBadFieldErrorf(ctx.GetContext(), "internal error: column '%s' does not exist", colName)
					}
					if tableDef.Cols[tbColIdx].GeneratedCol != nil {
						return -1, nil, moerr.NewInvalidInputf(ctx.GetContext(),
							"the value specified for generated column '%s' in table '%s' is not allowed",
							colName, tableDef.Name)
					}
					colExpr := &plan.Expr{
						Typ: loadTimeInputType(stmt.Param.Format, tableDef.Cols[tbColIdx].Typ),
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: externalScanTag,
								ColPos: int32(colPos),
								Name:   tableDef.Name + "." + colName,
							},
						},
					}
					insertColToExpr[colName] = colExpr
					colToIndex[colName] = int32(colPos)
					colPos++
					tbColToDataCol[colName] = int32(i)
					newCols = append(newCols, tableDef.Cols[tbColIdx])
				case *tree.VarExpr:
					// Row-variable slots are recorded after target columns so
					// referenced values can be exposed to the LOAD assignment projection.
				default:
					return -1, nil, moerr.NewInternalErrorf(ctx.GetContext(), "unsupported column type %v", realCol)
				}
			}
			tableDef.Cols = newCols
			tableDef.Name2ColIndex = colToIndex
		}
	}
	userVariableColumns := appendLoadUserVariableScanColumns(
		stmt.Param.Tail.ColumnList, userVariableAssignments, originTableDef,
		tableDef, &tbColToDataCol, nil,
	)

	if len(tbColToDataCol) == 0 {
		// Without a column list the file fields map to the writable columns in
		// order. The external reader emits one vector per non-hidden scan
		// column, so a stored generated column left in the scan table would
		// take an output slot and shift every later field (#31737).
		dropLoadScanGeneratedColumns(tableDef)
		idx := 0
		for _, col := range tableDef.Cols {
			if !col.Hidden && col.GeneratedCol == nil {
				tbColToDataCol[col.Name] = int32(len(insertColToExpr))

				insertColToExpr[col.Name] = &plan.Expr{
					Typ: loadTimeInputType(stmt.Param.Format, col.Typ),
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: externalScanTag,
							ColPos: int32(idx),
						},
					},
				}
				idx++
			}
		}
	}
	setExpressions, err := builder.bindLoadUserVariableAssignments(
		stmt, userVariableAssignments, originTableDef, tableDef, userVariableColumns, externalScanTag,
	)
	if err != nil {
		return -1, nil, err
	}
	for target, expr := range setExpressions {
		insertColToExpr[target] = expr
	}

	// Textual TIME inputs retain their original value. Typed TIME and BLOB/TEXT
	// metadata also do not prove that the value fits the target domain.
	if err = builder.applyLoadAssignmentCasts(tableDef, insertColToExpr, assignmentIgnore); err != nil {
		return -1, nil, err
	}

	tableDef = loadScanTableDef(tableDef)
	if err := checkNullMap(stmt, tableDef.Cols, ctx); err != nil {
		return -1, nil, err
	}

	noCompress := getCompressType(stmt.Param, fileName) == tree.NOCOMPRESS
	// A prepared LOAD must bind a fresh object when EXECUTE runs.
	if builder.isPrepareStatement {
		stmt.Param.ParquetLoadIdentities = nil
	}
	offset, err := prepareLoadScan(stmt.Param, noCompress, ctx, tableDef)
	if err != nil {
		return -1, nil, err
	}
	terminated, enclosedBy, escapedBy := loadFieldDelimiters(stmt.Param.Tail.Fields)

	externalScanNode := &plan.Node{
		NotCacheable: len(stmt.Param.ParquetLoadIdentities) > 0,
		NodeType:     plan.Node_EXTERNAL_SCAN,
		Stats:        makeLoadExternalStats(stmt.Param, tableDef, offset, process.SQLFileAccessContext(ctx.GetContext(), ctx.GetProcess())),
		ObjRef:       objRef,
		TableDef:     tableDef,
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_LOAD),
			LoadType:       int32(stmt.Param.ScanType),
			Data:           stmt.Param.Data,
			Format:         stmt.Param.Format,
			IgnoredLines:   uint64(stmt.Param.Tail.IgnoredLines),
			EnclosedBy:     enclosedBy,
			Terminated:     terminated,
			EscapedBy:      escapedBy,
			JsonType:       stmt.Param.JsonData,
			TbColToDataCol: tbColToDataCol,
		},
		BindingTags: []int32{externalScanTag},
	}
	lastNodeId := builder.appendNode(externalScanNode, bindCtx)

	return lastNodeId, insertColToExpr, nil
}

// dropLoadScanGeneratedColumns removes generated columns from the LOAD scan
// table copy. Their values are computed by the insert pipeline from the
// target table definition, never read from the file.
func dropLoadScanGeneratedColumns(tableDef *plan.TableDef) {
	cols := make([]*ColDef, 0, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col.GeneratedCol == nil {
			cols = append(cols, col)
		}
	}
	if len(cols) == len(tableDef.Cols) {
		return
	}
	tableDef.Cols = cols
	tableDef.Name2ColIndex = make(map[string]int32, len(cols))
	for i, col := range cols {
		tableDef.Name2ColIndex[col.Name] = int32(i)
	}
}

// LOAD IGNORE/REPLACE conflict resolution is separate from ordinary LOAD's
// primary-key validation. Keep those modes on their existing path.
func loadChecksPrimaryKey(stmt *tree.Load, tableDef *plan.TableDef) bool {
	if stmt == nil || tableDef.Pkey == nil || tableDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		return false
	}
	switch stmt.DuplicateHandling.(type) {
	case nil, *tree.DuplicateKeyError:
		return true
	default:
		return false
	}
}

// loadPrimaryKeyCheckEnabled resolves the owning session's LOAD policy once
// during planning. Internal contexts without a session use the OFF default.
func loadPrimaryKeyCheckEnabled(ctx CompilerContext, stmt *tree.Load, tableDef *plan.TableDef) (bool, error) {
	if !loadChecksPrimaryKey(stmt, tableDef) {
		return false, nil
	}
	value, err := ctx.ResolveVariable("mo_pk_check_by_cn", true, false)
	if err != nil {
		return false, err
	}
	switch v := value.(type) {
	case nil:
		return false, nil
	case int8:
		if v == 0 || v == 1 {
			return v == 1, nil
		}
	case int64:
		if v == 0 || v == 1 {
			return v == 1, nil
		}
	}
	return false, moerr.NewInternalErrorf(ctx.GetContext(), "invalid mo_pk_check_by_cn value: %v", value)
}

func loadAssignmentIgnore(stmt *tree.Load) bool {
	if stmt == nil {
		return false
	}
	if tree.IsIgnoreStatement(stmt) {
		return true
	}
	// Assignment policy is distinct from decoder/global IGNORE. In particular,
	// LOCAL must not relax strict parsing of unrelated input column types.
	_, replace := stmt.DuplicateHandling.(*tree.DuplicateKeyReplace)
	return stmt.Local && !replace
}

// loadNeedsAssignmentCast reports whether LOAD assigns the value it reads
// for a column of type typ through an explicit assignment cast: BLOB / TEXT
// payload limits and MEDIUMINT range are not proven by the scan type, and
// TIME, attributed DECIMAL and RuneX (loadTimeInputType) are read as text.
func loadNeedsAssignmentCast(typ plan.Type) bool {
	id := types.T(typ.Id)
	return id == types.T_blob || id == types.T_text || id == types.T_time ||
		isMediumIntPlanType(typ) || isAttributedDecimalPlanType(typ) || id.IsRune()
}

func (builder *QueryBuilder) applyLoadAssignmentCasts(
	tableDef *plan.TableDef,
	insertColToExpr map[string]*plan.Expr,
	assignmentIgnore bool,
) error {
	for _, col := range tableDef.Cols {
		expr, ok := insertColToExpr[col.Name]
		if !ok || !loadNeedsAssignmentCast(col.Typ) {
			continue
		}
		// Attributed DECIMAL staged text takes the same admission -> assignment
		// composition as DML; loadAssignmentIgnore keeps its LOCAL/IGNORE
		// mapping on the statement-policy axis.
		casted, err := builder.forceAssignmentCastExpr(expr, col.Typ, assignmentIgnore, col.Name)
		if err != nil {
			return err
		}
		insertColToExpr[col.Name] = casted
	}
	return nil
}
