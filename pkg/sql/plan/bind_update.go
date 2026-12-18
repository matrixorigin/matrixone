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
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	planutil "github.com/matrixorigin/matrixone/pkg/sql/util"
)

// maxSequentialUpdateProjectionExprs bounds the explicitly materialized row
// images used to preserve MySQL's left-to-right single-table UPDATE semantics.
// Without this bound a full-width UPDATE could create a quadratic number of
// projection expressions during planning.
const maxSequentialUpdateProjectionExprs = 1 << 18

func isDefaultValExpr(e *Expr) bool {
	if ce, ok := e.Expr.(*plan.Expr_Lit); ok {
		_, isDefVal := ce.Lit.Value.(*plan.Literal_Defaultval)
		return isDefVal
	}
	return false
}

func (builder *QueryBuilder) makeUpdatedClusterByExpr(
	alias string,
	tableDef *plan.TableDef,
	selectNode *plan.Node,
	selectNodeTag int32,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
) (*plan.Expr, error) {
	if tableDef.ClusterBy == nil || !planutil.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name) {
		return nil, nil
	}

	clusterByCols := planutil.SplitCompositeClusterByColumnName(tableDef.ClusterBy.Name)
	args := make([]*plan.Expr, len(clusterByCols))
	clusterByUpdated := false
	for i, colName := range clusterByCols {
		qualifiedName := alias + "." + colName
		colPos, ok := oldColName2Idx[qualifiedName]
		if !ok {
			return nil, moerr.NewInternalErrorf(
				builder.GetContext(),
				"bind update err, can not find cluster by column %s",
				colName,
			)
		}
		if updatedPos, ok := newColName2Idx[qualifiedName]; ok {
			colPos = updatedPos
			clusterByUpdated = true
		}
		args[i] = &plan.Expr{
			Typ: selectNode.ProjectList[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: colPos,
					Name:   colName,
				},
			},
		}
	}
	if !clusterByUpdated {
		return nil, nil
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "serial_full", args)
}

func (builder *QueryBuilder) makeUpdateChangedRowsExpr(
	alias string,
	selectNode *plan.Node,
	selectNodeTag int32,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
) (*plan.Expr, error) {
	proc := builder.compCtx.GetProcess()
	if proc == nil || !proc.Base.SessionInfo.CountUpdateChangedRows {
		return nil, nil
	}
	// The changed-row protocol marker keeps the historical collation-key
	// comparison (committedBytes=false), so affected-row accounting and
	// ODKU are unchanged by the automatic ON UPDATE fix.
	return builder.makeUpdateChangedRowsPredicate(alias, selectNode, selectNodeTag, oldColName2Idx, newColName2Idx, false)
}

// makeUpdateChangedRowsPredicate is also used to guard automatic ON UPDATE
// expressions. The changed-row marker is optional protocol metadata, but the
// predicate itself is required for MySQL's rule that a no-op UPDATE must not
// refresh CURRENT_TIMESTAMP columns.
//
// committedBytes is opt-in. MySQL refreshes an unassigned automatic ON
// UPDATE timestamp exactly when the stored row image changes, so the
// automatic ON UPDATE guard in bindUpdate passes true: assigned text columns
// under a native Unicode collation are compared as serial()-packed
// committed bytes instead of collation keys, which keeps <=> NULL-safe and
// byte-exact, with CHAR keeping its trailing-space rtrim above.
// Byte-identical assignments keep the timestamp. The changed-row protocol
// marker passes false and keeps the historical collation-key comparison, so
// ordinary affected-row counts and ODKU are unchanged, even for tables
// without automatic columns.
//
// needCommittedBytesGuard reports which assigned column types <=> would
// compare as native Unicode collation keys instead of committed bytes. It
// is consulted only by this opt-in mode, i.e. by the automatic ON UPDATE
// guard for issue #33660; binary-collated and legacy text identities already
// compare raw bytes, and no column of any other type is rewritten.
func needCommittedBytesGuard(typ plan.Type) bool {
	switch types.T(typ.Id) {
	case types.T_char, types.T_varchar, types.T_text:
		return types.IsUnicodeCollation(uint8(typ.Charset))
	}
	return false
}

func (builder *QueryBuilder) makeUpdateChangedRowsPredicate(
	alias string,
	selectNode *plan.Node,
	selectNodeTag int32,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
	committedBytes bool,
) (*plan.Expr, error) {

	updatedCols := make([]string, 0)
	prefix := alias + "."
	for qualifiedName := range newColName2Idx {
		if strings.HasPrefix(qualifiedName, prefix) {
			updatedCols = append(updatedCols, qualifiedName)
		}
	}
	sort.Strings(updatedCols)

	var allEqual *plan.Expr
	for _, qualifiedName := range updatedCols {
		oldPos, ok := oldColName2Idx[qualifiedName]
		if !ok {
			continue
		}
		newPos := newColName2Idx[qualifiedName]
		if newPos < 0 || int(newPos) >= len(selectNode.ProjectList) {
			continue
		}
		if oldPos < 0 || int(oldPos) >= len(selectNode.ProjectList) {
			continue
		}
		oldTyp := selectNode.ProjectList[oldPos].Typ
		var err error
		oldExpr := &plan.Expr{
			Typ: oldTyp,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: selectNodeTag,
				ColPos: oldPos,
			}},
		}
		newExpr := &plan.Expr{
			Typ: oldTyp,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: selectNodeTag,
				ColPos: newPos,
			}},
		}
		if oldExpr.Typ.Id == int32(types.T_char) {
			oldExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "rtrim", []*plan.Expr{oldExpr})
			if err != nil {
				return nil, err
			}
			newExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "rtrim", []*plan.Expr{newExpr})
			if err != nil {
				return nil, err
			}
		}
		if committedBytes && needCommittedBytesGuard(oldTyp) {
			// <=> below would answer collation-key equality for this column:
			// pack the committed byte representations first so the guard
			// follows the stored row image. serial is the lossless packing of
			// the original value; being strict it maps NULL cells to NULL, so
			// <=> stays NULL-safe and byte-exact.
			oldExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", []*plan.Expr{oldExpr})
			if err != nil {
				return nil, err
			}
			newExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", []*plan.Expr{newExpr})
			if err != nil {
				return nil, err
			}
		}
		equal, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=>", []*plan.Expr{oldExpr, newExpr})
		if err != nil {
			return nil, err
		}
		if allEqual == nil {
			allEqual = equal
		} else {
			allEqual, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{allEqual, equal})
			if err != nil {
				return nil, err
			}
		}
	}
	if allEqual == nil {
		return nil, nil
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{allEqual})
}

func exprHasNonBareDefaultVal(expr tree.Expr) bool {
	if expr == nil {
		return false
	}
	found := false
	walkGroupingSetOrderByExpr(expr, func(candidate tree.Expr) bool {
		if d, ok := candidate.(*tree.DefaultVal); ok && d.Expr != nil {
			found = true
			return false
		}
		return !found
	})
	return found
}

// A parameterized SET expression must retain its source type until the final
// assignment conversion, rather than inheriting the SET bitmap's numeric type.
func (builder *QueryBuilder) deferSetUpdateNumericContext(typ plan.Type, expr tree.Expr) bool {
	if !isSetPlanType(&typ) {
		return false
	}
	if exprHasNonBareDefaultVal(expr) {
		return true
	}
	if !builder.isReusablePlan() && preparedSourceBindings(builder.GetContext()) == nil {
		return false
	}
	if _, bare := unwrapParenExpr(expr).(*tree.ParamExpr); bare {
		return false
	}
	return checkExprHasParamExpr([]tree.Expr{expr})
}

// normalizeUpdateAssignment resolves the value owned by an explicit assignment.
// Callers choose the input row image: preceding values for sequential UPDATE,
// original values for simultaneous joined UPDATE.
func (builder *QueryBuilder) normalizeUpdateAssignment(
	rhs *plan.Expr, col *plan.ColDef, table *plan.TableDef,
	defaultValues map[int32]*plan.Expr, ignore, validateNotNull bool,
) (*plan.Expr, error) {
	var err error
	if isDefaultValExpr(rhs) {
		if col.Typ.AutoIncr {
			// UPDATE DEFAULT stores zero. INSERT DEFAULT uses NULL to request a new ID.
			rhs = makePlan2Int64ConstExprWithType(0)
		} else {
			rhs, err = getDefaultExprForAssignment(builder.GetContext(), col, table.DbName, builder.compCtx.GetProcess(), ignore)
			if err != nil {
				return nil, err
			}
			rhs, err = expandDefaultExprWithColumnExprs(builder.GetContext(), rhs, defaultValues)
			if err != nil {
				return nil, err
			}
		}
	} else if radix := boundDecimalRadixAssignmentSource(rhs, col.Typ); radix != nil {
		rhs = radix
	}
	rhs, err = builder.wrapLegacyTimestampAssignment(col, rhs)
	if err != nil {
		return nil, err
	}
	if validateNotNull && !col.Typ.AutoIncr {
		if err = checkNotNull(builder.GetContext(), rhs, table, col); err != nil {
			return nil, err
		}
	}
	if isEnumPlanType(&col.Typ) {
		return funcCastForEnumType(builder.GetContext(), rhs, col.Typ)
	}
	if isSetPlanType(&col.Typ) {
		return funcCastForSetType(builder.GetContext(), rhs, col.Typ)
	}
	if isGeometryPlanType(&col.Typ) {
		return funcCastForGeometryType(builder.GetContext(), rhs, col.Typ)
	}
	return builder.forceProjectedAssignmentCastExpr(rhs, rhs, col.Typ, ignore, col.Name)
}

// appendSequentialSingleTableUpdateAssignments materializes the current row in
// a chain of projection nodes. Each assignment reads the preceding projection,
// while the second half of every projection retains the original row for
// indexes, constraints, and foreign-key maintenance.
func (builder *QueryBuilder) appendSequentialSingleTableUpdateAssignments(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	tableDef *plan.TableDef,
	alias string,
	assignments []UpdateAssignment,
	ignore bool,
	orderPos int32,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
) (int32, *plan.Node, int32, error) {
	columnCount := len(tableDef.Cols)
	if len(selectNode.ProjectList) != columnCount &&
		!(orderPos == int32(columnCount) && len(selectNode.ProjectList) == columnCount+1) {
		return 0, nil, 0, moerr.NewInternalError(builder.GetContext(), "invalid single-table UPDATE assignment projection")
	}

	if !withinSequentialUpdateProjectionLimit(columnCount, len(assignments)) {
		return 0, nil, 0, moerr.NewInvalidInputf(
			builder.GetContext(),
			"single-table UPDATE has too many sequential assignments for its table width",
		)
	}

	// The initial SELECT projects the original row. Preserve one copy for OLD
	// values, then carry it through every assignment projection unchanged.
	oldImage := DeepCopyExprList(selectNode.ProjectList[:columnCount])
	selectNode.ProjectList = slices.Insert(selectNode.ProjectList, columnCount, oldImage...)
	for pos, col := range tableDef.Cols {
		oldColName2Idx[alias+"."+col.Name] = int32(columnCount + pos)
	}

	currentProjectList := selectNode.ProjectList
	currentNodeID := lastNodeID
	currentNode := selectNode
	currentTag := selectNodeTag
	// Historical catalogs may exceed the expression-inlining limit. Their
	// virtual values must be staged from the current row image before each RHS:
	// an earlier assignment can change a dependency such as TIMESTAMP.
	stageLegacy := mayHaveVirtualTimestampRead(tableDef) && len(VirtualTimestampExpansionFindings(tableDef)) > 0
	var stageOrder []int32
	if stageLegacy {
		var err error
		stageOrder, err = builder.virtualTimestampStageOrder(tableDef)
		if err != nil {
			return 0, nil, 0, err
		}
	}
	for _, assignment := range assignments {
		colName := assignment.Column
		astExpr := assignment.Expr

		columnIndex, ok := tableDef.Name2ColIndex[colName]
		if !ok {
			return 0, nil, 0, moerr.NewInternalErrorf(builder.GetContext(), "update column %s not found", colName)
		}
		if stageLegacy {
			for _, generatedPos := range stageOrder {
				var err error
				currentNodeID, currentTag, err = builder.appendVirtualTimestampStage(
					currentNodeID, currentTag, tableDef, generatedPos, bindCtx, true)
				if err != nil {
					return 0, nil, 0, err
				}
			}
			currentNode = builder.qry.Nodes[currentNodeID]
			currentProjectList = currentNode.ProjectList
		}
		rhsBindCtx, rhsBinder := builder.newSequentialUpdateProjectionBinder(
			bindCtx, currentNodeID, currentTag, tableDef, alias, currentProjectList, stageLegacy,
		)
		unwrapped := unwrapParenExpr(astExpr)
		_, columnAssignment := unwrapped.(*tree.UnresolvedName)
		defVal, isDefaultFunc := unwrapped.(*tree.DefaultVal)
		isDefaultFunc = isDefaultFunc && defVal.Expr != nil
		if isDefaultFunc {
			columnAssignment = true
		}
		if target := tableDef.Cols[columnIndex].Typ; (useNumericAssignmentContext(target, ignore) ||
			columnAssignment && isEnumOrSetPlanType(&target) ||
			isDefaultFunc && isNumericAssignmentTarget(target)) &&
			!isPreparedAssignmentParam(builder, astExpr) && !builder.deferSetUpdateNumericContext(target, astExpr) {
			rhsBinder.numericTargetType = &target
		} else if columnAssignment && isEnumOrSetPlanType(&target) {
			rhsBinder.mysqlSpecialTargetType = &target
		}
		rhs, err := rhsBinder.BindExpr(astExpr, 0, true)
		if err != nil {
			return 0, nil, 0, err
		}
		currentNodeID, rhs, err = builder.flattenSubqueries(currentNodeID, rhs, rhsBindCtx)
		if err != nil {
			return 0, nil, 0, err
		}

		column := tableDef.Cols[columnIndex]
		if isNullAstExpr(astExpr) {
			if legacyExpr, legacyErr := buildLegacyTimestampNullAssignment(builder.compCtx, column); legacyErr != nil {
				return 0, nil, 0, legacyErr
			} else if legacyExpr != nil {
				rhs = legacyExpr
			}
		}
		var currentValues map[int32]*plan.Expr
		if isDefaultValExpr(rhs) {
			currentValues = make(map[int32]*plan.Expr, len(tableDef.Cols))
			for i := range tableDef.Cols {
				if i < len(currentProjectList) {
					currentValues[int32(i)] = &plan.Expr{
						Typ: currentProjectList[i].Typ,
						Expr: &plan.Expr_Col{Col: &plan.ColRef{
							RelPos: currentTag, ColPos: int32(i),
						}},
					}
				}
			}
		}
		rhs, err = builder.normalizeUpdateAssignment(rhs, column, tableDef, currentValues, ignore, false)
		if err != nil {
			return 0, nil, 0, err
		}

		nextTag := builder.genNewBindTag()
		nextProjectList := make([]*plan.Expr, len(currentProjectList))
		for pos, expr := range currentProjectList {
			nextProjectList[pos] = &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: currentTag,
					ColPos: int32(pos),
				}},
			}
		}
		nextProjectList[columnIndex] = rhs
		currentNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{currentNodeID},
			ProjectList: nextProjectList,
			BindingTags: []int32{nextTag},
		}, rhsBindCtx)
		currentNode = builder.qry.Nodes[currentNodeID]
		currentProjectList = nextProjectList
		currentTag = nextTag

		oldColName2Idx[alias+"."+colName] = int32(columnCount) + columnIndex
		newColName2Idx[alias+"."+colName] = columnIndex
	}

	return currentNodeID, currentNode, currentTag, nil
}

func withinSequentialUpdateProjectionLimit(columnCount, assignmentCount int) bool {
	// One complete OLD/current image is materialized before the assignment
	// projections, then one complete image for every assignment.
	return int64(columnCount)*(int64(assignmentCount)+1)*2 <= maxSequentialUpdateProjectionExprs
}

// newSequentialUpdateProjectionBinder binds one RHS against the row image
// produced by the previous projection. Unlike UpdateBinder (which is specific
// to ON DUPLICATE KEY UPDATE), ProjectionBinder preserves normal UPDATE
// namespace checks, scalar-subquery support, and numeric target context.
func (builder *QueryBuilder) newSequentialUpdateProjectionBinder(
	parent *BindContext,
	nodeID int32,
	tag int32,
	tableDef *plan.TableDef,
	alias string,
	currentProjectList []*plan.Expr,
	staged bool,
) (*BindContext, *ProjectionBinder) {
	ctx := NewBindContext(builder, parent)
	cols := make([]string, len(tableDef.Cols))
	hidden := make([]bool, len(tableDef.Cols))
	types := make([]*plan.Type, len(tableDef.Cols))
	defaults := make([]string, len(tableDef.Cols))
	for i, col := range tableDef.Cols {
		cols[i] = col.Name
		hidden[i] = col.Hidden
		// Bind against the physical representation exposed by the preceding
		// projection, not the table's storage type. In particular, an untouched
		// ENUM/SET column is already a VARCHAR display vector at this boundary;
		// declaring it as ENUM/SET would add a second index-to-value conversion.
		types[i] = DeepCopyType(&currentProjectList[i].Typ)
		if col.Default != nil {
			defaults[i] = col.Default.OriginString
		}
		builder.nameByColRef[[2]int32{tag, int32(i)}] = alias + "." + col.Name
	}
	binding := NewBinding(tag, nodeID, tableDef.DbName, alias, tableDef.TblId, cols, hidden, types, false, defaults)
	binding.virtualTimestampTable = tableDef
	binding.virtualTimestampStaged = staged
	ctx.bindings = append(ctx.bindings, binding)
	ctx.bindingByTag[tag] = binding
	ctx.bindingByTable[alias] = binding
	for _, col := range cols {
		ctx.bindingByCol[col] = binding
	}
	ctx.bindingTree = &BindingTreeNode{binding: binding}
	if source := parent.bindingByTable[alias]; source != nil && source.dmlStorageColumns != nil {
		ctx.restrictDMLBinding(binding, source.colIdByName)
	}
	havingBinder := NewHavingBinder(builder, ctx)
	binder := NewProjectionBinder(builder, ctx, havingBinder)
	ctx.binder = binder
	return ctx, binder
}

// bindUpdateAutomaticValue applies the current UPDATE statement's policy to
// the stored ON UPDATE expression before it is guarded by the row image.
func (builder *QueryBuilder) bindUpdateAutomaticValue(col *plan.ColDef, ignore bool) (*plan.Expr, error) {
	ctx := builder.GetContext()
	expr := DeepCopyExpr(col.OnUpdate.Expr)
	restoreStoredTemporalPrecision(expr)
	if err := replaceFuncId(ctx, expr); err != nil {
		return nil, err
	}
	if isAttributedDecimalPlanType(col.Typ) {
		return rePoliceUnsignedDecimalAssignmentBoundary(ctx, expr, ignore, builder.compCtx.GetProcess())
	}
	return expr, nil
}

func (builder *QueryBuilder) bindUpdate(stmt *tree.Update, bindCtx *BindContext, dmlCtx *DMLContext) (rootID int32, err error) {
	if err := validateUpdateWindowFunctions(builder.compCtx, stmt); err != nil {
		return 0, err
	}

	err = dmlCtx.ResolveUpdateTables(builder.compCtx, stmt)
	if err != nil {
		return 0, err
	}
	targetAliases := make([]string, len(dmlCtx.tableDefs))
	updatedTargetCount := 0
	for i, updateCol2Expr := range dmlCtx.updateCol2Expr {
		if len(updateCol2Expr) > 0 {
			targetAliases[i] = dmlCtx.aliases[i]
			updatedTargetCount++
		}
	}
	if err = validateUpdateTargetSubqueries(
		builder.compCtx, stmt, dmlCtx.objRefs, dmlCtx.tableDefs, targetAliases,
	); err != nil {
		return 0, err
	}
	if err = validateRepeatedPhysicalTargetPrimaryKeyUpdate(builder.GetContext(), dmlCtx); err != nil {
		return 0, err
	}
	if err = builder.enableDMLTargetRewrites(bindCtx, dmlCtx.updateRewrites, dmlCtx.updateCol2Expr); err != nil {
		return 0, err
	}
	if stmt.HasReturning() {
		if len(dmlCtx.tableDefs) != 1 {
			return 0, returningNotSupported(builder, "multi-table UPDATE")
		}
		if err = validateReturningTarget(builder, dmlCtx.tableDefs[0], dmlCtx.objRefs[0]); err != nil {
			return 0, err
		}
	}
	// Mirror the INSERT forward path: record the statement's own IGNORE bit so
	// shared radix-cast binding routes the write policy correctly (the builder
	// outlives every RHS bind of this UPDATE). Record the write-statement kind
	// itself too, so PREPARE-time binding selects the same conversions.
	builder.isUpdateIgnore = stmt.Ignore
	builder.isBindingDMLWrite = true
	onDuplicateAction := plan.Node_FAIL
	if stmt.Ignore {
		onDuplicateAction = plan.Node_IGNORE
	}

	var selectList []tree.SelectExpr
	oldColName2Idx := make(map[string]int32)
	newColName2Idx := make(map[string]int32)
	updateAutoIncrCols := make([]bool, len(dmlCtx.aliases))
	colOffsets := make([]int32, len(dmlCtx.aliases))
	updateNumericTargets := make(map[int32]Type)
	updateMysqlSpecialTargets := make(map[int32]Type)
	inlineIrregularIndexes := make([][]*plan.IndexDef, len(dmlCtx.aliases))
	// MySQL guarantees left-to-right evaluation only for single-table UPDATE.
	// Keep the existing simultaneous projection path for multi-target and UPDATE
	// FROM statements, whose assignment order is not guaranteed by MySQL.
	hasOnUpdateColumn := len(dmlCtx.tableDefs) == 1 && len(dmlCtx.tableDefs[0].Cols) > 0 &&
		slices.IndexFunc(dmlCtx.tableDefs[0].Cols, func(col *plan.ColDef) bool {
			return col != nil && col.OnUpdate != nil && col.OnUpdate.Expr != nil
		}) >= 0
	sequentialAssignments := !updateHasMultipleSourceTables(stmt) && len(dmlCtx.tableDefs) == 1 &&
		len(dmlCtx.updateAssignments) == 1 &&
		(len(dmlCtx.updateAssignments[0]) > 1 || hasOnUpdateColumn) && stmt.From == nil
	sequentialExprs := make([][]UpdateAssignment, len(dmlCtx.aliases))

	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		tableDef := dmlCtx.tableDefs[i]
		if err := validateTableRegularIndexPrefixMetadata(tableDef); err != nil {
			return 0, err
		}
		colOffsets[i] = int32(len(selectList))
		useColInPartExpr := make(map[string]bool)

		// append  table.* to project list
		for _, col := range tableDef.Cols {
			oldColName2Idx[alias+"."+col.Name] = int32(len(selectList))
			e := tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(col.Name, 1))
			bindCtx.markDMLPhysicalRef(e)
			if isEnumOrSetPlanType(&col.Typ) {
				// DML row images keep the storage ordinal/bitmap, including
				// ENUM members that share an empty display string.
				if bindCtx.physicalMySQLSpecialRefs == nil {
					bindCtx.physicalMySQLSpecialRefs = make(map[*tree.UnresolvedName]struct{})
				}
				bindCtx.physicalMySQLSpecialRefs[e] = struct{}{}
			}
			if col.GeneratedCol != nil {
				if bindCtx.physicalGeneratedRefs == nil {
					bindCtx.physicalGeneratedRefs = make(map[*tree.UnresolvedName]struct{})
				}
				bindCtx.physicalGeneratedRefs[e] = struct{}{}
			}
			selectList = append(selectList, tree.SelectExpr{
				Expr: e,
			})
		}

		var unsupportedIrregularRoute bool
		inlineIrregularIndexes[i], unsupportedIrregularRoute, err = classifyIrregularIndexesForUpdate(
			tableDef, withSelfForeignKeyActionColumns(tableDef, dmlCtx.updateCol2Expr[i]))
		if err != nil {
			return 0, err
		}
		if unsupportedIrregularRoute {
			return 0, newRejectedUpdatePlannerRouteError(
				updateRouteReasonIrregularIndex,
				moerr.NewUnsupportedDML(builder.GetContext(), "update vector/full-text index"),
			)
		}
		validIndexes, _ := getValidIndexes(tableDef)
		tableDef.Indexes = validIndexes

		checkGeneratedAssignment := func(assignment UpdateAssignment) (bool, error) {
			for _, col := range tableDef.Cols {
				if col.Name != assignment.Column || col.GeneratedCol == nil {
					continue
				}
				if generatedColumnDefaultAssignment(col, assignment.Expr) {
					return true, nil
				}
				return true, moerr.NewInvalidInputf(builder.compCtx.GetContext(), "the value specified for generated column '%s' in table '%s' is not allowed", assignment.Column, tableDef.Name)
			}
			return false, nil
		}

		updateAssignments := dmlCtx.updateAssignments[i]
		if !sequentialAssignments {
			// The nonsequential path keeps only the last assignment per column.
			// Validate the original occurrences first so a later DEFAULT cannot
			// hide an invalid write to a generated column.
			if len(updateAssignments) > len(dmlCtx.updateCol2Expr[i]) {
				for _, assignment := range updateAssignments {
					if _, err := checkGeneratedAssignment(assignment); err != nil {
						return 0, err
					}
				}
			}
			updateAssignments = make([]UpdateAssignment, 0, len(dmlCtx.updateCol2Expr[i]))
			for colName := range dmlCtx.updateCol2Expr[i] {
				updateAssignments = append(updateAssignments, UpdateAssignment{
					Column: colName,
					Expr:   dmlCtx.updateCol2Expr[i][colName],
				})
			}
		}
		for _, assignment := range updateAssignments {
			colName := assignment.Column
			updateExpr := assignment.Expr
			isGenCol, err := checkGeneratedAssignment(assignment)
			if err != nil {
				return 0, err
			}
			if isGenCol {
				// SET generated_col = DEFAULT is allowed and is not a write.
				delete(dmlCtx.updateCol2Expr[i], colName)
				continue
			}

			if !dmlCtx.updatePartCol[i] {
				if _, ok := useColInPartExpr[colName]; ok {
					dmlCtx.updatePartCol[i] = true
				}
			}

			deferNumericContext := false
			_, columnAssignment := unwrapParenExpr(updateExpr).(*tree.UnresolvedName)
			for _, colDef := range tableDef.Cols {
				if colDef.Name == colName {
					deferNumericContext = builder.deferSetUpdateNumericContext(colDef.Typ, updateExpr)

					if colDef.Typ.AutoIncr {
						if constExpr, ok := updateExpr.(*tree.NumVal); ok {
							if constExpr.ValType == tree.P_null {
								return 0, moerr.NewBadNullError(builder.compCtx.GetContext(), colName)
							}
						}

						updateAutoIncrCols[i] = true
					}
				}
			}

			if sequentialAssignments {
				sequentialExprs[i] = append(sequentialExprs[i], UpdateAssignment{
					Column: colName,
					Expr:   updateExpr,
				})
				continue
			}

			oldPos := oldColName2Idx[alias+"."+colName]
			unwrappedUpdate := unwrapParenExpr(updateExpr)
			_, isColumnAssignment := unwrappedUpdate.(*tree.UnresolvedName)
			defVal, isDefaultFunc := unwrappedUpdate.(*tree.DefaultVal)
			isDefaultFunc = isDefaultFunc && defVal.Expr != nil
			if isDefaultFunc {
				isColumnAssignment = true
			}
			if typ := tableDef.Cols[tableDef.Name2ColIndex[colName]].Typ; (useNumericAssignmentContext(typ, stmt.Ignore) ||
				columnAssignment && isEnumOrSetPlanType(&typ) ||
				isDefaultFunc && isNumericAssignmentTarget(typ)) && !deferNumericContext && !isPreparedAssignmentParam(builder, updateExpr) {
				updateNumericTargets[oldPos] = typ
			} else if isColumnAssignment && isEnumOrSetPlanType(&typ) {
				updateMysqlSpecialTargets[oldPos] = typ
			}
			newColName2Idx[alias+"."+colName] = oldPos
			oldColName2Idx[alias+"."+colName] = int32(len(selectList))
			oldColumn := tree.NewUnresolvedName(tree.NewCStr(alias, bindCtx.lower), tree.NewCStr(colName, 1))
			bindCtx.markDMLPhysicalRef(oldColumn)
			if typ := tableDef.Cols[tableDef.Name2ColIndex[colName]].Typ; isEnumOrSetPlanType(&typ) {
				bindCtx.physicalMySQLSpecialRefs[oldColumn] = struct{}{}
			}
			selectList = append(selectList, tree.SelectExpr{Expr: oldColumn})
			selectList[oldPos] = tree.SelectExpr{Expr: updateExpr}
		}
	}
	coalesceRepeatedPhysicalTargetIrregularIndexes(dmlCtx, inlineIrregularIndexes)
	// Merge target table list with PostgreSQL-style FROM sources so that the
	// inner SELECT can resolve column references against both, while dmlCtx
	// still tracks only the target tables. buildFrom requires a single
	// TableExpr, so cross-join target and the FROM-clause join tree here.
	selectFromTables := stmt.Tables
	var targetScope *updateTargetScope
	if stmt.From != nil && len(stmt.From.Tables) > 0 {
		joined := tree.TableExpr(stmt.Tables[0])
		for _, src := range stmt.From.Tables {
			join := &tree.JoinTableExpr{Left: joined, Right: src, JoinType: tree.JOIN_TYPE_CROSS}
			if targetScope == nil {
				targetScope = &updateTargetScope{join: join}
			}
			joined = join
		}
		selectFromTables = tree.TableExprs{joined}
	}

	selectAst := &tree.Select{
		Select: &tree.SelectClause{
			Exprs: selectList,
			From: &tree.From{
				Tables: selectFromTables,
			},
			Where: stmt.Where,
		},
		OrderBy:       stmt.OrderBy,
		Limit:         stmt.Limit,
		With:          stmt.With,
		RewriteOption: stmt.RewriteOption,
	}
	bindCtx.numericProjectionTypes = make([]Type, len(selectList))
	for pos, typ := range updateNumericTargets {
		bindCtx.numericProjectionTypes[pos] = typ
	}
	if len(updateMysqlSpecialTargets) > 0 {
		bindCtx.mysqlSpecialProjectionTypes = make([]Type, len(selectList))
		for pos, typ := range updateMysqlSpecialTargets {
			bindCtx.mysqlSpecialProjectionTypes[pos] = typ
		}
	}

	previousScope := builder.updateTargetScope
	builder.updateTargetScope = targetScope
	defer func() { builder.updateTargetScope = previousScope }()
	lastNodeID, err := builder.bindSelect(selectAst, bindCtx, false)
	if err != nil {
		return 0, err
	}
	if err = validateUpdateAssignmentTargets(builder, bindCtx, targetScope, dmlCtx, stmt); err != nil {
		return 0, err
	}

	selectNode := builder.qry.Nodes[lastNodeID]
	selectNodeTag := selectNode.BindingTags[0]
	orderPos := int32(-1)
	if !stmt.Ignore && len(dmlCtx.tableDefs) == 1 && !updateHasMultipleSourceTables(stmt) && stmt.From == nil {
		tableDef := dmlCtx.tableDefs[0]
		keyChanged, keyErr := singleTableUpdateMayChangeUniqueKey(builder.GetContext(), tableDef, dmlCtx.updateCol2Expr[0])
		if keyErr != nil {
			return 0, keyErr
		}
		if keyChanged {
			oldPK := oldColName2Idx[dmlCtx.aliases[0]+"."+tableDef.Pkey.PkeyColName]
			orderPos, err = builder.appendUpdateKeyOrder(bindCtx, selectNode, oldPK)
			if err != nil {
				return 0, err
			}
		}
	}
	if sequentialAssignments {
		lastNodeID, selectNode, selectNodeTag, err = builder.appendSequentialSingleTableUpdateAssignments(
			bindCtx,
			lastNodeID,
			selectNode,
			selectNodeTag,
			dmlCtx.tableDefs[0],
			dmlCtx.aliases[0],
			sequentialExprs[0],
			stmt.Ignore,
			orderPos,
			oldColName2Idx,
			newColName2Idx,
		)
		if err != nil {
			return 0, err
		}
		if orderPos >= 0 {
			orderPos += int32(len(dmlCtx.tableDefs[0].Cols))
		}
	}
	isMultiTargetUpdate := updatedTargetCount > 1
	if isMultiTargetUpdate {
		if builder.updateTargetScans == nil {
			builder.updateTargetScans = make(map[int32]struct{})
		}
		for i, alias := range dmlCtx.aliases {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			rowIDPos := oldColName2Idx[alias+"."+catalog.Row_ID]
			if col := selectNode.ProjectList[rowIDPos].GetCol(); col != nil {
				if scanID, ok := builder.tag2NodeID[col.RelPos]; ok {
					builder.updateTargetScans[scanID] = struct{}{}
				}
			}
		}
	}
	targetBranchActivePos := make([]int32, len(dmlCtx.aliases))
	targetRowNumberPos := make([]int32, len(dmlCtx.aliases))
	for i := range targetBranchActivePos {
		targetBranchActivePos[i] = -1
		targetRowNumberPos[i] = -1
	}
	if isMultiTargetUpdate {
		for i, alias := range dmlCtx.aliases {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			identityPos := oldColName2Idx[alias+"."+catalog.Row_ID]
			activeExpr, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"isnotnull",
				[]*plan.Expr{DeepCopyExpr(selectNode.ProjectList[identityPos])},
			)
			if buildErr != nil {
				return 0, buildErr
			}
			targetBranchActivePos[i] = int32(len(selectNode.ProjectList))
			selectNode.ProjectList = append(selectNode.ProjectList, activeExpr)
			lastNodeID, targetRowNumberPos[i], err = builder.appendTargetRowNumberBelowAssignmentProject(
				bindCtx,
				lastNodeID,
				selectNode,
				identityPos,
			)
			if err != nil {
				return 0, err
			}
		}
	}
	hasReadOnlyUpdateSource := dmlCtx.hasReadOnlySource || len(dmlCtx.aliases) > updatedTargetCount
	guardTargetAssignmentEvaluation := isMultiTargetUpdate || hasReadOnlyUpdateSource
	// Normalize explicit values before automatic columns consume them. Joined
	// assignments still bind against the original row; sequential assignments
	// have already been materialized by their shared normalization owner.
	castStoredValue := func(expr *plan.Expr, typ plan.Type) (*plan.Expr, error) {
		if isEnumPlanType(&typ) {
			return funcCastForEnumType(builder.GetContext(), expr, typ)
		}
		if isSetPlanType(&typ) {
			return funcCastForSetType(builder.GetContext(), expr, typ)
		}
		if isGeometryPlanType(&typ) {
			return funcCastForGeometryType(builder.GetContext(), expr, typ)
		}
		return expr, nil
	}
	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}
		tableDef := dmlCtx.tableDefs[i]
		for _, col := range tableDef.Cols {
			qualifiedName := alias + "." + col.Name
			if newPos, updated := newColName2Idx[qualifiedName]; updated && !sequentialAssignments {
				rhs := selectNode.ProjectList[newPos]
				var oldValues map[int32]*plan.Expr
				if isDefaultValExpr(rhs) {
					oldValues = make(map[int32]*plan.Expr, len(tableDef.Cols))
					for colIdx, refCol := range tableDef.Cols {
						if oldPos, exists := oldColName2Idx[alias+"."+refCol.Name]; exists {
							oldValues[int32(colIdx)] = selectNode.ProjectList[oldPos]
						}
					}
				}
				selectNode.ProjectList[newPos], err = builder.normalizeUpdateAssignment(
					rhs, col, tableDef, oldValues, stmt.Ignore, !guardTargetAssignmentEvaluation)
				if err != nil {
					return 0, err
				}
			}
			// Index maintenance and comparisons consume the stored special-type
			// domain, not its scan-time VARCHAR display representation.
			oldPos := oldColName2Idx[qualifiedName]
			selectNode.ProjectList[oldPos], err = castStoredValue(selectNode.ProjectList[oldPos], col.Typ)
			if err != nil {
				return 0, err
			}
		}
	}

	// Guard the entire conversion/legacy expression before materialization.
	// Reuse the same selector owner for explicit and automatic values, while
	// avoiding a second guard around already-materialized explicit values.
	guardAssignments := func(assignments map[string]int32, publishBranchActive bool) error {
		if !guardTargetAssignmentEvaluation {
			return nil
		}
		for i, alias := range dmlCtx.aliases {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			targetSelected, buildErr := builder.buildTargetSelectedBelowAssignmentProject(
				selectNode, oldColName2Idx[alias+"."+catalog.Row_ID], targetRowNumberPos[i])
			if buildErr != nil {
				return buildErr
			}
			for _, col := range dmlCtx.tableDefs[i].Cols {
				qualifiedName := alias + "." + col.Name
				newPos, updated := assignments[qualifiedName]
				if !updated {
					continue
				}
				oldPos, exists := oldColName2Idx[qualifiedName]
				if !exists {
					continue
				}
				selectNode.ProjectList[newPos], buildErr = builder.guardTargetLocalExpr(
					targetSelected, selectNode.ProjectList[newPos], selectNode.ProjectList[oldPos])
				if buildErr != nil {
					return buildErr
				}
			}
			if publishBranchActive && targetBranchActivePos[i] >= 0 {
				selectNode.ProjectList[targetBranchActivePos[i]] = DeepCopyExpr(targetSelected)
			}
		}
		return nil
	}
	if err = guardAssignments(newColName2Idx, true); err != nil {
		return 0, err
	}

	// Keep explicit OLD/NEW positions stable before automatic columns append
	// OLD copies and change the working maps.
	changedRowsOldColName2Idx := maps.Clone(oldColName2Idx)
	changedRowsNewColName2Idx := maps.Clone(newColName2Idx)
	targetCounts := physicalTargetUpdateCounts(dmlCtx)
	// A single generated target's automatic predicate must see the selected
	// row after UPDATE FROM/source dedup, not a discarded joined candidate.
	// Tables without generated columns retain their existing projection path.
	deferSingleGeneratedAutomatic := false
	if !isMultiTargetUpdate {
		for i, alias := range dmlCtx.aliases {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			tableDef := dmlCtx.tableDefs[i]
			hasGenerated := slices.ContainsFunc(tableDef.Cols, func(col *plan.ColDef) bool { return col.GeneratedCol != nil })
			if hasGenerated {
				for _, col := range tableDef.Cols {
					if _, assigned := newColName2Idx[alias+"."+col.Name]; !assigned && col.OnUpdate != nil && col.OnUpdate.Expr != nil {
						deferSingleGeneratedAutomatic = true
						break
					}
				}
			}
		}
	}
	appendAutomaticAssignments := func(guard bool) error {
		changedPredicates := make(map[string]*plan.Expr)
		needsAutomaticConsumer := false
		for i, alias := range dmlCtx.aliases {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			for _, col := range dmlCtx.tableDefs[i].Cols {
				_, assigned := newColName2Idx[alias+"."+col.Name]
				if assigned || col.OnUpdate == nil || col.OnUpdate.Expr == nil {
					continue
				}
				needsAutomaticConsumer = true
				predicate, predicateErr := builder.makeUpdateChangedRowsPredicate(
					alias, selectNode, selectNodeTag, changedRowsOldColName2Idx, changedRowsNewColName2Idx, true)
				if predicateErr != nil {
					return predicateErr
				}
				// A repeated physical target is normalized by its candidate/final
				// merge. Every other target uses the same generated-row decision
				// directly on its selected explicit image.
				tableDef := dmlCtx.tableDefs[i]
				if targetCounts[tableDef.TblId] == 1 && slices.ContainsFunc(tableDef.Cols, func(col *plan.ColDef) bool { return col.GeneratedCol != nil }) {
					colRef := func(pos int32) *plan.Expr {
						return &plan.Expr{Typ: selectNode.ProjectList[pos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectNodeTag, ColPos: pos}}}
					}
					userValues := make(map[string]*plan.Expr)
					for _, inputCol := range tableDef.Cols {
						if pos, ok := newColName2Idx[alias+"."+inputCol.Name]; ok {
							userValues[inputCol.Name] = colRef(pos)
						}
					}
					predicate, predicateErr = builder.addMergedGeneratedImageChanges(tableDef, func(name string) *plan.Expr {
						return colRef(oldColName2Idx[alias+"."+name])
					}, userValues, predicate, stmt.Ignore)
					if predicateErr != nil {
						return predicateErr
					}
				}
				changedPredicates[alias] = predicate
				break
			}
		}
		if needsAutomaticConsumer {
			projectList := make([]*plan.Expr, len(selectNode.ProjectList))
			for pos, expr := range selectNode.ProjectList {
				projectList[pos] = &plan.Expr{Typ: expr.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: selectNodeTag, ColPos: int32(pos),
				}}}
			}
			selectNodeTag = builder.genNewBindTag()
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_PROJECT, Children: []int32{lastNodeID},
				ProjectList: projectList, BindingTags: []int32{selectNodeTag},
			}, bindCtx)
			selectNode = builder.qry.Nodes[lastNodeID]
		}

		automaticAssignments := make(map[string]int32)
		for i, alias := range dmlCtx.aliases {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			for _, col := range dmlCtx.tableDefs[i].Cols {
				qualifiedName := alias + "." + col.Name
				if _, assigned := newColName2Idx[qualifiedName]; assigned || col.OnUpdate == nil || col.OnUpdate.Expr == nil {
					continue
				}
				newDefExpr, bindErr := builder.bindUpdateAutomaticValue(col, stmt.Ignore)
				if bindErr != nil {
					return bindErr
				}
				oldPos := oldColName2Idx[qualifiedName]
				newPos := oldPos
				if sequentialAssignments {
					newPos = dmlCtx.tableDefs[i].Name2ColIndex[col.Name]
				}
				if changed := changedPredicates[alias]; changed != nil {
					newDefExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{
						DeepCopyExpr(changed), newDefExpr, DeepCopyExpr(selectNode.ProjectList[oldPos]),
					})
					if err != nil {
						return err
					}
				}
				newColName2Idx[qualifiedName] = newPos
				automaticAssignments[qualifiedName] = newPos
				if !sequentialAssignments {
					oldColName2Idx[qualifiedName] = int32(len(selectNode.ProjectList))
					selectNode.ProjectList = append(selectNode.ProjectList, DeepCopyExpr(selectNode.ProjectList[oldPos]))
				}
				selectNode.ProjectList[newPos] = newDefExpr
			}
		}
		if guard {
			if guardErr := guardAssignments(automaticAssignments, false); guardErr != nil {
				return guardErr
			}
		}
		return nil

	}
	if !deferSingleGeneratedAutomatic {
		if err = appendAutomaticAssignments(true); err != nil {
			return 0, err
		}
	}

	if !isMultiTargetUpdate && hasReadOnlyUpdateSource {
		for i, alias := range dmlCtx.aliases {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			rowIDPos, ok := oldColName2Idx[alias+"."+catalog.Row_ID]
			if !ok {
				return 0, moerr.NewInternalErrorf(
					builder.GetContext(),
					"bind update err, can not find row_id for target %s",
					alias,
				)
			}
			eligible, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"isnotnull",
				[]*plan.Expr{{
					Typ: selectNode.ProjectList[rowIDPos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: rowIDPos,
					}},
				}},
			)
			if buildErr != nil {
				return 0, buildErr
			}
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType:        plan.Node_FILTER,
				Children:        []int32{lastNodeID},
				FilterList:      []*plan.Expr{eligible},
				ProjectList:     getProjectionByLastNodeIfAvailable(builder, lastNodeID),
				FilterIsBarrier: true,
			}, bindCtx)
			break
		}
	}

	assignedColsByTarget := collectPhysicalTargetAssignedCols(dmlCtx, newColName2Idx)
	deferRepeatedPhysicalTargetMerge := false
	var greedyUniqueTables map[uint64]int
	if stmt.Ignore {
		greedyUniqueTables = physicalTargetUpdateCounts(dmlCtx)
		for _, aliases := range greedyUniqueTables {
			if aliases > 1 {
				deferRepeatedPhysicalTargetMerge = true
				break
			}
		}
	}
	generatedOwnerByTableID := make(map[uint64]int)
	physicalTargetActivePos := append([]int32(nil), targetBranchActivePos...)
	lastNodeID, selectNode, selectNodeTag, err = builder.mergeSamePhysicalTargetAssignments(
		bindCtx,
		lastNodeID,
		selectNode,
		selectNodeTag,
		dmlCtx,
		oldColName2Idx,
		newColName2Idx,
		targetBranchActivePos,
		assignedColsByTarget,
		colOffsets,
		!deferRepeatedPhysicalTargetMerge,
		deferRepeatedPhysicalTargetMerge,
		false,
	)
	if err != nil {
		return 0, err
	}

	// These post-UNION selectors are needed by early checks. They are replaced
	// by physical-target selectors after the deferred merge.
	admissionRankStart := int32(len(selectNode.ProjectList))
	if isMultiTargetUpdate {
		for i, alias := range dmlCtx.aliases {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}
			rowIDPos, ok := oldColName2Idx[alias+"."+catalog.Row_ID]
			if !ok {
				return 0, moerr.NewInternalErrorf(
					builder.GetContext(),
					"bind update err, can not find row_id for target %s",
					alias,
				)
			}
			lastNodeID, selectNode, selectNodeTag, targetRowNumberPos[i], err =
				builder.appendTargetRowNumberNode(
					bindCtx,
					lastNodeID,
					selectNode,
					selectNodeTag,
					rowIDPos,
					targetBranchActivePos[i],
				)
			if err != nil {
				return 0, err
			}
		}
	}
	admissionRankEnd := int32(len(selectNode.ProjectList))
	if isMultiTargetUpdate && !deferRepeatedPhysicalTargetMerge {
		targetsByTableID := make(map[uint64][]int)
		physicalTableOrder := make([]uint64, 0, len(dmlCtx.tableDefs))
		for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
			if len(updateCols) == 0 {
				continue
			}
			tableID := dmlCtx.tableDefs[targetIdx].TblId
			if len(targetsByTableID[tableID]) == 0 {
				physicalTableOrder = append(physicalTableOrder, tableID)
			}
			targetsByTableID[tableID] = append(targetsByTableID[tableID], targetIdx)
		}
		groupActiveProject := make([]*plan.Expr, len(selectNode.ProjectList))
		for pos, expr := range selectNode.ProjectList {
			groupActiveProject[pos] = &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: selectNodeTag, ColPos: int32(pos),
				}},
			}
		}
		appendedGroupActive := false
		for _, tableID := range physicalTableOrder {
			targets := targetsByTableID[tableID]
			if len(targets) < 2 {
				continue
			}
			var groupActive *plan.Expr
			for _, targetIdx := range targets {
				activePos := targetBranchActivePos[targetIdx]
				active := &plan.Expr{
					Typ: selectNode.ProjectList[activePos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: selectNodeTag, ColPos: activePos,
					}},
				}
				if groupActive == nil {
					groupActive = active
					continue
				}
				groupActive, err = BindFuncExprImplByPlanExpr(
					builder.GetContext(), "or", []*plan.Expr{groupActive, active})
				if err != nil {
					return 0, err
				}
			}
			groupActivePos := int32(len(groupActiveProject))
			groupActiveProject = append(groupActiveProject, groupActive)
			for _, targetIdx := range targets {
				physicalTargetActivePos[targetIdx] = groupActivePos
			}
			appendedGroupActive = true
		}
		if appendedGroupActive {
			groupActiveTag := builder.genNewBindTag()
			selectNode = &plan.Node{
				NodeType: plan.Node_PROJECT, Children: []int32{lastNodeID},
				ProjectList: groupActiveProject, BindingTags: []int32{groupActiveTag},
			}
			lastNodeID = builder.appendNode(selectNode, bindCtx)
			selectNodeTag = groupActiveTag
			for _, tableID := range physicalTableOrder {
				targets := targetsByTableID[tableID]
				if len(targets) < 2 {
					continue
				}
				ownerIdx := targets[0]
				rowIDPos := oldColName2Idx[dmlCtx.aliases[ownerIdx]+"."+catalog.Row_ID]
				var groupRowNumberPos int32
				lastNodeID, selectNode, selectNodeTag, groupRowNumberPos, err =
					builder.appendTargetRowNumberNode(
						bindCtx,
						lastNodeID,
						selectNode,
						selectNodeTag,
						rowIDPos,
						physicalTargetActivePos[ownerIdx],
					)
				if err != nil {
					return 0, err
				}
				for _, targetIdx := range targets {
					targetRowNumberPos[targetIdx] = groupRowNumberPos
				}
			}
		}
	}
	if !isMultiTargetUpdate && updateHasMultipleSourceTables(stmt) {
		lastNodeID, selectNode, selectNodeTag, err = builder.appendUpdateFromDedupNode(
			bindCtx, lastNodeID, selectNode, selectNodeTag, dmlCtx, oldColName2Idx, newColName2Idx)
		if err != nil {
			return 0, err
		}
	}
	if deferSingleGeneratedAutomatic {
		if err = appendAutomaticAssignments(false); err != nil {
			return 0, err
		}
		assignedColsByTarget = collectPhysicalTargetAssignedCols(dmlCtx, newColName2Idx)
	}

	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		tableDef := dmlCtx.tableDefs[i]
		if deferRepeatedPhysicalTargetMerge {
			if _, exists := generatedOwnerByTableID[tableDef.TblId]; exists {
				continue
			}
			generatedOwnerByTableID[tableDef.TblId] = i
		}

		// Recompute generated columns after UPDATE FROM dedup so generated
		// expressions read the same deduped base values that will be written.
		for _, col := range tableDef.Cols {
			if col.GeneratedCol == nil {
				continue
			}
			genExpr, err := builder.applyGeneratedColumnAssignmentCast(
				DeepCopyExpr(col.GeneratedCol.Expr),
				stmt.Ignore,
			)
			if err != nil {
				return 0, err
			}
			genExpr = substituteColRefsInExpr(genExpr, selectNode.ProjectList, colOffsets[i])

			oldPos := oldColName2Idx[alias+"."+col.Name]
			newPos := oldPos
			if sequentialAssignments {
				// The first half is the current row; the second half is the
				// physical OLD image required by index maintenance.
				newPos = tableDef.Name2ColIndex[col.Name]
			}
			newColName2Idx[alias+"."+col.Name] = newPos
			if assignedColsByTarget[i] == nil {
				assignedColsByTarget[i] = make(map[string]struct{})
			}
			assignedColsByTarget[i][col.Name] = struct{}{}
			if !sequentialAssignments {
				oldColName2Idx[alias+"."+col.Name] = int32(len(selectNode.ProjectList))
				selectNode.ProjectList = append(selectNode.ProjectList, DeepCopyExpr(selectNode.ProjectList[oldPos]))
			}
			selectNode.ProjectList[newPos] = genExpr
			if isMultiTargetUpdate {
				targetSelected, buildErr := builder.buildTargetSelectedBelowAssignmentProject(
					selectNode,
					oldColName2Idx[alias+"."+catalog.Row_ID],
					targetRowNumberPos[i],
				)
				if buildErr != nil {
					return 0, buildErr
				}
				selectNode.ProjectList[oldPos], buildErr = builder.guardTargetLocalExpr(
					targetSelected,
					selectNode.ProjectList[oldPos],
					selectNode.ProjectList[oldColName2Idx[alias+"."+col.Name]],
				)
				if buildErr != nil {
					return 0, buildErr
				}
			}
		}
	}
	mayDependOnForeignKeys, err := builder.updateMayDependOnForeignKeys(
		bindCtx, dmlCtx, newColName2Idx)
	if err != nil {
		return 0, err
	}
	if mayDependOnForeignKeys {
		// The plan shape and planner route depend on foreign_key_checks.
		// Preserve that dependency even while checks are disabled so prepared
		// and generic plan caches rebuild after either session-state transition.
		builder.qry.HasForeignKeyAction = true
	}
	for i, tableDef := range dmlCtx.tableDefs {
		if updateAutoIncrCols[i] {
			rowIDPos := oldColName2Idx[dmlCtx.aliases[i]+"."+catalog.Row_ID]
			preInsertTag := builder.genNewBindTag()
			preInsertProject := make([]*plan.Expr, len(selectNode.ProjectList))
			for pos, expr := range selectNode.ProjectList {
				preInsertProject[pos] = &plan.Expr{
					Typ: expr.Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: int32(pos),
					}},
				}
			}
			preInsertNode := &plan.Node{
				NodeType:    plan.Node_PRE_INSERT,
				Children:    []int32{lastNodeID},
				ProjectList: preInsertProject,
				BindingTags: []int32{preInsertTag},
				PreInsertCtx: &plan.PreInsertCtx{
					Ref:                dmlCtx.objRefs[i],
					TableDef:           tableDef,
					HasAutoCol:         true,
					ColOffset:          colOffsets[i],
					IsNewUpdate:        true,
					HasTargetSelector:  targetRowNumberPos[i] >= 0,
					TargetRowNumberCol: targetRowNumberPos[i],
					TargetActiveCol:    targetBranchActivePos[i],
					TargetRowIdCol:     rowIDPos,
				},
			}
			lastNodeID = builder.appendNode(preInsertNode, bindCtx)
			selectNode = preInsertNode
			selectNodeTag = preInsertTag
		}
	}

	if guardTargetAssignmentEvaluation {
		lastNodeID, err = builder.appendSelectedTargetNotNullAssertions(
			bindCtx,
			dmlCtx,
			lastNodeID,
			selectNodeTag,
			selectNode,
			oldColName2Idx,
			newColName2Idx,
			targetRowNumberPos,
			targetBranchActivePos,
		)
		if err != nil {
			return 0, err
		}
	}

	if err = builder.validateDistinctUpdateForeignKeyMutationTargets(
		bindCtx, dmlCtx, newColName2Idx); err != nil {
		return 0, err
	}

	for i, tableDef := range dmlCtx.tableDefs {
		// The repeated-table candidate owns CHECK and the admission checks
		// that follow it.
		if len(dmlCtx.updateCol2Expr[i]) == 0 || greedyUniqueTables[tableDef.TblId] > 1 && len(tableDef.Checks) != 0 {
			continue
		}
		asyncColumns := asyncDatalinkUpdateColumns(dmlCtx, i, newColName2Idx)
		if len(tableDef.Checks) == 0 && len(asyncColumns) == 0 {
			continue
		}
		alias := dmlCtx.aliases[i]
		var targetEligible *plan.Expr
		if targetRowNumberPos[i] >= 0 {
			targetEligible, err = builder.buildTargetSelectedExpr(
				selectNodeTag,
				selectNode,
				targetRowNumberPos[i],
				targetBranchActivePos[i],
			)
			if err != nil {
				return 0, err
			}
		} else {
			selectorPos, found := oldColName2Idx[alias+"."+catalog.Row_ID]
			if !found {
				return 0, moerr.NewInternalErrorf(
					builder.GetContext(),
					"bind update err, can not find row_id for target %s",
					alias,
				)
			}
			selectorCol := &plan.Expr{
				Typ: selectNode.ProjectList[selectorPos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: selectorPos,
				}},
			}
			targetEligible, err = BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"isnotnull",
				[]*plan.Expr{selectorCol},
			)
			if err != nil {
				return 0, err
			}
		}
		lastNodeID, err = appendCheckConstraintPlanWithColLookupAndEligibility(
			builder,
			bindCtx,
			tableDef,
			lastNodeID,
			selectNodeTag,
			func(colName string) (int32, bool) {
				qualifiedName := alias + "." + colName
				if colPos, updated := newColName2Idx[qualifiedName]; updated {
					return colPos, true
				}
				colPos, found := oldColName2Idx[qualifiedName]
				return colPos, found
			},
			stmt.Ignore,
			targetEligible,
		)
		if err != nil {
			return 0, err
		}

		lastNodeID, err = appendAsyncDatalinkAdmission(builder, bindCtx, tableDef, asyncColumns, lastNodeID, selectNodeTag, func(name string) (int32, bool) {
			key := alias + "." + name
			if pos, ok := newColName2Idx[key]; ok {
				return pos, true
			}
			pos, ok := oldColName2Idx[key]
			return pos, ok
		}, targetEligible)
		if err != nil {
			return 0, err
		}
	}

	foreignKeyChecksEnabled, err := IsForeignKeyChecksEnabled(builder.compCtx)
	if err != nil {
		return 0, err
	}
	// Each writable target has its own selected rows in the shared stream.
	// Under IGNORE, use the rows that survive key admission for FK checks
	// and actions as well as for the writer.
	fkAfterDedup := stmt.Ignore && mayDependOnForeignKeys && foreignKeyChecksEnabled
	appendForeignKeyChecks := func() error {
		if !foreignKeyChecksEnabled {
			return nil
		}
		var checkErr error
		lastNodeID, selectNodeTag, selectNode, checkErr = builder.appendUpdateForeignKeyChecks(
			bindCtx,
			dmlCtx,
			lastNodeID,
			selectNodeTag,
			selectNode,
			oldColName2Idx,
			newColName2Idx,
			targetRowNumberPos,
			targetBranchActivePos,
			physicalTargetActivePos,
			deferRepeatedPhysicalTargetMerge,
			orderPos,
		)
		return checkErr
	}

	if !fkAfterDedup {
		if err := appendForeignKeyChecks(); err != nil {
			return 0, err
		}
	}
	if stmt.HasReturning() {
		tableDef := dmlCtx.tableDefs[0]
		alias := dmlCtx.aliases[0]
		if affectedRowsCol, ok := builder.updateAffectedRowsCols[tableDef.TblId]; ok {
			builder.returningFilterPos = affectedRowsCol.pos
		}
		colPos := make(map[string]int32, len(tableDef.Cols))
		for _, col := range tableDef.Cols {
			qualifiedName := alias + "." + col.Name
			pos, ok := oldColName2Idx[qualifiedName]
			if !ok {
				return 0, moerr.NewInternalErrorf(
					builder.GetContext(), "DML RETURNING cannot locate old image column %s", col.Name,
				)
			}
			if newPos, ok := newColName2Idx[qualifiedName]; ok {
				pos = newPos
			}
			colPos[strings.ToLower(col.Name)] = pos
		}
		lastNodeID = builder.materializeReturningSource(
			bindCtx, lastNodeID, selectNodeTag, tableDef, tableDef.Name, alias, colPos,
		)
		selectNode = builder.qry.Nodes[lastNodeID]
		selectNodeTag = selectNode.BindingTags[0]
	}

	idxScanNodes := make([][]*plan.Node, len(dmlCtx.tableDefs))
	pkNeedUpdate := make([]bool, len(dmlCtx.tableDefs))
	idxNeedUpdate := make([][]bool, len(dmlCtx.tableDefs))
	aliasIdxNeedConstraintCheck := make([][]bool, len(dmlCtx.tableDefs))
	updatePkOrUk := false

	for i, tableDef := range dmlCtx.tableDefs {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		alias := dmlCtx.aliases[i]

		for _, colName := range tableDef.Pkey.Names {
			if _, ok := newColName2Idx[alias+"."+colName]; ok {
				pkNeedUpdate[i] = true
				updatePkOrUk = true
				break
			}
		}

		idxNeedUpdate[i] = make([]bool, len(tableDef.Indexes))

		for j, idxDef := range tableDef.Indexes {
			for _, colName := range idxDef.Parts {
				part := catalog.ResolveAlias(colName)
				_, updated := assignedColsByTarget[i][part]
				if len(dmlCtx.tableDefs) == 1 {
					// The final single-target image can gain columns from a self-referencing FK action.
					_, updated = newColName2Idx[alias+"."+part]
				}
				if updated {
					idxNeedUpdate[i][j] = true
					updatePkOrUk = true
					break
				}
			}
		}
		aliasIdxNeedConstraintCheck[i] = append([]bool(nil), idxNeedUpdate[i]...)
	}
	coalesceRepeatedPhysicalTargetRegularIndexes(dmlCtx, idxNeedUpdate)
	if !deferRepeatedPhysicalTargetMerge {
		coalesceRepeatedPhysicalTargetUniqueChecks(dmlCtx, aliasIdxNeedConstraintCheck)
	}

	if updatePkOrUk {
		newProjTag := builder.genNewBindTag()
		newProjList := make([]*plan.Expr, len(selectNode.ProjectList))
		for i := range selectNode.ProjectList {
			newProjList[i] = &plan.Expr{
				Typ: selectNode.ProjectList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: int32(i),
					},
				},
			}
		}

		newProjNode := &plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: newProjList,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{newProjTag},
		}
		dedupInputID := builder.appendNode(newProjNode, bindCtx)
		lastNodeID = dedupInputID
		var orderedChecks []*plan.Node

		makeUpdateIndexPartExpr := func(colPos int32, partName string, prefixLengths map[string]int) (*plan.Expr, error) {
			partName = catalog.ResolveAlias(partName)
			inputExpr := &plan.Expr{
				Typ: selectNode.ProjectList[colPos].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: colPos,
						Name:   partName,
					},
				},
			}
			return builder.makeIndexPartExprFromInputExpr(inputExpr, partName, prefixLengths)
		}
		uniqueDedupActivePos := targetBranchActivePos
		if !deferRepeatedPhysicalTargetMerge {
			uniqueDedupActivePos = physicalTargetActivePos
		}
		guardTargetDedupExpr := func(targetIdx int, activePositions []int32, expr *plan.Expr) (*plan.Expr, error) {
			rowNumberExpr := &plan.Expr{
				Typ: selectNode.ProjectList[targetRowNumberPos[targetIdx]].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: targetRowNumberPos[targetIdx],
					},
				},
			}
			isSelectedExpr, err := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"=",
				[]*plan.Expr{rowNumberExpr, MakePlan2Int64ConstExprWithType(1)},
			)
			if err != nil {
				return nil, err
			}
			activeExpr := &plan.Expr{
				Typ: selectNode.ProjectList[activePositions[targetIdx]].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: activePositions[targetIdx],
					},
				},
			}
			isSelectedExpr, err = BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"and",
				[]*plan.Expr{isSelectedExpr, activeExpr},
			)
			if err != nil {
				return nil, err
			}
			nullExpr := &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{Isnull: true},
				},
			}
			guardedExpr, err := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"if",
				[]*plan.Expr{isSelectedExpr, expr, nullExpr},
			)
			if err != nil {
				return nil, err
			}
			return guardedExpr, nil
		}
		dedupKeyPos := make(map[string]int32)

		for i, tableDef := range dmlCtx.tableDefs {
			if len(dmlCtx.updateCol2Expr[i]) == 0 {
				continue
			}

			alias := dmlCtx.aliases[i]

			if pkNeedUpdate[i] {
				if len(tableDef.Pkey.Names) > 1 {
					newColName2Idx[alias+"."+catalog.CPrimaryKeyColName] = int32(len(newProjNode.ProjectList))
					args := make([]*plan.Expr, len(tableDef.Pkey.Names))

					for j, colName := range tableDef.Pkey.Names {
						colPos := int32(oldColName2Idx[alias+"."+colName])
						if updateIdx, ok := newColName2Idx[alias+"."+colName]; ok {
							colPos = int32(updateIdx)
						}

						args[j] = &plan.Expr{
							Typ: selectNode.ProjectList[colPos].Typ,
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{
									RelPos: selectNodeTag,
									ColPos: colPos,
								},
							},
						}
					}

					newPkExpr, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", args)
					if isMultiTargetUpdate {
						newPkExpr, err = guardTargetDedupExpr(i, targetBranchActivePos, newPkExpr)
						if err != nil {
							return 0, err
						}
						dedupKeyPos[alias+"."+tableDef.Pkey.PkeyColName] =
							int32(len(newProjNode.ProjectList))
					}
					newProjNode.ProjectList = append(newProjNode.ProjectList, newPkExpr)
				} else if isMultiTargetUpdate {
					key := alias + "." + tableDef.Pkey.PkeyColName
					colPos := newColName2Idx[key]
					pkExpr := &plan.Expr{
						Typ: selectNode.ProjectList[colPos].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{RelPos: selectNodeTag, ColPos: colPos},
						},
					}
					pkExpr, err = guardTargetDedupExpr(i, targetBranchActivePos, pkExpr)
					if err != nil {
						return 0, err
					}
					dedupKeyPos[key] = int32(len(newProjNode.ProjectList))
					newProjNode.ProjectList = append(newProjNode.ProjectList, pkExpr)
				}

				scanTag := builder.genNewBindTag()
				scanNodeID := builder.appendNode(&plan.Node{
					NodeType:     plan.Node_TABLE_SCAN,
					TableDef:     tableDef,
					ObjRef:       dmlCtx.objRefs[i],
					BindingTags:  []int32{scanTag},
					ScanSnapshot: bindCtx.snapshot,
				}, bindCtx)

				pkPos := tableDef.Name2ColIndex[tableDef.Pkey.PkeyColName]
				pkTyp := tableDef.Cols[pkPos].Typ
				leftExpr := &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: scanTag,
							ColPos: pkPos,
						},
					},
				}

				key := alias + "." + tableDef.Pkey.PkeyColName
				newPkPos := newColName2Idx[key]
				if pos, ok := dedupKeyPos[key]; ok {
					newPkPos = pos
				}
				rightExpr := &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{RelPos: newProjTag, ColPos: newPkPos},
					},
				}
				joinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
					leftExpr,
					rightExpr,
				})

				var dedupColName string
				dedupColTypes := make([]plan.Type, len(tableDef.Pkey.Names))

				if len(tableDef.Pkey.Names) == 1 {
					dedupColName = tableDef.Pkey.Names[0]
				} else {
					dedupColName = "(" + strings.Join(tableDef.Pkey.Names, ",") + ")"
				}

				for j, part := range tableDef.Pkey.Names {
					dedupColTypes[j] = tableDef.Cols[tableDef.Name2ColIndex[part]].Typ
				}

				builder.markDedupTargetScan(scanNodeID)
				dedupJoinNode := &plan.Node{
					NodeType:          plan.Node_JOIN,
					Children:          []int32{scanNodeID, lastNodeID},
					JoinType:          plan.Node_DEDUP,
					OnList:            []*plan.Expr{joinCond},
					OnDuplicateAction: onDuplicateAction,
					DedupColName:      dedupColName,
					DedupColTypes:     dedupColTypes,
					DedupJoinCtx: &plan.DedupJoinCtx{
						OldColList: []plan.ColRef{
							{
								RelPos: newProjTag,
								ColPos: oldColName2Idx[alias+"."+tableDef.Pkey.PkeyColName],
							},
						},
					},
				}

				lastNodeID = builder.appendNode(dedupJoinNode, bindCtx)
				if orderPos >= 0 {
					orderedChecks = append(orderedChecks, dedupJoinNode)
				}
			}

			idxScanNodes[i] = make([]*plan.Node, len(tableDef.Indexes))

			for j, idxDef := range tableDef.Indexes {
				// Repeated targets are checked by the accepted-image owner below;
				// do not build keys used only by the skipped early DEDUP join.
				if !idxDef.Unique || !aliasIdxNeedConstraintCheck[i][j] || greedyUniqueTables[tableDef.TblId] > 1 {
					continue
				}

				idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(dmlCtx.objRefs[i], idxDef.IndexTableName, bindCtx.snapshot, nil)
				if err != nil {
					return 0, err
				}
				prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
				if err != nil {
					return 0, err
				}

				if len(idxDef.Parts) > 1 {
					oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
					oldArgs := make([]*plan.Expr, len(idxDef.Parts))

					for j, colName := range idxDef.Parts {
						colName = catalog.ResolveAlias(colName)
						colPos, ok := oldColName2Idx[alias+"."+colName]
						if !ok {
							return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind update err, can not find colName = %s", colName)
						}
						oldArgs[j], err = makeUpdateIndexPartExpr(colPos, colName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}

					var oldUkExpr *plan.Expr
					if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
						oldUkExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, oldArgs)
					} else {
						oldUkExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", oldArgs)
					}
					if err != nil {
						return 0, err
					}
					newProjNode.ProjectList = append(newProjNode.ProjectList, oldUkExpr)

					newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
					newArgs := make([]*plan.Expr, len(idxDef.Parts))

					for partPos, colName := range idxDef.Parts {
						colName = catalog.ResolveAlias(colName)
						colPos, ok := oldColName2Idx[alias+"."+colName]
						if !ok {
							return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind update err, can not find colName = %s", colName)
						}
						if updateIdx, ok := newColName2Idx[alias+"."+colName]; ok {
							colPos = updateIdx
						}

						newArgs[partPos], err = makeUpdateIndexPartExpr(colPos, colName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}

					var newUkExpr *plan.Expr
					if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
						newUkExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, newArgs)
					} else {
						newUkExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", newArgs)
					}
					if err != nil {
						return 0, err
					}
					if isMultiTargetUpdate {
						newUkExpr, err = guardTargetDedupExpr(i, uniqueDedupActivePos, newUkExpr)
						if err != nil {
							return 0, err
						}
						dedupKeyPos[idxTableDef.Name+"."+catalog.IndexTableIndexColName] =
							int32(len(newProjNode.ProjectList))
					}
					newProjNode.ProjectList = append(newProjNode.ProjectList, newUkExpr)
				} else {
					partName := catalog.ResolveAlias(idxDef.Parts[0])
					if prefixLengths[partName] > 0 {
						oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
						oldPartPos, ok := oldColName2Idx[alias+"."+partName]
						if !ok {
							return 0, moerr.NewInternalErrorf(builder.GetContext(), "bind update err, can not find colName = %s", partName)
						}
						oldPartExpr, err := makeUpdateIndexPartExpr(oldPartPos, partName, prefixLengths)
						if err != nil {
							return 0, err
						}
						if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
							oldPartExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, []*plan.Expr{oldPartExpr})
							if err != nil {
								return 0, err
							}
						}
						newProjNode.ProjectList = append(newProjNode.ProjectList, oldPartExpr)

						newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
						newPartPos, ok := newColName2Idx[alias+"."+partName]
						if !ok {
							newPartPos = oldColName2Idx[alias+"."+partName]
						}
						newPartExpr, err := makeUpdateIndexPartExpr(newPartPos, partName, prefixLengths)
						if err != nil {
							return 0, err
						}
						if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
							newPartExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, []*plan.Expr{newPartExpr})
							if err != nil {
								return 0, err
							}
						}
						if isMultiTargetUpdate {
							newPartExpr, err = guardTargetDedupExpr(i, uniqueDedupActivePos, newPartExpr)
							if err != nil {
								return 0, err
							}
							dedupKeyPos[idxTableDef.Name+"."+catalog.IndexTableIndexColName] =
								int32(len(newProjNode.ProjectList))
						}
						newProjNode.ProjectList = append(newProjNode.ProjectList, newPartExpr)
					} else {
						oldPartPos := oldColName2Idx[alias+"."+partName]
						newPartPos := newColName2Idx[alias+"."+partName]
						if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
							oldPartExpr := &plan.Expr{Typ: selectNode.ProjectList[oldPartPos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectNodeTag, ColPos: oldPartPos, Name: partName}}}
							oldPartExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, []*plan.Expr{oldPartExpr})
							if err != nil {
								return 0, err
							}
							oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
							newProjNode.ProjectList = append(newProjNode.ProjectList, oldPartExpr)
							newPartExpr := &plan.Expr{Typ: selectNode.ProjectList[newPartPos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectNodeTag, ColPos: newPartPos, Name: partName}}}
							newPartExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, []*plan.Expr{newPartExpr})
							if err != nil {
								return 0, err
							}
							newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
							if isMultiTargetUpdate {
								newPartExpr, err = guardTargetDedupExpr(i, uniqueDedupActivePos, newPartExpr)
								if err != nil {
									return 0, err
								}
								dedupKeyPos[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = int32(len(newProjNode.ProjectList))
							}
							newProjNode.ProjectList = append(newProjNode.ProjectList, newPartExpr)
						} else {
							oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = oldPartPos
							newColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName] = newPartPos
						}
						if !(idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique) && isMultiTargetUpdate {
							key := idxTableDef.Name + "." + catalog.IndexTableIndexColName
							colPos := newColName2Idx[key]
							newPartExpr := &plan.Expr{
								Typ: selectNode.ProjectList[colPos].Typ,
								Expr: &plan.Expr_Col{
									Col: &plan.ColRef{RelPos: selectNodeTag, ColPos: colPos},
								},
							}
							newPartExpr, err = guardTargetDedupExpr(i, uniqueDedupActivePos, newPartExpr)
							if err != nil {
								return 0, err
							}
							dedupKeyPos[key] = int32(len(newProjNode.ProjectList))
							newProjNode.ProjectList = append(newProjNode.ProjectList, newPartExpr)
						}
					}
				}

				idxTag := builder.genNewBindTag()
				builder.addNameByColRef(idxTag, idxTableDef)
				idxTableNodeID := builder.appendNode(&plan.Node{
					NodeType: plan.Node_TABLE_SCAN, TableDef: idxTableDef,
					ObjRef: idxObjRef, BindingTags: []int32{idxTag}, ScanSnapshot: bindCtx.snapshot,
				}, bindCtx)
				rightPkPos := idxTableDef.Name2ColIndex[catalog.IndexTableIndexColName]
				pkTyp := idxTableDef.Cols[rightPkPos].Typ

				leftExpr := &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: idxTag,
							ColPos: rightPkPos,
						},
					},
				}

				key := idxTableDef.Name + "." + catalog.IndexTableIndexColName
				newIdxPos := newColName2Idx[key]
				if pos, ok := dedupKeyPos[key]; ok {
					newIdxPos = pos
				}
				rightExpr := &plan.Expr{
					Typ: pkTyp,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{RelPos: newProjTag, ColPos: newIdxPos},
					},
				}
				joinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
					leftExpr,
					rightExpr,
				})

				var dedupColName string
				dedupColTypes := make([]plan.Type, len(idxDef.Parts))

				if len(idxDef.Parts) == 1 {
					dedupColName = catalog.ResolveAlias(idxDef.Parts[0])
				} else {
					dedupColName = "(" + strings.Join(idxDef.Parts, ",") + ")"
				}

				for j, part := range idxDef.Parts {
					dedupColTypes[j] = tableDef.Cols[tableDef.Name2ColIndex[catalog.ResolveAlias(part)]].Typ
				}

				diagnosticExprs, err := builder.makeIndexDedupKeyExprs(tableDef, idxDef, newProjTag, func(name string) (int32, bool) {
					if pos, ok := newColName2Idx[alias+"."+name]; ok {
						return pos, true
					}
					pos, ok := oldColName2Idx[alias+"."+name]
					return pos, ok
				})
				if err != nil {
					return 0, err
				}
				if len(diagnosticExprs) > 0 {
					dedupColName = idxDef.IndexName
				}

				builder.markDedupTargetScan(idxTableNodeID)
				dedupJoinNode := &plan.Node{
					NodeType:          plan.Node_JOIN,
					Children:          []int32{idxTableNodeID, lastNodeID},
					JoinType:          plan.Node_DEDUP,
					OnList:            []*plan.Expr{joinCond},
					OnDuplicateAction: onDuplicateAction,
					DedupColName:      dedupColName,
					DedupColTypes:     dedupColTypes,
					DedupKeyExprs:     diagnosticExprs,
					DedupJoinCtx: &plan.DedupJoinCtx{
						OldColList: []plan.ColRef{
							{
								RelPos: newProjTag,
								ColPos: oldColName2Idx[idxTableDef.Name+"."+catalog.IndexTableIndexColName],
							},
						},
					},
				}

				lastNodeID = builder.appendNode(dedupJoinNode, bindCtx)
				if orderPos >= 0 {
					orderedChecks = append(orderedChecks, dedupJoinNode)
				}
			}
		}

		if len(orderedChecks) > 0 {
			if err := builder.addUpdateKeyOrderChecks(bindCtx, dedupInputID, orderPos, orderedChecks); err != nil {
				return 0, err
			}
		}

		selectNodeTag = newProjTag
		selectNode = newProjNode
		if fkAfterDedup && lastNodeID != dedupInputID {
			// DEDUP preserves its input columns. Expose the layout at the
			// final join for the FK planner, after all key columns are bound.
			selectNode = builder.qry.Nodes[lastNodeID]
			selectNode.ProjectList = getProjectionByLastNodeWithTag(builder, dedupInputID, newProjTag)
		}
	}
	if fkAfterDedup {
		if err := appendForeignKeyChecks(); err != nil {
			return 0, err
		}
	}

	if deferRepeatedPhysicalTargetMerge {
		// All early consumers have been bound. Drop their selectors before the
		// physical merge; final selectors are built again from the merged rows.
		inputWidth := int32(len(selectNode.ProjectList))
		if admissionRankStart < 0 || admissionRankEnd < admissionRankStart || admissionRankEnd > inputWidth {
			return 0, moerr.NewInternalError(builder.GetContext(), "invalid update admission selector layout")
		}
		translatePos := func(pos int32) (int32, error) {
			if pos < 0 || pos >= inputWidth || pos >= admissionRankStart && pos < admissionRankEnd {
				return 0, moerr.NewInternalErrorf(builder.GetContext(), "invalid live update column position %d", pos)
			}
			if pos >= admissionRankEnd {
				pos -= admissionRankEnd - admissionRankStart
			}
			return pos, nil
		}
		for _, positions := range []map[string]int32{
			oldColName2Idx, newColName2Idx, changedRowsOldColName2Idx, changedRowsNewColName2Idx,
		} {
			for name, pos := range positions {
				newPos, translateErr := translatePos(pos)
				if translateErr != nil {
					return 0, translateErr
				}
				positions[name] = newPos
			}
		}
		for i, pos := range targetBranchActivePos {
			if pos < 0 {
				continue
			}
			newPos, translateErr := translatePos(pos)
			if translateErr != nil {
				return 0, translateErr
			}
			targetBranchActivePos[i] = newPos
		}
		mergeInputTag := builder.genNewBindTag()
		mergeInputProject := make([]*plan.Expr, 0, int(inputWidth-admissionRankEnd+admissionRankStart))
		for pos, expr := range selectNode.ProjectList {
			if int32(pos) >= admissionRankStart && int32(pos) < admissionRankEnd {
				continue
			}
			mergeInputProject = append(mergeInputProject, &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: int32(pos),
				}},
			})
		}
		selectNode = &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{lastNodeID},
			ProjectList: mergeInputProject,
			BindingTags: []int32{mergeInputTag},
		}
		lastNodeID = builder.appendNode(selectNode, bindCtx)
		selectNodeTag = mergeInputTag
		lastNodeID, selectNode, selectNodeTag, err = builder.mergeSamePhysicalTargetAssignments(
			bindCtx,
			lastNodeID,
			selectNode,
			selectNodeTag,
			dmlCtx,
			oldColName2Idx,
			newColName2Idx,
			targetBranchActivePos,
			assignedColsByTarget,
			colOffsets,
			true,
			true,
			true,
		)
		if err != nil {
			return 0, err
		}
		groupActiveProject := make([]*plan.Expr, len(selectNode.ProjectList))
		for pos, expr := range selectNode.ProjectList {
			groupActiveProject[pos] = &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: int32(pos),
				}},
			}
		}
		targetsByTableID := make(map[uint64][]int)
		var physicalTableOrder []uint64
		for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
			if len(updateCols) == 0 {
				continue
			}
			tableID := dmlCtx.tableDefs[targetIdx].TblId
			if len(targetsByTableID[tableID]) == 0 {
				physicalTableOrder = append(physicalTableOrder, tableID)
			}
			targetsByTableID[tableID] = append(targetsByTableID[tableID], targetIdx)
		}
		for _, tableID := range physicalTableOrder {
			targets := targetsByTableID[tableID]
			var groupActiveExpr *plan.Expr
			for _, targetIdx := range targets {
				activePos := targetBranchActivePos[targetIdx]
				activeExpr := &plan.Expr{
					Typ: selectNode.ProjectList[activePos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: activePos,
					}},
				}
				if groupActiveExpr == nil {
					groupActiveExpr = activeExpr
					continue
				}
				groupActiveExpr, err = BindFuncExprImplByPlanExpr(
					builder.GetContext(),
					"or",
					[]*plan.Expr{groupActiveExpr, activeExpr},
				)
				if err != nil {
					return 0, err
				}
			}
			groupActivePos := int32(len(groupActiveProject))
			groupActiveProject = append(groupActiveProject, groupActiveExpr)
			for _, targetIdx := range targets {
				physicalTargetActivePos[targetIdx] = groupActivePos
			}
		}
		groupActiveTag := builder.genNewBindTag()
		selectNode = &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{lastNodeID},
			ProjectList: groupActiveProject,
			BindingTags: []int32{groupActiveTag},
		}
		lastNodeID = builder.appendNode(selectNode, bindCtx)
		selectNodeTag = groupActiveTag
		for _, tableID := range physicalTableOrder {
			targets := targetsByTableID[tableID]
			ownerIdx := targets[0]
			rowIDPos := oldColName2Idx[dmlCtx.aliases[ownerIdx]+"."+catalog.Row_ID]
			var groupRowNumberPos int32
			lastNodeID, selectNode, selectNodeTag, groupRowNumberPos, err =
				builder.appendTargetRowNumberNode(
					bindCtx,
					lastNodeID,
					selectNode,
					selectNodeTag,
					rowIDPos,
					physicalTargetActivePos[ownerIdx],
				)
			if err != nil {
				return 0, err
			}
			for _, targetIdx := range targets {
				targetRowNumberPos[targetIdx] = groupRowNumberPos
			}
		}
		for tableID, ownerIdx := range generatedOwnerByTableID {
			tableDef := dmlCtx.tableDefs[ownerIdx]
			ownerAlias := dmlCtx.aliases[ownerIdx]
			for _, col := range tableDef.Cols {
				if col.GeneratedCol == nil {
					continue
				}
				genExpr, err := builder.applyGeneratedColumnAssignmentCast(
					DeepCopyExpr(col.GeneratedCol.Expr),
					stmt.Ignore,
				)
				if err != nil {
					return 0, err
				}
				genExpr = substituteColRefsInExpr(genExpr, selectNode.ProjectList, colOffsets[ownerIdx])
				generatedPos, ok := newColName2Idx[ownerAlias+"."+col.Name]
				if !ok || generatedPos < 0 || int(generatedPos) >= len(selectNode.ProjectList) {
					return 0, moerr.NewInternalErrorf(
						builder.GetContext(),
						"bind update err, can not find generated column %s for target %s",
						col.Name,
						ownerAlias,
					)
				}
				selectNode.ProjectList[generatedPos] = genExpr
				for targetIdx, targetDef := range dmlCtx.tableDefs {
					if targetDef.TblId == tableID && len(dmlCtx.updateCol2Expr[targetIdx]) > 0 {
						newColName2Idx[dmlCtx.aliases[targetIdx]+"."+col.Name] = generatedPos
					}
				}
			}
		}
	}
	if deferRepeatedPhysicalTargetMerge {
		lastNodeID, selectNodeTag, selectNode, err =
			builder.appendMergedPhysicalTargetParentForeignKeyChecks(
				bindCtx,
				dmlCtx,
				lastNodeID,
				selectNodeTag,
				selectNode,
				oldColName2Idx,
				newColName2Idx,
				targetRowNumberPos,
				physicalTargetActivePos,
			)
		if err != nil {
			return 0, err
		}
	}

	// join index tables to get old RowID
	for i, tableDef := range dmlCtx.tableDefs {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		alias := dmlCtx.aliases[i]

		for j, idxDef := range tableDef.Indexes {
			if !pkNeedUpdate[i] && !idxNeedUpdate[i][j] {
				continue
			}

			idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(dmlCtx.objRefs[i], idxDef.IndexTableName, bindCtx.snapshot, nil)
			if err != nil {
				return 0, err
			}
			idxTag := builder.genNewBindTag()
			builder.addNameByColRef(idxTag, idxTableDef)

			idxScanNodes[i][j] = &plan.Node{
				NodeType:     plan.Node_TABLE_SCAN,
				TableDef:     idxTableDef,
				ObjRef:       idxObjRef,
				BindingTags:  []int32{idxTag},
				ScanSnapshot: bindCtx.snapshot,
			}
			idxTableNodeID := builder.appendNode(idxScanNodes[i][j], bindCtx)

			lookupColName := indexLookupColumnName(idxDef)
			rightPkPos := idxTableDef.Name2ColIndex[lookupColName]
			pkTyp := idxTableDef.Cols[rightPkPos].Typ

			rightExpr := &plan.Expr{
				Typ: pkTyp,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: idxTag,
						ColPos: rightPkPos,
					},
				},
			}

			var leftExpr *plan.Expr
			if isSpatialIndexDef(idxDef) {
				colPos := oldColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]
				leftExpr = &plan.Expr{
					Typ: selectNode.ProjectList[colPos].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: selectNodeTag,
							ColPos: colPos,
						},
					},
				}
			} else {
				args := make([]*plan.Expr, len(idxDef.Parts))

				prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
				if err != nil {
					return 0, err
				}

				var colPos int32
				var ok bool
				for k, colName := range idxDef.Parts {
					colName = catalog.ResolveAlias(colName)
					if colPos, ok = oldColName2Idx[alias+"."+colName]; !ok {
						errMsg := fmt.Sprintf("bind update err, can not find colName = %s", colName)
						return 0, moerr.NewInternalError(builder.GetContext(), errMsg)
					}
					inputExpr := &plan.Expr{
						Typ: selectNode.ProjectList[colPos].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: selectNodeTag,
								ColPos: colPos,
								Name:   colName,
							},
						},
					}
					args[k], err = builder.makeIndexPartExprFromInputExpr(inputExpr, colName, prefixLengths)
					if err != nil {
						return 0, err
					}
				}

				if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
					leftExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, args)
					if err != nil {
						return 0, err
					}
				} else {
					leftExpr = args[0]
				}
				if idxDef.KeyFormat != collation.KeyFormatV1 && indexTableStoresSerializedKey(idxDef) {
					funcName := "serial"
					if !idxDef.Unique {
						funcName = "serial_full"
					}
					leftExpr, _ = BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, args)
				}
			}

			joinCond, _ := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
				leftExpr,
				rightExpr,
			})

			joinType := plan.Node_LEFT
			if !isMultiTargetUpdate && !pkNeedUpdate[i] && !idxDef.Unique && !isSpatialIndexDef(idxDef) {
				joinType = plan.Node_INNER
			}
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_JOIN,
				Children: []int32{lastNodeID, idxTableNodeID},
				JoinType: joinType,
				OnList:   []*plan.Expr{joinCond},
			}, bindCtx)
		}
	}

	lockTargets := make([]*plan.LockTarget, 0)
	updateCtxList := make([]*plan.UpdateCtx, 0)

	finalProjTag := builder.genNewBindTag()
	finalColName2Idx := make(map[string]int32)
	var finalProjList []*plan.Expr
	targetRowNumberFinalPos := make([]int32, len(dmlCtx.aliases))
	targetActiveFinalPos := make([]int32, len(dmlCtx.aliases))
	physicalTargetActiveFinalPos := make([]int32, len(dmlCtx.aliases))
	targetUpdateCtxIdx := make([]int32, len(dmlCtx.aliases))
	targetOldPkFinalPos := make([]int32, len(dmlCtx.aliases))
	physicalTargetOwner := make([]int, len(dmlCtx.aliases))
	for i := range physicalTargetOwner {
		physicalTargetOwner[i] = -1
		targetUpdateCtxIdx[i] = -1
	}
	ownerByTableID := make(map[uint64]int)
	for i, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		tableID := dmlCtx.tableDefs[i].TblId
		owner, ok := ownerByTableID[tableID]
		if !ok {
			owner = i
			ownerByTableID[tableID] = owner
		}
		physicalTargetOwner[i] = owner
	}

	finalProjNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{finalProjTag},
	}
	lastNodeID = builder.appendNode(finalProjNode, bindCtx)

	for i, tableDef := range dmlCtx.tableDefs {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		alias := dmlCtx.aliases[i]
		insertCols := make([]plan.ColRef, len(tableDef.Cols)-1)
		updatedClusterByExpr, err := builder.makeUpdatedClusterByExpr(
			alias,
			tableDef,
			selectNode,
			selectNodeTag,
			oldColName2Idx,
			newColName2Idx,
		)
		if err != nil {
			return 0, err
		}

		for j, col := range tableDef.Cols {
			finalColIdx := len(finalProjList)

			if col.Name != catalog.Row_ID {
				insertCols[j].RelPos = finalProjTag
				insertCols[j].ColPos = int32(finalColIdx)
			}

			var finalExpr *plan.Expr
			if updatedClusterByExpr != nil && col.Name == tableDef.ClusterBy.Name {
				finalExpr = updatedClusterByExpr
			} else {
				colIdx := oldColName2Idx[alias+"."+col.Name]
				if updateIdx, ok := newColName2Idx[alias+"."+col.Name]; ok {
					colIdx = updateIdx
				}
				finalExpr = &plan.Expr{
					Typ: selectNode.ProjectList[colIdx].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: selectNodeTag,
							ColPos: colIdx,
						},
					},
				}
			}
			finalColName2Idx[alias+"."+col.Name] = int32(finalColIdx)
			finalProjList = append(finalProjList, finalExpr)
		}

		oldPkPos := finalColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]
		newPkPos := oldPkPos
		if updateIdx, ok := newColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]; ok {
			oldPkPos = int32(len(finalProjList))
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: selectNode.ProjectList[updateIdx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: oldColName2Idx[alias+"."+tableDef.Pkey.PkeyColName],
					},
				},
			})
		}
		targetOldPkFinalPos[i] = oldPkPos
		if isMultiTargetUpdate {
			targetRowNumberFinalPos[i] = int32(len(finalProjList))
			rowNumberPos := targetRowNumberPos[i]
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: selectNode.ProjectList[rowNumberPos].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: rowNumberPos,
					},
				},
			})
			targetActiveFinalPos[i] = int32(len(finalProjList))
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: selectNode.ProjectList[targetBranchActivePos[i]].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: targetBranchActivePos[i],
					},
				},
			})
			physicalTargetActiveFinalPos[i] = targetActiveFinalPos[i]
			if physicalTargetActivePos[i] != targetBranchActivePos[i] {
				physicalTargetActiveFinalPos[i] = int32(len(finalProjList))
				finalProjList = append(finalProjList, &plan.Expr{
					Typ: selectNode.ProjectList[physicalTargetActivePos[i]].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: selectNodeTag,
							ColPos: physicalTargetActivePos[i],
						},
					},
				})
			}
		}
		changedRowsExpr, err := builder.makeUpdateChangedRowsExpr(
			alias, selectNode, selectNodeTag, changedRowsOldColName2Idx, changedRowsNewColName2Idx)
		if err != nil {
			return 0, err
		}
		// Several aliases can update the same physical table. Only the physical
		// owner has an UpdateCtx, so its changed-row marker must represent every
		// logical alias assigned to that table. Otherwise an alias whose update
		// survives IGNORE while the owner's update is rejected is reported as a
		// zero-row update.
		if isMultiTargetUpdate && physicalTargetOwner[i] == i {
			for targetIdx, owner := range physicalTargetOwner {
				if targetIdx == i || owner != i || len(dmlCtx.updateCol2Expr[targetIdx]) == 0 {
					continue
				}
				aliasChanged, aliasErr := builder.makeUpdateChangedRowsExpr(
					dmlCtx.aliases[targetIdx], selectNode, selectNodeTag,
					changedRowsOldColName2Idx, changedRowsNewColName2Idx)
				if aliasErr != nil {
					return 0, aliasErr
				}
				if aliasChanged == nil {
					continue
				}
				if changedRowsExpr == nil {
					changedRowsExpr = aliasChanged
				} else {
					changedRowsExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{
						changedRowsExpr, aliasChanged,
					})
					if err != nil {
						return 0, err
					}
				}
			}
		}

		updateCtx := &plan.UpdateCtx{
			ObjRef:     dmlCtx.objRefs[i],
			TableDef:   tableDef,
			InsertCols: insertCols,
			DeleteCols: []plan.ColRef{
				{
					RelPos: finalProjTag,
					ColPos: finalColName2Idx[alias+"."+catalog.Row_ID],
				},
				{
					RelPos: finalProjTag,
					ColPos: oldPkPos,
				},
			},
		}
		if affectedRowsCol, ok := builder.updateAffectedRowsCols[tableDef.TblId]; ok {
			affectedRowsFinalPos := int32(len(finalProjList))
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: selectNode.ProjectList[affectedRowsCol.pos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: affectedRowsCol.pos,
				}},
			})
			updateCtx.AffectedRowsCols = []plan.ColRef{{
				RelPos: finalProjTag,
				ColPos: affectedRowsFinalPos,
			}}
		}
		if changedRowsExpr != nil {
			changedRowsPos := int32(len(finalProjList))
			finalProjList = append(finalProjList, changedRowsExpr)
			updateCtx.ChangedRowsCol = &plan.ColRef{RelPos: finalProjTag, ColPos: changedRowsPos}
		}
		routingCols := PartitionRoutingColumns(tableDef)
		var newRouting []plan.ColRef
		for _, pos := range routingCols {
			name := tableDef.Cols[pos].Name
			key := alias + "." + name
			newPos := finalColName2Idx[key]
			oldPos := newPos
			if _, updated := newColName2Idx[key]; updated {
				if name == tableDef.Pkey.PkeyColName {
					oldPos = oldPkPos
				} else {
					oldPos = int32(len(finalProjList))
					selectPos := oldColName2Idx[key]
					finalProjList = append(finalProjList, &plan.Expr{
						Typ:  selectNode.ProjectList[selectPos].Typ,
						Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: selectNodeTag, ColPos: selectPos}},
					})
				}
			}
			updateCtx.PartitionCols = append(updateCtx.PartitionCols, plan.ColRef{RelPos: finalProjTag, ColPos: oldPos})
			newRouting = append(newRouting, plan.ColRef{RelPos: finalProjTag, ColPos: newPos})
		}
		// Composite layouts carry the complete old and final projection in
		// schema order. Retain the compact single-column layout for old plans.
		if len(routingCols) > 1 || len(routingCols) == 1 && updateCtx.PartitionCols[0].ColPos != newRouting[0].ColPos {
			updateCtx.PartitionCols = append(updateCtx.PartitionCols, newRouting...)
		}
		appendMainContext := !isMultiTargetUpdate || physicalTargetOwner[i] == i
		if isMultiTargetUpdate && appendMainContext {
			updateCtx.DedupByTargetRowId = true
			targetUpdateCtxIdx[i] = int32(len(updateCtxList))
			updateCtx.TargetUpdateCtxIdx = targetUpdateCtxIdx[i]
			updateCtx.DeleteCols = append(updateCtx.DeleteCols, plan.ColRef{
				RelPos: finalProjTag,
				ColPos: targetRowNumberFinalPos[i],
			})
			updateCtx.DeleteCols = append(updateCtx.DeleteCols, plan.ColRef{
				RelPos: finalProjTag,
				ColPos: physicalTargetActiveFinalPos[i],
			})
		} else if isMultiTargetUpdate {
			targetUpdateCtxIdx[i] = targetUpdateCtxIdx[physicalTargetOwner[i]]
		}
		if appendMainContext {
			updateCtxList = append(updateCtxList, updateCtx)
			lockTargets = append(lockTargets, &plan.LockTarget{
				TableId:            tableDef.TblId,
				ObjRef:             dmlCtx.objRefs[i],
				PrimaryColIdxInBat: int32(newPkPos),
				PrimaryColRelPos:   finalProjTag,
				PrimaryColTyp:      finalProjList[newPkPos].Typ,
			})
			if newPkPos != oldPkPos {
				lockTargets = append(lockTargets, &plan.LockTarget{
					TableId:            tableDef.TblId,
					ObjRef:             dmlCtx.objRefs[i],
					PrimaryColIdxInBat: int32(oldPkPos),
					PrimaryColRelPos:   finalProjTag,
					PrimaryColTyp:      finalProjList[oldPkPos].Typ,
				})
			}
		}

		for j, idxNode := range idxScanNodes[i] {
			if !pkNeedUpdate[i] && !idxNeedUpdate[i][j] {
				continue
			}

			insertCols := make([]plan.ColRef, 2)
			deleteCols := make([]plan.ColRef, 2)

			idxNodeTag := idxNode.BindingTags[0]

			oldIdx := len(finalProjList)
			rowIDIdx := idxNode.TableDef.Name2ColIndex[catalog.Row_ID]
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: idxNode.TableDef.Cols[rowIDIdx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: idxNodeTag,
						ColPos: rowIDIdx,
					},
				},
			})
			deleteCols[0].RelPos = finalProjTag
			deleteCols[0].ColPos = int32(oldIdx)

			oldIdx = len(finalProjList)
			lookupColName := indexLookupColumnName(tableDef.Indexes[j])
			idxColIdx := idxNode.TableDef.Name2ColIndex[lookupColName]
			finalProjList = append(finalProjList, &plan.Expr{
				Typ: idxNode.TableDef.Cols[idxColIdx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: idxNodeTag,
						ColPos: idxColIdx,
					},
				},
			})
			deleteCols[1].RelPos = finalProjTag
			deleteCols[1].ColPos = int32(oldIdx)

			newIdx := oldIdx

			idxDef := tableDef.Indexes[j]
			prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
			if err != nil {
				return 0, err
			}
			if !idxDef.Unique || idxNeedUpdate[i][j] {
				var newIdxExpr *plan.Expr
				if !indexTableStoresSerializedKey(idxDef) {
					realColName := indexPrimaryPartName(idxDef)
					colPos := int32(oldColName2Idx[alias+"."+realColName])
					if updateIdx, ok := newColName2Idx[alias+"."+realColName]; ok {
						colPos = int32(updateIdx)
					}
					inputExpr := &plan.Expr{
						Typ: selectNode.ProjectList[colPos].Typ,
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: selectNodeTag,
								ColPos: colPos,
								Name:   realColName,
							},
						},
					}
					newIdxExpr, err = builder.makeIndexPartExprFromInputExpr(inputExpr, realColName, prefixLengths)
					if err != nil {
						return 0, err
					}
					if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
						newIdxExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, []*plan.Expr{newIdxExpr})
						if err != nil {
							return 0, err
						}
					}
				} else {
					args := make([]*plan.Expr, len(idxDef.Parts))

					for k, colName := range idxDef.Parts {
						realColName := catalog.ResolveAlias(colName)
						colPos := int32(oldColName2Idx[alias+"."+realColName])
						if updateIdx, ok := newColName2Idx[alias+"."+realColName]; ok {
							colPos = int32(updateIdx)
						}
						args[k] = &plan.Expr{
							Typ: selectNode.ProjectList[colPos].Typ,
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{
									RelPos: selectNodeTag,
									ColPos: colPos,
									Name:   realColName,
								},
							},
						}
						args[k], err = builder.makeIndexPartExprFromInputExpr(args[k], realColName, prefixLengths)
						if err != nil {
							return 0, err
						}
					}

					if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
						newIdxExpr, err = bindIndexKeyExpr(builder.GetContext(), idxDef, args)
						if err != nil {
							return 0, err
						}
					} else {
						funcName := "serial"
						if !idxDef.Unique {
							funcName = "serial_full"
						}
						newIdxExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), funcName, args)
						if err != nil {
							return 0, err
						}
					}
				}

				newIdx = len(finalProjList)
				finalProjList = append(finalProjList, newIdxExpr)
			}

			insertCols[0].RelPos = finalProjTag
			insertCols[0].ColPos = int32(newIdx)

			insertCols[1].RelPos = finalProjTag
			insertCols[1].ColPos = finalColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]

			updateCtx := &plan.UpdateCtx{
				ObjRef:     idxNode.ObjRef,
				TableDef:   idxNode.TableDef,
				InsertCols: insertCols,
				DeleteCols: deleteCols,
			}
			if isMultiTargetUpdate {
				updateCtx.TargetUpdateCtxIdx = targetUpdateCtxIdx[i]
			}
			updateCtxList = append(updateCtxList, updateCtx)

			if idxDef.Unique {
				lockTargets = append(lockTargets, &plan.LockTarget{
					TableId:            idxNode.TableDef.TblId,
					ObjRef:             idxNode.ObjRef,
					PrimaryColIdxInBat: int32(oldIdx),
					PrimaryColRelPos:   finalProjTag,
					PrimaryColTyp:      finalProjList[oldIdx].Typ,
				})
				if idxNeedUpdate[i][j] {
					lockTargets = append(lockTargets, &plan.LockTarget{
						TableId:            idxNode.TableDef.TblId,
						ObjRef:             idxNode.ObjRef,
						PrimaryColIdxInBat: int32(newIdx),
						PrimaryColRelPos:   finalProjTag,
						PrimaryColTyp:      finalProjList[newIdx].Typ,
					})
				}
			}
		}
	}

	finalProjNode.ProjectList = finalProjList
	if isMultiTargetUpdate {
		for targetIdx, owner := range physicalTargetOwner {
			if owner < 0 {
				continue
			}
			ownerCtxIdx := targetUpdateCtxIdx[owner]
			if ownerCtxIdx < 0 || int(ownerCtxIdx) >= len(updateCtxList) {
				return 0, moerr.NewInternalError(
					builder.GetContext(),
					"invalid multi-target update physical owner context",
				)
			}
			updateCtxList[ownerCtxIdx].AffectedRowsCols = append(
				updateCtxList[ownerCtxIdx].AffectedRowsCols,
				plan.ColRef{
					RelPos: finalProjTag,
					ColPos: targetActiveFinalPos[targetIdx],
				},
			)
		}
	}
	sort.SliceStable(lockTargets, func(i, j int) bool {
		if lockTargets[i].TableId != lockTargets[j].TableId {
			return lockTargets[i].TableId < lockTargets[j].TableId
		}
		return lockTargets[i].PrimaryColIdxInBat < lockTargets[j].PrimaryColIdxInBat
	})
	if len(builder.dmlRewriteTargets) == 0 && !builder.hasExistingLockTargets() &&
		isUnrestrictedSingleTargetUpdate(stmt, dmlCtx, updatedTargetCount) &&
		lockTargetsCoverCompleteKeyspaces(lockTargets) {
		if builder.fullTableUpdateLockTargets == nil {
			builder.fullTableUpdateLockTargets = make(map[*plan.LockTarget]struct{}, len(lockTargets))
		}
		builder.fullTableUpdateSourceTableID = dmlCtx.tableDefs[0].TblId
		builder.hasFullTableUpdateSourceTableID = true
		for _, target := range lockTargets {
			if target.Mode == lockpb.LockMode_Exclusive {
				builder.fullTableUpdateLockTargets[target] = struct{}{}
			}
		}
	}

	// Synchronous irregular indexes share the exact final row image with the
	// base-table MULTI_UPDATE. Their stale entries are deleted by the immutable
	// old PK and rebuilt after createQuery from this materialized step. Async
	// indexes are deliberately absent and remain CDC-only.
	irregularBaseStep := int32(-1)
	for _, indexes := range inlineIrregularIndexes {
		if len(indexes) > 0 {
			// Acquire every base/regular-index lock before the final row image is
			// fanned out to synchronous irregular-index maintenance. LOCK_OP is a
			// pass-through gate here, so force remapping to keep the complete image
			// needed by the shared SINK and RETURNING.
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType:    plan.Node_LOCK_OP,
				Children:    []int32{lastNodeID},
				TableDef:    dmlCtx.tableDefs[0],
				BindingTags: []int32{finalProjTag},
				LockTargets: lockTargets,
			}, bindCtx)
			if builder.preserveLockProjection == nil {
				builder.preserveLockProjection = make(map[int32]struct{})
			}
			builder.preserveLockProjection[lastNodeID] = struct{}{}
			globalSinkID := appendSinkNodeWithTag(builder, bindCtx, lastNodeID, finalProjTag)
			irregularBaseStep = builder.appendStep(globalSinkID)
			lastNodeID = builder.appendTaggedSinkScan(bindCtx, irregularBaseStep, finalProjTag)
			break
		}
	}
	for i, indexes := range inlineIrregularIndexes {
		if len(indexes) == 0 {
			continue
		}
		alias := dmlCtx.aliases[i]
		tableDef := dmlCtx.tableDefs[i]
		localProjTag := builder.genNewBindTag()
		localProjList, deletePkPos := buildIrregularUpdateTargetProjection(
			alias, tableDef, finalProjTag, finalProjList, finalColName2Idx, targetOldPkFinalPos[i])
		rowNumberPos := int32(-1)
		activePos := int32(-1)
		if isMultiTargetUpdate {
			rowNumberPos = int32(len(localProjList))
			globalRowNumberPos := targetRowNumberFinalPos[i]
			localProjList = append(localProjList, &plan.Expr{
				Typ: finalProjList[globalRowNumberPos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: finalProjTag,
					ColPos: globalRowNumberPos,
				}},
			})
			activePos = rowNumberPos + 1
			globalActivePos := physicalTargetActiveFinalPos[i]
			localProjList = append(localProjList, &plan.Expr{
				Typ: finalProjList[globalActivePos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: finalProjTag,
					ColPos: globalActivePos,
				}},
			})
		}
		localSourceID := builder.appendTaggedSinkScan(bindCtx, irregularBaseStep, finalProjTag)
		localProjID := builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{localSourceID},
			ProjectList: localProjList,
			BindingTags: []int32{localProjTag},
		}, bindCtx)
		_, err = builder.appendOnDupIrregularMaintSource(
			bindCtx,
			localProjID,
			localProjTag,
			deletePkPos,
			localProjList[deletePkPos].Typ,
			rowNumberPos,
			activePos,
			-1,
			indexes,
			nil,
			-1,
			nil,
			tableDef,
			dmlCtx.objRefs[i],
		)
		if err != nil {
			return 0, err
		}
		builder.queueIrregularUpdateMaint()
	}

	dmlNode := &plan.Node{
		NodeType:      plan.Node_MULTI_UPDATE,
		BindingTags:   []int32{builder.genNewBindTag()},
		UpdateCtxList: updateCtxList,
	}

	if irregularBaseStep < 0 {
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_LOCK_OP,
			Children:    []int32{lastNodeID},
			TableDef:    dmlCtx.tableDefs[0],
			BindingTags: []int32{builder.genNewBindTag()},
			LockTargets: lockTargets,
		}, bindCtx)
	}
	applyLockTableFallback(builder)

	dmlNode.Children = append(dmlNode.Children, lastNodeID)
	lastNodeID = builder.appendNode(dmlNode, bindCtx)

	return lastNodeID, err
}

func coalesceRepeatedPhysicalTargetIrregularIndexes(
	dmlCtx *DMLContext,
	inlineIrregularIndexes [][]*plan.IndexDef,
) {
	ownerByTableID := make(map[uint64]int)
	indexesByTableID := make(map[uint64]map[string]*plan.IndexDef)
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		tableID := dmlCtx.tableDefs[targetIdx].TblId
		if _, ok := ownerByTableID[tableID]; !ok {
			ownerByTableID[tableID] = targetIdx
		}
		if indexesByTableID[tableID] == nil {
			indexesByTableID[tableID] = make(map[string]*plan.IndexDef)
		}
		for _, indexDef := range inlineIrregularIndexes[targetIdx] {
			key := indexDef.IndexName + "\x00" + indexDef.IndexTableName
			indexesByTableID[tableID][key] = indexDef
		}
		inlineIrregularIndexes[targetIdx] = nil
	}
	for tableID, ownerIdx := range ownerByTableID {
		keys := make([]string, 0, len(indexesByTableID[tableID]))
		for key := range indexesByTableID[tableID] {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			inlineIrregularIndexes[ownerIdx] = append(
				inlineIrregularIndexes[ownerIdx],
				indexesByTableID[tableID][key],
			)
		}
	}
}

func coalesceRepeatedPhysicalTargetRegularIndexes(
	dmlCtx *DMLContext,
	idxNeedUpdate [][]bool,
) {
	ownerByTableID := make(map[uint64]int)
	ownerIndexPos := make(map[uint64]map[string]int)
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		tableID := dmlCtx.tableDefs[targetIdx].TblId
		if _, ok := ownerByTableID[tableID]; ok {
			continue
		}
		ownerByTableID[tableID] = targetIdx
		ownerIndexPos[tableID] = make(map[string]int)
		for indexPos, indexDef := range dmlCtx.tableDefs[targetIdx].Indexes {
			key := indexDef.IndexName + "\x00" + indexDef.IndexTableName
			ownerIndexPos[tableID][key] = indexPos
		}
	}
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		tableID := dmlCtx.tableDefs[targetIdx].TblId
		ownerIdx := ownerByTableID[tableID]
		if targetIdx == ownerIdx {
			continue
		}
		for indexPos, needsUpdate := range idxNeedUpdate[targetIdx] {
			if !needsUpdate {
				continue
			}
			indexDef := dmlCtx.tableDefs[targetIdx].Indexes[indexPos]
			key := indexDef.IndexName + "\x00" + indexDef.IndexTableName
			if ownerPos, ok := ownerIndexPos[tableID][key]; ok {
				idxNeedUpdate[ownerIdx][ownerPos] = true
			}
		}
		clear(idxNeedUpdate[targetIdx])
	}
}

// coalesceRepeatedPhysicalTargetUniqueChecks makes the physical target owner
// validate the final merged row image. Separate per-alias checks cannot detect
// two aliases writing the same new key, and their inactive rows can incorrectly
// release another physical row's old key from duplicate detection.
func coalesceRepeatedPhysicalTargetUniqueChecks(
	dmlCtx *DMLContext,
	aliasIdxNeedConstraintCheck [][]bool,
) {
	ownerByTableID := make(map[uint64]int)
	ownerIndexPos := make(map[uint64]map[string]int)
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		tableID := dmlCtx.tableDefs[targetIdx].TblId
		if _, ok := ownerByTableID[tableID]; ok {
			continue
		}
		ownerByTableID[tableID] = targetIdx
		ownerIndexPos[tableID] = make(map[string]int)
		for indexPos, indexDef := range dmlCtx.tableDefs[targetIdx].Indexes {
			key := indexDef.IndexName + "\x00" + indexDef.IndexTableName
			ownerIndexPos[tableID][key] = indexPos
		}
	}
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		tableID := dmlCtx.tableDefs[targetIdx].TblId
		ownerIdx := ownerByTableID[tableID]
		if targetIdx == ownerIdx {
			continue
		}
		for indexPos, needsCheck := range aliasIdxNeedConstraintCheck[targetIdx] {
			if !needsCheck {
				continue
			}
			indexDef := dmlCtx.tableDefs[targetIdx].Indexes[indexPos]
			if !indexDef.Unique {
				continue
			}
			key := indexDef.IndexName + "\x00" + indexDef.IndexTableName
			if ownerPos, ok := ownerIndexPos[tableID][key]; ok {
				aliasIdxNeedConstraintCheck[ownerIdx][ownerPos] = true
				aliasIdxNeedConstraintCheck[targetIdx][indexPos] = false
			}
		}
	}
}

// generatedColumnDefaultAssignment is a non-write. The early protected-key
// guard and the assignment binder must agree before writable aliases are counted.
func generatedColumnDefaultAssignment(col *plan.ColDef, expr tree.Expr) bool {
	if col.GeneratedCol == nil {
		return false
	}
	return tree.IsBareDefaultVal(expr)
}

func validateRepeatedPhysicalTargetPrimaryKeyUpdate(ctx context.Context, dmlCtx *DMLContext) error {
	targetsByTableID := make(map[uint64][]int)
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		tableDef := dmlCtx.tableDefs[targetIdx]
		targetsByTableID[tableDef.TblId] = append(targetsByTableID[tableDef.TblId], targetIdx)
	}
	for _, targets := range targetsByTableID {
		if len(targets) < 2 {
			continue
		}
		tableDef := dmlCtx.tableDefs[targets[0]]
		protectedCols := make(map[string]struct{})
		if tableDef.Pkey != nil {
			for _, pkName := range tableDef.Pkey.Names {
				protectedCols[pkName] = struct{}{}
			}
		}
		if tableDef.Partition != nil {
			for _, partitionDef := range tableDef.Partition.PartitionDefs {
				if partitionDef != nil {
					collectPartitionExprColumnNames(partitionDef.Def, tableDef, protectedCols)
				}
			}
		}
		for _, targetIdx := range targets {
			for colName := range protectedCols {
				if _, updated := dmlCtx.updateCol2Expr[targetIdx][colName]; updated {
					return moerr.NewMultiUpdateKeyConflict(
						ctx,
						dmlCtx.aliases[targets[0]],
						dmlCtx.aliases[targets[1]],
					)
				}
			}
		}
		if len(protectedCols) == 0 {
			continue
		}
		// The direct guard above keeps its existing error behavior. Indirect
		// changes require two effective writers: generated = DEFAULT is removed
		// later by the assignment binder and must not manufacture another writer.
		seed := make(map[string]struct{})
		var effectiveTargets []int
		for _, targetIdx := range targets {
			writes := false
			for name, expr := range dmlCtx.updateCol2Expr[targetIdx] {
				if pos, ok := tableDef.Name2ColIndex[catalog.ResolveAlias(name)]; ok &&
					pos >= 0 && int(pos) < len(tableDef.Cols) && generatedColumnDefaultAssignment(tableDef.Cols[pos], expr) {
					continue
				}
				seed[name] = struct{}{}
				writes = true
			}
			if writes {
				effectiveTargets = append(effectiveTargets, targetIdx)
			}
		}
		if len(effectiveTargets) < 2 {
			continue
		}
		for _, col := range tableDef.Cols {
			if col.OnUpdate != nil && col.OnUpdate.Expr != nil {
				seed[col.Name] = struct{}{}
			}
		}
		possiblyChanged, err := collectGeneratedColumnDependents(ctx, tableDef, seed)
		if err != nil {
			return err
		}
		for name := range protectedCols {
			if columnPossiblyChanged(tableDef, possiblyChanged, name) {
				return moerr.NewMultiUpdateKeyConflict(ctx,
					dmlCtx.aliases[effectiveTargets[0]], dmlCtx.aliases[effectiveTargets[1]])
			}
		}
	}
	return nil
}

func collectPartitionExprColumnNames(expr *plan.Expr, tableDef *plan.TableDef, names map[string]struct{}) {
	if expr == nil {
		return
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		colName := e.Col.Name
		pos := e.Col.ColPos
		if pos >= 0 && int(pos) < len(tableDef.Cols) {
			bound := tableDef.Cols[pos].Name
			if colName == "" || colName == bound || strings.HasSuffix(colName, "."+bound) {
				names[bound] = struct{}{}
				return
			}
		}
		// A dot can be part of a column identifier. Prefer the longest
		// matching name when recovering a qualified column reference.
		for {
			if _, ok := tableDef.Name2ColIndex[colName]; ok {
				names[colName] = struct{}{}
				return
			}
			_, suffix, qualified := strings.Cut(colName, ".")
			if !qualified {
				break
			}
			colName = suffix
		}
		if pos >= 0 && int(pos) < len(tableDef.Cols) {
			names[tableDef.Cols[pos].Name] = struct{}{}
		}
	case *plan.Expr_F:
		for _, arg := range e.F.Args {
			collectPartitionExprColumnNames(arg, tableDef, names)
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			collectPartitionExprColumnNames(item, tableDef, names)
		}
	}
}

func physicalTargetUpdateCounts(dmlCtx *DMLContext) map[uint64]int {
	counts := make(map[uint64]int)
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		counts[dmlCtx.tableDefs[targetIdx].TblId]++
	}
	return counts
}

func collectPhysicalTargetAssignedCols(
	dmlCtx *DMLContext,
	newColName2Idx map[string]int32,
) map[int]map[string]struct{} {
	assignedColsByTarget := make(map[int]map[string]struct{})
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 {
			continue
		}
		alias := dmlCtx.aliases[targetIdx]
		for _, col := range dmlCtx.tableDefs[targetIdx].Cols {
			if _, assigned := newColName2Idx[alias+"."+col.Name]; !assigned {
				continue
			}
			if assignedColsByTarget[targetIdx] == nil {
				assignedColsByTarget[targetIdx] = make(map[string]struct{})
			}
			assignedColsByTarget[targetIdx][col.Name] = struct{}{}
		}
	}
	return assignedColsByTarget
}

func (builder *QueryBuilder) mergeSamePhysicalTargetAssignments(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	dmlCtx *DMLContext,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
	targetBranchActivePos []int32,
	assignedColsByTarget map[int]map[string]struct{},
	colOffsets []int32,
	mergeRepeatedPhysicalTargets bool,
	exclusiveTargetBranches bool,
	validateMergedUnique bool,
) (int32, *plan.Node, int32, error) {
	if err := builder.checkPlanningCanceled(); err != nil {
		return 0, nil, 0, err
	}
	targetsByTableID := make(map[uint64][]int)
	var tableIDs []uint64
	for _, i := range dmlCtx.updateTargetOrder {
		updateCols := dmlCtx.updateCol2Expr[i]
		if len(updateCols) > 0 {
			tableID := dmlCtx.tableDefs[i].TblId
			if len(targetsByTableID[tableID]) == 0 {
				tableIDs = append(tableIDs, tableID)
			}
			targetsByTableID[tableID] = append(targetsByTableID[tableID], i)
		}
	}

	if len(tableIDs) < 2 {
		hasRepeatedPhysicalTarget := false
		for _, targets := range targetsByTableID {
			if len(targets) > 1 {
				hasRepeatedPhysicalTarget = true
				break
			}
		}
		if !hasRepeatedPhysicalTarget {
			return lastNodeID, selectNode, selectNodeTag, nil
		}
	}
	if len(tableIDs) == 0 {
		return lastNodeID, selectNode, selectNodeTag, nil
	}
	// Reserve the final-row positions needed by every alias before branching.
	// Every physical-target branch must expose exactly the same schema to the
	// outer UNION ALL, including columns assigned through a sibling alias.
	for _, tableID := range tableIDs {
		targets := targetsByTableID[tableID]
		if len(targets) < 2 {
			continue
		}
		updatedCols := make(map[string]struct{})
		for _, targetIdx := range targets {
			for colName := range dmlCtx.updateCol2Expr[targetIdx] {
				updatedCols[colName] = struct{}{}
			}
		}
		for _, targetIdx := range targets {
			alias := dmlCtx.aliases[targetIdx]
			for colName := range updatedCols {
				key := alias + "." + colName
				if _, exists := newColName2Idx[key]; exists {
					continue
				}
				oldPos := oldColName2Idx[key]
				newColName2Idx[key] = oldPos
				oldColName2Idx[key] = int32(len(selectNode.ProjectList))
				selectNode.ProjectList = append(
					selectNode.ProjectList,
					DeepCopyExpr(selectNode.ProjectList[oldPos]),
				)
			}
		}
	}

	sourceSinkID := appendSinkNode(builder, bindCtx, lastNodeID)
	builder.qry.Nodes[sourceSinkID].ExtraOptions = materialized.CTESinkOption
	if builder.preserveSinkProjection == nil {
		builder.preserveSinkProjection = make(map[int32]struct{})
	}
	builder.preserveSinkProjection[sourceSinkID] = struct{}{}
	sourceStep := builder.appendStep(sourceSinkID)

	targetGroups := make([][]int, 0, len(tableIDs))
	if mergeRepeatedPhysicalTargets {
		for _, tableID := range tableIDs {
			targetGroups = append(targetGroups, targetsByTableID[tableID])
		}
	} else {
		for _, tableID := range tableIDs {
			for _, targetIdx := range targetsByTableID[tableID] {
				targetGroups = append(targetGroups, []int{targetIdx})
			}
		}
	}
	sort.SliceStable(targetGroups, func(i, j int) bool {
		return len(targetGroups[i]) < len(targetGroups[j])
	})
	branchIDs := make([]int32, 0, len(targetGroups))
	branchNodes := make([]*plan.Node, 0, len(targetGroups))
	for _, targets := range targetGroups {
		if err := builder.checkPlanningCanceled(); err != nil {
			return 0, nil, 0, err
		}
		var branchID int32
		var branchNode *plan.Node
		var err error
		if len(targets) > 1 {
			if validateMergedUnique {
				branchID, branchNode, err = builder.mergeRepeatedPhysicalTargetAssignmentsWithUniqueFallback(
					bindCtx,
					sourceStep,
					selectNode,
					dmlCtx,
					targets,
					oldColName2Idx,
					newColName2Idx,
					assignedColsByTarget,
					targetBranchActivePos,
				)
			} else {
				branchID, branchNode, err = builder.mergeSamePhysicalTargetAssignmentsAcrossTuples(
					bindCtx,
					sourceStep,
					selectNode,
					dmlCtx,
					targets,
					targets,
					oldColName2Idx,
					newColName2Idx,
					assignedColsByTarget,
					targetBranchActivePos,
					false,
					nil,
				)
			}
		} else {
			branchID, branchNode, err = builder.projectPhysicalTargetSource(
				bindCtx,
				sourceStep,
				selectNode,
				dmlCtx,
				targets[0],
				oldColName2Idx,
				newColName2Idx,
				targetBranchActivePos,
				exclusiveTargetBranches,
			)
		}
		if err != nil {
			return 0, nil, 0, err
		}
		branchIDs = append(branchIDs, branchID)
		branchNodes = append(branchNodes, branchNode)
	}

	if len(branchIDs) > 1 {
		for i := range branchIDs {
			branchSinkID := appendSinkNode(builder, bindCtx, branchIDs[i])
			if builder.preserveSinkProjection == nil {
				builder.preserveSinkProjection = make(map[int32]struct{})
			}
			builder.preserveSinkProjection[branchSinkID] = struct{}{}
			branchStep := builder.appendStep(branchSinkID)
			branchScanID := builder.appendPositionalSinkScan(bindCtx, branchStep)
			branchTag := builder.genNewBindTag()
			branchProject := make([]*plan.Expr, len(branchNodes[i].ProjectList))
			for pos, expr := range branchNodes[i].ProjectList {
				branchProject[pos] = &plan.Expr{
					Typ: expr.Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{RelPos: 0, ColPos: int32(pos)},
					},
				}
			}
			materializedNode := &plan.Node{
				NodeType:    plan.Node_PROJECT,
				Children:    []int32{branchScanID},
				ProjectList: branchProject,
				BindingTags: []int32{branchTag},
			}
			branchIDs[i] = builder.appendNode(materializedNode, bindCtx)
			branchNodes[i] = materializedNode
		}
	}

	unionID := branchIDs[0]
	unionNode := branchNodes[0]
	unionInputTag := unionNode.BindingTags[0]
	for branchIdx := 1; branchIdx < len(branchIDs); branchIdx++ {
		unionProject := make([]*plan.Expr, len(unionNode.ProjectList))
		for pos, expr := range unionNode.ProjectList {
			unionProject[pos] = &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{RelPos: unionInputTag, ColPos: int32(pos)},
				},
			}
		}
		unionTag := builder.genNewBindTag()
		unionNode = &plan.Node{
			NodeType:    plan.Node_UNION_ALL,
			Children:    []int32{unionID, branchIDs[branchIdx]},
			ProjectList: unionProject,
			BindingTags: []int32{unionTag},
		}
		unionID = builder.appendNode(unionNode, bindCtx)
		unionInputTag = unionTag
	}
	return unionID, unionNode, unionInputTag, nil
}

func (builder *QueryBuilder) appendPositionalSinkScan(bindCtx *BindContext, sourceStep int32) int32 {
	scanID := appendSinkScanNode(builder, bindCtx, sourceStep)
	if builder.preserveScanProjection == nil {
		builder.preserveScanProjection = make(map[int32]struct{})
	}
	builder.preserveScanProjection[scanID] = struct{}{}
	if builder.positionalSinkScans == nil {
		builder.positionalSinkScans = make(map[int32]struct{})
	}
	builder.positionalSinkScans[scanID] = struct{}{}
	return scanID
}

func nullUpdateProjectionExpr(typ plan.Type) *plan.Expr {
	expr := makePlan2NullConstExprWithType()
	expr.Typ = typ
	expr.Typ.NotNullable = false
	return expr
}

// projectPhysicalTargetSource isolates one physical target from the shared join
// stream. Other targets are NULL so their independent selectors ignore this
// branch after all physical-target streams are combined with UNION ALL.
func (builder *QueryBuilder) projectPhysicalTargetSource(
	bindCtx *BindContext,
	sourceStep int32,
	selectNode *plan.Node,
	dmlCtx *DMLContext,
	targetIdx int,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
	targetBranchActivePos []int32,
	exclusiveTarget bool,
) (int32, *plan.Node, error) {
	scanID := builder.appendPositionalSinkScan(bindCtx, sourceStep)
	project := make([]*plan.Expr, len(selectNode.ProjectList))
	for pos, expr := range selectNode.ProjectList {
		project[pos] = &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: 0, ColPos: int32(pos)},
			},
		}
	}
	copyPos := func(pos int32) {
		project[pos] = &plan.Expr{
			Typ: selectNode.ProjectList[pos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: 0, ColPos: pos},
			},
		}
	}
	alias := dmlCtx.aliases[targetIdx]
	for _, col := range dmlCtx.tableDefs[targetIdx].Cols {
		copyPos(oldColName2Idx[alias+"."+col.Name])
		if pos, ok := newColName2Idx[alias+"."+col.Name]; ok {
			copyPos(pos)
		}
	}
	targetRowIDPos := oldColName2Idx[alias+"."+catalog.Row_ID]
	targetRowIDExpr := DeepCopyExpr(project[targetRowIDPos])
	for otherIdx, activePos := range targetBranchActivePos {
		if activePos < 0 {
			continue
		}
		if exclusiveTarget && otherIdx != targetIdx {
			project[activePos] = makePlan2BoolConstExprWithType(false)
			continue
		}
		operator := "isnull"
		if otherIdx == targetIdx {
			operator = "isnotnull"
		}
		activeExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			operator,
			[]*plan.Expr{DeepCopyExpr(targetRowIDExpr)},
		)
		if err != nil {
			return 0, nil, err
		}
		if otherIdx == targetIdx {
			inputActiveExpr := &plan.Expr{
				Typ: selectNode.ProjectList[activePos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: 0,
					ColPos: activePos,
				}},
			}
			activeExpr, err = BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"and",
				[]*plan.Expr{inputActiveExpr, activeExpr},
			)
			if err != nil {
				return 0, nil, err
			}
		}
		project[activePos] = activeExpr
	}
	tag := builder.genNewBindTag()
	node := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{scanID},
		ProjectList: project,
		BindingTags: []int32{tag},
	}
	return builder.appendNode(node, bindCtx), node, nil
}

type physicalTargetContribution struct {
	targetIdx       int
	colName         string
	valuePos        int32
	markerPos       int32
	nullPos         int32
	outputValuePos  int32
	outputMarkerPos int32
}

type physicalTargetCandidateSource struct {
	baseWidth        int
	contributions    []physicalTargetContribution
	oldValuePosByCol map[string]int32
	currentPosByCol  map[string]int32
}

type physicalTargetFiller struct {
	sourcePos    int32
	canonicalPos int32
	outputPos    []int32
}

// makeMergedTargetCommittedImageChangedExpr compares two committed column
// images the way the automatic ON UPDATE guard does: CHAR images compare as
// rtrimmed, guarded types compare their committed byte representations via
// serial, and the comparison itself stays NULL-safe. The candidate admission
// prefix and the final accepted map share this one calculation.
func (builder *QueryBuilder) makeMergedTargetCommittedImageChangedExpr(
	oldExpr, newExpr *plan.Expr,
) (*plan.Expr, error) {
	var err error
	if newExpr.Typ.Id == int32(types.T_char) {
		if oldExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "rtrim", []*plan.Expr{oldExpr}); err != nil {
			return nil, err
		}
		if newExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "rtrim", []*plan.Expr{newExpr}); err != nil {
			return nil, err
		}
	}
	if needCommittedBytesGuard(oldExpr.Typ) {
		// <=> would answer collation-key equality here: pack the
		// committed byte representations first, as the single-target
		// automatic guard does. serial maps NULL cells to NULL, so
		// <=> stays NULL-safe and byte-exact.
		if oldExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", []*plan.Expr{oldExpr}); err != nil {
			return nil, err
		}
		if newExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", []*plan.Expr{newExpr}); err != nil {
			return nil, err
		}
	}
	equal, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=>", []*plan.Expr{oldExpr, newExpr})
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{equal})
}

// addMergedGeneratedImageChanges compares generated values evaluated from the
// merged user image, not the intermediate results contributed by individual
// aliases. Missing inputs use the immutable old row, including automatic
// columns that have not been explicitly assigned. This breaks the dependency
// cycle between automatic ON UPDATE values and generated columns that read
// them. After resolving automatic values, the existing final-image projection
// recomputes the generated columns again using those resolved values.
func (builder *QueryBuilder) addMergedGeneratedImageChanges(
	tableDef *plan.TableDef,
	oldValue func(string) *plan.Expr,
	userValues map[string]*plan.Expr,
	baseChanged *plan.Expr,
	ignore bool,
) (*plan.Expr, error) {
	if !slices.ContainsFunc(tableDef.Cols, func(col *plan.ColDef) bool { return col.GeneratedCol != nil }) {
		return baseChanged, nil
	}
	inputs := make([]*plan.Expr, len(tableDef.Cols))
	for pos, col := range tableDef.Cols {
		inputs[pos] = userValues[col.Name]
		if inputs[pos] == nil {
			inputs[pos] = oldValue(col.Name)
		}
	}
	var generatedChanged *plan.Expr
	// The catalog disallows forward references to generated columns, so
	// evaluation in column order also handles transitive generated inputs.
	for pos, col := range tableDef.Cols {
		if col.GeneratedCol == nil {
			continue
		}
		gen, err := builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(col.GeneratedCol.Expr), ignore)
		if err != nil {
			return nil, err
		}
		inputs[pos] = substituteColRefsInExpr(gen, inputs, 0)
		changed, err := builder.makeMergedTargetCommittedImageChangedExpr(oldValue(col.Name), inputs[pos])
		if err != nil {
			return nil, err
		}
		if generatedChanged == nil {
			generatedChanged = changed
		} else {
			generatedChanged, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{generatedChanged, changed})
			if err != nil {
				return nil, err
			}
		}
	}
	if baseChanged == nil {
		return generatedChanged, nil
	}
	// A changed base image already requires refreshing the automatic column.
	// Do not evaluate generated expressions against a provisional automatic
	// value when it will not be used as the final stored row.
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{
		baseChanged, makePlan2BoolConstExprWithType(true), generatedChanged,
	})
}

// mergeRepeatedPhysicalTargetAssignmentsWithUniqueFallback advances one alias
// at a time over the current physical row image. If an alias candidate violates
// a final-row constraint, only that alias is discarded; later aliases still run
// against the last accepted image. Hidden contribution columns remain attached
// to the image until the final step so a rejected alias can never be revived by
// a later candidate.
func (builder *QueryBuilder) mergeRepeatedPhysicalTargetAssignmentsWithUniqueFallback(
	bindCtx *BindContext,
	sourceStep int32,
	selectNode *plan.Node,
	dmlCtx *DMLContext,
	targets []int,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
	assignedColsByTarget map[int]map[string]struct{},
	targetBranchActivePos []int32,
) (int32, *plan.Node, error) {
	if err := builder.checkPlanningCanceled(); err != nil {
		return 0, nil, err
	}
	candidateOldColName2Idx := maps.Clone(oldColName2Idx)
	candidateNewColName2Idx := maps.Clone(newColName2Idx)
	var candidateSource physicalTargetCandidateSource
	sharedID, sharedNode, err := builder.mergeSamePhysicalTargetAssignmentsAcrossTuples(
		bindCtx,
		sourceStep,
		selectNode,
		dmlCtx,
		targets,
		targets,
		candidateOldColName2Idx,
		candidateNewColName2Idx,
		assignedColsByTarget,
		targetBranchActivePos,
		true,
		&candidateSource,
	)
	if err != nil {
		return 0, nil, err
	}
	ownerIdx := targets[0]
	ownerAlias := dmlCtx.aliases[ownerIdx]
	tableDef := dmlCtx.tableDefs[ownerIdx]
	outputOldColName2Idx := maps.Clone(candidateOldColName2Idx)
	outputNewColName2Idx := maps.Clone(candidateNewColName2Idx)
	candidateSource.currentPosByCol = make(map[string]int32, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		oldPos := candidateSource.oldValuePosByCol[col.Name]
		candidateSource.currentPosByCol[col.Name] = int32(len(sharedNode.ProjectList))
		sharedNode.ProjectList = append(sharedNode.ProjectList, DeepCopyExpr(sharedNode.ProjectList[oldPos]))
	}
	for _, targetIdx := range targets {
		alias := dmlCtx.aliases[targetIdx]
		for _, col := range tableDef.Cols {
			candidateNewColName2Idx[alias+"."+col.Name] = candidateSource.currentPosByCol[col.Name]
		}
	}

	// Preserve the accepted key image alongside each candidate. A candidate
	// that leaves a key unchanged must be allowed to replace its own current-row
	// reservation; comparing only with the statement-old key cannot distinguish
	// that case after an earlier alias has already changed the key.
	previousCurrentPosByCol := make(map[string]int32)
	assignedUniqueCols := make(map[string]struct{})
	assignedCols := make(map[string]struct{})
	for _, targetIdx := range targets {
		for col := range assignedColsByTarget[targetIdx] {
			assignedCols[col] = struct{}{}
		}
	}
	for _, idxDef := range tableDef.Indexes {
		if !idxDef.Unique {
			continue
		}
		indexAssigned, dependencyErr := irregularIndexAffectedByUpdatedColumnNames(tableDef, idxDef, assignedCols)
		if dependencyErr != nil {
			return 0, nil, dependencyErr
		}
		if !indexAssigned {
			continue
		}
		for _, rawPart := range idxDef.Parts {
			assignedUniqueCols[catalog.ResolveAlias(rawPart)] = struct{}{}
		}
	}
	previousCurrentCols := make([]string, 0, len(assignedUniqueCols))
	for _, col := range tableDef.Cols {
		if _, ok := assignedUniqueCols[col.Name]; ok {
			previousCurrentCols = append(previousCurrentCols, col.Name)
		}
	}

	sharedSinkID := appendSinkNode(builder, bindCtx, sharedID)
	if builder.preserveSinkProjection == nil {
		builder.preserveSinkProjection = make(map[int32]struct{})
	}
	builder.preserveSinkProjection[sharedSinkID] = struct{}{}
	sharedStep := builder.appendStep(sharedSinkID)
	// The shared aggregate contains all alias contributions. Reset the visible
	// row image to the old physical row and retain only the hidden contribution
	// values/markers as input for the greedy steps below.
	initialScanID := builder.appendPositionalSinkScan(bindCtx, sharedStep)
	initialProject := make([]*plan.Expr, len(sharedNode.ProjectList))
	for pos, expr := range sharedNode.ProjectList {
		initialProject[pos] = &plan.Expr{
			Typ:  expr.Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: int32(pos)}},
		}
	}
	for _, col := range tableDef.Cols {
		oldPos := candidateSource.oldValuePosByCol[col.Name]
		// Alias-local new positions can overlap sibling preserved-old positions.
		// Read the dedicated immutable physical-row copy rather than the visible
		// merged layout, whose slots intentionally serve multiple aliases.
		oldExpr := &plan.Expr{
			Typ: sharedNode.ProjectList[oldPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: 0,
				ColPos: oldPos,
			}},
		}
		for _, targetIdx := range targets {
			aliasKey := dmlCtx.aliases[targetIdx] + "." + col.Name
			initialProject[candidateOldColName2Idx[aliasKey]] = DeepCopyExpr(oldExpr)
		}
		initialProject[candidateSource.currentPosByCol[col.Name]] = DeepCopyExpr(oldExpr)
	}
	for _, targetIdx := range targets {
		initialProject[targetBranchActivePos[targetIdx]] = makePlan2BoolConstExprWithType(false)
	}
	initialTag := builder.genNewBindTag()
	currentNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{initialScanID},
		ProjectList: initialProject,
		BindingTags: []int32{initialTag},
	}
	currentID := builder.appendNode(currentNode, bindCtx)

	// Reconstruct each alias's local image from the snapshot and its own
	// normalized contributions. The composed image is a separate FK domain.
	var localOld, localNew map[string]int32
	var checkForeignKeys bool
	if len(tableDef.Checks) != 0 && len(tableDef.Fkeys) != 0 {
		checkForeignKeys, err = IsForeignKeyChecksEnabled(builder.compCtx)
		if err != nil {
			return 0, nil, err
		}
	}
	needsLocalImage := checkForeignKeys
	if len(tableDef.Checks) != 0 && !needsLocalImage {
		for _, targetIdx := range targets {
			if len(dmlCtx.asyncDatalinkColumns[targetIdx]) != 0 {
				needsLocalImage = true
				break
			}
		}
	}
	if needsLocalImage {
		localOld = make(map[string]int32)
		localNew = make(map[string]int32)
		for _, targetIdx := range targets {
			for _, col := range tableDef.Cols {
				key := dmlCtx.aliases[targetIdx] + "." + col.Name
				pos := candidateSource.oldValuePosByCol[col.Name]
				localOld[key] = pos
				if _, ok := newColName2Idx[key]; ok {
					localNew[key] = pos
				}
			}
		}
		for _, contribution := range candidateSource.contributions {
			key := dmlCtx.aliases[contribution.targetIdx] + "." + contribution.colName
			localNew[key] = contribution.outputValuePos
		}
	}
	rowIDPos := candidateSource.oldValuePosByCol[catalog.Row_ID]
	groupAssignedColNames := make([]string, 0, len(candidateSource.contributions))
	seenAssignedCol := make(map[string]struct{}, len(candidateSource.contributions))
	for _, contribution := range candidateSource.contributions {
		if _, seen := seenAssignedCol[contribution.colName]; seen {
			continue
		}
		seenAssignedCol[contribution.colName] = struct{}{}
		groupAssignedColNames = append(groupAssignedColNames, contribution.colName)
	}
	sort.Strings(groupAssignedColNames)
	// Reserve step slots up front. Compile walks query steps backwards, so assign
	// the first table target the highest slot and descend from there. The logical
	// candidate chain and runtime launch order therefore agree without relying on
	// the order in which SET assignments happened to create targets.
	candidateStepBase := len(builder.qry.Steps)
	builder.qry.Steps = append(builder.qry.Steps, make([]int32, len(targets))...)
	for targetPos, targetIdx := range targets {
		if err = builder.checkPlanningCanceled(); err != nil {
			return 0, nil, err
		}
		currentSinkID := appendSinkNode(builder, bindCtx, currentID)
		builder.qry.Nodes[currentSinkID].ExtraOptions = materialized.CTESinkOption
		builder.preserveSinkProjection[currentSinkID] = struct{}{}
		currentStep := int32(candidateStepBase + len(targets) - 1 - targetPos)
		builder.qry.Steps[currentStep] = currentSinkID

		candidateScanID := builder.appendPositionalSinkScan(bindCtx, currentStep)
		candidateWidth := len(currentNode.ProjectList)
		candidateProject := make([]*plan.Expr, candidateWidth, candidateWidth+len(previousCurrentCols))
		for pos := range candidateWidth {
			candidateProject[pos] = &plan.Expr{
				Typ:  currentNode.ProjectList[pos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: int32(pos)}},
			}
		}
		for _, colName := range previousCurrentCols {
			currentPos := candidateSource.currentPosByCol[colName]
			previousCurrentPosByCol[colName] = int32(len(candidateProject))
			candidateProject = append(candidateProject, &plan.Expr{
				Typ:  currentNode.ProjectList[currentPos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: currentPos}},
			})
		}
		var activeExpr *plan.Expr
		applyContributionMirror := func(contribution physicalTargetContribution, valueExpr, guardExpr *plan.Expr) error {
			for _, aliasIdx := range targets {
				newPos := candidateNewColName2Idx[dmlCtx.aliases[aliasIdx]+"."+contribution.colName]
				markerExpr := &plan.Expr{
					Typ: currentNode.ProjectList[contribution.outputMarkerPos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: 0, ColPos: contribution.outputMarkerPos,
					}},
				}
				applyExpr := markerExpr
				if guardExpr != nil {
					anded, andErr := BindFuncExprImplByPlanExpr(
						builder.GetContext(), "and", []*plan.Expr{markerExpr, guardExpr})
					if andErr != nil {
						return andErr
					}
					applyExpr = anded
				}
				applied, ifErr := BindFuncExprImplByPlanExpr(
					builder.GetContext(), "if", []*plan.Expr{
						applyExpr, valueExpr, candidateProject[newPos],
					})
				if ifErr != nil {
					return ifErr
				}
				candidateProject[newPos] = applied
			}
			return nil
		}
		// Pass 1: assignments and explicit contributions build the accepted
		// prefix. Automatic ON UPDATE values resolve from that prefix in the
		// second pass, so every admission check and the stored image describe
		// the same physical row.
		for _, contribution := range candidateSource.contributions {
			if contribution.targetIdx != targetIdx {
				continue
			}
			if _, isExplicitContribution := dmlCtx.updateCol2Expr[contribution.targetIdx][contribution.colName]; !isExplicitContribution {
				if contributionCol := tableDef.Cols[tableDef.Name2ColIndex[contribution.colName]]; contributionCol.OnUpdate != nil && contributionCol.OnUpdate.Expr != nil {
					continue
				}
			}
			valueExpr := &plan.Expr{
				Typ: currentNode.ProjectList[contribution.outputValuePos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: 0, ColPos: contribution.outputValuePos,
				}},
			}
			applyErr := applyContributionMirror(contribution, valueExpr, nil)
			if applyErr != nil {
				return 0, nil, applyErr
			}
		}
		// Pass 2: automatic ON UPDATE contributions resolve from the accepted
		// prefix with the same calculation the final map uses, so CHECK, FK and
		// unique admission evaluate the image the final accepted write stores.
		// A mixed column whose earlier explicit contribution was accepted
		// keeps that value.
		for _, contribution := range candidateSource.contributions {
			if contribution.targetIdx != targetIdx {
				continue
			}
			if _, isExplicitContribution := dmlCtx.updateCol2Expr[contribution.targetIdx][contribution.colName]; isExplicitContribution {
				continue
			}
			contributionCol := tableDef.Cols[tableDef.Name2ColIndex[contribution.colName]]
			if contributionCol.OnUpdate == nil || contributionCol.OnUpdate.Expr == nil {
				continue
			}
			var earlierExplicitAccepted *plan.Expr
			for earlierPos, earlierTargetIdx := range targets {
				if earlierPos >= targetPos {
					break
				}
				if _, earlierIsExplicit := dmlCtx.updateCol2Expr[earlierTargetIdx][contribution.colName]; !earlierIsExplicit {
					continue
				}
				earlierAcceptedExpr := &plan.Expr{
					Typ: currentNode.ProjectList[targetBranchActivePos[earlierTargetIdx]].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: 0, ColPos: targetBranchActivePos[earlierTargetIdx],
					}},
				}
				if earlierExplicitAccepted == nil {
					earlierExplicitAccepted = earlierAcceptedExpr
				} else {
					ored, orErr := BindFuncExprImplByPlanExpr(
						builder.GetContext(), "or", []*plan.Expr{earlierExplicitAccepted, earlierAcceptedExpr})
					if orErr != nil {
						return 0, nil, orErr
					}
					earlierExplicitAccepted = ored
				}
			}
			var explicitKeptExpr *plan.Expr
			if earlierExplicitAccepted != nil {
				// Rows that already accepted an explicit contribution for
				// this column keep that value; the candidate preview and the
				// final map agree on the same physical image.
				notExpr, notErr := BindFuncExprImplByPlanExpr(
					builder.GetContext(), "not", []*plan.Expr{earlierExplicitAccepted})
				if notErr != nil {
					return 0, nil, notErr
				}
				explicitKeptExpr = notExpr
			}
			var anyChanged *plan.Expr
			userValues := make(map[string]*plan.Expr)
			for _, updatedColName := range groupAssignedColNames {
				if updatedColName == contribution.colName {
					continue
				}
				updatedCol := tableDef.Cols[tableDef.Name2ColIndex[updatedColName]]
				// Compare generated values only after normalizing their inputs.
				if updatedCol.GeneratedCol != nil {
					continue
				}
				oldPosD, hasOldD := candidateOldColName2Idx[ownerAlias+"."+updatedColName]
				if !hasOldD {
					continue
				}
				newPosD, hasNewD := candidateNewColName2Idx[ownerAlias+"."+updatedColName]
				if !hasNewD {
					continue
				}
				oldExprD := &plan.Expr{
					Typ: currentNode.ProjectList[oldPosD].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: 0, ColPos: oldPosD,
					}},
				}
				newExprD := candidateProject[newPosD]
				if updatedCol.OnUpdate != nil && updatedCol.OnUpdate.Expr != nil {
					updatedColHasAutomatic := false
					var updatedColApplyExplicit *plan.Expr
					for _, relatedContribution := range candidateSource.contributions {
						if relatedContribution.colName != updatedColName {
							continue
						}
						if _, relatedIsExplicit := dmlCtx.updateCol2Expr[relatedContribution.targetIdx][updatedColName]; !relatedIsExplicit {
							updatedColHasAutomatic = true
							continue
						}
						relatedMarkerExpr := &plan.Expr{
							Typ: currentNode.ProjectList[relatedContribution.outputMarkerPos].Typ,
							Expr: &plan.Expr_Col{Col: &plan.ColRef{
								RelPos: 0, ColPos: relatedContribution.outputMarkerPos,
							}},
						}
						var relatedApplyExpr *plan.Expr
						if relatedContribution.targetIdx == targetIdx {
							// The current alias previews as applied.
							relatedApplyExpr = relatedMarkerExpr
						} else {
							relatedAcceptedExpr := &plan.Expr{
								Typ: currentNode.ProjectList[targetBranchActivePos[relatedContribution.targetIdx]].Typ,
								Expr: &plan.Expr_Col{Col: &plan.ColRef{
									RelPos: 0, ColPos: targetBranchActivePos[relatedContribution.targetIdx],
								}},
							}
							anded, andErr := BindFuncExprImplByPlanExpr(
								builder.GetContext(), "and", []*plan.Expr{relatedMarkerExpr, relatedAcceptedExpr})
							if andErr != nil {
								return 0, nil, andErr
							}
							relatedApplyExpr = anded
						}
						if updatedColApplyExplicit == nil {
							updatedColApplyExplicit = relatedApplyExpr
						} else {
							ored, orErr := BindFuncExprImplByPlanExpr(
								builder.GetContext(), "or", []*plan.Expr{updatedColApplyExplicit, relatedApplyExpr})
							if orErr != nil {
								return 0, nil, orErr
							}
							updatedColApplyExplicit = ored
						}
					}
					if updatedColHasAutomatic {
						// An automatically resolved sibling never counts as a
						// user change; where its explicit contribution applies
						// that value is the user input and counts there only.
						if updatedColApplyExplicit == nil {
							continue
						}
						condExpr, ifErr := BindFuncExprImplByPlanExpr(
							builder.GetContext(), "if", []*plan.Expr{updatedColApplyExplicit, newExprD, oldExprD})
						if ifErr != nil {
							return 0, nil, ifErr
						}
						newExprD = condExpr
					}
					// A purely explicit ON UPDATE column counts like assigned
					// data: its explicit value is the user input.
				}
				userValues[updatedColName] = newExprD
				changedD, changedErr := builder.makeMergedTargetCommittedImageChangedExpr(oldExprD, newExprD)
				if changedErr != nil {
					return 0, nil, changedErr
				}
				if anyChanged == nil {
					anyChanged = changedD
				} else {
					ored, orErr := BindFuncExprImplByPlanExpr(
						builder.GetContext(), "or", []*plan.Expr{anyChanged, changedD})
					if orErr != nil {
						return 0, nil, orErr
					}
					anyChanged = ored
				}
			}
			anyChanged, err = builder.addMergedGeneratedImageChanges(tableDef, func(name string) *plan.Expr {
				pos := candidateSource.oldValuePosByCol[name]
				return &plan.Expr{Typ: currentNode.ProjectList[pos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: pos}}}
			}, userValues, anyChanged, true)
			if err != nil {
				return 0, nil, err
			}
			if anyChanged == nil {
				// No other assigned column can drive the refresh here.
				continue
			}
			onUpdateDefExpr, bindErr := builder.bindUpdateAutomaticValue(contributionCol, true)
			if bindErr != nil {
				return 0, nil, bindErr
			}
			oldPosThis := candidateOldColName2Idx[ownerAlias+"."+contribution.colName]
			oldExprThis := &plan.Expr{
				Typ: currentNode.ProjectList[oldPosThis].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: 0, ColPos: oldPosThis,
				}},
			}
			resolvedExpr, resolveErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{
				anyChanged,
				onUpdateDefExpr,
				oldExprThis,
			})
			if resolveErr != nil {
				return 0, nil, resolveErr
			}
			applyErr := applyContributionMirror(contribution, resolvedExpr, explicitKeptExpr)
			if applyErr != nil {
				return 0, nil, applyErr
			}
		}
		// The alias stays present wherever any of its contributions carries a
		// marker; the last contribution keeps deciding, as before.
		for _, contribution := range candidateSource.contributions {
			if contribution.targetIdx != targetIdx {
				continue
			}
			markerExpr := &plan.Expr{
				Typ: currentNode.ProjectList[contribution.outputMarkerPos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: 0, ColPos: contribution.outputMarkerPos,
				}},
			}
			activeExpr, err = BindFuncExprImplByPlanExpr(
				builder.GetContext(), "isnotnull", []*plan.Expr{markerExpr})
			if err != nil {
				return 0, nil, err
			}
		}
		if activeExpr == nil {
			activeExpr = makePlan2BoolConstExprWithType(false)
		}
		candidateProject[targetBranchActivePos[targetIdx]] = activeExpr
		candidateTag := builder.genNewBindTag()
		candidateNode := &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{candidateScanID},
			ProjectList: candidateProject,
			BindingTags: []int32{candidateTag},
		}
		candidateID := builder.appendNode(candidateNode, bindCtx)
		err = builder.recomputeMergedPhysicalTargetGeneratedColumns(
			candidateNode,
			dmlCtx,
			ownerIdx,
			candidateOldColName2Idx,
			candidateNewColName2Idx,
		)
		if err != nil {
			return 0, nil, err
		}
		if len(tableDef.Checks) > 0 {
			candidateID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_FILTER, Children: []int32{candidateID},
				FilterList: []*plan.Expr{{Typ: activeExpr.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: candidateTag, ColPos: targetBranchActivePos[targetIdx],
				}}}},
				ProjectList:     getProjectionByLastNodeIfAvailable(builder, candidateID),
				FilterIsBarrier: true,
			}, bindCtx)
			candidateID, err = appendCheckConstraintPlanWithColLookupAndEligibility(
				builder,
				bindCtx,
				tableDef,
				candidateID,
				candidateTag,
				func(colName string) (int32, bool) {
					qualifiedName := ownerAlias + "." + colName
					if pos, updated := candidateNewColName2Idx[qualifiedName]; updated {
						return pos, true
					}
					pos, found := candidateOldColName2Idx[qualifiedName]
					return pos, found
				},
				true,
				nil,
			)
			if err != nil {
				return 0, nil, err
			}
			alias := dmlCtx.aliases[targetIdx]
			candidateID, err = appendAsyncDatalinkAdmission(
				builder, bindCtx, tableDef, asyncDatalinkUpdateColumns(dmlCtx, targetIdx, localNew), candidateID, candidateTag,
				func(name string) (int32, bool) {
					key := alias + "." + name
					if pos, ok := localNew[key]; ok {
						return pos, true
					}
					pos, ok := localOld[key]
					return pos, ok
				}, nil,
			)
			if err != nil {
				return 0, nil, err
			}
			if checkForeignKeys {
				candidateID, candidateTag, candidateNode, err = builder.appendUpdateChildForeignKeyAssertions(
					bindCtx, tableDef, alias, candidateID, candidateTag, candidateNode, localOld, localNew, nil,
				)
				if err != nil {
					return 0, nil, err
				}
			}
		}
		candidateID, candidateTag, candidateNode, err = builder.appendMergedPhysicalTargetChildForeignKeyChecks(
			bindCtx,
			tableDef,
			ownerAlias,
			candidateID,
			candidateTag,
			candidateNode,
			candidateOldColName2Idx,
			candidateNewColName2Idx,
		)
		if err != nil {
			return 0, nil, err
		}
		candidateID, _, candidateNode, err = builder.appendMergedPhysicalTargetParentRestrictChecks(
			bindCtx,
			tableDef,
			ownerAlias,
			candidateID,
			candidateTag,
			candidateNode,
			candidateOldColName2Idx,
			candidateNewColName2Idx,
		)
		if err != nil {
			return 0, nil, err
		}
		candidateID, candidateNode, err = builder.appendMergedPhysicalTargetUniqueChecks(
			bindCtx,
			currentStep,
			currentNode,
			candidateID,
			candidateNode,
			dmlCtx,
			targets,
			targetIdx,
			assignedColsByTarget,
			candidateSource.oldValuePosByCol,
			candidateSource.currentPosByCol,
			previousCurrentPosByCol,
		)
		if err != nil {
			return 0, nil, err
		}
		fallbackScanID := builder.appendPositionalSinkScan(bindCtx, currentStep)
		fallbackProject := make([]*plan.Expr, len(currentNode.ProjectList))
		for pos, expr := range currentNode.ProjectList {
			fallbackProject[pos] = &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: 0,
					ColPos: int32(pos),
				}},
			}
		}
		fallbackTag := builder.genNewBindTag()
		fallbackNode := &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{fallbackScanID},
			ProjectList: fallbackProject,
			BindingTags: []int32{fallbackTag},
		}
		fallbackID := builder.appendNode(fallbackNode, bindCtx)
		candidateTag = candidateNode.BindingTags[0]
		candidateRowID := &plan.Expr{
			Typ: candidateNode.ProjectList[rowIDPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: candidateTag, ColPos: rowIDPos,
			}},
		}
		fallbackRowID := &plan.Expr{
			Typ: fallbackNode.ProjectList[rowIDPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: fallbackTag, ColPos: rowIDPos,
			}},
		}
		joinCond, buildErr := BindFuncExprImplByPlanExpr(
			builder.GetContext(), "=", []*plan.Expr{fallbackRowID, candidateRowID})
		if buildErr != nil {
			return 0, nil, buildErr
		}
		joinID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_LEFT,
			Children: []int32{fallbackID, candidateID},
			OnList:   []*plan.Expr{joinCond},
		}, bindCtx)
		candidateExists, buildErr := BindFuncExprImplByPlanExpr(
			builder.GetContext(), "isnotnull", []*plan.Expr{DeepCopyExpr(candidateRowID)})
		if buildErr != nil {
			return 0, nil, buildErr
		}
		selectedProject := make([]*plan.Expr, len(currentNode.ProjectList))
		for pos := range selectedProject {
			candidateExpr := &plan.Expr{
				Typ: candidateNode.ProjectList[pos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: candidateTag, ColPos: int32(pos),
				}},
			}
			fallbackExpr := &plan.Expr{
				Typ: fallbackNode.ProjectList[pos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: fallbackTag, ColPos: int32(pos),
				}},
			}
			if fallbackNode.ProjectList[pos].Typ.Id == int32(types.T_Rowid) {
				selectedProject[pos] = fallbackExpr
				continue
			}
			selectedProject[pos], buildErr = BindFuncExprImplByPlanExpr(
				builder.GetContext(), "if", []*plan.Expr{
					DeepCopyExpr(candidateExists), candidateExpr, fallbackExpr,
				})
			if buildErr != nil {
				return 0, nil, buildErr
			}
		}
		selectedTag := builder.genNewBindTag()
		currentNode = &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{joinID},
			ProjectList: selectedProject,
			BindingTags: []int32{selectedTag},
		}
		currentID = builder.appendNode(currentNode, bindCtx)
	}
	finalTag := currentNode.BindingTags[0]
	finalProject := make([]*plan.Expr, candidateSource.baseWidth)
	for pos := range finalProject {
		finalProject[pos] = &plan.Expr{
			Typ: currentNode.ProjectList[pos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: finalTag,
				ColPos: int32(pos),
			}},
		}
	}
	// Rebuild assigned columns from immutable contributions and the accepted
	// target markers. Candidate stages are materialized as query steps, whose
	// scheduling order must not decide which accepted alias wins when multiple
	// aliases assign the same column.
	finalByCol := make(map[string]*plan.Expr)
	oldFinalColExpr := func(colName string) *plan.Expr {
		oldPos := candidateSource.oldValuePosByCol[colName]
		return &plan.Expr{
			Typ: currentNode.ProjectList[oldPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: finalTag,
				ColPos: oldPos,
			}},
		}
	}
	explicitContribution := func(contribution physicalTargetContribution) bool {
		_, ok := dmlCtx.updateCol2Expr[contribution.targetIdx][contribution.colName]
		return ok
	}
	contribsByCol := make(map[string][]physicalTargetContribution)
	for _, contribution := range candidateSource.contributions {
		contribsByCol[contribution.colName] = append(contribsByCol[contribution.colName], contribution)
	}
	finalColNames := make([]string, 0, len(contribsByCol))
	for colName := range contribsByCol {
		finalColNames = append(finalColNames, colName)
	}
	sort.Strings(finalColNames)
	// A physical column assigned explicitly through one alias must keep that
	// value even when a later alias contributes its automatic ON UPDATE
	// expression for the same column; target order inside each class keeps the
	// existing conflict semantics.
	for _, colName := range finalColNames {
		contribs := contribsByCol[colName]
		explicitCount, autoCount := 0, 0
		for _, contribution := range contribs {
			if explicitContribution(contribution) {
				explicitCount++
			} else {
				autoCount++
			}
		}
		mixed := explicitCount > 0 && autoCount > 0
		finalExpr := oldFinalColExpr(colName)
		var explicitFinal *plan.Expr
		var explicitPresent *plan.Expr
		if mixed {
			explicitFinal = oldFinalColExpr(colName)
		}
		for _, contribution := range contribs {
			markerExpr := &plan.Expr{
				Typ: currentNode.ProjectList[contribution.outputMarkerPos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: finalTag,
					ColPos: contribution.outputMarkerPos,
				}},
			}
			acceptedExpr := &plan.Expr{
				Typ: currentNode.ProjectList[targetBranchActivePos[contribution.targetIdx]].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: finalTag,
					ColPos: targetBranchActivePos[contribution.targetIdx],
				}},
			}
			applyContribution, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(), "and", []*plan.Expr{markerExpr, acceptedExpr})
			if buildErr != nil {
				return 0, nil, buildErr
			}
			valueExpr := &plan.Expr{
				Typ: currentNode.ProjectList[contribution.outputValuePos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: finalTag,
					ColPos: contribution.outputValuePos,
				}},
			}
			if mixed && !explicitContribution(contribution) {
				finalExpr, buildErr = BindFuncExprImplByPlanExpr(
					builder.GetContext(), "if", []*plan.Expr{applyContribution, valueExpr, finalExpr})
				if buildErr != nil {
					return 0, nil, buildErr
				}
				continue
			}
			if mixed {
				explicitFinal, buildErr = BindFuncExprImplByPlanExpr(
					builder.GetContext(), "if", []*plan.Expr{applyContribution, valueExpr, explicitFinal})
				if buildErr != nil {
					return 0, nil, buildErr
				}
				if explicitPresent == nil {
					explicitPresent = applyContribution
				} else {
					orExpr, orErr := BindFuncExprImplByPlanExpr(
						builder.GetContext(), "or", []*plan.Expr{explicitPresent, applyContribution})
					if orErr != nil {
						return 0, nil, orErr
					}
					explicitPresent = orExpr
				}
				continue
			}
			finalExpr, buildErr = BindFuncExprImplByPlanExpr(
				builder.GetContext(), "if", []*plan.Expr{applyContribution, valueExpr, finalExpr})
			if buildErr != nil {
				return 0, nil, buildErr
			}
		}
		if mixed {
			combined, comErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"if",
				[]*plan.Expr{explicitPresent, explicitFinal, finalExpr},
			)
			if comErr != nil {
				return 0, nil, comErr
			}
			finalExpr = combined
		}
		finalByCol[colName] = finalExpr
	}
	// The per-alias contributions carry their own changed-row predicates, so a
	// later unchanged alias can hide a real change accepted through an earlier
	// alias. Resolve every column that receives at least one automatic
	// contribution from the final accepted image here, at the owner of the
	// final map; rows that applied an admitted explicit contribution keep it,
	// and an automatically resolved sibling never counts as a user change.
	for _, colName := range finalColNames {
		col := tableDef.Cols[tableDef.Name2ColIndex[colName]]
		if col.OnUpdate == nil || col.OnUpdate.Expr == nil {
			continue
		}
		hasAutomatic, hasExplicit := false, false
		var explicitPresent *plan.Expr
		for _, oneContribution := range contribsByCol[colName] {
			if _, isExplicitContribution := dmlCtx.updateCol2Expr[oneContribution.targetIdx][colName]; isExplicitContribution {
				hasExplicit = true
			} else {
				hasAutomatic = true
			}
		}
		if !hasAutomatic {
			// Purely explicit ON UPDATE columns keep the composed
			// contribution order; there is no automatic value to resolve.
			continue
		}
		if hasExplicit {
			// Explicit contributions decide the accepted image only where
			// both their marker and their branch admission are active.
			for _, oneContribution := range contribsByCol[colName] {
				if _, isExplicitContribution := dmlCtx.updateCol2Expr[oneContribution.targetIdx][colName]; !isExplicitContribution {
					continue
				}
				explicitMarkerExpr := &plan.Expr{
					Typ: currentNode.ProjectList[oneContribution.outputMarkerPos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: finalTag,
						ColPos: oneContribution.outputMarkerPos,
					}},
				}
				explicitAcceptedExpr := &plan.Expr{
					Typ: currentNode.ProjectList[targetBranchActivePos[oneContribution.targetIdx]].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: finalTag,
						ColPos: targetBranchActivePos[oneContribution.targetIdx],
					}},
				}
				applyExpr, applyErr := BindFuncExprImplByPlanExpr(
					builder.GetContext(), "and", []*plan.Expr{explicitMarkerExpr, explicitAcceptedExpr})
				if applyErr != nil {
					return 0, nil, applyErr
				}
				if explicitPresent == nil {
					explicitPresent = applyExpr
				} else {
					explicitPresent, applyErr = BindFuncExprImplByPlanExpr(
						builder.GetContext(), "or", []*plan.Expr{explicitPresent, applyExpr})
					if applyErr != nil {
						return 0, nil, applyErr
					}
				}
			}
		}
		var anyChanged *plan.Expr
		userValues := make(map[string]*plan.Expr)
		for _, updatedColName := range finalColNames {
			if updatedColName == colName {
				continue
			}
			updatedCol := tableDef.Cols[tableDef.Name2ColIndex[updatedColName]]
			// Compare generated values only after normalizing their inputs.
			if updatedCol.GeneratedCol != nil {
				continue
			}
			oldExpr := oldFinalColExpr(updatedColName)
			newExpr := finalByCol[updatedColName]
			if updatedCol.OnUpdate != nil && updatedCol.OnUpdate.Expr != nil {
				updatedColHasAutomatic, updatedColApplyExplicit := false, (*plan.Expr)(nil)
				for _, oneContribution := range contribsByCol[updatedColName] {
					if _, isExplicitContribution := dmlCtx.updateCol2Expr[oneContribution.targetIdx][updatedColName]; !isExplicitContribution {
						updatedColHasAutomatic = true
						continue
					}
					contributionMarkerExpr := &plan.Expr{
						Typ: currentNode.ProjectList[oneContribution.outputMarkerPos].Typ,
						Expr: &plan.Expr_Col{Col: &plan.ColRef{
							RelPos: finalTag,
							ColPos: oneContribution.outputMarkerPos,
						}},
					}
					contributionAcceptedExpr := &plan.Expr{
						Typ: currentNode.ProjectList[targetBranchActivePos[oneContribution.targetIdx]].Typ,
						Expr: &plan.Expr_Col{Col: &plan.ColRef{
							RelPos: finalTag,
							ColPos: targetBranchActivePos[oneContribution.targetIdx],
						}},
					}
					contributionApplyExpr, applyErr := BindFuncExprImplByPlanExpr(
						builder.GetContext(), "and", []*plan.Expr{contributionMarkerExpr, contributionAcceptedExpr})
					if applyErr != nil {
						return 0, nil, applyErr
					}
					if updatedColApplyExplicit == nil {
						updatedColApplyExplicit = contributionApplyExpr
					} else {
						updatedColApplyExplicit, applyErr = BindFuncExprImplByPlanExpr(
							builder.GetContext(), "or", []*plan.Expr{updatedColApplyExplicit, contributionApplyExpr})
						if applyErr != nil {
							return 0, nil, applyErr
						}
					}
				}
				if updatedColHasAutomatic {
					// An automatically resolved ON UPDATE sibling is a derived
					// decision, not a user change; where its explicit
					// contribution is admitted that value is the user input
					// and counts on those rows only.
					if updatedColApplyExplicit == nil {
						continue
					}
					var ifErr error
					newExpr, ifErr = BindFuncExprImplByPlanExpr(
						builder.GetContext(),
						"if",
						[]*plan.Expr{updatedColApplyExplicit, newExpr, oldExpr},
					)
					if ifErr != nil {
						return 0, nil, ifErr
					}
				}
			}
			userValues[updatedColName] = newExpr
			changed, err := builder.makeMergedTargetCommittedImageChangedExpr(oldExpr, newExpr)
			if err != nil {
				return 0, nil, err
			}
			if anyChanged == nil {
				anyChanged = changed
			} else {
				anyChanged, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{anyChanged, changed})
				if err != nil {
					return 0, nil, err
				}
			}
		}
		anyChanged, err = builder.addMergedGeneratedImageChanges(tableDef, oldFinalColExpr, userValues, anyChanged, true)
		if err != nil {
			return 0, nil, err
		}
		if anyChanged == nil {
			continue
		}
		newDefExpr, bindErr := builder.bindUpdateAutomaticValue(col, true)
		if bindErr != nil {
			return 0, nil, bindErr
		}
		derived, deriveErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{
			anyChanged,
			newDefExpr,
			oldFinalColExpr(colName),
		})
		if deriveErr != nil {
			return 0, nil, deriveErr
		}
		if hasExplicit {
			// Rows that applied an admitted explicit contribution keep it;
			// the remaining rows resolve the column from the final image.
			composed, comErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{
				explicitPresent,
				finalByCol[colName],
				derived,
			})
			if comErr != nil {
				return 0, nil, comErr
			}
			finalByCol[colName] = composed
		} else {
			finalByCol[colName] = derived
		}
	}
	for colName, finalExpr := range finalByCol {
		for _, targetIdx := range targets {
			if pos, ok := outputNewColName2Idx[dmlCtx.aliases[targetIdx]+"."+colName]; ok {
				finalProject[pos] = DeepCopyExpr(finalExpr)
			}
		}
	}
	outputTag := builder.genNewBindTag()
	outputNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{currentID},
		ProjectList: finalProject,
		BindingTags: []int32{outputTag},
	}
	if err = builder.recomputeMergedPhysicalTargetGeneratedColumns(
		outputNode, dmlCtx, ownerIdx, outputOldColName2Idx, outputNewColName2Idx); err != nil {
		return 0, nil, err
	}
	clear(oldColName2Idx)
	maps.Copy(oldColName2Idx, outputOldColName2Idx)
	clear(newColName2Idx)
	maps.Copy(newColName2Idx, outputNewColName2Idx)
	return builder.appendNode(outputNode, bindCtx), outputNode, nil
}

func (builder *QueryBuilder) recomputeMergedPhysicalTargetGeneratedColumns(
	selectNode *plan.Node,
	dmlCtx *DMLContext,
	ownerIdx int,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
) error {
	tableDef := dmlCtx.tableDefs[ownerIdx]
	ownerAlias := dmlCtx.aliases[ownerIdx]
	generatedInputs := make([]*plan.Expr, len(tableDef.Cols))
	for colPos, inputCol := range tableDef.Cols {
		qualifiedName := ownerAlias + "." + inputCol.Name
		inputPos, ok := newColName2Idx[qualifiedName]
		if !ok {
			inputPos = oldColName2Idx[qualifiedName]
		}
		generatedInputs[colPos] = selectNode.ProjectList[inputPos]
	}
	for _, col := range tableDef.Cols {
		if col.GeneratedCol == nil {
			continue
		}
		generatedPos, ok := newColName2Idx[ownerAlias+"."+col.Name]
		if !ok || generatedPos < 0 || int(generatedPos) >= len(selectNode.ProjectList) {
			return moerr.NewInternalErrorf(
				builder.GetContext(),
				"bind update err, can not find generated column %s for target %s",
				col.Name,
				ownerAlias,
			)
		}
		genExpr, err := builder.applyGeneratedColumnAssignmentCast(
			DeepCopyExpr(col.GeneratedCol.Expr),
			true,
		)
		if err != nil {
			return err
		}
		selectNode.ProjectList[generatedPos] = substituteColRefsInExpr(
			genExpr,
			generatedInputs,
			0,
		)
		generatedInputs[tableDef.Name2ColIndex[col.Name]] = selectNode.ProjectList[generatedPos]
	}
	return nil
}

func (builder *QueryBuilder) appendMergedPhysicalTargetUniqueChecks(
	bindCtx *BindContext,
	currentStep int32,
	currentNode *plan.Node,
	lastNodeID int32,
	selectNode *plan.Node,
	dmlCtx *DMLContext,
	targets []int,
	targetIdx int,
	assignedColsByTarget map[int]map[string]struct{},
	physicalOldPosByCol map[string]int32,
	currentPosByCol map[string]int32,
	previousCurrentPosByCol map[string]int32,
) (int32, *plan.Node, error) {
	ownerIdx := targets[0]
	tableDef := dmlCtx.tableDefs[ownerIdx]
	baseWidth := len(selectNode.ProjectList)
	updatedCols := make(map[string]struct{})
	for colName := range assignedColsByTarget[targetIdx] {
		updatedCols[colName] = struct{}{}
	}
	selectNodeTag := selectNode.BindingTags[0]
	checkedUnique := false

	for _, idxDef := range tableDef.Indexes {
		if err := builder.checkPlanningCanceled(); err != nil {
			return 0, nil, err
		}
		if !idxDef.Unique {
			continue
		}
		// A generated key is affected when any transitive input is assigned.
		// Candidate generation above has already recomputed it over the last
		// accepted image, so the UNIQUE check must not be skipped merely because
		// the generated column itself does not appear in the SET list.
		indexUpdated, err := irregularIndexAffectedByUpdatedColumnNames(tableDef, idxDef, updatedCols)
		if err != nil {
			return 0, nil, err
		}
		if !indexUpdated {
			continue
		}
		checkedUnique = true

		idxObjRef, idxTableDef, err := builder.compCtx.ResolveIndexTableByRef(
			dmlCtx.objRefs[ownerIdx], idxDef.IndexTableName, bindCtx.snapshot, nil)
		if err != nil {
			return 0, nil, err
		}
		prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(idxDef.IndexAlgoParams)
		if err != nil {
			return 0, nil, err
		}
		makePartExpr := func(node *plan.Node, tag int32, pos int32, partName string) (*plan.Expr, error) {
			input := &plan.Expr{
				Typ: node.ProjectList[pos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: tag,
					ColPos: pos,
					Name:   partName,
				}},
			}
			return builder.makeIndexPartExprFromInputExpr(input, partName, prefixLengths)
		}
		makeKey := func(parts []*plan.Expr) (*plan.Expr, error) {
			if idxDef.KeyFormat == collation.KeyFormatV1 && idxDef.Unique {
				return bindIndexKeyExpr(builder.GetContext(), idxDef, parts)
			}
			if len(parts) > 1 {
				return BindFuncExprImplByPlanExpr(builder.GetContext(), "serial", parts)
			}
			return parts[0], nil
		}
		newParts := make([]*plan.Expr, len(idxDef.Parts))
		previousParts := make([]*plan.Expr, len(idxDef.Parts))
		for partPos, rawPart := range idxDef.Parts {
			part := catalog.ResolveAlias(rawPart)
			newPos := currentPosByCol[part]
			previousPos, ok := previousCurrentPosByCol[part]
			if !ok {
				return 0, nil, moerr.NewInternalErrorf(
					builder.GetContext(), "bind update err, can not find previous current colName = %s", part)
			}
			newParts[partPos], err = makePartExpr(selectNode, selectNodeTag, newPos, part)
			if err != nil {
				return 0, nil, err
			}
			previousParts[partPos], err = makePartExpr(selectNode, selectNodeTag, previousPos, part)
			if err != nil {
				return 0, nil, err
			}
		}
		newKey, err := makeKey(newParts)
		if err != nil {
			return 0, nil, err
		}
		// Current ownership follows the preceding accepted image. A snapshot
		// key may already belong to another row after an earlier alias stage.
		oldKey, err := makeKey(previousParts)
		if err != nil {
			return 0, nil, err
		}
		project := make([]*plan.Expr, 0, len(selectNode.ProjectList)+3)
		for pos, expr := range selectNode.ProjectList {
			project = append(project, &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: int32(pos),
				}},
			})
		}
		oldKeyPos := int32(len(project))
		project = append(project, oldKey)
		newKeyPos := int32(len(project))
		project = append(project, newKey)
		releaseMarkerPos := int32(len(project))
		project = append(project, makePlan2BoolConstExprWithType(false))
		projectTag := builder.genNewBindTag()
		projectNode := &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{lastNodeID},
			ProjectList: project,
			BindingTags: []int32{projectTag},
		}
		lastNodeID = builder.appendNode(projectNode, bindCtx)

		// Auxiliary rows have the same positional layout as the candidate. The
		// previous-current columns are candidate-only in meaning, but every UNION
		// input still needs valid expressions at those positions.
		projectPreviousCurrent := func(targetProject []*plan.Expr) {
			for _, col := range tableDef.Cols {
				previousPos, ok := previousCurrentPosByCol[col.Name]
				if !ok {
					continue
				}
				currentPos := currentPosByCol[col.Name]
				targetProject[previousPos] = &plan.Expr{
					Typ:  currentNode.ProjectList[currentPos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: currentPos}},
				}
			}
		}

		// Reserve keys accepted by earlier alias stages. HashBuild arbitrates
		// by row role, independently of UNION input arrival. Reservation rows
		// can only participate in duplicate-key
		// arbitration: a NULL row ID keeps them out of the candidate output, and
		// a NULL old key prevents them from releasing or deleting any old key.
		reservationScanID := builder.appendPositionalSinkScan(bindCtx, currentStep)
		reservationTag := builder.genNewBindTag()
		reservationProject := make([]*plan.Expr, len(project))
		for pos, expr := range currentNode.ProjectList {
			reservationProject[pos] = &plan.Expr{
				Typ:  expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: int32(pos)}},
			}
		}
		projectPreviousCurrent(reservationProject)
		reservationParts := make([]*plan.Expr, len(idxDef.Parts))
		for partPos, rawPart := range idxDef.Parts {
			part := catalog.ResolveAlias(rawPart)
			reservationParts[partPos], err = makePartExpr(
				currentNode, 0, currentPosByCol[part], part)
			if err != nil {
				return 0, nil, err
			}
		}
		reservationKey, err := makeKey(reservationParts)
		if err != nil {
			return 0, nil, err
		}
		reservationProject[oldKeyPos] = nullUpdateProjectionExpr(oldKey.Typ)
		reservationProject[newKeyPos] = reservationKey
		reservationProject[releaseMarkerPos] = makePlan2BoolConstExprWithType(false)
		reservationRowIDPos := physicalOldPosByCol[catalog.Row_ID]
		reservationProject[reservationRowIDPos] = nullUpdateProjectionExpr(
			reservationProject[reservationRowIDPos].Typ)
		reservationNode := &plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{reservationScanID},
			ProjectList: reservationProject, BindingTags: []int32{reservationTag},
		}
		reservationID := builder.appendNode(reservationNode, bindCtx)

		// Add delete-only build rows for keys released by aliases accepted in
		// earlier candidate stages. Route changed releases on their snapshot
		// key, so shuffle and spill keep them with that key's claimants. Their
		// NULL row ID excludes them from candidate output.
		releaseScanID := builder.appendPositionalSinkScan(bindCtx, currentStep)
		releaseTag := builder.genNewBindTag()
		releaseProject := make([]*plan.Expr, len(project))
		for pos, expr := range currentNode.ProjectList {
			releaseProject[pos] = &plan.Expr{
				Typ:  expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: int32(pos)}},
			}
		}
		projectPreviousCurrent(releaseProject)
		releaseOldParts := make([]*plan.Expr, len(idxDef.Parts))
		releaseCurrentParts := make([]*plan.Expr, len(idxDef.Parts))
		for partPos, rawPart := range idxDef.Parts {
			part := catalog.ResolveAlias(rawPart)
			oldPos := physicalOldPosByCol[part]
			currentPos := currentPosByCol[part]
			releaseOldParts[partPos], err = makePartExpr(currentNode, 0, oldPos, part)
			if err != nil {
				return 0, nil, err
			}
			releaseCurrentParts[partPos], err = makePartExpr(currentNode, 0, currentPos, part)
			if err != nil {
				return 0, nil, err
			}
		}
		releaseOldKey, err := makeKey(releaseOldParts)
		if err != nil {
			return 0, nil, err
		}
		releaseCurrentKey, err := makeKey(releaseCurrentParts)
		if err != nil {
			return 0, nil, err
		}
		releaseProject[oldKeyPos] = releaseOldKey
		equal, buildErr := BindFuncExprImplByPlanExpr(
			builder.GetContext(), "<=>", []*plan.Expr{releaseOldKey, releaseCurrentKey})
		if buildErr != nil {
			return 0, nil, buildErr
		}
		changed, buildErr := BindFuncExprImplByPlanExpr(
			builder.GetContext(), "not", []*plan.Expr{equal})
		if buildErr != nil {
			return 0, nil, buildErr
		}
		releaseProject[newKeyPos], buildErr = BindFuncExprImplByPlanExpr(
			builder.GetContext(), "if", []*plan.Expr{
				DeepCopyExpr(changed), DeepCopyExpr(releaseOldKey), nullUpdateProjectionExpr(newKey.Typ),
			})
		if buildErr != nil {
			return 0, nil, buildErr
		}
		releaseProject[releaseMarkerPos] = changed
		rowIDPos := physicalOldPosByCol[catalog.Row_ID]
		releaseProject[rowIDPos] = nullUpdateProjectionExpr(releaseProject[rowIDPos].Typ)
		releaseNode := &plan.Node{
			NodeType: plan.Node_PROJECT, Children: []int32{releaseScanID},
			ProjectList: releaseProject, BindingTags: []int32{releaseTag},
		}
		releaseID := builder.appendNode(releaseNode, bindCtx)

		reservationUnionProject := make([]*plan.Expr, len(project))
		for pos, expr := range projectNode.ProjectList {
			reservationUnionProject[pos] = &plan.Expr{
				Typ:  expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: reservationTag, ColPos: int32(pos)}},
			}
		}
		reservationUnionTag := builder.genNewBindTag()
		reservationUnionID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_UNION_ALL, Children: []int32{reservationID, lastNodeID},
			ProjectList: reservationUnionProject, BindingTags: []int32{reservationUnionTag},
		}, bindCtx)

		unionProject := make([]*plan.Expr, len(project))
		for pos, expr := range reservationUnionProject {
			unionProject[pos] = &plan.Expr{
				Typ:  expr.Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: reservationUnionTag, ColPos: int32(pos)}},
			}
		}
		unionTag := builder.genNewBindTag()
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_UNION_ALL, Children: []int32{reservationUnionID, releaseID},
			ProjectList: unionProject, BindingTags: []int32{unionTag},
		}, bindCtx)
		projectTag = unionTag

		idxTag := builder.genNewBindTag()
		idxScanID := builder.appendNode(&plan.Node{
			NodeType:     plan.Node_TABLE_SCAN,
			TableDef:     idxTableDef,
			ObjRef:       idxObjRef,
			BindingTags:  []int32{idxTag},
			ScanSnapshot: bindCtx.snapshot,
		}, bindCtx)
		idxKeyPos := idxTableDef.Name2ColIndex[catalog.IndexTableIndexColName]
		left := &plan.Expr{
			Typ: idxTableDef.Cols[idxKeyPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: idxTag,
				ColPos: idxKeyPos,
			}},
		}
		right := &plan.Expr{
			Typ: projectNode.ProjectList[newKeyPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: projectTag,
				ColPos: newKeyPos,
			}},
		}
		joinCond, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(), "=", []*plan.Expr{left, right})
		if err != nil {
			return 0, nil, err
		}
		dedupTypes := make([]plan.Type, len(idxDef.Parts))
		for partPos, part := range idxDef.Parts {
			dedupTypes[partPos] = tableDef.Cols[tableDef.Name2ColIndex[catalog.ResolveAlias(part)]].Typ
		}
		dedupName := catalog.ResolveAlias(idxDef.Parts[0])
		if len(idxDef.Parts) > 1 {
			dedupName = "(" + strings.Join(idxDef.Parts, ",") + ")"
		}

		diagnosticExprs, err := builder.makeIndexDedupKeyExprs(tableDef, idxDef, projectTag, func(name string) (int32, bool) {
			pos, ok := currentPosByCol[name]
			return pos, ok
		})
		if err != nil {
			return 0, nil, err
		}
		if len(diagnosticExprs) > 0 {
			dedupName = idxDef.IndexName
		}
		builder.markDedupTargetScan(idxScanID)
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:          plan.Node_JOIN,
			Children:          []int32{idxScanID, lastNodeID},
			JoinType:          plan.Node_DEDUP,
			OnList:            []*plan.Expr{joinCond},
			OnDuplicateAction: plan.Node_IGNORE,
			DedupColName:      dedupName,
			DedupColTypes:     dedupTypes,
			DedupKeyExprs:     diagnosticExprs,
			DedupJoinCtx: &plan.DedupJoinCtx{
				OldColList: []plan.ColRef{
					{RelPos: projectTag, ColPos: oldKeyPos},
					{RelPos: projectTag, ColPos: releaseMarkerPos},
				},
				AuxiliaryRowIdCol: &plan.ColRef{RelPos: projectTag, ColPos: rowIDPos},
			},
		}, bindCtx)
		candidateRowID := &plan.Expr{
			Typ:  projectNode.ProjectList[rowIDPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: projectTag, ColPos: rowIDPos}},
		}
		candidatePresent, buildErr := BindFuncExprImplByPlanExpr(
			builder.GetContext(), "isnotnull", []*plan.Expr{candidateRowID})
		if buildErr != nil {
			return 0, nil, buildErr
		}
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_FILTER, Children: []int32{lastNodeID}, FilterList: []*plan.Expr{candidatePresent},
			ProjectList: getProjectionByLastNodeIfAvailable(builder, lastNodeID),
		}, bindCtx)
		// Every UNIQUE check appends private old/new/marker columns. Trim them
		// before the next index so its release projection has no inherited holes.
		trimProject := make([]*plan.Expr, baseWidth)
		for pos := range trimProject {
			trimProject[pos] = &plan.Expr{
				Typ: projectNode.ProjectList[pos].Typ,
				Expr: &plan.Expr_Col{Col: &plan.ColRef{
					RelPos: projectTag, ColPos: int32(pos),
				}},
			}
		}
		trimTag := builder.genNewBindTag()
		trimNode := &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{lastNodeID},
			ProjectList: trimProject,
			BindingTags: []int32{trimTag},
		}
		lastNodeID = builder.appendNode(trimNode, bindCtx)
		selectNode = trimNode
		selectNodeTag = trimTag
	}

	if !checkedUnique || len(selectNode.ProjectList) == 0 {
		return lastNodeID, selectNode, nil
	}
	output := make([]*plan.Expr, baseWidth)
	for pos := range output {
		expr := selectNode.ProjectList[pos]
		output[pos] = &plan.Expr{
			Typ: expr.Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: selectNodeTag,
				ColPos: int32(pos),
			}},
		}
	}
	outputTag := builder.genNewBindTag()
	outputNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		ProjectList: output,
		BindingTags: []int32{outputTag},
	}
	return builder.appendNode(outputNode, bindCtx), outputNode, nil
}

// mergeSamePhysicalTargetAssignmentsAcrossTuples first selects one complete
// source tuple per alias and target Rowid. Only then does it combine assignments
// made through different aliases, so multiple SET expressions from one alias
// can never be assembled from different source tuples.
func (builder *QueryBuilder) mergeSamePhysicalTargetAssignmentsAcrossTuples(
	bindCtx *BindContext,
	sourceStep int32,
	selectNode *plan.Node,
	dmlCtx *DMLContext,
	targets []int,
	sourceTargets []int,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
	assignedColsByTarget map[int]map[string]struct{},
	targetBranchActivePos []int32,
	ignore bool,
	candidateSource *physicalTargetCandidateSource,
) (int32, *plan.Node, error) {
	if err := builder.checkPlanningCanceled(); err != nil {
		return 0, nil, err
	}
	tableDef := dmlCtx.tableDefs[targets[0]]
	updatedColsSet := make(map[string]struct{})
	var contributions []physicalTargetContribution
	for _, targetIdx := range targets {
		colNames := make([]string, 0, len(assignedColsByTarget[targetIdx]))
		for colName := range assignedColsByTarget[targetIdx] {
			colNames = append(colNames, colName)
		}
		sort.Strings(colNames)
		for _, colName := range colNames {
			updatedColsSet[colName] = struct{}{}
			contributions = append(contributions, physicalTargetContribution{
				targetIdx: targetIdx,
				colName:   colName,
			})
		}
	}
	updatedCols := make([]string, 0, len(updatedColsSet))
	for colName := range updatedColsSet {
		updatedCols = append(updatedCols, colName)
	}
	sort.Strings(updatedCols)

	// Canonical layout: old physical row, followed by value, assignment presence,
	// and value-is-NULL for each alias/column contribution. The explicit NULL bit
	// preserves a selected SQL NULL across any_value aggregation.
	canonicalTypes := make([]plan.Type, 0, len(tableDef.Cols)+3*len(contributions))
	for _, col := range tableDef.Cols {
		canonicalTypes = append(canonicalTypes, col.Typ)
	}
	for i := range contributions {
		colIdx := tableDef.Name2ColIndex[contributions[i].colName]
		contributions[i].valuePos = int32(len(canonicalTypes))
		canonicalTypes = append(canonicalTypes, tableDef.Cols[colIdx].Typ)
		contributions[i].markerPos = int32(len(canonicalTypes))
		canonicalTypes = append(canonicalTypes, plan.Type{Id: int32(types.T_bool)})
		contributions[i].nullPos = int32(len(canonicalTypes))
		canonicalTypes = append(canonicalTypes, plan.Type{Id: int32(types.T_bool)})
	}
	currentTableID := tableDef.TblId
	fillerByTableCol := make(map[string]*physicalTargetFiller)
	var fillers []*physicalTargetFiller
	for targetIdx, updateCols := range dmlCtx.updateCol2Expr {
		if len(updateCols) == 0 || dmlCtx.tableDefs[targetIdx].TblId == currentTableID {
			continue
		}
		otherDef := dmlCtx.tableDefs[targetIdx]
		otherAlias := dmlCtx.aliases[targetIdx]
		for _, col := range otherDef.Cols {
			fillerKey := fmt.Sprintf("%d.%s", otherDef.TblId, col.Name)
			filler := fillerByTableCol[fillerKey]
			if filler == nil {
				filler = &physicalTargetFiller{
					sourcePos:    oldColName2Idx[otherAlias+"."+col.Name],
					canonicalPos: int32(len(canonicalTypes)),
				}
				fillerByTableCol[fillerKey] = filler
				fillers = append(fillers, filler)
				canonicalTypes = append(canonicalTypes, col.Typ)
			}
			filler.outputPos = append(filler.outputPos, oldColName2Idx[otherAlias+"."+col.Name])
			if newPos, ok := newColName2Idx[otherAlias+"."+col.Name]; ok {
				filler.outputPos = append(filler.outputPos, newPos)
			}
		}
	}
	branchIDs := make([]int32, 0, len(targets))
	branchTags := make([]int32, 0, len(targets))
	for _, sourceIdx := range sourceTargets {
		if err := builder.checkPlanningCanceled(); err != nil {
			return 0, nil, err
		}
		sourceAlias := dmlCtx.aliases[sourceIdx]
		branchScanID := builder.appendPositionalSinkScan(bindCtx, sourceStep)
		branchScanTag := builder.genNewBindTag()
		builder.qry.Nodes[branchScanID].BindingTags = []int32{branchScanTag}
		rowIDPos := oldColName2Idx[sourceAlias+"."+catalog.Row_ID]
		// Rowid decides whether this alias exists in the joined tuple. The active
		// marker is only a priority when several tuples share that Rowid: choose
		// the tuple carrying the alias assignment, but do not erase a distinct
		// physical Rowid merely because an earlier sibling owns the marker.
		activeExpr := &plan.Expr{
			Typ: selectNode.ProjectList[rowIDPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: branchScanTag, ColPos: rowIDPos,
			}},
		}
		activeExpr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{activeExpr})
		if err != nil {
			return 0, nil, err
		}
		branchScanID = builder.appendNode(&plan.Node{
			NodeType:   plan.Node_FILTER,
			Children:   []int32{branchScanID},
			FilterList: []*plan.Expr{activeExpr},
		}, bindCtx)
		dedupInputProject := make([]*plan.Expr, 0, len(selectNode.ProjectList)+1)
		for pos, expr := range selectNode.ProjectList {
			dedupInputProject = append(dedupInputProject, &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{RelPos: branchScanTag, ColPos: int32(pos)},
				},
			})
		}
		rowIDColExpr := &plan.Expr{
			Typ: selectNode.ProjectList[rowIDPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: branchScanTag, ColPos: rowIDPos},
			},
		}
		rowIDPartitionExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"greatest",
			[]*plan.Expr{rowIDColExpr, DeepCopyExpr(rowIDColExpr)},
		)
		if err != nil {
			return 0, nil, err
		}
		dedupInputProject = append(dedupInputProject, rowIDPartitionExpr)
		activePos := int32(len(dedupInputProject))
		dedupInputProject = append(dedupInputProject, &plan.Expr{
			Typ: selectNode.ProjectList[targetBranchActivePos[sourceIdx]].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: branchScanTag, ColPos: targetBranchActivePos[sourceIdx],
			}},
		})
		dedupInputTag := builder.genNewBindTag()
		dedupInputNode := &plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{branchScanID},
			ProjectList: dedupInputProject,
			BindingTags: []int32{dedupInputTag},
		}
		dedupInputID := builder.appendNode(dedupInputNode, bindCtx)
		dedupID, dedupNode, dedupTag, err := builder.appendRowNumberDedupNodeWithPriority(
			bindCtx,
			dedupInputID,
			dedupInputNode,
			dedupInputTag,
			[]int32{int32(len(selectNode.ProjectList))},
			activePos,
		)
		if err != nil {
			return 0, nil, err
		}
		branchTag := builder.genNewBindTag()
		branchColExpr := func(pos int32) *plan.Expr {
			return &plan.Expr{
				Typ: dedupNode.ProjectList[pos].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{RelPos: dedupTag, ColPos: pos},
				},
			}
		}
		branchProject := make([]*plan.Expr, 0, len(canonicalTypes))
		for _, col := range tableDef.Cols {
			sourcePos := oldColName2Idx[sourceAlias+"."+col.Name]
			branchProject = append(
				branchProject,
				branchColExpr(sourcePos),
			)
		}
		for _, contribution := range contributions {
			if contribution.targetIdx == sourceIdx {
				contributionValue := branchColExpr(newColName2Idx[sourceAlias+"."+contribution.colName])
				contributionIsNull, err := BindFuncExprImplByPlanExpr(
					builder.GetContext(), "isnull", []*plan.Expr{DeepCopyExpr(contributionValue)})
				if err != nil {
					return 0, nil, err
				}
				contributionMarker := makePlan2BoolConstExprWithType(true)
				// A CHECK candidate starts from the chosen active tuple. Copies
				// carried by a sibling can supply OLD values for the fallback,
				// but cannot originate an assignment or a constraint diagnostic.
				// The final merge also needs to ignore inactive assignments.
				if candidateSource == nil || len(tableDef.Checks) != 0 {
					contributionMarker, err = BindFuncExprImplByPlanExpr(
						builder.GetContext(),
						"if",
						[]*plan.Expr{
							branchColExpr(activePos),
							contributionMarker,
							nullUpdateProjectionExpr(plan.Type{Id: int32(types.T_bool)}),
						},
					)
					if err != nil {
						return 0, nil, err
					}
				}
				branchProject = append(
					branchProject,
					contributionValue,
					contributionMarker,
					contributionIsNull,
				)
			} else {
				colIdx := tableDef.Name2ColIndex[contribution.colName]
				branchProject = append(
					branchProject,
					nullUpdateProjectionExpr(tableDef.Cols[colIdx].Typ),
					nullUpdateProjectionExpr(plan.Type{Id: int32(types.T_bool)}),
					nullUpdateProjectionExpr(plan.Type{Id: int32(types.T_bool)}),
				)
			}
		}
		for _, filler := range fillers {
			if sourceIdx == targets[0] {
				branchProject = append(branchProject, branchColExpr(filler.sourcePos))
			} else {
				branchProject = append(
					branchProject,
					nullUpdateProjectionExpr(canonicalTypes[filler.canonicalPos]),
				)
			}
		}
		branchIDs = append(branchIDs, builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{dedupID},
			ProjectList: branchProject,
			BindingTags: []int32{branchTag},
		}, bindCtx))
		branchTags = append(branchTags, branchTag)
	}

	unionID := branchIDs[0]
	unionInputTag := branchTags[0]
	for branchIdx := 1; branchIdx < len(branchIDs); branchIdx++ {
		unionProject := make([]*plan.Expr, len(canonicalTypes))
		for pos, typ := range canonicalTypes {
			unionProject[pos] = &plan.Expr{
				Typ: typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{RelPos: unionInputTag, ColPos: int32(pos)},
				},
			}
		}
		unionTag := builder.genNewBindTag()
		unionID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_UNION_ALL,
			Children:    []int32{unionID, branchIDs[branchIdx]},
			ProjectList: unionProject,
			BindingTags: []int32{unionTag},
		}, bindCtx)
		unionInputTag = unionTag
	}
	unionTag := unionInputTag

	rowIDCanonicalPos := int32(tableDef.Name2ColIndex[catalog.Row_ID])
	groupExpr := &plan.Expr{
		Typ: canonicalTypes[rowIDCanonicalPos],
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: unionTag, ColPos: rowIDCanonicalPos},
		},
	}
	groupTag := builder.genNewBindTag()
	aggTag := builder.genNewBindTag()
	aggList := make([]*plan.Expr, 0, len(canonicalTypes)-1)
	canonicalAggPos := make([]int32, len(canonicalTypes))
	for pos, typ := range canonicalTypes {
		if int32(pos) == rowIDCanonicalPos {
			canonicalAggPos[pos] = -1
			continue
		}
		input := &plan.Expr{
			Typ: typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: unionTag, ColPos: int32(pos)},
			},
		}
		aggExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"any_value",
			[]*plan.Expr{input},
		)
		if err != nil {
			return 0, nil, err
		}
		canonicalAggPos[pos] = int32(len(aggList))
		aggList = append(aggList, aggExpr)
	}
	aggID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_AGG,
		Children:    []int32{unionID},
		GroupBy:     []*plan.Expr{groupExpr},
		AggList:     aggList,
		BindingTags: []int32{groupTag, aggTag},
		SpillMem:    builder.aggSpillMem,
	}, bindCtx)

	canonicalResultExpr := func(pos int32) *plan.Expr {
		typ := canonicalTypes[pos]
		if pos == rowIDCanonicalPos {
			return &plan.Expr{
				Typ: typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{RelPos: groupTag, ColPos: 0},
				},
			}
		}
		return &plan.Expr{
			Typ: typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: aggTag, ColPos: canonicalAggPos[pos]},
			},
		}
	}

	finalProject := make([]*plan.Expr, len(selectNode.ProjectList))
	for pos, expr := range selectNode.ProjectList {
		finalProject[pos] = nullUpdateProjectionExpr(expr.Typ)
	}
	for _, filler := range fillers {
		for _, outputPos := range filler.outputPos {
			finalProject[outputPos] = canonicalResultExpr(filler.canonicalPos)
		}
	}
	activeMarkerByTarget := make(map[int]int32, len(targets))
	for _, contribution := range contributions {
		if _, ok := activeMarkerByTarget[contribution.targetIdx]; !ok {
			activeMarkerByTarget[contribution.targetIdx] = contribution.markerPos
		}
	}
	for targetIdx, activePos := range targetBranchActivePos {
		if activePos < 0 {
			continue
		}
		activeInput := canonicalResultExpr(rowIDCanonicalPos)
		operator := "isnull"
		if markerPos, ok := activeMarkerByTarget[targetIdx]; ok {
			activeInput = canonicalResultExpr(markerPos)
			operator = "isnotnull"
		}
		activeExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(), operator, []*plan.Expr{activeInput})
		if err != nil {
			return 0, nil, err
		}
		finalProject[activePos] = activeExpr
	}
	finalUpdatedExprs := make(map[string]*plan.Expr, len(updatedCols))
	// A physical column assigned explicitly through one alias must keep that
	// value even when a later alias contributes its automatic ON UPDATE
	// expression for the same column; target order inside each class keeps
	// the existing conflict semantics.
	explicitContribution := func(contribution physicalTargetContribution) bool {
		_, ok := dmlCtx.updateCol2Expr[contribution.targetIdx][contribution.colName]
		return ok
	}
	for _, colName := range updatedCols {
		explicitCount, autoCount := 0, 0
		for _, contribution := range contributions {
			if contribution.colName != colName {
				continue
			}
			if explicitContribution(contribution) {
				explicitCount++
			} else {
				autoCount++
			}
		}
		mixed := explicitCount > 0 && autoCount > 0
		finalExpr := canonicalResultExpr(int32(tableDef.Name2ColIndex[colName]))
		var explicitFinal *plan.Expr
		var explicitPresent *plan.Expr
		if mixed {
			explicitFinal = canonicalResultExpr(int32(tableDef.Name2ColIndex[colName]))
		}
		for _, contribution := range contributions {
			if contribution.colName != colName {
				continue
			}
			var err error
			contributionValue, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"if",
				[]*plan.Expr{
					canonicalResultExpr(contribution.nullPos),
					nullUpdateProjectionExpr(canonicalTypes[contribution.valuePos]),
					canonicalResultExpr(contribution.valuePos),
				},
			)
			if buildErr != nil {
				return 0, nil, buildErr
			}
			marker := canonicalResultExpr(contribution.markerPos)
			if mixed && !explicitContribution(contribution) {
				finalExpr, err = BindFuncExprImplByPlanExpr(
					builder.GetContext(),
					"if",
					[]*plan.Expr{marker, contributionValue, finalExpr},
				)
				if err != nil {
					return 0, nil, err
				}
				continue
			}
			if mixed {
				explicitFinal, err = BindFuncExprImplByPlanExpr(
					builder.GetContext(),
					"if",
					[]*plan.Expr{marker, contributionValue, explicitFinal},
				)
				if err != nil {
					return 0, nil, err
				}
				if explicitPresent == nil {
					explicitPresent = marker
				} else {
					explicitPresent, err = BindFuncExprImplByPlanExpr(
						builder.GetContext(), "or", []*plan.Expr{explicitPresent, marker})
					if err != nil {
						return 0, nil, err
					}
				}
				continue
			}
			finalExpr, err = BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"if",
				[]*plan.Expr{marker, contributionValue, finalExpr},
			)
			if err != nil {
				return 0, nil, err
			}
		}
		if mixed {
			combined, err := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"if",
				[]*plan.Expr{explicitPresent, explicitFinal, finalExpr},
			)
			if err != nil {
				return 0, nil, err
			}
			finalExpr = combined
		}
		finalUpdatedExprs[colName] = finalExpr
	}
	// Every alias of a repeated physical target carries its own automatic ON
	// UPDATE value guarded by a per-alias changed-row predicate, so the loop
	// above lets an unchanged later alias hide a real change written through
	// an earlier alias. Resolve every column that receives at least one
	// automatic contribution from the merged final physical image: refresh
	// only when a column's final value differs from the stored image. Rows
	// that applied an explicit contribution keep the explicit value, and an
	// automatically resolved sibling never counts as a user change.
	for _, colName := range updatedCols {
		col := tableDef.Cols[tableDef.Name2ColIndex[colName]]
		if col.OnUpdate == nil || col.OnUpdate.Expr == nil {
			continue
		}
		hasAutomatic, hasExplicit := false, false
		var explicitPresent *plan.Expr
		for _, contribution := range contributions {
			if contribution.colName != colName {
				continue
			}
			if _, ok := dmlCtx.updateCol2Expr[contribution.targetIdx][colName]; ok {
				hasExplicit = true
				marker := canonicalResultExpr(contribution.markerPos)
				if explicitPresent == nil {
					explicitPresent = marker
				} else {
					var err error
					explicitPresent, err = BindFuncExprImplByPlanExpr(
						builder.GetContext(), "or", []*plan.Expr{explicitPresent, marker})
					if err != nil {
						return 0, nil, err
					}
				}
			} else {
				hasAutomatic = true
			}
		}
		if !hasAutomatic {
			// Purely explicit ON UPDATE columns keep the composed
			// contribution order; there is no automatic value to resolve.
			continue
		}
		var anyChanged *plan.Expr
		userValues := make(map[string]*plan.Expr)
		for _, updatedColName := range updatedCols {
			if updatedColName == colName {
				continue
			}
			updatedCol := tableDef.Cols[tableDef.Name2ColIndex[updatedColName]]
			// Compare generated values only after normalizing their inputs.
			if updatedCol.GeneratedCol != nil {
				continue
			}
			oldExpr := canonicalResultExpr(int32(tableDef.Name2ColIndex[updatedColName]))
			newExpr := finalUpdatedExprs[updatedColName]
			if updatedCol.OnUpdate != nil && updatedCol.OnUpdate.Expr != nil {
				updatedColHasAutomatic, updatedColExplicitPresent := false, (*plan.Expr)(nil)
				for _, contribution := range contributions {
					if contribution.colName != updatedColName {
						continue
					}
					if _, ok := dmlCtx.updateCol2Expr[contribution.targetIdx][updatedColName]; ok {
						marker := canonicalResultExpr(contribution.markerPos)
						if updatedColExplicitPresent == nil {
							updatedColExplicitPresent = marker
						} else {
							var err error
							updatedColExplicitPresent, err = BindFuncExprImplByPlanExpr(
								builder.GetContext(), "or", []*plan.Expr{updatedColExplicitPresent, marker})
							if err != nil {
								return 0, nil, err
							}
						}
					} else {
						updatedColHasAutomatic = true
					}
				}
				if updatedColHasAutomatic {
					// An automatically resolved ON UPDATE sibling is a derived
					// decision, not a user change, so it never counts. Where
					// its explicit contribution is active that explicit value
					// is the user input and counts on those rows only.
					if updatedColExplicitPresent == nil {
						continue
					}
					var ifErr error
					newExpr, ifErr = BindFuncExprImplByPlanExpr(
						builder.GetContext(),
						"if",
						[]*plan.Expr{updatedColExplicitPresent, newExpr, oldExpr},
					)
					if ifErr != nil {
						return 0, nil, ifErr
					}
				}
			}
			userValues[updatedColName] = newExpr
			changed, err := builder.makeMergedTargetCommittedImageChangedExpr(oldExpr, newExpr)
			if err != nil {
				return 0, nil, err
			}
			if anyChanged == nil {
				anyChanged = changed
			} else {
				anyChanged, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{anyChanged, changed})
				if err != nil {
					return 0, nil, err
				}
			}
		}
		// The shared pre-arbitration step is reset to the old row before its
		// candidate chain. Only the ordinary merge needs this final decision.
		if candidateSource == nil {
			var genErr error
			anyChanged, genErr = builder.addMergedGeneratedImageChanges(tableDef, func(name string) *plan.Expr {
				return canonicalResultExpr(int32(tableDef.Name2ColIndex[name]))
			}, userValues, anyChanged, ignore)
			if genErr != nil {
				return 0, nil, genErr
			}
		}
		if anyChanged == nil {
			continue
		}
		newDefExpr, bindErr := builder.bindUpdateAutomaticValue(col, ignore)
		if bindErr != nil {
			return 0, nil, bindErr
		}
		derived, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{
			anyChanged,
			newDefExpr,
			canonicalResultExpr(int32(tableDef.Name2ColIndex[colName])),
		})
		if err != nil {
			return 0, nil, err
		}
		if hasExplicit {
			// Rows that applied an explicit contribution keep it; the
			// remaining rows resolve the column from the final image.
			composed, comErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{
				explicitPresent,
				finalUpdatedExprs[colName],
				derived,
			})
			if comErr != nil {
				return 0, nil, comErr
			}
			finalUpdatedExprs[colName] = composed
		} else {
			finalUpdatedExprs[colName] = derived
		}
	}
	for _, targetIdx := range targets {
		alias := dmlCtx.aliases[targetIdx]
		for colPos, col := range tableDef.Cols {
			finalProject[oldColName2Idx[alias+"."+col.Name]] =
				canonicalResultExpr(int32(colPos))
		}
		for _, colName := range updatedCols {
			key := alias + "." + colName
			targetPos, exists := newColName2Idx[key]
			if !exists {
				oldPos := oldColName2Idx[key]
				oldColName2Idx[key] = int32(len(finalProject))
				finalProject = append(finalProject, canonicalResultExpr(int32(tableDef.Name2ColIndex[colName])))
				targetPos = oldPos
				newColName2Idx[key] = targetPos
			}
			finalProject[targetPos] = DeepCopyExpr(finalUpdatedExprs[colName])
		}
	}
	if candidateSource != nil {
		candidateSource.baseWidth = len(finalProject)
		candidateSource.oldValuePosByCol = make(map[string]int32, len(tableDef.Cols))
		for colPos, col := range tableDef.Cols {
			candidateSource.oldValuePosByCol[col.Name] = int32(len(finalProject))
			finalProject = append(finalProject, canonicalResultExpr(int32(colPos)))
		}
		candidateSource.contributions = make([]physicalTargetContribution, len(contributions))
		for i := range contributions {
			contributions[i].outputValuePos = int32(len(finalProject))
			outputValue, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"if",
				[]*plan.Expr{
					canonicalResultExpr(contributions[i].nullPos),
					nullUpdateProjectionExpr(canonicalTypes[contributions[i].valuePos]),
					canonicalResultExpr(contributions[i].valuePos),
				},
			)
			if buildErr != nil {
				return 0, nil, buildErr
			}
			finalProject = append(finalProject, outputValue)
			contributions[i].outputMarkerPos = int32(len(finalProject))
			finalProject = append(finalProject, canonicalResultExpr(contributions[i].markerPos))
			candidateSource.contributions[i] = contributions[i]
		}
	}

	projectTag := builder.genNewBindTag()
	projectNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{aggID},
		ProjectList: finalProject,
		BindingTags: []int32{projectTag},
	}
	projectID := builder.appendNode(projectNode, bindCtx)
	return projectID, projectNode, nil
}

// queueIrregularUpdateMaint moves the maintenance recorded in the builder's
// single-target fields to the queue finishIrregularIndexMaintenance emits.
func (builder *QueryBuilder) queueIrregularUpdateMaint() {
	builder.irregularUpdateMaints = append(builder.irregularUpdateMaints, builder.saveIrregularMaint())
	builder.restoreIrregularMaint(irregularUpdateMaintenance{sourceStep: -1, deleteStep: -1, insertOnlySourceStep: -1})
}

func buildIrregularUpdateTargetProjection(
	alias string,
	tableDef *plan.TableDef,
	finalProjTag int32,
	finalProjList []*plan.Expr,
	finalColName2Idx map[string]int32,
	oldPkGlobalPos int32,
) ([]*plan.Expr, int32) {
	localProjList := make([]*plan.Expr, 0, len(tableDef.Cols)+1)
	for _, colDef := range tableDef.Cols {
		globalPos := finalColName2Idx[alias+"."+colDef.Name]
		localProjList = append(localProjList, &plan.Expr{
			Typ: finalProjList[globalPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: finalProjTag,
				ColPos: globalPos,
			}},
		})
	}

	newPkGlobalPos := finalColName2Idx[alias+"."+tableDef.Pkey.PkeyColName]
	deletePkPos := int32(tableDef.Name2ColIndex[tableDef.Pkey.PkeyColName])
	if oldPkGlobalPos != newPkGlobalPos {
		deletePkPos = int32(len(localProjList))
		localProjList = append(localProjList, &plan.Expr{
			Typ: finalProjList[oldPkGlobalPos].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: finalProjTag,
				ColPos: oldPkGlobalPos,
			}},
		})
	}
	return localProjList, deletePkPos
}

// appendTargetRowNumberBelowAssignmentProject places the target-local
// row_number window below the SELECT projection that evaluates SET expressions.
// The projection can then use the window result as a lazy IF condition, so an
// inactive or deduplicated candidate never evaluates its target-local value.
func (builder *QueryBuilder) appendTargetRowNumberBelowAssignmentProject(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	targetRowIDPos int32,
) (int32, int32, error) {
	if selectNode.NodeType != plan.Node_PROJECT || len(selectNode.Children) != 1 {
		return 0, 0, moerr.NewInternalError(
			builder.GetContext(),
			"multi-target UPDATE assignment input must be a single-child project",
		)
	}
	targetRowIDExpr := DeepCopyExpr(selectNode.ProjectList[targetRowIDPos])
	targetActiveExpr, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(),
		"isnotnull",
		[]*plan.Expr{DeepCopyExpr(targetRowIDExpr)},
	)
	if err != nil {
		return 0, 0, err
	}
	partitionByExprs := []*plan.Expr{
		DeepCopyExpr(targetActiveExpr),
		DeepCopyExpr(targetRowIDExpr),
	}
	partitionBy := make([]*plan.OrderBySpec, 0, len(partitionByExprs))
	for _, expr := range partitionByExprs {
		partitionBy = append(partitionBy, &plan.OrderBySpec{
			Expr: expr,
			Flag: plan.OrderBySpec_INTERNAL,
		})
	}
	windowTag := builder.genNewBindTag()
	partitionID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PARTITION,
		Children:    []int32{selectNode.Children[0]},
		OrderBy:     partitionBy,
		BindingTags: []int32{windowTag},
	}, bindCtx)

	rowNumberFunc, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, 0, err
	}
	rowNumberExpr := &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_W{W: &plan.WindowSpec{
			WindowFunc:  rowNumberFunc,
			Name:        "row_number",
			PartitionBy: partitionByExprs,
			Frame: &plan.FrameClause{
				Type: plan.FrameClause_ROWS,
				Start: &plan.FrameBound{
					Type:      plan.FrameBound_PRECEDING,
					UnBounded: true,
				},
				End: &plan.FrameBound{
					Type:      plan.FrameBound_FOLLOWING,
					UnBounded: true,
				},
			},
		}},
	}
	windowID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{partitionID},
		WinSpecList: []*plan.Expr{rowNumberExpr},
		WindowIdx:   0,
		BindingTags: []int32{windowTag},
		SpillMem:    builder.sortSpillMem,
	}, bindCtx)
	selectNode.Children[0] = windowID

	rowNumberPos := int32(len(selectNode.ProjectList))
	rowNumberProject, err := makePlan2CastExpr(builder.GetContext(), &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: windowTag,
			ColPos: 0,
			Name:   "__mo_multi_target_update_row_number",
		}},
	}, plan.Type{Id: int32(types.T_int64)})
	if err != nil {
		return 0, 0, err
	}
	selectNode.ProjectList = append(selectNode.ProjectList, rowNumberProject)
	return lastNodeID, rowNumberPos, nil
}

func (builder *QueryBuilder) buildTargetSelectedBelowAssignmentProject(
	selectNode *plan.Node,
	targetRowIDPos int32,
	targetRowNumberPos int32,
) (*plan.Expr, error) {
	targetActive, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(),
		"isnotnull",
		[]*plan.Expr{DeepCopyExpr(selectNode.ProjectList[targetRowIDPos])},
	)
	if err != nil || targetRowNumberPos < 0 {
		return targetActive, err
	}
	selected, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(),
		"=",
		[]*plan.Expr{
			DeepCopyExpr(selectNode.ProjectList[targetRowNumberPos]),
			MakePlan2Int64ConstExprWithType(1),
		},
	)
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(
		builder.GetContext(),
		"and",
		[]*plan.Expr{selected, targetActive},
	)
}

func (builder *QueryBuilder) guardTargetLocalExpr(
	targetSelected *plan.Expr,
	newExpr *plan.Expr,
	oldExpr *plan.Expr,
) (*plan.Expr, error) {
	args := []*plan.Expr{DeepCopyExpr(targetSelected), newExpr, DeepCopyExpr(oldExpr)}
	newType, oldType := newExpr.Typ, oldExpr.Typ
	sameLabels := isEnumOrSetPlanType(&newType) && isEnumOrSetPlanType(&oldType) &&
		newType.Id == oldType.Id && newType.Enumvalues == oldType.Enumvalues
	sameGeometry := isGeometryPlanType(&newType) && isGeometryPlanType(&oldType) &&
		makeTypeByPlan2Type(newType).Eq(makeTypeByPlan2Type(oldType))
	sameYear := newType.Id == int32(types.T_year) && oldType.Id == newType.Id
	if sameLabels || sameGeometry || sameYear {
		// Both arms are already normalized to the destination storage
		// type. Select the exact value without ordinary SQL IF coercion.
		newType.NotNullable = newType.NotNullable && oldType.NotNullable
		return &plan.Expr{
			Typ: newType,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.IFF, 0), ObjName: "if"},
				Args: args,
			}},
		}, nil
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "if", args)
}

func (builder *QueryBuilder) appendSelectedTargetNotNullAssertions(
	bindCtx *BindContext,
	dmlCtx *DMLContext,
	lastNodeID int32,
	selectNodeTag int32,
	selectNode *plan.Node,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
	targetRowNumberPos []int32,
	targetActivePos []int32,
) (int32, error) {
	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}
		var targetSelected *plan.Expr
		var err error
		if targetRowNumberPos[i] >= 0 {
			targetSelected, err = builder.buildTargetSelectedExpr(
				selectNodeTag,
				selectNode,
				targetRowNumberPos[i],
				targetActivePos[i],
			)
		} else {
			rowIDPos, ok := oldColName2Idx[alias+"."+catalog.Row_ID]
			if !ok {
				return 0, moerr.NewInternalErrorf(
					builder.GetContext(),
					"bind update err, can not find row_id for target %s",
					alias,
				)
			}
			targetSelected, err = BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"isnotnull",
				[]*plan.Expr{{
					Typ: selectNode.ProjectList[rowIDPos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: rowIDPos,
					}},
				}},
			)
		}
		if err != nil {
			return 0, err
		}

		assertions := make([]*plan.Expr, 0)
		for _, col := range dmlCtx.tableDefs[i].Cols {
			if col.Default == nil || col.Default.NullAbility {
				continue
			}
			newPos, updated := newColName2Idx[alias+"."+col.Name]
			if !updated {
				continue
			}
			isNull, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"isnull",
				[]*plan.Expr{{
					Typ: selectNode.ProjectList[newPos].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: selectNodeTag,
						ColPos: newPos,
					}},
				}},
			)
			if buildErr != nil {
				return 0, buildErr
			}
			violation, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(), "and", []*plan.Expr{DeepCopyExpr(targetSelected), isNull},
			)
			if buildErr != nil {
				return 0, buildErr
			}
			// Encode only a selected row's violation as NULL. Unselected rows
			// must pass even when their projected assignment is NULL.
			input, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(), "case", []*plan.Expr{
					violation, makePlan2NullConstExprWithType(), makePlan2BoolConstExprWithType(true),
				},
			)
			if buildErr != nil {
				return 0, buildErr
			}
			assertion, buildErr := BindFuncExprImplByPlanExpr(
				builder.GetContext(), "_not_null_assert",
				[]*plan.Expr{input, makePlan2StringConstExprWithType(col.Name)},
			)
			if buildErr != nil {
				return 0, buildErr
			}
			assertions = append(assertions, assertion)
		}
		if len(assertions) > 0 {
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType:    plan.Node_ASSERT,
				Children:    []int32{lastNodeID},
				FilterList:  assertions,
				ProjectList: getProjectionByLastNodeIfAvailable(builder, lastNodeID),
			}, bindCtx)
		}
	}
	return lastNodeID, nil
}

func irregularIndexAffectedByUpdate(
	tableDef *plan.TableDef,
	idxDef *plan.IndexDef,
	updateCols map[string]tree.Expr,
) (bool, error) {
	updatedCols := make(map[string]struct{}, len(updateCols))
	for colName := range updateCols {
		updatedCols[colName] = struct{}{}
	}
	return irregularIndexAffectedByUpdatedColumnNames(tableDef, idxDef, updatedCols)
}

// irregularIndexAffectedByUpdatedColumnNames is the shared dependency check for
// UPDATE and ON DUPLICATE KEY UPDATE. The latter has already bound its values to
// plan expressions, so it cannot reuse the tree.Expr map accepted by the former.
// Keeping the plugin hook here makes both paths honor algorithm-owned metadata
// dependencies such as IVFFLAT INCLUDE columns.
func irregularIndexAffectedByUpdatedColumnNames(
	tableDef *plan.TableDef,
	idxDef *plan.IndexDef,
	updateCols map[string]struct{},
) (bool, error) {
	visited := make(map[int32]bool)
	var columnUpdated func(string) bool
	columnUpdated = func(colName string) bool {
		colName = catalog.ResolveAlias(colName)
		if _, ok := updateCols[colName]; ok {
			return true
		}
		if tableDef == nil {
			return false
		}
		colPos, ok := tableDef.Name2ColIndex[colName]
		if !ok || colPos < 0 || int(colPos) >= len(tableDef.Cols) {
			return false
		}
		col := tableDef.Cols[colPos]
		if col.OnUpdate != nil {
			return true
		}
		if col.GeneratedCol == nil || col.GeneratedCol.Expr == nil || visited[colPos] {
			return false
		}
		visited[colPos] = true
		// This is one reachability search across all index parts and INCLUDE
		// columns. Keep visited nodes after returning so shared dependencies are
		// expanded once, rather than once per path. A positive result terminates
		// the whole search; revisiting a completed negative branch cannot help.
		for _, refPos := range collectRefColPos(col.GeneratedCol.Expr) {
			if refPos >= 0 && int(refPos) < len(tableDef.Cols) && columnUpdated(tableDef.Cols[refPos].Name) {
				return true
			}
		}
		return false
	}

	// A partition move changes the physical posting table even when the
	// indexed value and source primary key are unchanged.
	for _, pos := range PartitionRoutingColumns(tableDef) {
		if columnUpdated(tableDef.Cols[pos].Name) {
			return true, nil
		}
	}

	for _, part := range idxDef.Parts {
		if columnUpdated(part) {
			return true, nil
		}
	}
	for _, colName := range indexDefIncludedColumnsBestEffort(idxDef) {
		if columnUpdated(colName) {
			return true, nil
		}
	}

	p, ok := indexplugin.Get(idxDef.IndexAlgo)
	if !ok {
		return false, nil
	}
	rewriteHook, ok := p.Plan().(planplugin.UpdateColumnRewriteHook)
	if !ok {
		return false, nil
	}
	affectedCols := make(map[string]struct{}, len(updateCols))
	for colName := range updateCols {
		affectedCols[colName] = struct{}{}
	}
	if tableDef != nil {
		for _, col := range tableDef.Cols {
			if col.OnUpdate != nil {
				affectedCols[col.Name] = struct{}{}
			}
		}
	}
	for colName := range affectedCols {
		affected, err := rewriteHook.UpdateColumnRequiresIndexRewrite(tableDef, idxDef, colName)
		if err != nil {
			return false, err
		}
		if affected {
			return true, nil
		}
	}
	return false, nil
}

// classifyIrregularIndexesForUpdate separates synchronous inline maintenance
// from CDC-only indexes using plugin metadata. MASTER has no plugin, but shares
// the modern synchronous maintenance pipeline with the plugin-backed indexes.
// The bool return reports an affected irregular algorithm that has not migrated
// to either mechanism. Synchronous indexes delete by the old source PK and
// rebuild from the final row image, so a primary-key change affects every one.
func classifyIrregularIndexesForUpdate(
	tableDef *plan.TableDef,
	updateCols map[string]tree.Expr,
) (inline []*plan.IndexDef, unsupported bool, err error) {
	if tableDef == nil || len(updateCols) == 0 {
		return nil, false, nil
	}

	pkUpdated := primaryKeyUpdated(tableDef, updateCols)
	affectedSyncGroups := make(map[string]bool)
	for _, idxDef := range tableDef.Indexes {
		if catalog.IsRegularIndexAlgo(idxDef.IndexAlgo) {
			continue
		}
		affected, err := irregularIndexAffectedByUpdate(tableDef, idxDef, updateCols)
		if err != nil {
			return nil, false, err
		}
		sync, maintained, err := syncIrregularIndex(idxDef)
		if err != nil {
			return nil, false, err
		}
		if !sync || !(affected || pkUpdated) {
			continue
		}
		if !maintained {
			return nil, true, nil
		}
		affectedSyncGroups[idxDef.IndexName+"\x00"+idxDef.IndexTableName] = true
	}

	for _, idxDef := range tableDef.Indexes {
		if !idxDef.TableExist || !affectedSyncGroups[idxDef.IndexName+"\x00"+idxDef.IndexTableName] {
			continue
		}
		inline = append(inline, idxDef)
	}
	return inline, false, nil
}

// withSelfForeignKeyActionColumns returns updateCols plus the columns that
// self-referencing ON UPDATE CASCADE / SET NULL actions change on rows merged
// into the same UPDATE, followed to a fixpoint.
func withSelfForeignKeyActionColumns(tableDef *plan.TableDef, updateCols map[string]tree.Expr) map[string]tree.Expr {
	if len(tableDef.Fkeys) == 0 {
		return updateCols
	}
	colNames := make(map[uint64]string, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		colNames[col.ColId] = col.Name
	}
	cols := maps.Clone(updateCols)
	for changed := true; changed; {
		changed = false
		for _, fk := range tableDef.Fkeys {
			if fk.ForeignTbl != 0 && fk.ForeignTbl != tableDef.TblId {
				continue
			}
			if fk.OnUpdate != plan.ForeignKeyDef_CASCADE && fk.OnUpdate != plan.ForeignKeyDef_SET_NULL {
				continue
			}
			referenced := false
			for _, colID := range fk.ForeignCols {
				if _, ok := cols[colNames[colID]]; ok {
					referenced = true
					break
				}
			}
			if !referenced {
				continue
			}
			for _, colID := range fk.Cols {
				if _, ok := cols[colNames[colID]]; !ok {
					cols[colNames[colID]] = nil
					changed = true
				}
			}
		}
	}
	return cols
}

func updateHasMultipleSourceTables(stmt *tree.Update) bool {
	if stmt.From != nil && len(stmt.From.Tables) > 0 {
		return true
	}
	if len(stmt.Tables) > 1 {
		return true
	}
	return len(stmt.Tables) == 1 && tableExprContainsJoin(stmt.Tables[0])
}

// isUnrestrictedSingleTargetUpdate proves the semantic precondition for the
// large-UPDATE table-lock fast path. The proof deliberately stays narrower
// than cardinality estimation: a predicate that happens to estimate to every
// current row is still bounded and must preserve #26706's range-lock behavior.
func isUnrestrictedSingleTargetUpdate(stmt *tree.Update, dmlCtx *DMLContext, updatedTargetCount int) bool {
	if stmt == nil || dmlCtx == nil || updatedTargetCount != 1 || len(dmlCtx.tableDefs) != 1 ||
		updateHasMultipleSourceTables(stmt) || len(stmt.OrderBy) != 0 || stmt.Limit != nil {
		return false
	}
	if stmt.Where == nil {
		return true
	}
	literal, ok := stmt.Where.Expr.(*tree.NumVal)
	return ok && literal.ValType == tree.P_bool && literal.Bool()
}

// hasExistingLockTargets rejects plans that must lock another namespace before
// the UPDATE's final base/index lock gate. Pulling only the final targets into
// the compile-time table-lock phase would reverse that established order for
// foreign-key checks/actions or an explicitly locking scalar subquery.
func (builder *QueryBuilder) hasExistingLockTargets() bool {
	for _, node := range builder.qry.Nodes {
		if node.NodeType == plan.Node_LOCK_OP && len(node.LockTargets) > 0 {
			return true
		}
	}
	return false
}

// lockTargetsCoverCompleteKeyspaces keeps table-lock admission atomic across
// every namespace written by the UPDATE. A partial admission can invert lock
// order against a bounded UPDATE.
func lockTargetsCoverCompleteKeyspaces(lockTargets []*plan.LockTarget) bool {
	foundExclusive := false
	for _, target := range lockTargets {
		if target == nil || target.Mode != lockpb.LockMode_Exclusive {
			continue
		}
		foundExclusive = true
		if !colexec.SupportsTotalLockTableRange(makeTypeByPlan2Type(target.PrimaryColTyp)) {
			return false
		}
	}
	return foundExclusive
}

func primaryKeyUpdated[V any](tableDef *plan.TableDef, updateCols map[string]V) bool {
	if tableDef == nil || tableDef.Pkey == nil || len(updateCols) == 0 {
		return false
	}
	for _, colName := range tableDef.Pkey.Names {
		if _, ok := updateCols[catalog.ResolveAlias(colName)]; ok {
			return true
		}
	}
	if tableDef.Pkey.PkeyColName != "" && tableDef.Pkey.PkeyColName != catalog.CPrimaryKeyColName {
		_, ok := updateCols[catalog.ResolveAlias(tableDef.Pkey.PkeyColName)]
		return ok
	}
	return false
}

// appendTargetRowNumberNode appends an independent row_number() window for one
// updated target. Unlike appendRowNumberDedupNode, it deliberately keeps every
// input row: each MULTI_UPDATE context later consumes only its own row_number=1
// rows. This is required for multi-target UPDATE because one shared global
// filter cannot independently choose representatives for two different Rowids.
func (builder *QueryBuilder) appendTargetRowNumberNode(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	targetRowIDPos int32,
	targetActivePos int32,
) (int32, *plan.Node, int32, int32, error) {
	childColExpr := func(pos int32) *plan.Expr {
		e := selectNode.ProjectList[pos]
		name := ""
		if col, ok := e.Expr.(*plan.Expr_Col); ok {
			name = col.Col.Name
		}
		return &plan.Expr{
			Typ: e.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: pos,
					Name:   name,
				},
			},
		}
	}

	targetRowIDExpr := childColExpr(targetRowIDPos)
	targetActiveExpr := childColExpr(targetActivePos)
	partitionBy := []*plan.OrderBySpec{
		{
			Expr: DeepCopyExpr(targetActiveExpr),
			Flag: plan.OrderBySpec_INTERNAL,
		},
		{
			Expr: DeepCopyExpr(targetRowIDExpr),
			Flag: plan.OrderBySpec_INTERNAL,
		},
	}
	windowTag := builder.genNewBindTag()
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PARTITION,
		Children:    []int32{lastNodeID},
		OrderBy:     partitionBy,
		BindingTags: []int32{windowTag},
	}, bindCtx)

	rowNumberFunc, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, nil, 0, 0, err
	}
	rowNumberExpr := &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_W{
			W: &plan.WindowSpec{
				WindowFunc: rowNumberFunc,
				Name:       "row_number",
				PartitionBy: []*plan.Expr{
					DeepCopyExpr(targetActiveExpr),
					DeepCopyExpr(targetRowIDExpr),
				},
				Frame: &plan.FrameClause{
					Type: plan.FrameClause_ROWS,
					Start: &plan.FrameBound{
						Type:      plan.FrameBound_PRECEDING,
						UnBounded: true,
					},
					End: &plan.FrameBound{
						Type:      plan.FrameBound_FOLLOWING,
						UnBounded: true,
					},
				},
			},
		},
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{lastNodeID},
		WinSpecList: []*plan.Expr{rowNumberExpr},
		WindowIdx:   0,
		BindingTags: []int32{windowTag},
		SpillMem:    builder.sortSpillMem,
	}, bindCtx)

	rowNumberProjectPos := int32(len(selectNode.ProjectList))
	projectTag := builder.genNewBindTag()
	projectList := make([]*plan.Expr, 0, len(selectNode.ProjectList)+1)
	for pos := range selectNode.ProjectList {
		projectList = append(projectList, childColExpr(int32(pos)))
	}
	rowNumberProject, err := makePlan2CastExpr(builder.GetContext(), &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowTag,
				ColPos: 0,
				Name:   "__mo_multi_target_update_row_number",
			},
		},
	}, plan.Type{Id: int32(types.T_int64)})
	if err != nil {
		return 0, nil, 0, 0, err
	}
	projectList = append(projectList, rowNumberProject)
	projectNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		ProjectList: projectList,
		BindingTags: []int32{projectTag},
	}
	lastNodeID = builder.appendNode(projectNode, bindCtx)
	return lastNodeID, projectNode, projectTag, rowNumberProjectPos, nil
}

func (builder *QueryBuilder) buildTargetSelectedExpr(
	tag int32,
	node *plan.Node,
	rowNumberPos int32,
	activePos int32,
) (*plan.Expr, error) {
	rowNumberExpr := &plan.Expr{
		Typ:  node.ProjectList[rowNumberPos].Typ,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: rowNumberPos}},
	}
	selected, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(),
		"=",
		[]*plan.Expr{rowNumberExpr, MakePlan2Int64ConstExprWithType(1)},
	)
	if err != nil {
		return nil, err
	}
	activeExpr := &plan.Expr{
		Typ:  node.ProjectList[activePos].Typ,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: activePos}},
	}
	return BindFuncExprImplByPlanExpr(
		builder.GetContext(),
		"and",
		[]*plan.Expr{selected, activeExpr},
	)
}

func (builder *QueryBuilder) appendUpdateFromDedupNode(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	dmlCtx *DMLContext,
	oldColName2Idx map[string]int32,
	newColName2Idx map[string]int32,
) (int32, *plan.Node, int32, error) {
	// Dedup duplicate source matches by partitioning on the target row's
	// physical identity (row_id), not on the whole old target row. Partitioning
	// on every old column is unsafe: two distinct rows whose columns happen to be
	// equal would be wrongly merged into one. row_id is stable, unique, and
	// always comparable. For multi-target UPDATE ... FROM
	// the key is the combination of every updated target table's row_id.
	partitionColPositions := make([]int32, 0)
	for i, alias := range dmlCtx.aliases {
		if len(dmlCtx.updateCol2Expr[i]) == 0 {
			continue
		}

		if pos, ok := oldColName2Idx[alias+"."+catalog.Row_ID]; ok {
			partitionColPositions = append(partitionColPositions, pos)
		}
	}

	return builder.appendRowNumberDedupNode(bindCtx, lastNodeID, selectNode, selectNodeTag, partitionColPositions)
}

func (builder *QueryBuilder) appendRowNumberDedupNode(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	partitionColPositions []int32,
) (int32, *plan.Node, int32, error) {
	return builder.appendRowNumberDedupNodeWithPriority(
		bindCtx, lastNodeID, selectNode, selectNodeTag, partitionColPositions, -1)
}

func (builder *QueryBuilder) appendRowNumberDedupNodeWithPriority(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	partitionColPositions []int32,
	priorityColPosition int32,
) (int32, *plan.Node, int32, error) {
	return builder.appendRowNumberGuardNode(
		bindCtx, lastNodeID, selectNode, selectNodeTag,
		partitionColPositions, priorityColPosition, "", "")
}

func (builder *QueryBuilder) appendRowNumberGuardNode(
	bindCtx *BindContext,
	lastNodeID int32,
	selectNode *plan.Node,
	selectNodeTag int32,
	partitionColPositions []int32,
	priorityColPosition int32,
	duplicateErrorMessage string,
	duplicateErrorType string,
) (int32, *plan.Node, int32, error) {
	partitionByExprs := make([]*plan.Expr, 0, len(partitionColPositions))
	childColExpr := func(pos int32) *plan.Expr {
		e := selectNode.ProjectList[pos]
		name := ""
		if col, ok := e.Expr.(*plan.Expr_Col); ok {
			name = col.Col.Name
		}
		return &plan.Expr{
			Typ: e.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: selectNodeTag,
					ColPos: pos,
					Name:   name,
				},
			},
		}
	}
	for _, pos := range partitionColPositions {
		partitionByExprs = append(partitionByExprs, childColExpr(pos))
	}
	if len(partitionByExprs) == 0 {
		return lastNodeID, selectNode, selectNodeTag, nil
	}

	windowTag := builder.genNewBindTag()
	partitionBy := make([]*plan.OrderBySpec, 0, len(partitionByExprs))
	for _, expr := range partitionByExprs {
		partitionBy = append(partitionBy, &plan.OrderBySpec{
			Expr: expr,
			Flag: plan.OrderBySpec_INTERNAL,
		})
	}
	var orderBy []*plan.OrderBySpec
	if priorityColPosition >= 0 {
		priorityExpr := childColExpr(priorityColPosition)
		// The physical partition must contain every tuple for the same row.
		// Priority orders candidates within that partition; it is not a group key.
		orderBy = []*plan.OrderBySpec{{
			Expr: priorityExpr,
			Flag: plan.OrderBySpec_DESC | plan.OrderBySpec_INTERNAL,
		}}
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PARTITION,
		Children:    []int32{lastNodeID},
		OrderBy:     partitionBy,
		BindingTags: []int32{windowTag},
	}, bindCtx)

	rowNumberFunc, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, nil, 0, err
	}
	rowNumberExpr := &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_W{
			W: &plan.WindowSpec{
				WindowFunc:  rowNumberFunc,
				Name:        "row_number",
				PartitionBy: partitionByExprs,
				OrderBy:     orderBy,
				Frame: &plan.FrameClause{
					Type: plan.FrameClause_ROWS,
					Start: &plan.FrameBound{
						Type:      plan.FrameBound_PRECEDING,
						UnBounded: true,
					},
					End: &plan.FrameBound{
						Type:      plan.FrameBound_FOLLOWING,
						UnBounded: true,
					},
				},
			},
		},
	}
	rowNumberIdx := int32(0)
	rowNumberProjectPos := int32(len(selectNode.ProjectList))
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{lastNodeID},
		WinSpecList: []*plan.Expr{rowNumberExpr},
		WindowIdx:   rowNumberIdx,
		BindingTags: []int32{windowTag},
		SpillMem:    builder.sortSpillMem,
	}, bindCtx)

	windowProjectTag := builder.genNewBindTag()
	windowProjectList := make([]*plan.Expr, 0, len(selectNode.ProjectList)+1)
	for pos := range selectNode.ProjectList {
		windowProjectList = append(windowProjectList, childColExpr(int32(pos)))
	}
	rowNumberProject, err := makePlan2CastExpr(builder.GetContext(), &plan.Expr{
		Typ: rowNumberFunc.Typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowTag,
				ColPos: rowNumberIdx,
				Name:   "__mo_update_from_dedup_row_number",
			},
		},
	}, plan.Type{Id: int32(types.T_int64)})
	if err != nil {
		return 0, nil, 0, err
	}
	windowProjectList = append(windowProjectList, rowNumberProject)
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		ProjectList: windowProjectList,
		BindingTags: []int32{windowProjectTag},
	}, bindCtx)

	rowNumberCol := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowProjectTag,
				ColPos: rowNumberProjectPos,
				Name:   "__mo_update_from_dedup_row_number",
			},
		},
	}
	keepFirstRowExpr, err := BindFuncExprImplByPlanExpr(
		builder.GetContext(), "=", []*plan.Expr{rowNumberCol, makePlan2Int64ConstExprWithType(1)})
	if err != nil {
		return 0, nil, 0, err
	}
	guardExpr := keepFirstRowExpr
	if duplicateErrorType != "" {
		guardExpr, err = BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"assert",
			[]*plan.Expr{
				keepFirstRowExpr,
				makePlan2StringConstExprWithType(duplicateErrorMessage),
				makePlan2StringConstExprWithType(duplicateErrorType),
			},
		)
		if err != nil {
			return 0, nil, 0, err
		}
	}
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{lastNodeID},
		FilterList: []*plan.Expr{guardExpr},
	}, bindCtx)

	projectList := make([]*plan.Expr, len(selectNode.ProjectList))
	for pos, e := range selectNode.ProjectList {
		name := ""
		if col, ok := e.Expr.(*plan.Expr_Col); ok {
			name = col.Col.Name
		}
		projectList[pos] = &plan.Expr{
			Typ: e.Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: windowProjectTag,
					ColPos: int32(pos),
					Name:   name,
				},
			},
		}
	}

	projectNode := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		ProjectList: projectList,
		BindingTags: []int32{builder.genNewBindTag()},
	}
	lastNodeID = builder.appendNode(projectNode, bindCtx)
	return lastNodeID, projectNode, projectNode.BindingTags[0], nil
}

// Validate SET against the source binder's namespace, which includes read-only
// CTEs and USING's chosen source, before accepting the provisional write target.
func validateUpdateAssignmentTargets(builder *QueryBuilder, bindCtx *BindContext, targetScope *updateTargetScope, dmlCtx *DMLContext, stmt *tree.Update) error {
	if targetScope != nil && targetScope.context == nil {
		return moerr.NewInternalError(builder.GetContext(), "UPDATE target namespace was not bound")
	}
	for _, assignment := range stmt.Exprs {
		for _, lhs := range assignment.Names {
			sourceCtx := bindCtx
			if targetScope != nil && lhs.TblName() == "" {
				sourceCtx = targetScope.context
			}
			binding, err := resolveUpdateAssignmentTarget(builder.GetContext(), sourceCtx, lhs)
			if err != nil {
				return err
			}

			if target := dmlCtx.updateRewrites[binding.table]; target != nil && target.visible == nil {
				return rewritePrivilegeError(builder.GetContext())
			}
			idx, writable := dmlCtx.aliasMap[binding.table]
			if !writable || binding.tableID != dmlCtx.tableDefs[idx].TblId {
				return moerr.NewInvalidInputf(builder.GetContext(), "UPDATE target table '%s' is not updatable", binding.table)
			}
		}
	}
	return nil
}

// Use the existing source identity owner for SET, never SELECT projection aliases.
func resolveUpdateAssignmentTarget(ctx context.Context, bindCtx *BindContext, lhs *tree.UnresolvedName) (*Binding, error) {
	binding, pos, ok := resolveColumnIdentity(bindCtx, lhs)
	if !ok || pos == NotFound {
		if lhs.TblName() == "" {
			if value, found := bindCtx.bindingByCol[lhs.ColName()]; found && value == nil {
				return nil, moerr.NewInvalidInputf(ctx, "ambiguous column reference '%s'", lhs.ColNameOrigin())
			}
		}
		return nil, moerr.NewBadFieldErrorf(ctx, "unknown UPDATE target column '%s'", lhs.ColNameOrigin())
	}
	if lhs.TblName() == "" && len(bindCtx.outerUsingCols[lhs.ColName()]) > 1 {
		return nil, moerr.NewInvalidInputf(ctx, "UPDATE target column '%s' is not uniquely writable", lhs.ColNameOrigin())
	}
	return binding, nil
}
