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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func buildDelete(stmt *tree.Delete, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	return buildDeleteWithViewCtx(stmt, ctx, isPrepareStmt, nil)
}

func buildDeleteWithViewCtx(stmt *tree.Delete, ctx CompilerContext, isPrepareStmt bool, viewCtx *viewDMLPlanContext) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildDeleteHistogram.Observe(time.Since(start).Seconds())
	}()
	aliasMap, err := resolveDeleteTargetAliases(ctx, stmt)
	if err != nil {
		return nil, err
	}
	// Share target validation with the modern planner; retain WITH on the SELECT.
	tblInfo, err := getDmlTableInfo(ctx, stmt.Tables, nil, aliasMap, "delete")
	if err != nil {
		return nil, err
	}
	if err = validateDeleteTargetSubqueries(ctx, stmt, tblInfo.objRef, tblInfo.tableDefs); err != nil {
		return nil, err
	}
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, isPrepareStmt, false)
	builder.viewDMLCtx = viewCtx
	builder.legacyDMLSource = true
	builder.roleRuleRowLocalWrite = stmt.RewriteOption != nil && len(stmt.RewriteOption.RoleRules) != 0

	queryBindCtx := NewBindContext(builder, nil)
	lastNodeId, colName2Idx, err := deleteToSelect(builder, queryBindCtx, stmt, true, tblInfo)
	if err != nil {
		return nil, err
	}
	// The legacy path is used by multi-target and unsupported modern DELETEs.
	// Normalize before the source is materialized so index maintenance receives
	// ENUM ordinals and SET bitmaps rather than their display values.
	if err = builder.normalizeDeleteOldValueProjection(lastNodeId, tblInfo.tableDefs, colName2Idx); err != nil {
		return nil, err
	}
	if stmt.Ignore && len(tblInfo.tableDefs) == 1 && len(tblInfo.tableDefs[0].RefChildTbls) != 0 && !tblInfo.isMulti {
		lastNodeId, err = builder.filterReferencedDeletes(queryBindCtx, lastNodeId, tblInfo.tableDefs[0], colName2Idx[0])
		if err != nil {
			return nil, err
		}
	}
	sourceStep := builder.appendStep(lastNodeId)
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}
	builder.qry.Steps = append(builder.qry.Steps[:sourceStep], builder.qry.Steps[sourceStep+1:]...)

	// append sink node
	lastNodeId = appendSinkNode(builder, queryBindCtx, lastNodeId)
	sourceStep = builder.appendStep(lastNodeId)

	allDelTableIDs := make(map[uint64]struct{})
	for _, tableDef := range tblInfo.tableDefs {
		allDelTableIDs[tableDef.TblId] = struct{}{}
	}

	allDelTables := make(map[FkReferKey]struct{})
	for i, tableDef := range tblInfo.tableDefs {
		allDelTables[FkReferKey{Db: tblInfo.objRef[i].SchemaName, Tbl: tableDef.Name}] = struct{}{}
	}
	// append delete plans
	beginIdx := 0
	isDeleteWithoutFilters := (viewCtx == nil || !viewCtx.hasWhereFilters()) && isUnrestrictedDelete(stmt, len(tblInfo.tableDefs))
	needLockTable := isDeleteWithoutFilters
	for i, tableDef := range tblInfo.tableDefs {
		deleteBindCtx := NewBindContext(builder, nil)
		delPlanCtx := getDmlPlanCtx()
		delPlanCtx.objRef = tblInfo.objRef[i]
		delPlanCtx.tableDef = tableDef
		delPlanCtx.beginIdx = beginIdx
		delPlanCtx.sourceStep = sourceStep
		delPlanCtx.isMulti = tblInfo.isMulti
		delPlanCtx.needAggFilter = tblInfo.needAggFilter
		delPlanCtx.updateColLength = 0
		delPlanCtx.rowIdPos = getRowIdPos(tableDef)
		delPlanCtx.allDelTableIDs = allDelTableIDs
		delPlanCtx.allDelTables = allDelTables
		delPlanCtx.lockTable = needLockTable
		delPlanCtx.isDeleteWithoutFilters = isDeleteWithoutFilters

		lastNodeId = appendSinkScanNode(builder, deleteBindCtx, sourceStep)
		lastNodeId, err = makePreUpdateDeletePlan(builder, deleteBindCtx, delPlanCtx, lastNodeId, false)
		if err != nil {
			return nil, err
		}
		lastNodeId = appendSinkNode(builder, deleteBindCtx, lastNodeId)
		nextSourceStep := builder.appendStep(lastNodeId)
		delPlanCtx.sourceStep = nextSourceStep

		err = buildDeletePlans(ctx, builder, deleteBindCtx, delPlanCtx)
		if err != nil {
			return nil, err
		}
		beginIdx = beginIdx + len(tableDef.Cols)
		putDmlPlanCtx(delPlanCtx)
	}

	reduceSinkSinkScanNodes(query)
	builder.tempOptimizeForDML()
	reCheckifNeedLockWholeTable(builder)
	query.StmtType = plan.Query_DELETE
	applyViewDMLPlanMetadata(ctx, queryBindCtx, query, viewCtx, isPrepareStmt)
	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}

// filterReferencedDeletes marks protected rows after ORDER BY/LIMIT and before
// the DELETE source is shared by the base table, indexes and cascading actions.
// Keep the normal FK checks downstream, including their locking and race checks.
func (builder *QueryBuilder) filterReferencedDeletes(bind *BindContext, input int32, parent *plan.TableDef, positions map[string]int32) (int32, error) {
	enabled, err := IsForeignKeyChecksEnabled(builder.compCtx)
	if err != nil || !enabled {
		return input, err
	}
	source := builder.qry.Nodes[input]
	tag := source.BindingTags[0]
	ctx := builder.GetContext()
	parentCols := make(map[uint64]*plan.Expr)
	for _, c := range parent.Cols {
		if pos, ok := positions[c.Name]; ok {
			parentCols[c.ColId] = GetColExpr(c.Typ, tag, pos)
		}
	}
	last := input
	for _, id := range parent.RefChildTbls {
		// Self references require reasoning about the entire set being removed.
		if id == 0 || id == parent.TblId {
			continue
		}
		obj, child, err := builder.compCtx.ResolveById(id, bind.snapshot)
		if err != nil {
			return 0, err
		}
		if child == nil {
			return 0, moerr.NewInternalErrorf(ctx, "foreign-key child table %d not found", id)
		}
		for _, fk := range child.Fkeys {
			if fk.ForeignTbl != parent.TblId || (fk.OnDelete != plan.ForeignKeyDef_RESTRICT && fk.OnDelete != plan.ForeignKeyDef_NO_ACTION) {
				continue
			}
			childTag := builder.genNewBindTag()
			builder.addNameByColRef(childTag, child)
			scan := builder.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: child, ObjRef: obj, BindingTags: []int32{childTag}, ScanSnapshot: bind.snapshot}, bind)
			childCols := make(map[uint64]*plan.Expr)
			for j, c := range child.Cols {
				childCols[c.ColId] = GetColExpr(c.Typ, childTag, int32(j))
			}
			preds := make([]*plan.Expr, len(fk.Cols))
			for i, col := range fk.Cols {
				lhs, rhs := parentCols[fk.ForeignCols[i]], childCols[col]
				if lhs == nil || rhs == nil {
					return 0, moerr.NewInternalError(ctx, "missing DELETE IGNORE foreign key column")
				}
				preds[i], err = BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{DeepCopyExpr(lhs), DeepCopyExpr(rhs)})
				if err != nil {
					return 0, err
				}
			}
			// EXISTS semantics keep a parent row unique even with many children.
			join, matched, err := builder.insertMarkJoin(last, scan, preds, nil, false, bind)
			if err != nil {
				return 0, err
			}
			ok, err := BindFuncExprImplByPlanExpr(ctx, "not", []*plan.Expr{matched})
			if err != nil {
				return 0, err
			}
			keep, err := BindFuncExprImplByPlanExpr(ctx, "assert", []*plan.Expr{ok, makePlan2StringConstExprWithType("Cannot delete or update a parent row: a foreign key constraint fails"), makePlan2StringConstExprWithType("fk_ignore_row_is_referenced")})
			if err != nil {
				return 0, err
			}
			last = builder.appendRowBoundFilter(bind, join, []*plan.Expr{keep}, nil)
		}
	}
	if last == input {
		return input, nil
	}
	return builder.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, BindingTags: []int32{builder.genNewBindTag()}, Children: []int32{last}, ProjectList: getProjectionByLastNodeWithTag(builder, input, tag)}, bind), nil
}
