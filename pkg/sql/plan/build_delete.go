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
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func buildDelete(stmt *tree.Delete, ctx CompilerContext, isPrepareStmt bool) (*Plan, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementBuildDeleteHistogram.Observe(time.Since(start).Seconds())
	}()
	aliasMap, err := resolveDeleteTargetAliases(ctx, stmt)
	if err != nil {
		return nil, err
	}
	tblInfo, err := getDmlTableInfo(ctx, stmt.Tables, nil, aliasMap, "delete")
	if err != nil {
		return nil, err
	}
	if err = validateDeleteTargetSubqueries(ctx, stmt, tblInfo.objRef, tblInfo.tableDefs); err != nil {
		return nil, err
	}
	for _, tableDef := range tblInfo.tableDefs {
		if (IsMaterializedViewTableDef(tableDef) || IsMaterializedViewStateTableDef(tableDef)) && !mvdefinition.CanWrite(ctx.GetContext(), tableDef) {
			return nil, moerr.NewUnsupportedDML(ctx.GetContext(), "delete from materialized view")
		}
	}
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, isPrepareStmt, false)
	// Mirror bindDelete: this legacy multi-target DELETE builder owns a DML
	// write, so an explicit radix CAST inside a WHERE predicate rides the
	// statement's write conversion policy (a loose session clips at the
	// cast's own bound with the established warning; a strict session
	// rejects) instead of the standalone scalar range rejection. DELETE has
	// no statement-ignore bit in that routing.
	builder.isBindingDMLWrite = true
	builder.zeroScalarPolicy = zeroScalarRetainOnly

	queryBindCtx := NewBindContext(builder, nil)
	if err = builder.enableDeleteTargetRewrites(queryBindCtx, stmt, tblInfo.alias, tblInfo.tableDefs); err != nil {
		return nil, err
	}
	lastNodeId, colName2Idx, err := deleteToSelect(builder, queryBindCtx, stmt, tblInfo)
	if err != nil {
		return nil, err
	}
	// The legacy path is used by multi-target and unsupported modern DELETEs.
	// Normalize before the source is materialized so index maintenance receives
	// ENUM ordinals and SET bitmaps rather than their display values.
	if err = builder.normalizeDeleteOldValueProjection(lastNodeId, tblInfo.tableDefs, colName2Idx); err != nil {
		return nil, err
	}
	sourceStep := builder.appendStep(lastNodeId)
	sourceOutputStep := sourceStep
	query, err := builder.createQuery()
	if err != nil {
		return nil, err
	}
	if query.Correlation == nil {
		// CTE finalization may have compacted producer steps during createQuery.
		sourceStep = query.MainOutputStep()
		sourceOutputStep = sourceStep
		builder.qry.Steps = append(builder.qry.Steps[:sourceStep], builder.qry.Steps[sourceStep+1:]...)
	}

	// append sink node
	lastNodeId = appendSinkNode(builder, queryBindCtx, lastNodeId)
	sourceStep = builder.appendStep(lastNodeId)
	for _, tableDef := range tblInfo.tableDefs {
		if len(tableDef.RefChildTbls) == 0 {
			continue
		}
		builder.deleteFKActions = &deleteForeignKeyActions{explicitStep: sourceStep, explicitRowIDs: make(map[uint64][]int32)}
		for i, target := range tblInfo.tableDefs {
			rowID, ok := colName2Idx[i][catalog.Row_ID]
			if !ok {
				return nil, moerr.NewInternalErrorf(builder.GetContext(), "DELETE target %s has no row id", target.Name)
			}
			builder.deleteFKActions.explicitRowIDs[target.TblId] = append(builder.deleteFKActions.explicitRowIDs[target.TblId], rowID)
		}
		break
	}

	// append delete plans
	beginIdx := 0
	// needLockTable := !tblInfo.isMulti && stmt.Where == nil && stmt.Limit == nil
	// todo will do not lock table now.
	unrestrictedDelete := len(builder.dmlRewriteTargets) == 0 && isUnrestrictedDelete(stmt, len(tblInfo.tableDefs))
	needLockTable := unrestrictedDelete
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
		delPlanCtx.lockTable = needLockTable
		delPlanCtx.isUnrestrictedDelete = unrestrictedDelete

		lastNodeId = appendSinkScanNode(builder, deleteBindCtx, sourceStep)
		lastNodeId, err = makePreUpdateDeletePlan(ctx, builder, deleteBindCtx, delPlanCtx, lastNodeId)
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

	if actions := builder.deleteFKActions; actions != nil {
		if err = actions.buildSetNullUpdates(ctx, builder, queryBindCtx); err != nil {
			return nil, err
		}
	}
	builder.replaceLegacyDMLSourceStep(sourceOutputStep)
	reduceSinkSinkScanNodes(query)
	builder.tempOptimizeForDML()
	if len(builder.irregularDeleteRuntimeFilters) > 0 {
		// Legacy multi-target DELETE appends irregular-index maintenance after
		// createQuery as well. Finalize its late scan filters only after the
		// maintenance joins have their final statistics and placement.
		builder.determineShuffleForDMLSteps()
	}
	applyLockTableFallback(builder)
	if err = builder.refreshCorrelationBindings(); err != nil {
		return nil, err
	}
	if err = query.ValidateCorrelation(); err != nil {
		return nil, err
	}
	query.StmtType = plan.Query_DELETE
	return &Plan{
		Plan: &plan.Plan_Query{
			Query: query,
		},
	}, err
}
