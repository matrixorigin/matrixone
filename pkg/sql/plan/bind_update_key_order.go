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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// updateKeyOrderCheck pairs a FAIL dedup join with the NEW key text used in
// its duplicate-entry error.
type updateKeyOrderCheck struct {
	dedup      *plan.Node
	displayKey *plan.Expr
}

// A plain UPDATE of one base table applies its rows one at a time, in ORDER BY
// order or else in primary-key order. Multi-table forms have no row order.
func updateHasOrderedKeyAdmission(stmt *tree.Update, dmlCtx *DMLContext) bool {
	if stmt.Ignore || len(dmlCtx.tableDefs) != 1 || len(stmt.Tables) != 1 {
		return false
	}
	if stmt.From != nil && len(stmt.From.Tables) > 0 {
		return false
	}
	aliased, ok := stmt.Tables[0].(*tree.AliasedTableExpr)
	if !ok {
		return false
	}
	_, ok = aliased.Expr.(*tree.TableName)
	return ok
}

// singleTableUpdateMayChangeUniqueKey reports whether the bound assignments,
// including ON UPDATE columns and stored generated dependents, can move a
// primary or unique key.
func singleTableUpdateMayChangeUniqueKey(tableDef *plan.TableDef, alias string, newColName2Idx map[string]int32) (bool, error) {
	if tableDef.Pkey == nil {
		return false, nil
	}
	changed := make(map[string]struct{})
	var assigned []string
	for _, col := range tableDef.Cols {
		if _, ok := newColName2Idx[alias+"."+col.Name]; ok {
			changed[col.Name] = struct{}{}
			assigned = append(assigned, col.Name)
		}
	}
	generated, err := affectedGeneratedColumns(tableDef, assigned)
	if err != nil {
		return false, err
	}
	for _, pos := range generated {
		changed[tableDef.Cols[pos].Name] = struct{}{}
	}
	for _, name := range tableDef.Pkey.Names {
		if _, ok := changed[catalog.ResolveAlias(name)]; ok {
			return true, nil
		}
	}
	for _, index := range tableDef.Indexes {
		if !index.Unique {
			continue
		}
		for _, part := range index.Parts {
			if _, ok := changed[catalog.ResolveAlias(part)]; ok {
				return true, nil
			}
		}
	}
	return false, nil
}

// appendUpdateKeyOrder numbers the selected OLD rows directly below the
// assignment result projection and appends the ordinal to that projection.
// ORDER BY keeps its bound sort keys. Without ORDER BY, rows are numbered in
// OLD primary-key order, the order of a MySQL clustered-index scan. The old
// primary key also breaks ORDER BY ties so the order is deterministic.
// It returns -1 when numbering is unnecessary or the shape is unsupported.
func (builder *QueryBuilder) appendUpdateKeyOrder(bindCtx *BindContext, top *plan.Node, oldPK int32) (int32, error) {
	if top.NodeType != plan.Node_PROJECT || len(top.Children) != 1 ||
		oldPK < 0 || int(oldPK) >= len(top.ProjectList) {
		return -1, nil
	}
	windowInputID := top.Children[0]
	tieBreak := &plan.OrderBySpec{Expr: DeepCopyExpr(top.ProjectList[oldPK]), Flag: plan.OrderBySpec_INTERNAL}
	child := builder.qry.Nodes[windowInputID]
	if top.Limit != nil || top.Offset != nil {
		// Without ORDER BY the SELECT binder attaches LIMIT to the projection.
		// Select the rows below the window so numbering cannot change them,
		// and take the first rows in OLD primary-key order as MySQL does.
		windowInputID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_SORT,
			Children: []int32{windowInputID},
			OrderBy:  []*plan.OrderBySpec{DeepCopyOrderBySpec(tieBreak)},
			Limit:    top.Limit,
			Offset:   top.Offset,
			SpillMem: builder.sortSpillMem,
		}, bindCtx)
		top.Limit, top.Offset = nil, nil
		top.Children[0] = windowInputID
	}
	// Keep the row selection above even for LIMIT 1. Only cross-row key
	// ownership is redundant when the selected input has at most one row.
	limit := builder.qry.Nodes[windowInputID].GetLimit().GetLit()
	if count, ok := limit.GetValue().(*plan.Literal_U64Val); ok && count.U64Val <= 1 {
		return -1, nil
	}

	order := []*plan.OrderBySpec{tieBreak}
	if child.NodeType == plan.Node_SORT && len(child.OrderBy) > 0 {
		order = append(DeepCopyOrderBySpecList(child.OrderBy), tieBreak)
	}
	rowNumber, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, err
	}
	windowTag := builder.genNewBindTag()
	windowID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{windowInputID},
		BindingTags: []int32{windowTag},
		WinSpecList: []*plan.Expr{{
			Typ: rowNumber.Typ,
			Expr: &plan.Expr_W{W: &plan.WindowSpec{
				WindowFunc: rowNumber,
				Name:       "row_number",
				OrderBy:    order,
				Frame: &plan.FrameClause{
					Type:  plan.FrameClause_ROWS,
					Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, UnBounded: true},
					End:   &plan.FrameBound{Type: plan.FrameBound_CURRENT_ROW},
				},
			}},
		}},
	}, bindCtx)
	top.Children[0] = windowID
	orderPos := int32(len(top.ProjectList))
	top.ProjectList = append(top.ProjectList, &plan.Expr{
		Typ: rowNumber.Typ,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: windowTag,
			ColPos: 0,
			Name:   "__mo_update_key_order",
		}},
	})
	return orderPos, nil
}

// addUpdateKeyOrderChecks rejects a row that claims a key whose snapshot owner
// is a later row of the same statement. That owner still holds the key when
// MySQL applies the claiming row, so the statement fails with 1062. A key
// released by an earlier row may be reused. The existing DEDUP joins still
// check NEW/NEW collisions and owners outside the selected rows.
func (builder *QueryBuilder) addUpdateKeyOrderChecks(bindCtx *BindContext, inputID, orderPos int32, checks []updateKeyOrderCheck) error {
	input := builder.qry.Nodes[inputID]
	tag := input.BindingTags[0]
	sinkID := appendSinkNodeWithTag(builder, bindCtx, inputID, tag)
	// The join drains its build input before it reads probe rows. A streaming
	// sink could block on the probe reader and starve the build side.
	builder.qry.Nodes[sinkID].ExtraOptions = materialized.CTESinkOption
	if builder.preserveSinkProjection == nil {
		builder.preserveSinkProjection = make(map[int32]struct{})
	}
	builder.preserveSinkProjection[sinkID] = struct{}{}
	step := builder.appendStep(sinkID)
	currentID := builder.appendTaggedSinkScan(bindCtx, step, tag)
	ctx := builder.GetContext()
	orderType := input.ProjectList[orderPos].Typ
	for _, check := range checks {
		ownerTag := builder.genNewBindTag()
		ownerID := builder.appendTaggedSinkScan(bindCtx, step, ownerTag)
		newKey := DeepCopyExpr(check.dedup.OnList[0].GetF().Args[1])
		oldPos := check.dedup.DedupJoinCtx.OldColList[0].ColPos
		oldKey := GetColExpr(input.ProjectList[oldPos].Typ, ownerTag, oldPos)
		keysMatch, err := BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{newKey, oldKey})
		if err != nil {
			return err
		}
		ownerOrder := GetColExpr(orderType, ownerTag, orderPos)
		claimOrder := GetColExpr(orderType, tag, orderPos)
		ownerStillPresent, err := BindFuncExprImplByPlanExpr(ctx, ">", []*plan.Expr{ownerOrder, claimOrder})
		if err != nil {
			return err
		}
		currentID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_LEFT,
			Children: []int32{currentID, ownerID},
			OnList:   []*plan.Expr{keysMatch, ownerStillPresent},
		}, bindCtx)
		unoccupied, err := BindFuncExprImplByPlanExpr(ctx, "isnull", []*plan.Expr{DeepCopyExpr(ownerOrder)})
		if err != nil {
			return err
		}
		assertion, err := builder.makeUpdateKeyOrderAssertion(check, unoccupied)
		if err != nil {
			return err
		}
		currentID = builder.appendNode(&plan.Node{
			NodeType:   plan.Node_FILTER,
			Children:   []int32{currentID},
			FilterList: []*plan.Expr{assertion},
		}, bindCtx)
	}
	// Later DEDUP joins and index joins keep reading the same binding tag.
	checks[0].dedup.Children[1] = currentID
	return nil
}

func (builder *QueryBuilder) makeUpdateKeyOrderAssertion(check updateKeyOrderCheck, unoccupied *plan.Expr) (*plan.Expr, error) {
	ctx := builder.GetContext()
	varchar := types.T_varchar.ToType()
	if len(check.dedup.DedupColTypes) > 1 {
		// assert() decodes a serialized composite key at this width.
		varchar.Width = types.MaxVarcharLen
	}
	displayKey, err := makePlan2CastExpr(ctx, DeepCopyExpr(check.displayKey), makePlan2Type(&varchar))
	if err != nil {
		return nil, err
	}
	scales := make([]byte, len(check.dedup.DedupColTypes))
	for i, col := range check.dedup.DedupColTypes {
		scales[i] = byte(col.Scale)
	}
	return BindFuncExprImplByPlanExpr(ctx, "assert", []*plan.Expr{
		unoccupied,
		displayKey,
		makePlan2StringConstExprWithType(check.dedup.DedupColName),
		makePlan2StringConstExprWithType(string(scales)),
	})
}
