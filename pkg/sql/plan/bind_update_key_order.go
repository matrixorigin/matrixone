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
	"context"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func singleTableUpdateMayChangeUniqueKey(ctx context.Context, table *plan.TableDef, assignments map[string]tree.Expr) (bool, error) {
	changed := make(map[string]struct{}, len(assignments))
	for name := range assignments {
		changed[name] = struct{}{}
	}
	for _, col := range table.Cols {
		if col.OnUpdate != nil && col.OnUpdate.Expr != nil {
			changed[col.Name] = struct{}{}
		}
	}
	changed, err := collectGeneratedColumnDependents(ctx, table, changed)
	if err != nil {
		return false, err
	}
	if primaryKeyUpdated(table, changed) {
		return true, nil
	}
	for _, index := range table.Indexes {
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

// Number the selected OLD rows below the assignment projection. Keeping the
// original projection expressions lets assignment binding resolve DEFAULT and
// apply conversions in their original scope.
func (builder *QueryBuilder) appendUpdateKeyOrder(bindCtx *BindContext, assignment *plan.Node, oldPK int32) (int32, error) {
	if assignment.NodeType != plan.Node_PROJECT || len(assignment.Children) != 1 {
		return 0, moerr.NewInternalError(builder.GetContext(), "single-table UPDATE assignment input must be a single-child project")
	}
	windowInputID := assignment.Children[0]
	var order []*plan.OrderBySpec
	if child := builder.qry.Nodes[windowInputID]; child.NodeType == plan.Node_SORT {
		// The bound sort keys may include hidden ORDER BY expressions.
		order = DeepCopyOrderBySpecList(child.OrderBy)
	}
	if len(order) == 0 {
		// With no ORDER BY, visit the selected rows in original PK order.
		order = []*plan.OrderBySpec{{Expr: DeepCopyExpr(assignment.ProjectList[oldPK]), Flag: plan.OrderBySpec_INTERNAL}}
	}

	rowNumber, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, err
	}
	if assignment.Limit != nil || assignment.Offset != nil {
		// Without ORDER BY the SELECT binder attaches LIMIT to the project.
		// Keep row selection below the window so numbering cannot change it.
		windowInputID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_SORT,
			Children: []int32{windowInputID},
			Limit:    assignment.Limit,
			Offset:   assignment.Offset,
		}, bindCtx)
		assignment.Limit, assignment.Offset = nil, nil
	}
	windowTag := builder.genNewBindTag()
	windowID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{windowInputID},
		BindingTags: []int32{windowTag},
		SpillMem:    builder.sortSpillMem,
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
	assignment.Children[0] = windowID
	orderPos := int32(len(assignment.ProjectList))
	assignment.ProjectList = append(assignment.ProjectList, GetColExpr(rowNumber.Typ, windowTag, 0))
	return orderPos, nil
}

// A strict UPDATE fails if a key is claimed before its snapshot owner moves.
// During a successful statement every earlier row is accepted, so this check
// needs only the two positions. The existing DEDUP joins still check new/new
// collisions and snapshot owners outside the selected rows.
func (builder *QueryBuilder) addUpdateKeyOrderChecks(bindCtx *BindContext, inputID, orderPos int32, checks []*plan.Node) error {
	input := builder.qry.Nodes[inputID]
	tag := input.BindingTags[0]
	sinkID := appendSinkNodeWithTag(builder, bindCtx, inputID, tag)
	// The join drains its build input before consuming probe rows. A streaming
	// sink can block while sending to the probe reader and starve the build.
	builder.qry.Nodes[sinkID].ExtraOptions = materialized.CTESinkOption
	if builder.preserveSinkProjection == nil {
		builder.preserveSinkProjection = make(map[int32]struct{})
	}
	builder.preserveSinkProjection[sinkID] = struct{}{}
	step := builder.appendStep(sinkID)
	currentID := builder.appendTaggedSinkScan(bindCtx, step, tag)
	ctx := builder.GetContext()
	for _, check := range checks {
		ownerTag := builder.genNewBindTag()
		ownerID := builder.appendTaggedSinkScan(bindCtx, step, ownerTag)
		newKey := DeepCopyExpr(check.OnList[0].GetF().Args[1])
		oldPos := check.DedupJoinCtx.OldColList[0].ColPos
		oldKey := GetColExpr(input.ProjectList[oldPos].Typ, ownerTag, oldPos)
		keysMatch, err := BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{newKey, oldKey})
		if err != nil {
			return err
		}

		orderType := input.ProjectList[orderPos].Typ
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
			NodeType:        plan.Node_FILTER,
			Children:        []int32{currentID},
			FilterList:      []*plan.Expr{assertion},
			FilterIsBarrier: true,
		}, bindCtx)
	}
	// Keep the shared projection name used by all later DEDUP joins.
	checks[0].Children[1] = currentID
	return nil
}

func (builder *QueryBuilder) makeUpdateKeyOrderAssertion(check *plan.Node, unoccupied *plan.Expr) (*plan.Expr, error) {
	ctx := builder.GetContext()
	displayKey := DeepCopyExpr(check.OnList[0].GetF().Args[1])
	parts := DeepCopyExprList(check.DedupKeyExprs)
	if len(parts) == 1 {
		displayKey = parts[0]
	} else if len(parts) > 1 {
		var err error
		displayKey, err = BindFuncExprImplByPlanExpr(ctx, "serial", parts)
		if err != nil {
			return nil, err
		}
	}
	varchar := types.T_varchar.ToType()
	if len(check.DedupColTypes) > 1 {
		varchar.Width = types.MaxVarcharLen
	}
	displayKey, err := makePlan2CastExpr(ctx, displayKey, makePlan2Type(&varchar))
	if err != nil {
		return nil, err
	}
	scales := make([]byte, len(check.DedupColTypes))
	for i, col := range check.DedupColTypes {
		scales[i] = byte(col.Scale)
	}
	return BindFuncExprImplByPlanExpr(ctx, "assert", []*plan.Expr{
		unoccupied,
		displayKey,
		makePlan2StringConstExprWithType(check.DedupColName),
		makePlan2StringConstExprWithType(string(scales)),
	})
}
