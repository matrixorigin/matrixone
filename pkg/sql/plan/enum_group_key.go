// Copyright 2026 Matrix Origin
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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// EnumEqualityKey preserves ordinal zero as a separate value from an empty
// member. Equivalent declared labels use one ordinal for hashing while the
// original ordinal remains available as the group's representative.
func EnumEqualityKey(ctx context.Context, expr *Expr) (*Expr, bool, error) {
	if expr == nil {
		return nil, false, nil
	}
	var raw *Expr
	if isEnumPlanType(&expr.Typ) && (expr.GetCol() != nil || expr.GetCorr() != nil) {
		raw = expr
	} else {
		raw = enumDisplayColumn(expr)
	}
	if raw == nil || !isEnumPlanType(&raw.Typ) {
		return nil, false, nil
	}
	// Released definitions without a collation used bytewise comparison for
	// displayed labels. Use that equality only for this transient key; it does
	// not change the catalog identity or the assignment rules of old columns.
	keyDomain := raw.Typ
	if keyDomain.EnumCollation == types.EnumCollationLegacy {
		keyDomain.EnumCollation = types.EnumCollationUTF8Bin
	}
	duplicate := false
	err := WalkEnumSetDuplicates(keyDomain, ctx.Err, func(string) (bool, error) { duplicate = true; return true, nil })
	if err != nil || !duplicate {
		return raw, true, err
	}
	domain := &raw.Typ
	args := []*plan.Expr{
		makePlan2StringConstExprWithType(domain.Enumvalues), DeepCopyExpr(raw),
		makePlan2Int64ConstExprWithType(int64(domain.EnumEncoding)),
		makePlan2Int64ConstExprWithType(int64(keyDomain.EnumCollation)),
		makePlan2StringConstExprWithType(domain.Enumvalues),
		makePlan2Int64ConstExprWithType(int64(domain.EnumEncoding)),
	}
	key, err := BindFuncExprImplByPlanExpr(ctx, moEnumCastValueToIndexFun, args)
	if err != nil {
		return nil, false, err
	}
	key.Typ = *DeepCopyType(domain)
	return key, true, nil
}

// applyEnumSetHashKeys makes set operators compare logical ENUM values while
// retaining both the displayed value and its original ordinal in the output.
func (builder *QueryBuilder) applyEnumSetHashKeys() {
	var byNode map[int32]map[int32]int32
	for display, raw := range builder.mysqlSpecialStorageByDisplayNode {
		nodeID := display[0]
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			continue
		}
		switch builder.qry.Nodes[nodeID].NodeType {
		case plan.Node_UNION, plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
		default:
			continue
		}
		if byNode == nil {
			byNode = make(map[int32]map[int32]int32)
		}
		if byNode[nodeID] == nil {
			byNode[nodeID] = make(map[int32]int32)
		}
		byNode[nodeID][display[1]] = raw
	}
	for nodeID, displays := range byNode {
		node := builder.qry.Nodes[nodeID]
		rawSlots := make(map[int32]struct{}, len(displays))
		for _, pos := range displays {
			rawSlots[pos] = struct{}{}
		}
		visibleWidth := len(node.ProjectList) - len(node.AggList)
		keys := make([]int32, 0, visibleWidth-len(rawSlots))
		for i := range visibleWidth {
			pos := int32(i)
			if _, hidden := rawSlots[pos]; hidden {
				continue
			}
			if raw, ok := displays[pos]; ok {
				pos = raw
			}
			keys = append(keys, pos)
		}
		slices.Sort(keys)
		node.GroupByHashKey = slices.Compact(keys)
	}
}
