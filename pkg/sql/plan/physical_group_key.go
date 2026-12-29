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
	"slices"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// Unicode and general_ci share a physical type in 4.2. While binding
// information is available, group by the same weights as comparisons.
// CompactPhysicalGroupKeys keeps the original text in the visible slot.
func (bc *BindContext) groupEqualityKey(ctx context.Context, expr *Expr) (*Expr, bool, error) {
	if bc.unicodeCIResult(expr) && types.T(expr.Typ.Id).IsMySQLString() {
		key, err := unicodeWeight(ctx, expr)
		return key, err == nil, err
	}
	return PhysicalEqualityKey(ctx, expr)
}

// Set operators compare the materialized tuple, which can have multiple
// columns and hidden ENUM ordinals. Bind Unicode keys after remapping, while
// the logical collation is still available. A column reference in GroupBy
// leaves the existing type-based key selection to the compiler.
func (bc *BindContext) bindSetGroupKeys(ctx context.Context, node *Node) error {
	if bc == nil || len(bc.unicodeCIOverrides) == 0 {
		return nil
	}
	for i, expr := range node.ProjectList {
		if !bc.unicodeCIOverrides[expr] || !types.T(expr.Typ.Id).IsMySQLString() {
			continue
		}
		typ := expr.Typ
		if node.NodeType == pbplan.Node_UNION {
			typ.NotNullable = false
		}
		key, err := unicodeWeight(ctx, GetColExpr(typ, 0, int32(i)))
		if err != nil {
			return err
		}
		if len(node.GroupBy) == 0 {
			node.GroupBy = slices.Clone(node.ProjectList)
		}
		node.GroupBy[i] = key
	}
	return nil
}

// PhysicalEqualityKey keeps the visible result intact while providing the
// representation used by grouping, DISTINCT, and set membership.
func PhysicalEqualityKey(ctx context.Context, expr *pbplan.Expr) (*pbplan.Expr, bool, error) {
	// An explicit COLLATE consumes the displayed label in its own domain.
	// Only a bare ENUM can use the declared ordinal equality.
	if !hasExplicitCollation(expr) {
		if key, ok, err := EnumEqualityKey(ctx, expr); ok || err != nil {
			return key, ok, err
		}
	}
	if expr == nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return expr, false, nil
	}
	if expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 1 {
		return nil, false, (stringCollation{rank: 1}).conflictError(ctx, "GROUP BY")
	}
	var name string
	switch expr.Typ.EnumEncoding {
	case uint32(types.CharsetUTF8):
		name = "_enum_general_ci_key"
	case uint32(types.CharsetUTF8MB4Bin):
		name = "_collation_utf8_bin_key"
	case unicodeCILiteralCollation:
		name = "_unicode_ci_key"
	case uca0900AICollation:
		name = "_uca0900_ai_ci_key"
	case uca0900ASCSCollation:
		key, err := BindFuncExprImplByPlanExpr(ctx, "_uca0900_ai_ci_key", []*Expr{expr, makePlan2BoolConstExprWithType(true)})
		return key, err == nil, err
	default:
		return expr, false, nil
	}
	key, err := BindFuncExprImplByPlanExpr(ctx, name, []*Expr{expr})
	return key, err == nil, err
}

// CompactPhysicalGroupKeys preserves visible output slots and appends only
// equality representations that differ at the same ordinal. Set operators keep
// their complete physical tuple; aggregate retention owns this compaction.
// Grouping-set callers supply the original flags so retained slots with
// independent NULL provenance cannot substitute for one another.
func CompactPhysicalGroupKeys(visible, physical []*pbplan.Expr, groupingFlags ...[]bool) ([]*pbplan.Expr, []int32, error) {
	if len(physical) == 0 {
		return visible, nil, nil
	}
	if len(visible) != len(physical) {
		return nil, nil, moerr.NewInternalErrorNoCtx("physical equality key shape does not match grouped row")
	}
	for i := range visible {
		if visible[i] == nil || physical[i] == nil {
			return nil, nil, moerr.NewInternalErrorNoCtx("physical equality key contains a nil expression")
		}
	}
	sameKey := func(visible, physical *pbplan.Expr) bool {
		comparisonKey := physical
		if visibleCol, physicalCol := visible.GetCol(), physical.GetCol(); visibleCol != nil && physicalCol != nil {
			// DISTINCT binding can enrich diagnostic names on the visible
			// column. Identity and every type/provenance field stay exact.
			exprCopy, colCopy := *physical, *physicalCol
			colCopy.Name, colCopy.TblName, colCopy.DbName = visibleCol.Name, visibleCol.TblName, visibleCol.DbName
			exprCopy.Expr = &pbplan.Expr_Col{Col: &colCopy}
			comparisonKey = &exprCopy
		}
		return proto.Equal(visible, comparisonKey)
	}
	positional := true
	for i, key := range physical {
		if !sameKey(visible[i], key) {
			positional = false
			break
		}
	}
	if positional {
		return visible, nil, nil
	}
	// Equal expressions from independently omitted grouping-set slots do
	// not represent equal materialized values. Missing flags denote ordinary
	// (active) groups, including newly appended physical equality keys.
	active := func(pos int) bool {
		return len(groupingFlags) == 0 || pos >= len(groupingFlags[0]) || groupingFlags[0][pos]
	}
	groups := slices.Clone(visible)
	hashKeys := make([]int32, 0, len(physical))
	for ordinal, key := range physical {
		pos := -1
		if sameKey(groups[ordinal], key) {
			pos = ordinal
		} else {
			for i, group := range groups {
				if active(i) == active(ordinal) && sameKey(group, key) {
					pos = i
					break
				}
			}
		}
		if pos < 0 {
			pos = len(groups)
			groups = append(groups, DeepCopyExpr(key))
		}
		hashKeys = append(hashKeys, int32(pos))
	}
	slices.Sort(hashKeys)
	hashKeys = slices.Compact(hashKeys)
	allVisible := len(groups) == len(visible) && len(hashKeys) == len(visible)
	if allVisible {
		for i, key := range hashKeys {
			allVisible = allVisible && key == int32(i)
		}
	}
	if allVisible {
		return visible, nil, nil
	}
	// Executors and spill reload require an ascending subset of retained slots.
	return groups, hashKeys, nil
}

// MaterializeSetEqualityKeys appends canonical equality keys for set-operation
// and DISTINCT inputs without replacing the visible output slots.
func MaterializeSetEqualityKeys(ctx context.Context, exprs []*pbplan.Expr, indexes []int32) ([]*pbplan.Expr, []int32, error) {
	if len(indexes) == 0 {
		var physical []*pbplan.Expr
		for i, expr := range exprs {
			key, ok, err := PhysicalEqualityKey(ctx, expr)
			if err != nil {
				return nil, nil, err
			}
			if ok && key != expr {
				if physical == nil {
					physical = slices.Clone(exprs)
				}
				physical[i] = key
			}
		}
		return CompactPhysicalGroupKeys(exprs, physical)
	}
	out := slices.Clone(exprs)
	keys := slices.Clone(indexes)
	for i, pos := range keys {
		if pos < 0 || int(pos) >= len(out) {
			return nil, nil, moerr.NewInternalError(ctx, "invalid set-operation equality key")
		}
		key, ok, err := PhysicalEqualityKey(ctx, out[pos])
		if err != nil {
			return nil, nil, err
		}
		if ok && key != out[pos] {
			keys[i] = int32(len(out))
			out = append(out, key)
		}
	}
	slices.Sort(keys)
	return out, slices.Compact(keys), nil
}
