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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// unionDistinctHasMatchingEquality limits reuse to result types for which the
// DISTINCT and UNION operators use the same equality. Repeatability is proved
// separately: equal-looking branches can still evaluate differently.
func (builder *QueryBuilder) unionDistinctHasMatchingEquality(leftID, rightID int32) bool {
	leftNode, rightNode := builder.qry.Nodes[leftID], builder.qry.Nodes[rightID]
	if leftNode.NodeType != plan.Node_PROJECT || rightNode.NodeType != plan.Node_PROJECT ||
		len(leftNode.BindingTags) != 1 || len(rightNode.BindingTags) != 1 {
		return false
	}
	left, right := leftNode.ProjectList, rightNode.ProjectList
	if len(left) == 0 || len(left) != len(right) {
		return false
	}
	for i, expr := range left {
		if expr == nil || right[i] == nil || !equalPlanType(&expr.Typ, &right[i].Typ) {
			return false
		}
		oid := types.T(expr.Typ.Id)
		if !oid.IsInteger() && oid != types.T_varchar && oid != types.T_char {
			return false
		}
	}
	return true
}

func unionRawEqualityType(typ plan.Type) bool {
	oid := types.T(typ.Id)
	return oid.IsInteger() || ((oid == types.T_varchar || oid == types.T_char) &&
		typ.EnumEncoding != types.EnumCollationGeneralCI && typ.EnumEncoding != types.EnumCollationUTF8Bin)
}

// A DISTINCT input is repeatable only if its equality cannot select different
// visible representatives. Special domains must give equal stored values the
// same display bytes, even if different stored values share a display label.
func (builder *QueryBuilder) unionDistinctInputRepeatable(node *plan.Node) bool {
	childID := node.Children[0]
	child := builder.qry.Nodes[childID]
	if child.NodeType != plan.Node_PROJECT || len(child.BindingTags) != 1 || len(child.ProjectList) == 0 {
		return false
	}
	for i, expr := range child.ProjectList {
		if expr == nil {
			return false
		}
		var domain *plan.Type
		if isEnumOrSetPlanType(&expr.Typ) {
			domain = &expr.Typ
		} else if raw, ok := storedMySQLSpecialTypeExpr(expr); ok && isEnumOrSetPlanType(&raw.Typ) {
			domain = &raw.Typ
		} else if int(childID) < len(builder.ctxByNode) {
			if ctx := builder.ctxByNode[childID]; ctx != nil && child.BindingTags[0] == ctx.projectTag {
				domain = ctx.mysqlSpecialOrderTypeForProject(int32(i))
			}
		}
		if domain != nil {
			if !mysqlSpecialEqualityHasStableDisplay(domain) {
				return false
			}
		} else if !unionRawEqualityType(expr.Typ) {
			return false
		}
	}
	return true
}

// canReuseRepeatableUnionInputs verifies independently bound plans whose SQL
// text is identical. Placeholders and expressions without a repeatability
// contract must be evaluated in each branch.
func (builder *QueryBuilder) canReuseRepeatableUnionInputs(leftID, rightID int32) bool {
	var inputs [2][]*plan.Node
	for input, root := range []int32{leftID, rightID} {
		if root < 0 || int(root) >= len(builder.ctxByNode) || builder.ctxByNode[root] == nil {
			return false
		}
		identity, ok := builder.collectPlanIdentity(root, true)
		if !ok {
			return false
		}
		resultCtx := builder.ctxByNode[root]
		rootNode := builder.qry.Nodes[root]
		if len(resultCtx.results) != len(rootNode.ProjectList) {
			return false
		}
		for i, expr := range rootNode.ProjectList {
			if expr == nil || resultCtx.results[i] == nil ||
				types.T(expr.Typ.Id) == types.T_enum || isSetPlanType(&expr.Typ) ||
				!equalPlanType(&expr.Typ, &resultCtx.results[i].Typ) {
				return false
			}
		}
		for _, node := range identity.nodes {
			if node.RankOption != nil || node.NotCacheable || node.SampleFunc != nil ||
				node.ExternScan != nil || len(node.OrderBy) != 0 {
				return false
			}
			switch node.NodeType {
			case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_JOIN:
			case plan.Node_DISTINCT:
				if !builder.unionDistinctInputRepeatable(node) {
					return false
				}
			case plan.Node_AGG:
				if slices.Contains(node.GroupingFlag, false) {
					return false
				}
				for _, agg := range node.AggList {
					if !aggregateHasSafeInputs(agg, repeatableUnionExpr) {
						return false
					}
					fn := agg.GetF()
					if (fn.Func.ObjName == "min" || fn.Func.ObjName == "max") &&
						!keycodec.SupportsExactRawRuntimeFilter(types.T(agg.Typ.Id)) {
						return false
					}
				}
			case plan.Node_TABLE_SCAN:
				if node.TableDef == nil || node.TableDef.TblId == 0 || node.TableDef.TableType != catalog.SystemOrdinaryRel ||
					node.TableDef.IsTemporary || node.TableDef.IsDynamic || node.TableDef.ViewSql != nil {
					return false
				}
				for _, col := range node.TableDef.Cols {
					if col == nil || col.GeneratedCol != nil {
						return false
					}
				}
			default:
				return false
			}
			for _, list := range [][]*plan.Expr{node.ProjectList, node.FilterList, node.BlockFilterList, node.OnList, node.GroupBy} {
				for _, expr := range list {
					// A fallible correlated arm needs its match boundary.
					// Folding it into DISTINCT would evaluate it before SINGLE.
					if !repeatableUnionExpr(expr) || resultCtx.isCorrelated && !resultCtx.hasSingleRow && !scalarUnionExprSafe(expr) {
						return false
					}
				}
			}
		}
		inputs[input], ok = identity.normalize(true)
		if !ok {
			return false
		}
	}
	return equalPlanIdentities(inputs[0], inputs[1])
}

func repeatableUnionExpr(expr *plan.Expr) bool {
	if expr == nil || scalarResultMayChangeWhenRepeated(expr) {
		return false
	}
	ok := true
	_ = visitPlanExprTree(expr, func(e *plan.Expr) error {
		if e.GetP() != nil {
			ok = false
		}
		return nil
	})
	return ok
}
