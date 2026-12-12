// Copyright 2023 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// A direct single-column key is unique in every group, even when the key
// itself is not part of GROUP BY. Keep COUNT's original argument and result
// metadata; only the duplicate-tracking state is redundant.
func (builder *QueryBuilder) removeUniqueColumnCountDistinct(agg *plan.Node) {
	if len(agg.GroupBy) == 0 || len(agg.Children) != 1 || IsSortRollupOption(agg.ExtraOptions) {
		return
	}
	scan := builder.qry.Nodes[agg.Children[0]]
	if !ordinaryLocalScan(scan) || len(scan.BindingTags) != 1 || scan.EmitCompressedRowCount ||
		scan.IndexScanInfo.IsIndexScan {
		return
	}
	var keys []scanUniqueKeyProof
	var rewritten []*plan.Expr
	for i, expr := range agg.AggList {
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 1 || uint64(fn.Func.Obj)&function.Distinct == 0 {
			continue
		}
		base := fn.Func.Obj & function.DistinctMask
		id, _ := function.DecodeOverloadID(base)
		arg := fn.Args[0]
		if id != function.COUNT || !types.T(arg.Typ.Id).IsInteger() {
			continue
		}
		pos, ok := exactNonNullScanColumn(arg, scan)
		if !ok {
			continue
		}
		if keys == nil {
			keys = sqlEqualityCompatibleScanUniqueKeys(scan.TableDef)
			if len(keys) == 0 {
				return
			}
		}
		if slices.ContainsFunc(keys, func(key scanUniqueKeyProof) bool {
			return len(key.columnPositions) == 1 && key.columnPositions[0] == pos
		}) {
			// Bound aggregate expressions may also be referenced by the
			// binder. Rewrite only this aggregate slot.
			replacement := DeepCopyExpr(expr)
			replacement.GetF().Func.Obj = base
			if rewritten == nil {
				rewritten = slices.Clone(agg.AggList)
			}
			rewritten[i] = replacement
		}
	}
	if rewritten != nil {
		agg.AggList = rewritten
	}
}

func ordinaryLocalScan(scan *plan.Node) bool {
	return scan.NodeType == plan.Node_TABLE_SCAN && len(scan.Children) == 0 &&
		scan.ObjRef != nil && scan.ObjRef.SchemaName != catalog.MO_CATALOG &&
		scan.ObjRef.PubInfo == nil && scan.ObjRef.SubscriptionName == "" &&
		scan.TableDef != nil && !scan.TableDef.IsTemporary && scan.TableDef.ViewSql == nil &&
		!features.IsPartitioned(scan.TableDef.FeatureFlag) &&
		(scan.TableDef.TableType == "" || scan.TableDef.TableType == catalog.SystemOrdinaryRel) &&
		scan.ParentObjRef == nil && scan.ClusterTable == nil && scan.ExternScan == nil &&
		scan.IndexReaderParam == nil && scan.IndexSearchScan == nil
}

func exactNonNullScanColumn(expr *plan.Expr, scan *plan.Node) (int32, bool) {
	col := expr.GetCol()
	if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos < 0 ||
		int(col.ColPos) >= len(scan.TableDef.Cols) || expr.PreparedNumeric != nil {
		return 0, false
	}
	def := scan.TableDef.Cols[col.ColPos]
	return col.ColPos, def != nil && def.Typ.NotNullable &&
		sqlEqualityJoinUsesOneIdentityDomain(expr.Typ, def.Typ)
}

type integerEqualityKey struct {
	columns [2][2]int32
	oid     int32
}

// Inspect retained direct equalities before dropping their arithmetic
// consequences. The position of the identity predicate in ON is immaterial.
func removeImpliedIntegerJoinConditions(conditions []*plan.Expr) []*plan.Expr {
	if len(conditions) < 2 {
		return conditions
	}
	var direct map[integerEqualityKey]struct{}
	for _, expr := range conditions {
		fn := expr.GetF()
		if fn == nil || len(fn.Args) != 2 || !IsEqualFunc(fn.Func.GetObj()) {
			continue
		}
		if key, ok := nonNullIntegerEquality(fn.Args[0], fn.Args[1]); ok {
			if direct == nil {
				direct = make(map[integerEqualityKey]struct{})
			}
			direct[key] = struct{}{}
		}
	}
	if len(direct) == 0 {
		return conditions
	}
	return slices.DeleteFunc(conditions, func(expr *plan.Expr) bool {
		fn := expr.GetF()
		if fn == nil || len(fn.Args) != 2 || !IsEqualFunc(fn.Func.GetObj()) ||
			fn.Args[0].Typ.Id != fn.Args[1].Typ.Id {
			return false
		}
		left := signedIntegerPlusZeroColumn(fn.Args[0])
		right := signedIntegerPlusZeroColumn(fn.Args[1])
		key, ok := nonNullIntegerEquality(left, right)
		_, implied := direct[key]
		return ok && implied
	})
}

func nonNullIntegerEquality(left, right *plan.Expr) (integerEqualityKey, bool) {
	l, r := left.GetCol(), right.GetCol()
	if l == nil || r == nil || l.RelPos == r.RelPos || left.Typ.Id != right.Typ.Id ||
		!left.Typ.NotNullable || !right.Typ.NotNullable || !types.T(left.Typ.Id).IsSignedInt() ||
		left.PreparedNumeric != nil || right.PreparedNumeric != nil {
		return integerEqualityKey{}, false
	}
	a, b := [2]int32{l.RelPos, l.ColPos}, [2]int32{r.RelPos, r.ColPos}
	if a[0] > b[0] {
		a, b = b, a
	}
	return integerEqualityKey{columns: [2][2]int32{a, b}, oid: left.Typ.Id}, true
}

func signedIntegerPlusZeroColumn(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	oid := types.T(expr.Typ.Id)
	if fn == nil || fn.Func == nil || len(fn.Args) != 2 || !oid.IsSignedInt() || expr.PreparedNumeric != nil {
		return nil
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	if id != function.PLUS {
		return nil
	}
	value, zero := fn.Args[0], fn.Args[1]
	if value.GetLit() != nil {
		value, zero = zero, value
	}
	lit := zero.GetLit()
	if lit == nil || lit.Isnull || lit.Src != nil || zero.PreparedNumeric != nil ||
		value.Typ.Id != expr.Typ.Id || zero.Typ.Id != expr.Typ.Id {
		return nil
	}
	if n, ok := literalSignedValue(lit); !ok || n != 0 {
		return nil
	}
	if cast := value.GetF(); cast != nil && cast.Func.GetObjName() == "cast" &&
		len(cast.Args) == 2 && cast.Args[1].GetT() != nil && value.PreparedNumeric == nil {
		from := types.T(cast.Args[0].Typ.Id)
		if !from.IsSignedInt() || from.FixedLength() >= oid.FixedLength() {
			return nil
		}
		value = cast.Args[0]
	}
	return value
}

// Keep the original logical children for binding, authorization and output
// metadata. Literal LIMIT 0 already compiles to an empty scope.
func (builder *QueryBuilder) markStaticallyEmptyResults(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	for _, child := range node.Children {
		builder.markStaticallyEmptyResults(child)
	}
	limit, literalLimit := staticPaginationLiteral(node.Limit)
	offset, literalOffset := staticPaginationLiteral(node.Offset)
	if node.Limit != nil && !literalLimit || node.Offset != nil && !literalOffset ||
		literalLimit && limit == 0 {
		return
	}
	switch node.NodeType {
	case plan.Node_PROJECT:
		if offset == 0 || len(node.Children) != 1 || !plainNodeReplacingPagination(node) {
			return
		}
		agg := builder.qry.Nodes[node.Children[0]]
		if !builder.isDiscardableScalarSum(agg, node.ProjectList) {
			return
		}
	case plan.Node_MINUS_ALL:
		if len(node.Children) != 2 || !plainNodeReplacingPagination(node) ||
			!builder.hasLiteralEmptyInput(node.Children[0]) ||
			!builder.isDiscardableSetInput(node.Children[1]) {
			return
		}
	default:
		return
	}
	node.Limit = makePlan2Uint64ConstExprWithType(0)
	node.Offset = nil
}

func staticPaginationLiteral(expr *plan.Expr) (uint64, bool) {
	value, ok := getLiteralUint64(expr)
	return value, ok && expr.PreparedNumeric == nil && expr.GetLit().Src == nil
}

func plainNodeReplacingPagination(node *plan.Node) bool {
	proof := *node
	proof.Limit, proof.Offset = nil, nil
	return !node.IsEnd && !node.NotCacheable && node.RankOption == nil && node.ValuesWarningRow() == 0 &&
		len(node.ViewPath) == 0 && SetMembershipNodeEvaluationIsTotal(&proof)
}

func (builder *QueryBuilder) hasLiteralEmptyInput(nodeID int32) bool {
	for {
		node := builder.qry.Nodes[nodeID]
		if n, ok := staticPaginationLiteral(node.Limit); ok && n == 0 {
			return node.NodeType == plan.Node_PROJECT || ordinaryLocalScan(node)
		}
		if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 ||
			!SetMembershipNodeEvaluationIsTotal(node) || node.ValuesWarningRow() != 0 {
			return false
		}
		nodeID = node.Children[0]
	}
}

func (builder *QueryBuilder) isDiscardableSetInput(nodeID int32) bool {
	for {
		node := builder.qry.Nodes[nodeID]
		if !plainUnboundedInputNode(node) || len(node.BlockFilterList) != 0 ||
			!SetMembershipNodeEvaluationIsTotal(node) {
			return false
		}
		if ordinaryLocalScan(node) {
			return !node.IndexScanInfo.IsIndexScan
		}
		if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
			return false
		}
		nodeID = node.Children[0]
	}
}

func (builder *QueryBuilder) isDiscardableScalarSum(agg *plan.Node, outputs []*plan.Expr) bool {
	scan, ok := builder.scalarAggInput(agg)
	if !ok || !ordinaryLocalScan(scan) || !plainUnboundedInputNode(scan) ||
		!SetMembershipNodeEvaluationIsTotal(scan) || len(agg.AggList) != 1 {
		return false
	}
	proof := *agg
	proof.AggList = nil
	if !SetMembershipNodeEvaluationIsTotal(&proof) {
		return false
	}
	expr := agg.AggList[0]
	fn := expr.GetF()
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	arg := fn.Args[0]
	pos, ok := exactNonNullScanColumn(arg, scan)
	if id != function.SUM || !ok || types.T(arg.Typ.Id) != types.T_int64 ||
		types.T(expr.Typ.Id) != types.T_decimal128 || expr.Typ.Width != 38 || expr.Typ.Scale != 0 {
		return false
	}
	pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(scan.TableDef)
	if !ok || len(pk) != 1 || pk[0] != pos {
		return false
	}
	// With a unique signed BIGINT, even the sum of all negative keys
	// (or all positive keys) has magnitude < 10^38, in any row order.
	for _, output := range outputs {
		if col := output.GetCol(); col == nil || col.RelPos != agg.BindingTags[1] || col.ColPos != 0 {
			return false
		}
	}
	return len(outputs) > 0
}
