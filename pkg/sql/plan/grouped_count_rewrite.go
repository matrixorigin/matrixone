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
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Ordinary GROUP BY only emits groups with at least one input row. Do not
// apply that invariant to scalar aggregates, grouping extensions, or time
// windows that can synthesize rows on empty input.
func isAlwaysTrueGroupedCountHaving(ctx *BindContext, filters []*plan.Expr) bool {
	if len(ctx.groups) == 0 || ctx.groupingFuncAllowed || ctx.timeTag > 0 || len(filters) != 1 {
		return false
	}
	comparison := filters[0].GetF()
	id, ok := groupedCountFunctionID(comparison)
	if !ok || len(comparison.Args) != 2 {
		return false
	}

	ref := comparison.Args[0].GetCol()
	if ref == nil || ref.RelPos != ctx.aggregateTag || ref.ColPos < 0 || int(ref.ColPos) >= len(ctx.aggregates) {
		return false
	}
	threshold, ok := groupedCountInteger(comparison.Args[1])
	if !ok || !(id == function.GREAT_THAN && threshold == 0 || id == function.GREAT_EQUAL && threshold == 1) {
		return false
	}
	countID, ok := countOfLiteralOne(ctx.aggregates[ref.ColPos])
	return ok && (countID == function.STARCOUNT || countID == function.COUNT)
}

func groupedCountFunctionID(fn *plan.Function) (int32, bool) {
	if fn == nil || fn.Func == nil || uint64(fn.Func.Obj)&function.Distinct != 0 ||
		fn.AggConfigType != plan.AggregateConfigType_AGG_CONFIG_NONE || len(fn.AggConfig) != 0 {
		return 0, false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	return id, true
}

func countOfLiteralOne(expr *plan.Expr) (int32, bool) {
	fn := expr.GetF()
	id, ok := groupedCountFunctionID(fn)
	if !ok || len(fn.Args) != 1 {
		return 0, false
	}
	val, ok := groupedCountInteger(fn.Args[0])
	return id, ok && val == 1
}

func groupedCountInteger(expr *plan.Expr) (int64, bool) {
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || lit.Src != nil || expr.PreparedNumeric != nil {
		return 0, false
	}
	return literalSignedValue(lit)
}

// collapseBoundedDerivedCount runs after ordinary projection inlining exposes
// the scalar SUM's direct reference to the grouped COUNT. Start at the output
// projection so no additional expression can observe SUM's original result.
func (builder *QueryBuilder) collapseBoundedDerivedCount(rootID int32, step int) {
	if builder.qry.StmtType != plan.Query_SELECT || builder.isForUpdate || builder.sqlCalcFoundRows {
		return
	}
	project := builder.qry.Nodes[rootID]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 ||
		len(project.ProjectList) != 1 || !plainUnboundedInputNode(project) {
		return
	}
	sum := builder.qry.Nodes[project.Children[0]]
	if !isCoalescedBigintSum(project.ProjectList[0], sum) {
		return
	}
	group := builder.qry.Nodes[sum.Children[0]]
	if group.NodeType != plan.Node_AGG || len(group.Children) != 1 || len(group.BindingTags) != 2 ||
		len(group.GroupBy) != 1 || len(group.AggList) != 1 || len(group.FilterList) != 0 ||
		group.FilterIsBarrier || group.RollupFilter || group.RankOption != nil || !scalarAggPlainNode(group) {
		return
	}
	groupCtx := builder.ctxByNode[group.NodeId]
	if groupCtx == nil || groupCtx.groupingFuncAllowed || groupCtx.isDistinct || groupCtx.timeTag > 0 ||
		hasInactiveGroupingColumn(group.GroupingFlag) {
		return
	}
	count := group.AggList[0]
	if id, ok := countOfLiteralOne(count); !ok || id != function.STARCOUNT {
		return
	}
	if !groupedCountSlot(sum.AggList[0].GetF().Args[0], group.BindingTags[1]) {
		return
	}

	scan := builder.qry.Nodes[group.Children[0]]
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.Children) != 0 || len(scan.BindingTags) != 1 ||
		scan.ObjRef == nil || scan.ObjRef.SchemaName == catalog.MO_CATALOG || scan.TableDef == nil ||
		(scan.TableDef.TableType != "" && scan.TableDef.TableType != catalog.SystemOrdinaryRel) ||
		scan.ParentObjRef != nil || scan.IndexReaderParam != nil || scan.ClusterTable != nil ||
		scan.ExternScan != nil || len(scan.ViewPath) != 0 || len(scan.LockTargets) != 0 ||
		scan.RankOption != nil || !scalarAggPlainNode(scan) || !existsLocalColumn(group.GroupBy[0], scan.BindingTags[0]) ||
		!types.T(group.GroupBy[0].Typ.Id).IsInteger() || !boundedCountPrimaryKeyRange(scan) {
		return
	}

	// Earlier optimizations can change the current root before Steps is
	// updated. Count actual incoming edges, including other steps.
	roots := slices.Clone(builder.qry.Steps)
	roots[step] = rootID
	uses := builder.nodeUseCounts(roots)
	if uses[sum.NodeId] != 1 || uses[group.NodeId] != 1 || uses[scan.NodeId] != 1 {
		return
	}

	// The groups partition the bounded scan input. Counting directly also
	// supplies the COALESCE fallback of zero when the input is empty.
	sum.AggList[0] = DeepCopyExpr(count)
	sum.Children[0] = scan.NodeId
	project.ProjectList[0] = GetColExpr(project.ProjectList[0].Typ, sum.BindingTags[1], 0)
}

func isCoalescedBigintSum(result *plan.Expr, sum *plan.Node) bool {
	if sum.NodeType != plan.Node_AGG || len(sum.Children) != 1 || len(sum.BindingTags) != 2 ||
		len(sum.GroupBy) != 0 || len(sum.GroupingFlag) != 0 || len(sum.AggList) != 1 ||
		len(sum.FilterList) != 0 || sum.FilterIsBarrier || sum.RollupFilter || sum.RankOption != nil || !scalarAggPlainNode(sum) ||
		result.Typ.Id != int32(types.T_int64) || !result.Typ.NotNullable {
		return false
	}
	fn := result.GetF()
	id, ok := groupedCountFunctionID(fn)
	if !ok || id != function.COALESCE || len(fn.Args) != 2 {
		return false
	}
	sumArg := groupedCountBigintCastArg(fn.Args[0])
	if sumArg == nil || !groupedCountSlot(sumArg, sum.BindingTags[1]) {
		return false
	}
	fallback := fn.Args[1]
	if arg := groupedCountBigintCastArg(fallback); arg != nil {
		fallback = arg
	}
	zero, ok := groupedCountInteger(fallback)
	if !ok || zero != 0 {
		return false
	}
	aggregate := sum.AggList[0].GetF()
	id, ok = groupedCountFunctionID(aggregate)
	return ok && id == function.SUM && len(aggregate.Args) == 1 &&
		aggregate.Args[0].Typ.Id == int32(types.T_int64) &&
		sum.AggList[0].Typ.Id == int32(types.T_decimal128) && sum.AggList[0].Typ.Scale == 0
}

func groupedCountBigintCastArg(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	id, ok := groupedCountFunctionID(fn)
	if !ok || id != function.CAST || len(fn.Args) != 2 ||
		expr.Typ.Id != int32(types.T_int64) || fn.Args[1].GetT() == nil || expr.PreparedNumeric != nil {
		return nil
	}
	return fn.Args[0]
}

func groupedCountSlot(expr *plan.Expr, tag int32) bool {
	return existsLocalColumn(expr, tag) && expr.GetCol().ColPos == 0
}

func boundedCountPrimaryKeyRange(scan *plan.Node) bool {
	if len(scan.FilterList) != 1 {
		return false
	}
	fn := scan.FilterList[0].GetF()
	id, ok := groupedCountFunctionID(fn)
	if !ok || id != function.BETWEEN || len(fn.Args) != 3 || !existsLocalColumn(fn.Args[0], scan.BindingTags[0]) {
		return false
	}
	if !productDemandIntegerPrimaryKey(scan, fn.Args[0].GetCol().ColPos) {
		return false
	}
	lower, lowerOK := groupedCountInteger(fn.Args[1])
	upper, upperOK := groupedCountInteger(fn.Args[2])
	if !lowerOK || !upperOK || fn.Args[1].Typ.Id != fn.Args[0].Typ.Id || fn.Args[2].Typ.Id != fn.Args[0].Typ.Id {
		return false
	}
	// The interval is inclusive. Unsigned subtraction computes its distance
	// without overflowing when the endpoints straddle zero.
	return lower <= upper && uint64(upper)-uint64(lower) < math.MaxInt64
}
