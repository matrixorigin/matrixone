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
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
)

// Costs of a row in the window, in rows of the input that the rewrite no longer
// reads. They come from TPC-H Q11 at SF100 on 10 cores: 45 ns of CPU for a row
// of the window against about 4 ns for a row of partsupp, its filter and joins.
// A window that gathers its rows in one worker also makes the rest of the query
// wait, so there it has to save much more.
const (
	scalarTotalWindowRowCost       = 12
	scalarTotalSerialWindowRowCost = 300
	// scalarTotalCountRowCost is added for a COUNT, whose sum is a DECIMAL that
	// every row casts back to an integer.
	scalarTotalCountRowCost = 20
	// scalarTotalMaxWindowBytes bounds what the window may hold, by estimate. It
	// keeps its whole input in memory, while the aggregates can spill.
	scalarTotalMaxWindowBytes = 1 << 30
)

// windowScalarTotals computes the total of a grouped aggregate from its groups:
//
//	agg(v) GROUP BY k over X  JOIN  f(agg(v) over X)
//
// reads X twice for one value. As every row of X is in exactly one group, the
// total is also the aggregate of the groups, agg(agg(v)) OVER () over the first
// side. TPC-H Q11 compares each part's stock value with the total this way.
//
// The join has no condition and its right side has exactly one row, so it keeps
// each group once, as the window does. Without groups neither returns a row.
func (builder *QueryBuilder) windowScalarTotals(rootID int32) (int32, bool) {
	if builder.qry.StmtType != planpb.Query_SELECT || builder.isForUpdate || builder.qry.Correlation != nil {
		return rootID, false
	}
	remap := make(map[[2]int32]*planpb.Expr)
	var visit func(int32) int32
	visit = func(id int32) int32 {
		node := builder.qry.Nodes[id]
		for i, child := range node.Children {
			node.Children[i] = visit(child)
		}
		if scalarAggUnconditionalJoin(node) {
			if windowID, ok := builder.windowScalarTotal(node, remap); ok {
				return windowID
			}
		}
		return id
	}
	rootID = visit(rootID)
	if len(remap) == 0 {
		return rootID, false
	}
	builder.applyEffectlessAggRemap(rootID, remap)
	return rootID, true
}

func (builder *QueryBuilder) windowScalarTotal(join *planpb.Node, remap map[[2]int32]*planpb.Expr) (int32, bool) {
	groupsID := join.Children[0]
	groups, total := builder.qry.Nodes[groupsID], builder.qry.Nodes[join.Children[1]]
	var project *planpb.Node
	if total.NodeType == planpb.Node_PROJECT && len(total.Children) == 1 && len(total.BindingTags) == 1 &&
		len(total.FilterList) == 0 && total.Limit == nil && total.Offset == nil {
		project, total = total, builder.qry.Nodes[total.Children[0]]
	}
	if !scalarTotalAggregate(groups) || len(groups.GroupBy) == 0 || hasInactiveGroupingColumn(groups.GroupingFlag) ||
		!scalarTotalAggregate(total) || len(total.GroupBy) != 0 || len(total.AggList) != 1 {
		return 0, false
	}
	if project != nil {
		// The consumers get these expressions in place of the projection's columns,
		// also above an outer join that has no match for this row. There a quiet
		// expression over the total is NULL, as the column was. One that does not
		// read the total, such as a constant marker, would keep its value.
		for _, expr := range project.ProjectList {
			if !builder.scalarTotalQuietExpr(expr) || !exprUsesCol(expr, total.BindingTags[1], 0) {
				return 0, false
			}
		}
	}
	tags := make(map[int32]int32)
	if !builder.sameScalarTotalInput(groups.Children[0], total.Children[0], tags) {
		return 0, false
	}
	wanted, ok := remapSemiContainmentExpr(total.AggList[0], tags, true)
	if !ok || !builder.scalarTotalFunction(wanted) {
		return 0, false
	}
	pos := -1
	for i, agg := range groups.AggList {
		if scalarAggExprEqual(agg, wanted) {
			pos = i
			break
		}
	}
	// COUNT is the sum of the groups' counts; the others combine themselves.
	name, rowCost := wanted.GetF().Func.ObjName, 0.0
	if id, _ := function.DecodeOverloadID(wanted.GetF().Func.Obj); id == function.COUNT || id == function.STARCOUNT {
		name, rowCost = "sum", scalarTotalCountRowCost
	}
	if pos < 0 || !builder.scalarTotalWindowPays(groups, total, rowCost) {
		return 0, false
	}
	combined, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name,
		[]*planpb.Expr{GetColExpr(wanted.Typ, groups.BindingTags[1], int32(pos))})
	if err != nil {
		return 0, false
	}
	windowTag := builder.genNewBindTag()
	value, err := builder.scalarTotalValue(GetColExpr(combined.Typ, windowTag, 0), total.AggList[0].Typ)
	if err != nil {
		return 0, false
	}
	builder.nameByColRef[[2]int32{windowTag, 0}] = builder.nameByColRef[[2]int32{total.BindingTags[1], 0}]
	windowID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_WINDOW,
		Children: []int32{groupsID},
		WinSpecList: []*planpb.Expr{{Typ: combined.Typ, Expr: &planpb.Expr_W{W: &planpb.WindowSpec{
			WindowFunc: combined,
			Name:       name,
			Frame: &planpb.FrameClause{
				Type:  planpb.FrameClause_ROWS,
				Start: &planpb.FrameBound{Type: planpb.FrameBound_PRECEDING, UnBounded: true},
				End:   &planpb.FrameBound{Type: planpb.FrameBound_FOLLOWING, UnBounded: true},
			},
		}}}},
		BindingTags: []int32{windowTag},
		SpillMem:    builder.sortSpillMem,
	}, builder.ctxByNode[groupsID])

	remap[[2]int32{total.BindingTags[1], 0}] = value
	if project != nil {
		result := map[[2]int32]*planpb.Expr{{total.BindingTags[1], 0}: value}
		for i, expr := range project.ProjectList {
			remap[[2]int32{project.BindingTags[0], int32(i)}] = replaceColumnsForExpr(DeepCopyExpr(expr), result)
		}
	}
	return windowID, true
}

// scalarTotalValue gives the window's result the type that the total had. SUM
// over sums declares more digits than SUM over the rows, but it is the same
// number, so it needs no check against the narrower type. The conversion runs
// for every group: the ordinary DECIMAL cast, which goes through text, took
// more time than all that TPC-H Q11 saves.
func (builder *QueryBuilder) scalarTotalValue(value *planpb.Expr, typ planpb.Type) (*planpb.Expr, error) {
	from, to := types.T(value.Typ.Id), types.T(typ.Id)
	// typeswitch:partial SUM is the only aggregate here that widens its type, and SUM over a DECIMAL64 returns DECIMAL128
	switch {
	case from == to && value.Typ.Scale == typ.Scale:
		value.Typ = typ
		return value, nil
	case from == types.T_decimal256 && to == types.T_decimal128 && value.Typ.Scale == typ.Scale:
		return appendCastBeforeExprWithOverload(builder.GetContext(), value, typ, function.ExactDecimalCastOverload)
	}
	return appendCastBeforeExpr(builder.GetContext(), value, typ)
}

func scalarTotalAggregate(agg *planpb.Node) bool {
	return agg.NodeType == planpb.Node_AGG && len(agg.Children) == 1 && len(agg.BindingTags) == 2 &&
		len(agg.FilterList) == 0 && len(agg.AggList) != 0 && scalarAggPlainNode(agg)
}

// scalarTotalFunction admits the aggregates that give the same result when they
// are computed per group first. A floating-point sum may round differently.
func (builder *QueryBuilder) scalarTotalFunction(agg *planpb.Expr) bool {
	fn := agg.GetF()
	if fn == nil || fn.Func == nil || fn.AggConfig != nil ||
		uint64(fn.Func.Obj)&function.Distinct != 0 || len(fn.Args) != 1 || !builder.scalarTotalQuietExpr(fn.Args[0]) {
		return false
	}
	typ := types.T(fn.Args[0].Typ.Id)
	switch id, _ := function.DecodeOverloadID(fn.Func.Obj); id {
	case function.COUNT, function.STARCOUNT:
		return true
	case function.SUM:
		return typ.IsInteger() || typ.IsDecimal()
	case function.MIN, function.MAX:
		return typ.IsInteger() || typ.IsDecimal() || typ.IsDateRelate()
	}
	return false
}

// scalarTotalQuietExpr proves that nobody can tell how often expr is evaluated
// on the same values: the result is the same every time, and besides it there can
// only be an error, which every evaluation returns. The rewrite leaves out one of
// two evaluations of the input, and evaluates what is computed from the total for
// every group instead of once.
//
// Over a NULL the result is NULL too: every function here is strict.
//
// It lists what was checked. Many other functions warn about some values, for
// example SEC_TO_TIME when it clips one, and no metadata tells which.
func (builder *QueryBuilder) scalarTotalQuietExpr(expr *planpb.Expr) bool {
	if expr == nil || expr.AuxId < 0 {
		return false
	}
	if expr.GetCol() != nil {
		return true
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.Src == nil // else it still has an expression to execute
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) == 0 || !builder.scalarTotalQuietExpr(fn.Args[0]) {
		return false
	}
	overload, ok := function.GetFunctionByIdWithoutError(fn.Func.Obj)
	if !ok || overload.CannotFold() || overload.IsRealTimeRelated() {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	if id == function.CAST {
		return len(fn.Args) == 2 && fn.Args[1].GetT() != nil && singleRowCastIsTotal(fn.Args[0].Typ, expr.Typ)
	}
	for _, typ := range []planpb.Type{expr.Typ, fn.Args[0].Typ, fn.Args[len(fn.Args)-1].Typ} {
		if t := types.T(typ.Id); !t.IsInteger() && !t.IsFloat() && !t.IsDecimal() {
			return false
		}
	}
	switch id {
	case function.UNARY_MINUS:
		return len(fn.Args) == 1
	case function.PLUS, function.MINUS, function.MULTI:
		return len(fn.Args) == 2 && builder.scalarTotalQuietExpr(fn.Args[1])
	case function.DIV, function.INTEGER_DIV, function.MOD:
		// A division by zero warns, depending on sql_mode.
		return len(fn.Args) == 2 && builder.scalarTotalQuietExpr(fn.Args[1]) && builder.nonzeroDivisor(expr)
	}
	return false
}

// nonzeroDivisor reports whether division divides by a constant other than zero.
// The constant may still have its cast, so look at the folded divisor.
func (builder *QueryBuilder) nonzeroDivisor(division *planpb.Expr) bool {
	folded := DeepCopyExpr(division)
	divisor := folded.GetF().Args[1]
	if divisor.GetLit() == nil {
		constant, err := ConstantFold(batch.EmptyForConstFoldBatch, divisor, builder.compCtx.GetProcess(), false, true)
		if err != nil || constant == nil {
			return false
		}
		folded.GetF().Args[1] = constant
	}
	folded.GetF().Args[0] = makePlan2Int64ConstExprWithType(1) // ask about this division only
	return !rule.ContainsSqlModeDependentDivision(folded)
}

// scalarTotalQuietPredicate is scalarTotalQuietExpr for a filter or a join
// condition.
func scalarTotalQuietPredicate(expr *planpb.Expr) bool {
	if !isTruncationSafePredicateExpr(expr) {
		return false
	}
	plain := true
	err := planpb.VisitExprTree(expr, func(expr *planpb.Expr) error {
		plain = plain && expr.AuxId >= 0 && expr.GetP() == nil && expr.GetV() == nil &&
			(expr.GetLit() == nil || expr.GetLit().Src == nil)
		return nil
	})
	return err == nil && plain
}

// sameScalarTotalInput proves that two subtrees of base scans and inner joins
// return the same rows, as often. tags maps the second one's to the first one's.
func (builder *QueryBuilder) sameScalarTotalInput(leftID, rightID int32, tags map[int32]int32) bool {
	left, right := builder.qry.Nodes[leftID], builder.qry.Nodes[rightID]
	switch {
	case left.NodeType != right.NodeType:
		return false
	case left.NodeType == planpb.Node_TABLE_SCAN:
		if !scalarAggBaseScan(left) || !scalarAggBaseScan(right) || left.BindingTags[0] == right.BindingTags[0] ||
			!sameScalarAggInput(left, right) {
			return false
		}
		for _, filter := range left.FilterList {
			if !scalarTotalQuietPredicate(filter) || !scalarAggLocalExpr(filter, left.BindingTags[0]) {
				return false
			}
		}
		tags[right.BindingTags[0]] = left.BindingTags[0]
		return true
	case left.NodeType == planpb.Node_JOIN:
		for _, join := range []*planpb.Node{left, right} {
			if join.JoinType != planpb.Node_INNER || join.IsRightJoin || len(join.Children) != 2 ||
				len(join.BindingTags) != 0 || len(join.FilterList) != 0 || !scalarAggPlainNode(join) {
				return false
			}
		}
		if len(left.OnList) != len(right.OnList) ||
			!builder.sameScalarTotalInput(left.Children[0], right.Children[0], tags) ||
			!builder.sameScalarTotalInput(left.Children[1], right.Children[1], tags) {
			return false
		}
		for i, expr := range right.OnList {
			mapped, ok := remapSemiContainmentExpr(expr, tags, true)
			if !ok || !scalarTotalQuietPredicate(mapped) || !scalarAggExprEqual(left.OnList[i], mapped) {
				return false
			}
		}
		return true
	}
	return false
}

// scalarTotalWindowPays compares the groups that the window holds with the rows
// that are no longer read a second time. extraRowCost is what each group costs
// besides the window.
func (builder *QueryBuilder) scalarTotalWindowPays(groups, total *planpb.Node, extraRowCost float64) bool {
	ReCalcNodeStats(groups.NodeId, builder, true, false, true)
	ReCalcNodeStats(total.Children[0], builder, true, false, true)
	rows := groups.Stats.Outcnt
	if IsDefaultStats(groups.Stats) || !(rows > 0) {
		return false
	}
	width := 0
	for _, list := range [][]*planpb.Expr{groups.GroupBy, groups.AggList} {
		for _, expr := range list {
			width += types.T(expr.Typ.Id).TypeLen()
		}
	}
	if rows*float64(width) > scalarTotalMaxWindowBytes {
		return false
	}
	saved := 0.0
	var read func(int32)
	read = func(id int32) {
		node := builder.qry.Nodes[id]
		if node.NodeType == planpb.Node_TABLE_SCAN && node.Stats != nil && !IsDefaultStats(node.Stats) {
			saved += node.Stats.Cost
		}
		for _, child := range node.Children {
			read(child)
		}
	}
	read(total.Children[0])
	rowCost := float64(scalarTotalSerialWindowRowCost)
	if !builder.isPrepareStatement && builder.runsOnOneCN() {
		rowCost = scalarTotalWindowRowCost
	}
	return rows*(rowCost+extraRowCost) < saved
}

// runsOnOneCN reports whether the cluster has no second CN to run a part of the
// query. It decides between plans only: a CN that joins later does not make the
// plan wrong.
func (builder *QueryBuilder) runsOnOneCN() bool {
	proc := builder.compCtx.GetProcess()
	if proc == nil {
		return false
	}
	rt := moruntime.ServiceRuntime(proc.GetService())
	if rt == nil {
		return false
	}
	value, ok := rt.GetGlobalVariables(moruntime.ClusterService)
	if !ok {
		return false
	}
	cluster, ok := value.(clusterservice.MOCluster)
	if !ok || cluster == nil {
		return false
	}
	cns := 0
	cluster.GetCNService(clusterservice.NewSelectAll(), func(metadata.CNService) bool {
		cns++
		return cns < 2
	})
	return cns == 1
}
