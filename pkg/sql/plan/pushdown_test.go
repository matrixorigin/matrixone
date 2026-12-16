// Copyright 2024 Matrix Origin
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
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/stretchr/testify/require"
)

func TestPushdownVolatileSourceSteps(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	producer := &plan.Node{NodeType: plan.Node_FILTER, Children: []int32{1}}
	builder := &QueryBuilder{qry: &plan.Query{
		Steps: []int32{2, 3},
		Nodes: []*plan.Node{
			{NodeType: plan.Node_JOIN, Children: []int32{1, 4}},
			{NodeType: plan.Node_RECURSIVE_SCAN, SourceStep: []int32{0}},
			{NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{1}},
			producer,
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},
		},
	}}
	require.False(t, builder.planSubtreeContainsVolatile(0, nil))
	producer.FilterList = []*plan.Expr{makeVolatileJoinFilter(t, ctx, nil)}
	require.True(t, builder.planSubtreeContainsVolatile(0, nil))
}

func TestVolatileWindowExpressions(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	volatile := makeVolatileJoinFilter(t, ctx, nil).GetF().Args[0]
	stable := makePlan2Float64ConstExprWithType(1)
	for _, tc := range []struct {
		name   string
		window *plan.WindowSpec
	}{
		{"argument", &plan.WindowSpec{WindowFunc: volatile}},
		{"partition", &plan.WindowSpec{WindowFunc: stable, PartitionBy: []*plan.Expr{volatile}}},
		{"order", &plan.WindowSpec{WindowFunc: stable, OrderBy: []*plan.OrderBySpec{{Expr: volatile}}}},
		{"frame start", &plan.WindowSpec{WindowFunc: stable, Frame: &plan.FrameClause{Start: &plan.FrameBound{Val: volatile}}}},
		{"frame end", &plan.WindowSpec{WindowFunc: stable, Frame: &plan.FrameClause{End: &plan.FrameBound{Val: volatile}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.True(t, ContainsVolatileFunction(&plan.Expr{Expr: &plan.Expr_W{W: tc.window}}))
		})
	}
	require.False(t, ContainsVolatileFunction(&plan.Expr{Expr: &plan.Expr_W{W: &plan.WindowSpec{WindowFunc: stable}}}))
}

func makeVolatileJoinFilter(t *testing.T, ctx *MockCompilerContext, tag *int32) *plan.Expr {
	t.Helper()
	randFn, err := function.GetFunctionByName(context.Background(), "rand", nil)
	require.NoError(t, err)
	value := &plan.Expr{
		Typ: Type{Id: int32(types.T_float64)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: randFn.GetEncodedOverloadID(), ObjName: "rand"},
		}},
	}
	if tag != nil {
		value, err = BindFuncExprImplByPlanExpr(ctx.GetContext(), "+", []*plan.Expr{
			{Typ: Type{Id: int32(types.T_float64)}, Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: *tag, ColPos: 0},
			}},
			value,
		})
		require.NoError(t, err)
	}
	filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "<", []*plan.Expr{
		value, makePlan2Float64ConstExprWithType(0.5),
	})
	require.NoError(t, err)
	return filter
}

func newVolatileJoinPushdownBuilder(ctx *MockCompilerContext, joinType plan.Node_JoinType) (*QueryBuilder, int32, int32) {
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	leftTag := builder.GenNewBindTag()
	rightTag := builder.GenNewBindTag()
	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{leftTag}, Stats: &plan.Stats{Outcnt: 1}},
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{rightTag}, Stats: &plan.Stats{Outcnt: 1}},
		{NodeType: plan.Node_JOIN, JoinType: joinType, Children: []int32{0, 1}},
	}
	return builder, leftTag, rightTag
}

func TestJoinDoesNotPushDownVolatileFilter(t *testing.T) {
	for _, side := range []string{"none", "left", "right"} {
		t.Run("inner/"+side, func(t *testing.T) {
			ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
			builder, leftTag, rightTag := newVolatileJoinPushdownBuilder(ctx, plan.Node_INNER)
			var tag *int32
			switch side {
			case "left":
				tag = &leftTag
			case "right":
				tag = &rightTag
			}
			filter := makeVolatileJoinFilter(t, ctx, tag)

			nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filter}, false)
			require.Equal(t, int32(2), nodeID)
			require.Equal(t, []*plan.Expr{filter}, cantPushdown)
			require.Empty(t, builder.qry.Nodes[0].FilterList)
			require.Empty(t, builder.qry.Nodes[1].FilterList)
		})
	}

	t.Run("inner on-list", func(t *testing.T) {
		ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
		builder, leftTag, _ := newVolatileJoinPushdownBuilder(ctx, plan.Node_INNER)
		filter := makeVolatileJoinFilter(t, ctx, &leftTag)
		builder.qry.Nodes[2].OnList = []*plan.Expr{filter}

		_, cantPushdown := builder.pushdownFilters(2, nil, false)
		require.Equal(t, []*plan.Expr{filter}, cantPushdown)
		require.Empty(t, builder.qry.Nodes[0].FilterList)
		require.Empty(t, builder.qry.Nodes[1].FilterList)
	})

	t.Run("left on-list", func(t *testing.T) {
		ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
		builder, _, rightTag := newVolatileJoinPushdownBuilder(ctx, plan.Node_LEFT)
		filter := makeVolatileJoinFilter(t, ctx, &rightTag)
		builder.qry.Nodes[2].OnList = []*plan.Expr{filter}

		_, cantPushdown := builder.pushdownFilters(2, nil, false)
		require.Empty(t, cantPushdown)
		require.Equal(t, []*plan.Expr{filter}, builder.qry.Nodes[2].OnList)
		require.Empty(t, builder.qry.Nodes[0].FilterList)
		require.Empty(t, builder.qry.Nodes[1].FilterList)
	})

	t.Run("function scan bypass", func(t *testing.T) {
		ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
		builder, leftTag, _ := newVolatileJoinPushdownBuilder(ctx, plan.Node_INNER)
		builder.qry.Nodes[1].NodeType = plan.Node_FUNCTION_SCAN
		filter := makeVolatileJoinFilter(t, ctx, &leftTag)

		_, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filter}, false)
		require.Equal(t, []*plan.Expr{filter}, cantPushdown)
		require.Empty(t, builder.qry.Nodes[0].FilterList)
		require.Empty(t, builder.qry.Nodes[1].FilterList)
	})
}

// TestPushdownFiltersLeafWithOffsetKeepsFilter is the #29065 regression: a filter blocked by the
// LIMIT/OFFSET guard at a LEAF node (a recursive-CTE consumer SINK_SCAN carries only Offset, #29332)
// must be RETURNED as cantPushdown, not overwritten to nil by the default leaf branch, so the caller
// re-attaches it as a FILTER instead of silently dropping it (which returned wrong recursive-CTE rows).
func TestPushdownFiltersLeafWithOffsetKeepsFilter(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	tag := builder.GenNewBindTag()
	// Append directly (not via appendNode) to skip ReCalcNodeStats, which a bare SINK_SCAN with no
	// source step cannot satisfy; the leaf pushdown branch only reads NodeType/Offset/Children.
	leafID := int32(len(builder.qry.Nodes))
	builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
		NodeType:    plan.Node_SINK_SCAN,
		NodeId:      leafID,
		BindingTags: []int32{tag},
		Offset:      makePlan2Int64ConstExprWithType(1),
	})
	filter := makeVolatileJoinFilter(t, ctx, &tag)

	_, cantPushdown := builder.pushdownFilters(leafID, []*plan.Expr{filter}, false)
	require.Equal(t, []*plan.Expr{filter}, cantPushdown,
		"a filter blocked over a leaf OFFSET node must be returned, not dropped (#29065)")
	require.Empty(t, builder.qry.Nodes[leafID].FilterList)
}

func TestJoinKeepsDiagnosticEquijoinKeys(t *testing.T) {
	for _, separate := range []bool{false, true} {
		for _, fromOn := range []bool{false, true} {
			for _, reversed := range []bool{false, true} {
				t.Run(fmt.Sprintf("separate=%t/on=%t/reversed=%t", separate, fromOn, reversed), func(t *testing.T) {
					ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
					builder, leftTag, rightTag := newVolatileJoinPushdownBuilder(ctx, plan.Node_INNER)
					for i, node := range builder.qry.Nodes {
						node.NodeId = int32(i)
					}
					column := func(tag int32) *plan.Expr {
						return &plan.Expr{Typ: Type{Id: int32(types.T_time)}, Expr: &plan.Expr_Col{
							Col: &plan.ColRef{RelPos: tag, ColPos: 0},
						}}
					}
					param := &plan.Expr{Typ: Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
					clock, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "time", []*plan.Expr{param})
					require.NoError(t, err)
					right, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "addtime", []*plan.Expr{column(rightTag), clock})
					require.NoError(t, err)
					args := []*plan.Expr{column(leftTag), right}
					if reversed {
						args[0], args[1] = args[1], args[0]
					}
					condition, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", args)
					require.NoError(t, err)
					require.True(t, ContainsStatementInvariantFilterDiagnostic(ctx.GetProcess(), condition))
					filters := []*plan.Expr{condition}
					if fromOn {
						builder.qry.Nodes[2].OnList = filters
						filters = nil
					}
					_, remaining := builder.pushdownFilters(2, filters, separate)
					if fromOn {
						require.Empty(t, remaining, "a diagnostic must not demote an eligible hash key")
						require.Equal(t, []*plan.Expr{condition}, builder.qry.Nodes[2].OnList)
						require.True(t, isEquiCond(condition, map[int32]bool{leftTag: true}, map[int32]bool{rightTag: true}))
						require.Equal(t, int32(2), builder.determineJoinOrder(2))
						_, remaining = builder.pushdownFilters(2, nil, true)
						require.Empty(t, remaining)
						require.Equal(t, []*plan.Expr{condition}, builder.qry.Nodes[2].OnList)
						// A parent may reorder its other inputs, but cannot flatten
						// away this diagnostic owner's two logical input domains.
						leaves, conditions := builder.gatherJoinLeavesAndConds(builder.qry.Nodes[2], nil, nil)
						require.Equal(t, []*plan.Node{builder.qry.Nodes[2]}, leaves)
						require.Empty(t, conditions)
					} else {
						require.Equal(t, []*plan.Expr{condition}, remaining, "WHERE retains its post-join diagnostic owner")
						require.Empty(t, builder.qry.Nodes[2].OnList)
					}
					require.Empty(t, builder.qry.Nodes[0].FilterList)
					require.Empty(t, builder.qry.Nodes[1].FilterList)
				})
			}
		}
	}
}

func TestPreparedJoinDiagnosticProofOnlyRelaxesCurrentExecution(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder, leftTag, _ := newVolatileJoinPushdownBuilder(ctx, plan.Node_INNER)
	param := &plan.Expr{Typ: Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
	clock, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "time", []*plan.Expr{param})
	require.NoError(t, err)
	column := &plan.Expr{Typ: Type{Id: int32(types.T_time)}, Expr: &plan.Expr_Col{
		Col: &plan.ColRef{RelPos: leftTag, ColPos: 0},
	}}
	condition, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{column, clock})
	require.NoError(t, err)
	builder.qry.Nodes[2].OnList = []*plan.Expr{condition}
	builder.qry.Steps = []int32{2}
	template := &plan.Plan{Plan: &plan.Plan_Query{Query: builder.qry}}
	require.True(t, PreparedPlanHasJoinParameterDiagnostic(template))
	require.True(t, builder.joinOwnsConstantDiagnostic(builder.qry.Nodes[2]))
	require.True(t, builder.filterPushdownBarrier(condition))

	proc := ctx.GetProcess()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	defer func() { proc.SetPrepareParams(nil); params.Free(proc.Mp()) }()
	require.NoError(t, vector.AppendBytes(params, []byte("00:00:01"), false, proc.Mp()))
	proc.SetPrepareParams(params)
	safe, err := ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.True(t, safe)
	rowCondition, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{column, column})
	require.NoError(t, err)
	guarded, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "case", []*plan.Expr{rowCondition, clock, column})
	require.NoError(t, err)
	require.True(t, ContainsGuardedJoinDiagnostic(proc, guarded))
	require.False(t, ContainsGuardedJoinDiagnosticWithProof(proc, guarded, safe))
	invalidLiteral, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "time", []*plan.Expr{
		makePlan2StringConstExprWithType("900:00:00"),
	})
	require.NoError(t, err)
	guardedLiteral, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "case", []*plan.Expr{rowCondition, invalidLiteral, column})
	require.NoError(t, err)
	require.True(t, ContainsGuardedJoinDiagnosticWithProof(proc, guardedLiteral, safe),
		"parameter proof cannot suppress an unrelated literal diagnostic")
	builder.preparedBindingProof = &safe
	require.False(t, builder.joinOwnsConstantDiagnostic(builder.qry.Nodes[2]))
	require.False(t, builder.filterPushdownBarrier(condition))
	builder.preparedBindingProof = nil
	require.True(t, builder.joinOwnsConstantDiagnostic(builder.qry.Nodes[2]))

	require.NoError(t, vector.SetStringAt(params, 0, "900:00:00", proc.Mp()))
	safe, err = ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.False(t, safe)
	require.True(t, builder.joinOwnsConstantDiagnostic(builder.qry.Nodes[2]))

	// The proof covers other parameter diagnostics in the same statement too:
	// the execution-scoped optimizer flag must not move an unprobed WHERE error.
	whereParam := &plan.Expr{Typ: Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 1}}}
	whereClock, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "time", []*plan.Expr{whereParam})
	require.NoError(t, err)
	builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
		NodeType: plan.Node_FILTER, Children: []int32{2}, FilterList: []*plan.Expr{whereClock},
	})
	builder.qry.Steps = []int32{3}
	require.NoError(t, vector.SetStringAt(params, 0, "00:00:01", proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("900:00:00"), false, proc.Mp()))
	safe, err = ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.False(t, safe)
	builder.qry.Steps = []int32{2}
	safe, err = ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.False(t, safe, "auxiliary nodes must also be covered before relaxing the whole replan")
	builder.qry.Nodes = builder.qry.Nodes[:3]

	// A projection retains its own execution owner when the JOIN is replanned.
	// Its invalid TIME value must still warn at execution, but cannot block a
	// selective JOIN whose ON and filter inputs are diagnostic-free.
	builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{2}, ProjectList: []*plan.Expr{whereClock},
	})
	builder.qry.Steps = []int32{3}
	safe, err = ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.True(t, safe)
	require.NoError(t, vector.SetStringAt(params, 0, "900:00:00", proc.Mp()))
	safe, err = ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.False(t, safe, "the JOIN's own invalid input still blocks the replan")
	require.NoError(t, vector.SetStringAt(params, 0, "00:00:01", proc.Mp()))
	builder.qry.Nodes = builder.qry.Nodes[:3]
	builder.qry.Steps = []int32{2}
	builder.qry.Nodes[0].BlockFilterList = []*plan.Expr{whereClock}
	safe, err = ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.False(t, safe, "block filters are part of the predicate proof")
	builder.qry.Nodes[0].BlockFilterList = nil
	builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
		NodeType:        plan.Node_INDEX_SEARCH_SCAN,
		IndexSearchScan: &plan.IndexSearchScan{PreFilters: []*plan.Expr{whereClock}},
	})
	safe, err = ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.False(t, safe, "index prefilters remain predicate owners after pushdown")
	builder.qry.Nodes = builder.qry.Nodes[:3]

	// Runtime binding may replace TIME(?) by TIME(literal). The proof must
	// inspect that final expression even though it no longer contains a marker.
	for _, tc := range []struct {
		value string
		free  bool
	}{
		{value: "00:00:01", free: true},
		{value: "900:00:00", free: false},
	} {
		boundClock, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), "time", []*plan.Expr{
			makePlan2StringConstExprWithType(tc.value),
		})
		require.NoError(t, bindErr)
		boundCondition, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{column, boundClock})
		require.NoError(t, bindErr)
		builder.qry.Nodes[2].OnList = []*plan.Expr{boundCondition}
		require.False(t, PreparedPlanHasJoinParameterDiagnostic(template))
		free, probeErr := ProbePreparedJoinParameterDiagnostics(proc, template)
		require.NoError(t, probeErr)
		require.Equal(t, tc.free, free, tc.value)
	}
	goodClock, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "time", []*plan.Expr{
		makePlan2StringConstExprWithType("00:00:01"),
	})
	require.NoError(t, err)
	badClock, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "time", []*plan.Expr{
		makePlan2StringConstExprWithType("900:00:00"),
	})
	require.NoError(t, err)
	for _, tc := range []struct {
		active bool
		free   bool
	}{
		{active: false, free: true},
		{active: true, free: false},
	} {
		// The maximal constant CASE must decide which TIME arm runs. Probing
		// TIME descendants independently would reject the inactive bad arm.
		selected, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), "case", []*plan.Expr{
			makePlan2BoolConstExprWithType(tc.active), badClock, goodClock,
		})
		require.NoError(t, bindErr)
		builder.qry.Nodes[2].OnList = []*plan.Expr{selected}
		free, probeErr := ProbePreparedJoinParameterDiagnostics(proc, template)
		require.NoError(t, probeErr)
		require.Equal(t, tc.free, free)
	}
	for _, tc := range []struct {
		clock *plan.Expr
		free  bool
	}{
		{clock: goodClock, free: true},
		{clock: badClock, free: false},
	} {
		// Aggregate and window functions have no scalar executor. Inspect
		// their diagnostic operand without attempting to execute the wrapper.
		aggregate, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), "max", []*plan.Expr{tc.clock})
		require.NoError(t, bindErr)
		builder.qry.Nodes[2].OnList = []*plan.Expr{aggregate}
		free, probeErr := ProbePreparedJoinParameterDiagnostics(proc, template)
		require.NoError(t, probeErr)
		require.Equal(t, tc.free, free)
	}
}

func TestPreparedScanFilterDiagnosticTriggersExecutionProof(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	param := &plan.Expr{Typ: Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
	target := &plan.Expr{Typ: Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_T{T: &plan.TargetType{}}}
	cast, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "cast", []*plan.Expr{param, target})
	require.NoError(t, err)
	column := &plan.Expr{Typ: Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}}}
	filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{column, cast})
	require.NoError(t, err)
	template := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_FILTER, FilterList: []*plan.Expr{filter}},
	}}}}
	require.True(t, PreparedPlanHasJoinParameterDiagnostic(template))

	proc := ctx.GetProcess()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("7"), false, proc.Mp()))
	proc.SetPrepareParams(params)
	t.Cleanup(func() { proc.SetPrepareParams(nil); params.Free(proc.Mp()) })
	safe, err := ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.True(t, safe)
	require.NoError(t, vector.SetStringAt(params, 0, "invalid", proc.Mp()))
	safe, err = ProbePreparedJoinParameterDiagnostics(proc, template)
	require.NoError(t, err)
	require.False(t, safe)
}

func TestPushdownLimitToTableScanComposesExistingPagination(t *testing.T) {
	dynamic := func(pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: pos}}}
	}
	tests := []struct {
		name                        string
		innerLimit, innerOffset     *plan.Expr
		outerLimit, outerOffset     *plan.Expr
		wantLimit, wantOffset       uint64
		wantLimitSet, wantOffsetSet bool
		wantPushed                  bool
	}{
		{
			name:          "outer wider than inner",
			innerLimit:    makePlan2Uint64ConstExprWithType(1),
			innerOffset:   makePlan2Uint64ConstExprWithType(2),
			outerLimit:    makePlan2Uint64ConstExprWithType(10),
			wantLimit:     1,
			wantOffset:    2,
			wantLimitSet:  true,
			wantOffsetSet: true,
			wantPushed:    true,
		},
		{
			name:          "outer narrower than inner",
			innerLimit:    makePlan2Uint64ConstExprWithType(10),
			innerOffset:   makePlan2Uint64ConstExprWithType(2),
			outerLimit:    makePlan2Uint64ConstExprWithType(3),
			wantLimit:     3,
			wantOffset:    2,
			wantLimitSet:  true,
			wantOffsetSet: true,
			wantPushed:    true,
		},
		{
			name:          "both offsets",
			innerLimit:    makePlan2Uint64ConstExprWithType(10),
			innerOffset:   makePlan2Uint64ConstExprWithType(2),
			outerLimit:    makePlan2Uint64ConstExprWithType(3),
			outerOffset:   makePlan2Uint64ConstExprWithType(4),
			wantLimit:     3,
			wantOffset:    6,
			wantLimitSet:  true,
			wantOffsetSet: true,
			wantPushed:    true,
		},
		{
			name:        "outer offset exhausts inner window stays layered",
			innerLimit:  makePlan2Uint64ConstExprWithType(3),
			innerOffset: makePlan2Uint64ConstExprWithType(2),
			outerLimit:  makePlan2Uint64ConstExprWithType(10),
			outerOffset: makePlan2Uint64ConstExprWithType(4),
			wantPushed:  false,
		},
		{
			name:          "outer offset without limit",
			innerLimit:    makePlan2Uint64ConstExprWithType(10),
			innerOffset:   makePlan2Uint64ConstExprWithType(2),
			outerOffset:   makePlan2Uint64ConstExprWithType(4),
			wantLimit:     6,
			wantOffset:    6,
			wantLimitSet:  true,
			wantOffsetSet: true,
			wantPushed:    true,
		},
		{
			name:          "offsets over unbounded inner window",
			innerOffset:   makePlan2Uint64ConstExprWithType(2),
			outerLimit:    makePlan2Uint64ConstExprWithType(3),
			outerOffset:   makePlan2Uint64ConstExprWithType(4),
			wantLimit:     3,
			wantOffset:    6,
			wantLimitSet:  true,
			wantOffsetSet: true,
			wantPushed:    true,
		},
		{
			name:        "dynamic existing pagination stays layered",
			innerLimit:  dynamic(0),
			innerOffset: makePlan2Uint64ConstExprWithType(2),
			outerLimit:  makePlan2Uint64ConstExprWithType(3),
			wantPushed:  false,
		},
		{
			name:          "dynamic outer limit follows literal inner offset",
			innerOffset:   makePlan2Uint64ConstExprWithType(2),
			outerLimit:    dynamic(0),
			wantOffset:    2,
			wantOffsetSet: true,
			wantPushed:    true,
		},
		{
			name:        "dynamic outer limit follows dynamic inner offset",
			innerOffset: dynamic(0),
			outerLimit:  dynamic(1),
			wantPushed:  true,
		},
		{
			name:        "literal offset overflow stays layered",
			innerOffset: makePlan2Uint64ConstExprWithType(math.MaxUint64),
			outerLimit:  makePlan2Uint64ConstExprWithType(3),
			outerOffset: makePlan2Uint64ConstExprWithType(1),
			wantPushed:  false,
		},
		{
			name:        "dynamic pagination moves into empty scan window",
			outerLimit:  dynamic(0),
			outerOffset: dynamic(1),
			wantPushed:  true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, true)
			scan := &plan.Node{
				NodeType: plan.Node_TABLE_SCAN,
				Limit:    test.innerLimit,
				Offset:   test.innerOffset,
			}
			project := &plan.Node{
				NodeType: plan.Node_PROJECT,
				Children: []int32{0},
				Limit:    test.outerLimit,
				Offset:   test.outerOffset,
			}
			builder.qry.Nodes = []*plan.Node{scan, project}

			builder.pushdownLimitToTableScan(1)
			if !test.wantPushed {
				require.Same(t, test.innerLimit, scan.Limit)
				require.Same(t, test.innerOffset, scan.Offset)
				require.Same(t, test.outerLimit, project.Limit)
				require.Same(t, test.outerOffset, project.Offset)
				builder.pushdownLimitToTableScan(1)
				require.Same(t, test.innerLimit, scan.Limit)
				require.Same(t, test.innerOffset, scan.Offset)
				require.Same(t, test.outerLimit, project.Limit)
				require.Same(t, test.outerOffset, project.Offset)
				return
			}

			require.Nil(t, project.Limit)
			require.Nil(t, project.Offset)
			if test.wantLimitSet {
				require.Equal(t, test.wantLimit, scan.Limit.GetLit().GetU64Val())
			} else {
				require.NotNil(t, scan.Limit)
			}
			if test.wantOffsetSet {
				require.Equal(t, test.wantOffset, scan.Offset.GetLit().GetU64Val())
			} else {
				require.NotNil(t, scan.Offset)
			}

			// The optimizer intentionally invokes this pass twice. A second pass
			// must be a semantic no-op after pagination ownership was transferred.
			limit, offset := scan.Limit, scan.Offset
			builder.pushdownLimitToTableScan(1)
			require.Same(t, limit, scan.Limit)
			require.Same(t, offset, scan.Offset)
		})
	}
}

func TestPushdownLimitToTableScanPreservesVolatileProjection(t *testing.T) {
	for _, test := range []struct {
		name       string
		sql        string
		wantPushed bool
	}{
		{
			name: "nested volatile projection",
			sql:  "select rand() + 1 from constraint_test.emp limit 1",
		},
		{
			name:       "nonvolatile projection control",
			sql:        "select empno + 1 from constraint_test.emp limit 1",
			wantPushed: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			query := logical.GetQuery()
			scan := firstReachableNode(query, plan.Node_TABLE_SCAN)
			project := firstReachableNode(query, plan.Node_PROJECT)
			require.NotNil(t, scan)
			require.NotNil(t, project)
			if test.wantPushed {
				require.Equal(t, uint64(1), scan.Limit.GetLit().GetU64Val())
				require.Nil(t, project.Limit)
				return
			}
			require.Nil(t, scan.Limit, "the scan must not truncate rows before a volatile projection")
			require.Equal(t, uint64(1), project.Limit.GetLit().GetU64Val())
		})
	}
}

func TestNestedLimitPushdownPreservesInnerWindow(t *testing.T) {
	tests := []struct {
		name                            string
		sql                             string
		wantLimit, wantOffset           uint64
		wantOuterLimit, wantOuterOffset uint64
		wantLayered                     bool
	}{
		{
			name:       "outer wider",
			sql:        "select * from (select empno from constraint_test.emp limit 1 offset 2) d limit 10",
			wantLimit:  1,
			wantOffset: 2,
		},
		{
			name:       "both offsets",
			sql:        "select * from (select empno from constraint_test.emp limit 10 offset 2) d limit 3 offset 4",
			wantLimit:  3,
			wantOffset: 6,
		},
		{
			name:            "exhausted inner window stays layered",
			sql:             "select * from (select empno from constraint_test.emp limit 3 offset 2) d limit 10 offset 4",
			wantLimit:       3,
			wantOffset:      2,
			wantOuterLimit:  10,
			wantOuterOffset: 4,
			wantLayered:     true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			scan := firstReachableNode(logical.GetQuery(), plan.Node_TABLE_SCAN)
			require.NotNil(t, scan)
			require.Equal(t, test.wantLimit, scan.Limit.GetLit().GetU64Val())
			require.Equal(t, test.wantOffset, scan.Offset.GetLit().GetU64Val())
			if test.wantLayered {
				project := firstReachableNode(logical.GetQuery(), plan.Node_PROJECT)
				require.NotNil(t, project)
				require.NotNil(t, project.Limit)
				require.NotNil(t, project.Offset)
				require.Equal(t, test.wantOuterLimit, project.Limit.GetLit().GetU64Val())
				require.Equal(t, test.wantOuterOffset, project.Offset.GetLit().GetU64Val())
			}
		})
	}
}

func TestDerivedSortPagination(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		wantLimit  uint64
		wantOffset uint64
	}{
		{
			name:      "direct control",
			sql:       "select empno from constraint_test.emp order by empno desc limit 3",
			wantLimit: 3,
		},
		{
			name:      "derived sort",
			sql:       "select * from (select empno from constraint_test.emp order by empno desc) d limit 3",
			wantLimit: 3,
		},
		{
			name:       "compose sorted windows",
			sql:        "select * from (select empno from constraint_test.emp order by empno desc limit 5 offset 2) d limit 10 offset 1",
			wantLimit:  4,
			wantOffset: 3,
		},
		{
			name:       "transparent nested aliases",
			sql:        "select id from (select empno as id from (select empno from constraint_test.emp order by empno desc) a) b limit 3 offset 2",
			wantLimit:  3,
			wantOffset: 2,
		},
		{
			name:      "distinct remains below sort",
			sql:       "select * from (select distinct deptno from constraint_test.emp order by deptno desc) d limit 3",
			wantLimit: 3,
		},
		{
			name:      "aggregate remains below sort",
			sql:       "select * from (select deptno, count(*) from constraint_test.emp group by deptno order by deptno desc) d limit 3",
			wantLimit: 3,
		},
		{
			name:      "window remains below sort",
			sql:       "select * from (select empno, sum(empno) over () from constraint_test.emp order by empno desc) d limit 3",
			wantLimit: 3,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			query := logical.GetQuery()
			sort := firstReachableNode(query, plan.Node_SORT)
			require.NotNil(t, sort)
			require.NotNil(t, sort.Limit, "the sort must own the bounded candidate window")
			require.Equal(t, test.wantLimit, sort.Limit.GetLit().GetU64Val())
			if test.wantOffset == 0 {
				require.Nil(t, sort.Offset)
			} else {
				require.NotNil(t, sort.Offset)
				require.Equal(t, test.wantOffset, sort.Offset.GetLit().GetU64Val())
			}
			require.Len(t, sort.OrderBy, 1)
			require.NotZero(t, sort.OrderBy[0].Flag&plan.OrderBySpec_DESC)
			scan := firstReachableNode(query, plan.Node_TABLE_SCAN)
			require.NotNil(t, scan)
			require.Nil(t, scan.Limit, "pagination cannot move below ordering")
			require.Nil(t, scan.Offset)
			project := firstReachableNode(query, plan.Node_PROJECT)
			require.NotNil(t, project)
			require.Nil(t, project.Limit)
			require.Nil(t, project.Offset)
		})
	}
}

func TestPushdownLimitToSortGuards(t *testing.T) {
	col := GetColExpr(Type{Id: int32(types.T_int32)}, 1, 0)
	tests := []struct {
		name   string
		change func(*QueryBuilder, *plan.Node, *plan.Node)
		pushed bool
	}{
		{name: "column forwarding", pushed: true},
		{name: "sort column forwarding", pushed: true, change: func(_ *QueryBuilder, _, sort *plan.Node) {
			sort.ProjectList = []*plan.Expr{col}
		}},
		{name: "grouping set expansion", change: func(_ *QueryBuilder, project, _ *plan.Node) {
			project.ExtraOptions = groupingSetExpandOptionPrefix + "2"
		}},
		{name: "outer expression", change: func(_ *QueryBuilder, project, _ *plan.Node) {
			project.ProjectList = []*plan.Expr{makePlan2Int64ConstExprWithType(1)}
		}},
		{name: "sort expression", change: func(_ *QueryBuilder, _, sort *plan.Node) {
			sort.ProjectList = []*plan.Expr{makePlan2Int64ConstExprWithType(1)}
		}},
		{name: "outer filter", change: func(_ *QueryBuilder, project, _ *plan.Node) {
			project.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(false)}
		}},
		{name: "sort filter", change: func(_ *QueryBuilder, _, sort *plan.Node) {
			sort.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(false)}
		}},
		{name: "outer ordering", change: func(_ *QueryBuilder, project, sort *plan.Node) {
			project.OrderBy = sort.OrderBy
		}},
		{name: "outer ranking", change: func(_ *QueryBuilder, project, _ *plan.Node) {
			project.RankOption = &plan.RankOption{Mode: "force"}
		}},
		{name: "inner ranking", change: func(_ *QueryBuilder, _, sort *plan.Node) {
			sort.RankOption = &plan.RankOption{Mode: "force"}
		}},
		{name: "disabled hint", change: func(builder *QueryBuilder, _, _ *plan.Node) {
			builder.optimizerHints = &OptimizerHints{pushDownLimitToScan: 1}
		}},
		{name: "dynamic outer window", pushed: true, change: func(_ *QueryBuilder, project, _ *plan.Node) {
			project.Limit = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
			project.Offset = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 1}}}
		}},
		{name: "dynamic composition stays layered", change: func(_ *QueryBuilder, _, sort *plan.Node) {
			sort.Limit = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
		}},
		{name: "offset only", pushed: true, change: func(_ *QueryBuilder, project, _ *plan.Node) {
			project.Limit = nil
			project.Offset = makePlan2Uint64ConstExprWithType(2)
		}},
		{name: "zero limit keeps whole-query short circuit", change: func(_ *QueryBuilder, project, _ *plan.Node) {
			project.Limit = makePlan2Uint64ConstExprWithType(0)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, true)
			scan := &plan.Node{NodeType: plan.Node_TABLE_SCAN}
			sort := &plan.Node{NodeType: plan.Node_SORT, Children: []int32{0},
				OrderBy: []*plan.OrderBySpec{{Expr: col, Flag: plan.OrderBySpec_DESC}}}
			project := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{1},
				ProjectList: []*plan.Expr{col}, Limit: makePlan2Uint64ConstExprWithType(3)}
			builder.qry.Nodes = []*plan.Node{scan, sort, project}
			if test.change != nil {
				test.change(builder, project, sort)
			}
			innerLimit, innerOffset := sort.Limit, sort.Offset
			outerLimit, outerOffset := project.Limit, project.Offset
			for range 2 {
				builder.pushdownLimitToTableScan(2)
				if test.pushed {
					require.Equal(t, outerLimit, sort.Limit)
					require.Equal(t, outerOffset, sort.Offset)
					require.Nil(t, project.Limit)
					require.Nil(t, project.Offset)
				} else {
					require.Equal(t, innerLimit, sort.Limit)
					require.Equal(t, innerOffset, sort.Offset)
					require.Equal(t, outerLimit, project.Limit)
					require.Equal(t, outerOffset, project.Offset)
				}
				require.Nil(t, scan.Limit)
				require.Nil(t, scan.Offset)
			}
		})
	}
}

func TestDerivedSortPaginationKeepsBoundaries(t *testing.T) {
	for _, test := range []struct {
		name string
		sql  string
	}{
		{"zero outer limit", "select * from (select empno from constraint_test.emp order by empno desc limit 10) d limit 0"},
		{"filter above inner page", "select * from (select empno from constraint_test.emp order by empno desc limit 10) d where empno < 5 limit 3"},
		{"exhausted inner page", "select * from (select empno from constraint_test.emp order by empno desc limit 10) d limit 3 offset 10"},
		{"outer grouping", "select deptno, count(*) from (select deptno from constraint_test.emp order by deptno desc limit 10) d group by deptno limit 3"},
		{"outer distinct", "select distinct deptno from (select deptno from constraint_test.emp order by deptno desc limit 10) d limit 3"},
		{"outer window", "select empno, sum(empno) over () from (select empno from constraint_test.emp order by empno desc limit 10) d limit 3"},
		{"different outer order", "select * from (select empno from constraint_test.emp order by empno desc limit 10) d order by empno limit 3"},
		{"found rows", "select sql_calc_found_rows * from (select empno from constraint_test.emp order by empno desc limit 10) d limit 3"},
		{"computed ordering", "select * from (select empno from constraint_test.emp order by abs(empno) desc limit 10) d limit 3"},
		{"materialized ordering expression", "select id, r from (select empno id, abs(empno) k, rand() r from constraint_test.emp order by k desc limit 10) d limit 3"},
	} {
		t.Run(test.name, func(t *testing.T) {
			logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			query := logical.GetQuery()
			var innerSort *plan.Node
			var visit func(int32)
			visit = func(id int32) {
				node := query.Nodes[id]
				if node.NodeType == plan.Node_SORT && len(node.OrderBy) == 1 && node.OrderBy[0].Flag&plan.OrderBySpec_DESC != 0 {
					innerSort = node
				}
				for _, child := range node.Children {
					visit(child)
				}
			}
			for _, root := range query.Steps {
				visit(root)
			}
			require.NotNil(t, innerSort)
			require.NotNil(t, innerSort.Limit)
			require.Equal(t, uint64(10), innerSort.Limit.GetLit().GetU64Val())
			require.Nil(t, innerSort.Offset)
		})
	}
}

func TestDerivedSortPreparedPagination(t *testing.T) {
	logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"prepare derived_page from 'select * from (select empno from constraint_test.emp order by empno desc) d limit ? offset ?'")
	require.NoError(t, err)
	query := logical.GetDcl().GetPrepare().GetPlan().GetQuery()
	sort := firstReachableNode(query, plan.Node_SORT)
	require.NotNil(t, sort)
	for i, expr := range []*plan.Expr{sort.Limit, sort.Offset} {
		require.NotNil(t, expr)
		require.NotNil(t, expr.GetF())
		require.Equal(t, "cast", expr.GetF().Func.ObjName)
		require.NotNil(t, expr.GetF().Args[0].GetP())
		require.Equal(t, int32(i), expr.GetF().Args[0].GetP().Pos)
	}
}

func TestSetPhysicalEqualityFilterBoundary(t *testing.T) {
	for _, kind := range []plan.Node_NodeType{
		plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_MINUS,
		plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
	} {
		for _, keyed := range []bool{false, true} {
			name := kind.String() + "/exact"
			if keyed {
				name = kind.String() + "/normalized"
			}
			t.Run(name, func(t *testing.T) {
				ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
				builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
				typ := Type{Id: int32(types.T_varchar), Width: 8}
				left, right, output := GetColExpr(typ, 1, 0), GetColExpr(typ, 2, 0), GetColExpr(typ, 3, 0)
				predicate := func(col *plan.Expr) *plan.Expr {
					hex, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "hex", []*plan.Expr{DeepCopyExpr(col)})
					require.NoError(t, err)
					expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{hex, makePlan2StringConstExprWithType("6120")})
					require.NoError(t, err)
					return expr
				}
				local := predicate(left)
				set := &plan.Node{NodeType: kind, Children: []int32{2, 1}, ProjectList: []*plan.Expr{output}, BindingTags: []int32{3}}
				if keyed {
					set.PhysicalEqualityKeyList = []*plan.Expr{DeepCopyExpr(output)}
				}
				builder.qry.Nodes = []*plan.Node{
					{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}, ProjectList: []*plan.Expr{left}, Stats: &plan.Stats{Outcnt: 1}},
					{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}, ProjectList: []*plan.Expr{right}, Stats: &plan.Stats{Outcnt: 1}},
					{NodeType: plan.Node_FILTER, Children: []int32{0}, ProjectList: []*plan.Expr{left}, FilterList: []*plan.Expr{local}},
					set,
				}
				filter := predicate(output)
				original := DeepCopyExpr(filter)
				_, residual := builder.pushdownFilters(3, []*plan.Expr{filter}, false)
				if keyed && kind != plan.Node_UNION_ALL {
					require.Equal(t, []*plan.Expr{original}, residual)
					require.Same(t, filter, residual[0])
					require.Len(t, builder.qry.Nodes[0].FilterList, 1, "branch-local filter must still optimize")
					require.Empty(t, builder.qry.Nodes[1].FilterList)
					set.Limit = makePlan2Uint64ConstExprWithType(100)
					_, residual = builder.pushdownFilters(3, []*plan.Expr{filter}, false)
					require.Equal(t, []*plan.Expr{original}, residual, "LIMIT residual must not be lost or duplicated")
				} else {
					require.Empty(t, residual)
					require.NotEmpty(t, builder.qry.Nodes[0].FilterList)
					require.Len(t, builder.qry.Nodes[1].FilterList, 1, "exact-key and UNION ALL pushdown must remain enabled")
				}
			})
		}
	}
}

func TestTablesDatabaseFilterBoundary(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		t.Helper()
		f, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), name, args)
		require.NoError(t, err)
		return f
	}
	db := bind("database")
	col := GetColExpr(db.Typ, 3, 0)
	left := &plan.Node{ProjectList: []*plan.Expr{GetColExpr(db.Typ, 1, 0)}}
	right := &plan.Node{ProjectList: []*plan.Expr{GetColExpr(db.Typ, 2, 0)}}
	set := &plan.Node{NodeType: plan.Node_UNION_ALL, Children: []int32{0, 1}, BindingTags: []int32{3}, ViewPath: []*plan.ViewStep{{DatabaseName: INFORMATION_SCHEMA, ViewName: "TABLES"}}}
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	builder.qry.Nodes = []*plan.Node{left, right, set}
	canPush := builder.canPushTablesDatabaseFilter
	filter := bind("=", col, db)
	require.True(t, canPush(set, filter))
	require.True(t, canPush(set, bind("=", db, col)))
	require.False(t, canPush(set, bind("=", GetColExpr(db.Typ, 4, 0), db)))
	require.False(t, canPush(set, bind("=", col, bind("user"))))
	builder.qry.Nodes[1] = &plan.Node{ProjectList: []*plan.Expr{db}}
	require.False(t, canPush(set, filter))
	builder.qry.Nodes[1] = right
	set.NodeType = plan.Node_UNION
	require.False(t, canPush(set, filter))
	set.NodeType = plan.Node_UNION_ALL
	projection := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{2}, BindingTags: []int32{4}, ProjectList: []*plan.Expr{col}}
	builder.qry.Nodes = append(builder.qry.Nodes, projection)
	builder.tag2NodeID[4] = 3
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER}
	projected := bind("=", GetColExpr(db.Typ, 4, 0), db)
	require.True(t, canPush(join, projected))
	require.False(t, canPush(join, bind("=", GetColExpr(db.Typ, 5, 0), db)))
	join.JoinType = plan.Node_LEFT
	require.False(t, canPush(join, projected))
	join.JoinType = plan.Node_INNER
	projection.Limit = makePlan2Uint64ConstExprWithType(1)
	require.False(t, canPush(join, projected))
	projection.Limit = nil
	projection.ProjectList[0] = db
	require.False(t, canPush(join, projected))
	projection.ProjectList[0] = col
	set.ViewPath = append(set.ViewPath, &plan.ViewStep{DatabaseName: "app", ViewName: "tables"})
	require.False(t, canPush(set, filter))
	require.False(t, canPush(join, projected))
}

func TestVolatileFilterStopsAtPlanBoundary(t *testing.T) {
	for _, test := range []struct {
		name       string
		node       *plan.Node
		storedHere bool
	}{
		{name: "aggregate", node: &plan.Node{NodeType: plan.Node_AGG, BindingTags: []int32{1, 2}, Children: []int32{0}}, storedHere: true},
		{name: "sample", node: &plan.Node{NodeType: plan.Node_SAMPLE, BindingTags: []int32{1, 2}, Children: []int32{0}}, storedHere: true},
		{name: "window", node: &plan.Node{NodeType: plan.Node_WINDOW, BindingTags: []int32{1}, Children: []int32{0}}, storedHere: true},
		{name: "time window", node: &plan.Node{NodeType: plan.Node_TIME_WINDOW, BindingTags: []int32{1}, Children: []int32{0}}, storedHere: true},
		{name: "set operation", node: &plan.Node{NodeType: plan.Node_UNION_ALL, Children: []int32{0, 1}}},
		{name: "apply", node: &plan.Node{NodeType: plan.Node_APPLY, Children: []int32{0}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
			builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
			builder.qry.Nodes = []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}, Stats: &plan.Stats{Outcnt: 1}},
				{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}, Stats: &plan.Stats{Outcnt: 1}},
			}
			rootID := int32(len(builder.qry.Nodes))
			if test.node.NodeType == plan.Node_TABLE_SCAN {
				rootID = 0
				builder.qry.Nodes[0] = DeepCopyNode(test.node)
			} else {
				builder.qry.Nodes = append(builder.qry.Nodes, DeepCopyNode(test.node))
			}
			filter := makeVolatileJoinFilter(t, ctx, nil)

			nodeID, cantPushdown := builder.pushdownFilters(rootID, []*plan.Expr{filter}, false)
			require.Equal(t, rootID, nodeID)
			if test.storedHere {
				require.Empty(t, cantPushdown)
				require.Equal(t, []*plan.Expr{filter}, builder.qry.Nodes[rootID].FilterList)
			} else {
				require.Equal(t, []*plan.Expr{filter}, cantPushdown)
			}
			require.Empty(t, builder.qry.Nodes[0].FilterList)
			require.Empty(t, builder.qry.Nodes[1].FilterList)
		})
	}
}

func TestProjectDoesNotPushDownFilterRewrittenWithVolatileExpression(t *testing.T) {
	t.Run("volatile projection", func(t *testing.T) {
		ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
		builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
		childTag := builder.GenNewBindTag()
		projectTag := builder.GenNewBindTag()
		projectExpr := makeVolatileJoinFilter(t, ctx, nil)
		filter := &plan.Expr{
			Typ:  Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: projectTag, ColPos: 0}},
		}
		builder.qry.Nodes = []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{childTag}, Stats: &plan.Stats{Outcnt: 1}},
			{
				NodeType:    plan.Node_PROJECT,
				BindingTags: []int32{projectTag},
				Children:    []int32{0},
				ProjectList: []*plan.Expr{projectExpr},
			},
		}

		rewritten := replaceColRefs(DeepCopyExpr(filter), projectTag, builder.qry.Nodes[1].ProjectList)
		require.False(t, ContainsVolatileFunction(filter))
		require.True(t, ContainsVolatileFunction(rewritten))

		nodeID, cantPushdown := builder.pushdownFilters(1, []*plan.Expr{filter}, false)
		require.Equal(t, int32(1), nodeID)
		require.Equal(t, []*plan.Expr{filter}, cantPushdown)
		require.Empty(t, builder.qry.Nodes[0].FilterList)
	})

	t.Run("deterministic projection", func(t *testing.T) {
		ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
		builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
		childTag := builder.GenNewBindTag()
		projectTag := builder.GenNewBindTag()
		projectExpr := &plan.Expr{
			Typ:  Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: childTag, ColPos: 0}},
		}
		filter := &plan.Expr{
			Typ:  Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: projectTag, ColPos: 0}},
		}
		builder.qry.Nodes = []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{childTag}, Stats: &plan.Stats{Outcnt: 1}},
			{
				NodeType:    plan.Node_PROJECT,
				BindingTags: []int32{projectTag},
				Children:    []int32{0},
				ProjectList: []*plan.Expr{projectExpr},
			},
		}

		nodeID, cantPushdown := builder.pushdownFilters(1, []*plan.Expr{filter}, false)
		require.Equal(t, int32(1), nodeID)
		require.Empty(t, cantPushdown)
		require.Len(t, builder.qry.Nodes[0].FilterList, 1)
		require.Equal(t, childTag, builder.qry.Nodes[0].FilterList[0].GetCol().RelPos)
	})
}

func TestAssertIsFilterPushdownBoundary(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_UPDATE, ctx, false, false)
	tag := builder.GenNewBindTag()
	boolType := Type{Id: int32(types.T_bool)}
	assertExpr := &plan.Expr{
		Typ:  boolType,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: 0}},
	}
	parentFilter := DeepCopyExpr(assertExpr)
	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{tag},
			ProjectList: []*plan.Expr{DeepCopyExpr(assertExpr)},
		},
		{
			NodeType:   plan.Node_ASSERT,
			Children:   []int32{0},
			FilterList: []*plan.Expr{assertExpr},
			Limit:      MakePlan2Uint64ConstExprWithType(1),
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(1, []*plan.Expr{parentFilter}, false)
	require.Equal(t, int32(1), nodeID)
	require.Equal(t, []*plan.Expr{parentFilter}, cantPushdown)
	require.Equal(t, []*plan.Expr{assertExpr}, builder.qry.Nodes[1].FilterList)
	require.Empty(t, builder.qry.Nodes[0].FilterList)
}

func TestBarrierFilterIsFilterPushdownBoundary(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_UPDATE, ctx, false, false)
	tag := builder.GenNewBindTag()
	boolType := Type{Id: int32(types.T_bool)}
	barrierExpr := &plan.Expr{
		Typ:  boolType,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: 0}},
	}
	parentFilter := DeepCopyExpr(barrierExpr)
	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{tag},
			ProjectList: []*plan.Expr{DeepCopyExpr(barrierExpr)},
		},
		{
			NodeType:        plan.Node_FILTER,
			Children:        []int32{0},
			FilterList:      []*plan.Expr{barrierExpr},
			FilterIsBarrier: true,
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(1, []*plan.Expr{parentFilter}, false)
	require.Equal(t, int32(1), nodeID)
	require.Equal(t, []*plan.Expr{parentFilter}, cantPushdown)
	require.Equal(t, []*plan.Expr{barrierExpr}, builder.qry.Nodes[1].FilterList)
	require.Empty(t, builder.qry.Nodes[0].FilterList)

	builder.qry.Nodes[1].FilterIsBarrier = false
	_, cantPushdown = builder.pushdownFilters(1, []*plan.Expr{parentFilter}, false)
	require.Empty(t, cantPushdown)
	require.Contains(t, builder.qry.Nodes[0].FilterList, parentFilter)
}

func TestDedupUpdateIsFilterPushdownBoundary(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_UPDATE, ctx, false, false)
	leftTag := builder.GenNewBindTag()
	rightTag := builder.GenNewBindTag()
	boolType := Type{Id: int32(types.T_bool)}
	leftFilter := &plan.Expr{
		Typ:  boolType,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: leftTag, ColPos: 0}},
	}
	rightFilter := &plan.Expr{
		Typ:  boolType,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rightTag, ColPos: 0}},
	}
	bothFilter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*plan.Expr{
		DeepCopyExpr(leftFilter), DeepCopyExpr(rightFilter),
	})
	require.NoError(t, err)
	constantFilter := MakePlan2BoolConstExprWithType(false)
	externalFilters := []*plan.Expr{leftFilter, rightFilter, bothFilter, constantFilter}
	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{leftTag}},
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{rightTag}},
		{
			NodeType:          plan.Node_JOIN,
			JoinType:          plan.Node_DEDUP,
			OnDuplicateAction: plan.Node_UPDATE,
			Children:          []int32{0, 1},
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(2, externalFilters, false)
	require.Equal(t, int32(2), nodeID)
	require.Equal(t, externalFilters, cantPushdown)
	require.Empty(t, builder.qry.Nodes[0].FilterList)
	require.Empty(t, builder.qry.Nodes[1].FilterList)

	control := NewQueryBuilder(plan.Query_UPDATE, ctx, false, false)
	control.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{leftTag}},
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{rightTag}},
		{
			NodeType:          plan.Node_JOIN,
			JoinType:          plan.Node_DEDUP,
			OnDuplicateAction: plan.Node_IGNORE,
			Children:          []int32{0, 1},
		},
	}
	_, cantPushdown = control.pushdownFilters(2, []*plan.Expr{DeepCopyExpr(rightFilter)}, false)
	require.Empty(t, cantPushdown)
	require.Len(t, control.qry.Nodes[1].FilterList, 1,
		"non-mutating DEDUP actions must retain their existing one-side pushdown")
}

func TestAsofConstantFilterPushesOnlyToProbeSide(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	leftTag := builder.GenNewBindTag()
	rightTag := builder.GenNewBindTag()
	filter := MakePlan2BoolConstExprWithType(false)
	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{leftTag}},
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{rightTag}},
		{NodeType: plan.Node_JOIN, JoinType: plan.Node_ASOF_LEFT, Children: []int32{0, 1}},
	}

	_, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filter}, false)
	require.Empty(t, cantPushdown)
	require.Len(t, builder.qry.Nodes[0].FilterList, 1)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
}

func setupLeftJoinBase(t *testing.T) (*MockCompilerContext, *QueryBuilder, *plan.Expr, *plan.Expr, *plan.Expr) {
	t.Helper()

	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	leftTag := builder.GenNewBindTag()
	rightTag := builder.GenNewBindTag()

	intType := Type{Id: int32(types.T_int64)}

	leftIDCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: leftTag,
				ColPos: 0,
			},
		},
	}
	rightIDCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: rightTag,
				ColPos: 0,
			},
		},
	}
	leftSpaceCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: leftTag,
				ColPos: 1,
			},
		},
	}

	onExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftIDCol), DeepCopyExpr(rightIDCol),
	})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{leftTag},
			ProjectList: []*plan.Expr{
				DeepCopyExpr(leftIDCol),
				DeepCopyExpr(leftSpaceCol),
			},
		},
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{rightTag},
			ProjectList: []*plan.Expr{
				DeepCopyExpr(rightIDCol),
			},
		},
		{
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_LEFT,
			Children: []int32{0, 1},
			OnList:   []*plan.Expr{onExpr},
			ProjectList: []*plan.Expr{
				DeepCopyExpr(leftIDCol),
				DeepCopyExpr(leftSpaceCol),
				DeepCopyExpr(rightIDCol),
			},
		},
	}

	return ctx, builder, leftIDCol, rightIDCol, leftSpaceCol
}

func TestLeftJoinOrFilterKeepsLeftJoin(t *testing.T) {
	ctx, builder, leftIDCol, rightIDCol, leftSpaceCol := setupLeftJoinBase(t)

	isNotNullExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnotnull", []*plan.Expr{
		DeepCopyExpr(rightIDCol),
	})
	require.NoError(t, err)

	constExpr := &plan.Expr{
		Typ: leftIDCol.Typ,
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 11},
			},
		},
	}
	eqExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftSpaceCol),
		constExpr,
	})
	require.NoError(t, err)

	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*plan.Expr{
		isNotNullExpr,
		eqExpr,
	})
	require.NoError(t, err)

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, false)
	require.Equal(t, plan.Node_LEFT, builder.qry.Nodes[nodeID].JoinType, "left join should not be rewritten to inner join")
	require.Len(t, cantPushdown, 1)

	require.Equal(t, int32(types.T_bool), filterExpr.Typ.Id)
}

func TestLeftJoinOrFilterWithConstKeepsLeftJoin(t *testing.T) {
	ctx, builder, leftIDCol, rightIDCol, leftSpaceCol := setupLeftJoinBase(t)

	rightConst := &plan.Expr{
		Typ: rightIDCol.Typ,
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 5},
			},
		},
	}
	rightEqConst, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(rightIDCol),
		rightConst,
	})
	require.NoError(t, err)

	leftConst := &plan.Expr{
		Typ: leftIDCol.Typ,
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 11},
			},
		},
	}
	leftEqConst, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftSpaceCol),
		leftConst,
	})
	require.NoError(t, err)

	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*plan.Expr{
		rightEqConst,
		leftEqConst,
	})
	require.NoError(t, err)

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, false)
	require.Equal(t, plan.Node_LEFT, builder.qry.Nodes[nodeID].JoinType)
	require.Len(t, cantPushdown, 1)
}

func TestLeftJoinOrFilterWithAndKeepsLeftJoin(t *testing.T) {
	ctx, builder, leftIDCol, rightIDCol, leftSpaceCol := setupLeftJoinBase(t)

	isNotNullExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnotnull", []*plan.Expr{
		DeepCopyExpr(rightIDCol),
	})
	require.NoError(t, err)

	leftEquals11, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftSpaceCol),
		{
			Typ: leftIDCol.Typ,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: 11},
				},
			},
		},
	})
	require.NoError(t, err)

	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*plan.Expr{
		isNotNullExpr,
		leftEquals11,
	})
	require.NoError(t, err)

	leftEquals12, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftSpaceCol),
		{
			Typ: leftIDCol.Typ,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: 12},
				},
			},
		},
	})
	require.NoError(t, err)

	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*plan.Expr{
		orExpr,
		leftEquals12,
	})
	require.NoError(t, err)

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, false)
	require.Equal(t, plan.Node_LEFT, builder.qry.Nodes[nodeID].JoinType)
	require.Len(t, cantPushdown, 1)
}

func TestJoinOrderPushdownKeepsOuterScopeFilterAtJoin(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	outerTag := builder.genNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	leftCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: leftTag, ColPos: 0},
		},
	}
	rightCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: rightTag, ColPos: 0},
		},
	}
	outerCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: outerTag, ColPos: 0},
		},
	}
	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftCol),
		DeepCopyExpr(outerCol),
	})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{leftTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(leftCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{rightTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(rightCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
		{
			NodeType:    plan.Node_JOIN,
			JoinType:    plan.Node_INNER,
			Children:    []int32{0, 1},
			ProjectList: []*plan.Expr{DeepCopyExpr(leftCol), DeepCopyExpr(rightCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, true)
	require.Equal(t, int32(2), nodeID)
	require.Empty(t, cantPushdown)
	require.Empty(t, builder.qry.Nodes[0].FilterList)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
	require.Len(t, builder.qry.Nodes[2].OnList, 1)
	require.Same(t, filterExpr, builder.qry.Nodes[2].OnList[0])
}

func TestJoinOrderPushdownKeepsOuterScopeFilterAtJoinWithExistingOnList(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	outerTag := builder.genNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	leftCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: leftTag, ColPos: 0},
		},
	}
	rightCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: rightTag, ColPos: 0},
		},
	}
	outerCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: outerTag, ColPos: 0},
		},
	}
	onExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftCol),
		DeepCopyExpr(rightCol),
	})
	require.NoError(t, err)
	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftCol),
		DeepCopyExpr(outerCol),
	})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{leftTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(leftCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{rightTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(rightCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
		{
			NodeType:    plan.Node_JOIN,
			JoinType:    plan.Node_INNER,
			Children:    []int32{0, 1},
			OnList:      []*plan.Expr{onExpr},
			ProjectList: []*plan.Expr{DeepCopyExpr(leftCol), DeepCopyExpr(rightCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, true)
	require.Equal(t, int32(2), nodeID)
	require.Len(t, cantPushdown, 1)
	require.Same(t, filterExpr, cantPushdown[0])
	require.Empty(t, builder.qry.Nodes[0].FilterList)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
	require.Len(t, builder.qry.Nodes[2].OnList, 1)
	require.Same(t, onExpr, builder.qry.Nodes[2].OnList[0])
}

func TestJoinOrderPushdownDetectsOuterScopeTagInsideExprList(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	outerTag := builder.genNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	leftCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: leftTag, ColPos: 0},
		},
	}
	outerCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: outerTag, ColPos: 0},
		},
	}
	filterExpr := &plan.Expr{
		Typ: Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "="},
			Args: []*plan.Expr{
				DeepCopyExpr(leftCol),
				{
					Typ: intType,
					Expr: &plan.Expr_List{List: &plan.ExprList{
						List: []*plan.Expr{DeepCopyExpr(outerCol)},
					}},
				},
			},
		}},
	}

	leftTags := map[int32]bool{leftTag: true}
	rightTags := map[int32]bool{rightTag: true}

	require.Equal(t, int8(JoinSideLeft|JoinSideOuter), getJoinSideWithOuterScope(filterExpr, leftTags, rightTags, 0))
	require.False(t, containsOnlyTags(filterExpr, leftTags))
}

func TestWindowFilterPushesDownToOwningWindowNode(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	baseTag := builder.GenNewBindTag()
	windowTag := builder.GenNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	baseCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: baseTag,
				ColPos: 0,
			},
		},
	}
	prevWindowCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowTag,
				ColPos: 0,
			},
		},
	}
	currentWindowCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowTag,
				ColPos: 1,
			},
		},
	}

	filterOnPrevWindow, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(prevWindowCol),
		{
			Typ: intType,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: 1},
				},
			},
		},
	})
	require.NoError(t, err)

	filterOnCurrentWindow, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(currentWindowCol),
		{
			Typ: intType,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: 1},
				},
			},
		},
	})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{baseTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(baseCol)},
		},
		{
			NodeType:    plan.Node_WINDOW,
			Children:    []int32{0},
			WindowIdx:   0,
			BindingTags: []int32{windowTag},
			WinSpecList: []*plan.Expr{DeepCopyExpr(prevWindowCol)},
		},
		{
			NodeType:    plan.Node_WINDOW,
			Children:    []int32{1},
			WindowIdx:   1,
			BindingTags: []int32{windowTag},
			WinSpecList: []*plan.Expr{DeepCopyExpr(currentWindowCol)},
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterOnPrevWindow, filterOnCurrentWindow}, false)
	require.Equal(t, int32(2), nodeID)
	require.Empty(t, cantPushdown)
	require.Len(t, builder.qry.Nodes[2].FilterList, 2)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
	require.Same(t, filterOnPrevWindow, builder.qry.Nodes[2].FilterList[0])
	require.Same(t, filterOnCurrentWindow, builder.qry.Nodes[2].FilterList[1])
}

// TestWindowNonPartitionFilterNotPushedDown verifies that a filter on a
// non-partition-by column is NOT pushed below the WINDOW node (issue #24020).
func TestWindowNonPartitionFilterNotPushedDown(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	baseTag := builder.GenNewBindTag()
	windowTag := builder.GenNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	// col-a: partition-by column
	colA := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: baseTag, ColPos: 0},
		},
	}
	// col-b: non-partition-by column
	colB := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: baseTag, ColPos: 1},
		},
	}

	winExpr := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_W{
			W: &plan.WindowSpec{
				WindowFunc:  &plan.Expr{Typ: intType},
				PartitionBy: []*plan.Expr{DeepCopyExpr(colA)},
			},
		},
	}

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{baseTag},
		},
		{
			NodeType:    plan.Node_WINDOW,
			Children:    []int32{0},
			BindingTags: []int32{windowTag},
			WinSpecList: []*plan.Expr{winExpr},
		},
	}

	// Filter on non-partition-by column — must NOT be pushed down.
	filterOnB, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(colB),
		{Typ: intType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}},
	})
	require.NoError(t, err)

	// Filter on partition-by column — safe to push down.
	filterOnA, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(colA),
		{Typ: intType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 42}}}},
	})
	require.NoError(t, err)

	nodeID, cantPushdown := builder.pushdownFilters(1, []*plan.Expr{filterOnB, filterOnA}, false)
	require.Equal(t, int32(1), nodeID)
	// filterOnB must come back as cantPushdown (not pushed below window).
	require.Len(t, cantPushdown, 1)
	require.Same(t, filterOnB, cantPushdown[0])
	// filterOnA (partition-by col) should have been pushed to the child.
	require.Empty(t, builder.qry.Nodes[1].FilterList)
}

func TestFunctionScanDoesNotDropMixedTagFilter(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	childTag := builder.GenNewBindTag()
	functionTag := builder.GenNewBindTag()
	intType := Type{Id: int32(types.T_int64)}
	childCol := GetColExpr(intType, childTag, 0)
	functionCol := GetColExpr(intType, functionTag, 0)
	filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{childCol, functionCol})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{childTag}},
		{NodeType: plan.Node_FUNCTION_SCAN, BindingTags: []int32{functionTag}, Children: []int32{0}},
	}

	_, cantPushdown := builder.pushdownFilters(1, []*plan.Expr{filter}, false)
	require.Len(t, cantPushdown, 1)
	require.True(t, exprStructuralEqual(filter, cantPushdown[0]))
	require.Empty(t, builder.qry.Nodes[0].FilterList)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
}

func makeVectorTopPushdownBuilder(t testing.TB, limit uint64) (*QueryBuilder, *plan.Node, *plan.Node) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	scanTag := builder.GenNewBindTag()

	vectorCol := &plan.Expr{
		Typ: Type{Id: int32(types.T_array_float32), Width: 2},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: scanTag,
				ColPos: 1,
			},
		},
	}
	orderExpr := &plan.Expr{
		Typ: Type{Id: int32(types.T_float64), NotNullable: true},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &ObjectRef{ObjName: metric.DistFn_L2Distance},
				Args: []*plan.Expr{
					DeepCopyExpr(vectorCol),
					MakePlan2Vecf32ConstExprWithType("[0,0]", 2),
				},
			},
		},
	}

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{scanTag},
			TableDef:    &plan.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
			Stats:       &plan.Stats{BlockNum: 2},
		},
		{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{0},
			ProjectList: []*plan.Expr{orderExpr},
		},
		{
			NodeType: plan.Node_SORT,
			Children: []int32{1},
			OrderBy: []*plan.OrderBySpec{
				{
					Expr: &plan.Expr{
						Typ: Type{Id: int32(types.T_float64), NotNullable: true},
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 0},
						},
					},
				},
			},
			Limit: MakePlan2Uint64ConstExprWithType(limit),
		},
	}

	return builder, builder.qry.Nodes[0], builder.qry.Nodes[1]
}

func TestPushdownVectorIndexTopToTableScanSkipsOverflowLimit(t *testing.T) {
	builder, scanNode, projNode := makeVectorTopPushdownBuilder(t, maxVectorIndexTopPushdownLimit+1)

	builder.pushdownVectorIndexTopToTableScan(2)

	require.Nil(t, scanNode.IndexReaderParam)
	require.Nil(t, projNode.ProjectList[0].GetCol())
	require.NotNil(t, projNode.ProjectList[0].GetF())
}

func TestPushdownVectorIndexTopToTableScanKeepsSupportedLimit(t *testing.T) {
	builder, scanNode, projNode := makeVectorTopPushdownBuilder(t, 8)

	builder.pushdownVectorIndexTopToTableScan(2)

	require.NotNil(t, scanNode.IndexReaderParam)
	require.Equal(t, uint64(8), scanNode.IndexReaderParam.Limit.GetLit().GetU64Val())
	require.NotNil(t, projNode.ProjectList[0].GetCol())
}

func TestPushdownVectorIndexTopToTableScanSkipsDynamicLimit(t *testing.T) {
	builder, scanNode, projNode := makeVectorTopPushdownBuilder(t, 8)
	builder.qry.Nodes[2].Limit = &plan.Expr{
		Typ:  Type{Id: int32(types.T_uint64)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}

	require.NotPanics(t, func() { builder.pushdownVectorIndexTopToTableScan(2) })
	require.Nil(t, scanNode.IndexReaderParam)
	require.NotNil(t, projNode.ProjectList[0].GetF())
}

func TestPushdownTopThroughLeftJoinSkipsOverflowingCandidateLimit(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	leftTag := builder.GenNewBindTag()
	left := &plan.Node{NodeType: plan.Node_TABLE_SCAN, NodeId: 0, BindingTags: []int32{leftTag}}
	right := &plan.Node{NodeType: plan.Node_TABLE_SCAN, NodeId: 1}
	join := &plan.Node{NodeType: plan.Node_JOIN, NodeId: 2, JoinType: plan.Node_LEFT, Children: []int32{0, 1}}
	sort := &plan.Node{
		NodeType: plan.Node_SORT,
		NodeId:   3,
		Children: []int32{2},
		OrderBy: []*plan.OrderBySpec{{Expr: &plan.Expr{
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: leftTag, ColPos: 0}},
		}}},
		Limit:  MakePlan2Uint64ConstExprWithType(math.MaxUint64),
		Offset: MakePlan2Uint64ConstExprWithType(1),
	}
	builder.qry.Nodes = []*plan.Node{left, right, join, sort}

	require.NotPanics(t, func() { builder.pushdownTopThroughLeftJoin(3) })
	require.Equal(t, []int32{0, 1}, join.Children)
	require.Len(t, builder.qry.Nodes, 4)
}
