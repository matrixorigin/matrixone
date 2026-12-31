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
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCanPullupDeepCorrelatedPredicates(t *testing.T) {
	for _, tc := range []struct {
		typ  plan.SubqueryRef_Type
		want bool
	}{
		{typ: plan.SubqueryRef_EXISTS, want: true},
		{typ: plan.SubqueryRef_NOT_EXISTS, want: true},
		{typ: plan.SubqueryRef_IN, want: true},
		{typ: plan.SubqueryRef_NOT_IN, want: true},
		{typ: plan.SubqueryRef_ANY, want: true},
		{typ: plan.SubqueryRef_ALL, want: true},
		{typ: plan.SubqueryRef_SCALAR, want: false},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			require.Equal(t, tc.want, canPullupDeepCorrelatedPredicates(tc.typ))
		})
	}
}

func TestSubqueryBoolConstIsQueryLocal(t *testing.T) {
	first := newSubqueryBoolConst(true)
	second := newSubqueryBoolConst(true)
	require.NotSame(t, first, second)
	first.Ndv = 7
	require.Zero(t, second.Ndv)
}

func TestHasInnerColumnInDeepCorrelatedFilters(t *testing.T) {
	const (
		subID    int32 = 0
		innerTag int32 = 1
		outerTag int32 = 2
	)

	builder := &QueryBuilder{
		qry: &plan.Query{
			Nodes: []*plan.Node{
				{
					NodeId:      subID,
					NodeType:    plan.Node_TABLE_SCAN,
					BindingTags: []int32{innerTag},
				},
			},
		},
	}

	require.False(t, builder.hasInnerColumnInDeepCorrelatedFilters(subID, nil))
	require.False(t, builder.hasInnerColumnInDeepCorrelatedFilters(subID, []*plan.Expr{}))
	require.True(t, builder.hasInnerColumnInDeepCorrelatedFilters(subID, []*plan.Expr{
		newFlattenSubqueryTestColExpr(innerTag),
	}))
	require.False(t, builder.hasInnerColumnInDeepCorrelatedFilters(subID, []*plan.Expr{
		newFlattenSubqueryTestColExpr(outerTag),
	}))
}

func TestFlattenOuterJoinConditionSubqueriesList(t *testing.T) {
	builder := &QueryBuilder{}
	expr := &plan.Expr{
		Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			makePlan2Int64ConstExprWithType(1),
		}}},
	}

	leftID, rightID, rewritten, err := builder.flattenOuterJoinConditionSubqueries(
		1, 2, expr, nil, nil, nil, nil, JoinSideLeft, true, false)
	require.NoError(t, err)
	require.Equal(t, int32(1), leftID)
	require.Equal(t, int32(2), rightID)
	require.Same(t, expr, rewritten)
}

func TestOuterJoinExprInputSide(t *testing.T) {
	const (
		leftTag  int32 = 10
		rightTag int32 = 20
	)
	leftTags := map[int32]bool{leftTag: true}
	rightTags := map[int32]bool{rightTag: true}
	corrExpr := func(tag, depth int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
			RelPos: tag,
			Depth:  depth,
		}}}
	}

	expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{
		{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Src: corrExpr(leftTag, 1)}}},
		{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{corrExpr(rightTag, 1)}}}},
		{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{Child: corrExpr(leftTag, 1)}}},
		{Expr: &plan.Expr_W{W: &plan.WindowSpec{
			WindowFunc:  corrExpr(leftTag, 1),
			PartitionBy: []*plan.Expr{corrExpr(rightTag, 1)},
			OrderBy:     []*plan.OrderBySpec{{Expr: corrExpr(leftTag, 1)}},
			Frame: &plan.FrameClause{
				Start: &plan.FrameBound{Val: corrExpr(rightTag, 1)},
				End:   &plan.FrameBound{Val: corrExpr(leftTag, 1)},
			},
		}}},
	}}}}

	require.Equal(t, int8(JoinSideBoth), outerJoinExprInputSide(expr, leftTags, rightTags, true))
	require.Equal(t, int8(JoinSideNone), outerJoinExprInputSide(nil, leftTags, rightTags, true))
	require.Equal(t, int8(JoinSideNone), outerJoinExprInputSide(
		newFlattenSubqueryTestColExpr(leftTag), leftTags, rightTags, false))
	require.Equal(t, int8(JoinSideLeft), outerJoinExprInputSide(
		newFlattenSubqueryTestColExpr(leftTag), leftTags, rightTags, true))
	require.Equal(t, int8(JoinSideOuter), outerJoinExprInputSide(
		corrExpr(leftTag, 2), leftTags, rightTags, true))
	require.Equal(t, int8(JoinSideBoth), outerJoinTagInputSide(999, leftTags, rightTags))
}

func TestOuterJoinSubqueryInputSidePlanFields(t *testing.T) {
	const (
		leftTag  int32 = 10
		rightTag int32 = 20
	)
	leftTags := map[int32]bool{leftTag: true}
	rightTags := map[int32]bool{rightTag: true}
	corrExpr := func(tag int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
			RelPos: tag,
			Depth:  1,
		}}}
	}

	leftExpr := corrExpr(leftTag)
	rightExpr := corrExpr(rightTag)
	builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{
		{
			Limit:                 leftExpr,
			Offset:                leftExpr,
			Interval:              leftExpr,
			Sliding:               leftExpr,
			Timestamp:             leftExpr,
			WEnd:                  leftExpr,
			OnList:                []*plan.Expr{leftExpr},
			FilterList:            []*plan.Expr{leftExpr},
			ProjectList:           []*plan.Expr{leftExpr},
			GroupBy:               []*plan.Expr{leftExpr},
			AggList:               []*plan.Expr{leftExpr},
			WinSpecList:           []*plan.Expr{leftExpr},
			TblFuncExprList:       []*plan.Expr{leftExpr},
			BlockFilterList:       []*plan.Expr{leftExpr},
			FillVal:               []*plan.Expr{leftExpr},
			OnUpdateExprs:         []*plan.Expr{leftExpr},
			TimeWindowPartitionBy: []*plan.Expr{leftExpr},
		},
		{
			Children: []int32{0, 0},
			OrderBy:  []*plan.OrderBySpec{{Expr: rightExpr}},
			IndexReaderParam: &plan.IndexReaderParam{
				Limit:   leftExpr,
				OrderBy: []*plan.OrderBySpec{{Expr: rightExpr}},
				DistRange: &plan.DistRange{
					LowerBound: leftExpr,
					UpperBound: rightExpr,
				},
			},
		},
	}}}

	subquery := &plan.SubqueryRef{
		NodeId: 1,
		Child:  newFlattenSubqueryTestColExpr(leftTag),
	}
	require.Equal(t, int8(JoinSideBoth),
		builder.outerJoinSubqueryInputSide(subquery, leftTags, rightTags))
	require.Equal(t, int8(JoinSideBoth),
		builder.outerJoinSubqueryInputSide(nil, leftTags, rightTags))
	require.Equal(t, int8(JoinSideBoth),
		builder.outerJoinSubqueryInputSide(&plan.SubqueryRef{NodeId: 99}, leftTags, rightTags))
}

func TestScalarAggregatePlanSupportsDeepCorrelation(t *testing.T) {
	const (
		groupTag     int32 = 10
		aggregateTag int32 = 11
	)

	tests := []struct {
		name      string
		wrapper   plan.Node_NodeType
		configure func(*plan.Node)
		directAgg bool
		wrongTag  bool
		want      bool
	}{
		{name: "direct aggregate", directAgg: true, want: true},
		{name: "projection", wrapper: plan.Node_PROJECT, want: true},
		{
			name:    "limit",
			wrapper: plan.Node_PROJECT,
			configure: func(node *plan.Node) {
				node.Limit = makePlan2Uint64ConstExprWithType(1)
			},
		},
		{
			name:    "offset",
			wrapper: plan.Node_PROJECT,
			configure: func(node *plan.Node) {
				node.Offset = makePlan2Uint64ConstExprWithType(1)
			},
		},
		{
			name:    "rank",
			wrapper: plan.Node_PROJECT,
			configure: func(node *plan.Node) {
				node.RankOption = &plan.RankOption{Mode: "rank"}
			},
		},
		{name: "sort", wrapper: plan.Node_SORT},
		{name: "distinct", wrapper: plan.Node_DISTINCT},
		{name: "filter", wrapper: plan.Node_FILTER},
		{name: "wrong aggregate", directAgg: true, wrongTag: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tag := aggregateTag
			if test.wrongTag {
				tag++
			}
			nodes := []*plan.Node{{
				NodeType:    plan.Node_AGG,
				BindingTags: []int32{groupTag, tag},
			}}
			rootID := int32(0)
			if !test.directAgg {
				wrapper := &plan.Node{
					NodeType: test.wrapper,
					Children: []int32{0},
				}
				if test.configure != nil {
					test.configure(wrapper)
				}
				nodes = append(nodes, wrapper)
				rootID = 1
			}

			builder := &QueryBuilder{qry: &plan.Query{Nodes: nodes}}
			require.Equal(t, test.want,
				builder.scalarAggregatePlanSupportsDeepCorrelation(rootID, aggregateTag))
		})
	}
}

func TestPushdownScalarAggregateKeysRejectsMalformedShapes(t *testing.T) {
	t.Run("no aggregate", func(t *testing.T) {
		builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{{
			NodeId:   0,
			NodeType: plan.Node_PROJECT,
		}}}}
		builder.pushdownScalarAggregateKeys(0, nil, nil)
		require.Len(t, builder.qry.Nodes, 1)
	})

	for _, tc := range []struct {
		name string
		pred *plan.Expr
	}{
		{name: "predicate is not a function", pred: makePlan2BoolConstExprWithType(true)},
		{
			name: "istrue with non-function argument",
			pred: plan.NewFunctionExpr(plan.Type{}, &plan.ObjectRef{ObjName: "istrue"}, []*plan.Expr{makePlan2BoolConstExprWithType(true)}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{
				{
					NodeId:      0,
					NodeType:    plan.Node_AGG,
					Children:    []int32{1},
					BindingTags: []int32{10},
					GroupBy:     []*plan.Expr{newFlattenSubqueryTestColExpr(30)},
				},
				{NodeId: 1, NodeType: plan.Node_TABLE_SCAN},
			}}}
			builder.pushdownScalarAggregateKeys(0, []*plan.Expr{tc.pred}, &BindContext{})
			require.Len(t, builder.qry.Nodes, 2)
			require.Equal(t, []int32{1}, builder.qry.Nodes[0].Children)
		})
	}
}

func TestScalarAggregateGroupPosRejectsInvalidTraversal(t *testing.T) {
	const (
		aggTag     int32 = 10
		projectTag int32 = 20
	)
	agg := &plan.Node{
		NodeId:      0,
		NodeType:    plan.Node_AGG,
		BindingTags: []int32{aggTag},
		GroupBy:     []*plan.Expr{newFlattenSubqueryTestColExpr(30)},
	}

	t.Run("nil column", func(t *testing.T) {
		builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{agg}}}
		_, ok := builder.scalarAggregateGroupPos(agg.NodeId, agg, nil)
		require.False(t, ok)
	})

	t.Run("invalid node id", func(t *testing.T) {
		builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{agg}}}
		_, ok := builder.scalarAggregateGroupPos(-1, agg, newFlattenSubqueryTestColExpr(aggTag).GetCol())
		require.False(t, ok)
	})

	for _, tc := range []struct {
		name      string
		wrapper   *plan.Node
		columnPos int32
	}{
		{
			name: "projection position out of range",
			wrapper: &plan.Node{
				NodeId:      1,
				NodeType:    plan.Node_PROJECT,
				Children:    []int32{0},
				BindingTags: []int32{projectTag},
			},
		},
		{
			name: "projection expression is not a column",
			wrapper: &plan.Node{
				NodeId:      1,
				NodeType:    plan.Node_PROJECT,
				Children:    []int32{0},
				BindingTags: []int32{projectTag},
				ProjectList: []*plan.Expr{makePlan2Int64ConstExprWithType(1)},
			},
		},
		{
			name: "wrapper has multiple children",
			wrapper: &plan.Node{
				NodeId:   1,
				NodeType: plan.Node_FILTER,
				Children: []int32{0, 0},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{agg, tc.wrapper}}}
			_, ok := builder.scalarAggregateGroupPos(
				tc.wrapper.NodeId,
				agg,
				&plan.ColRef{RelPos: projectTag, ColPos: tc.columnPos},
			)
			require.False(t, ok)
		})
	}

	t.Run("aggregate output is not a group key", func(t *testing.T) {
		builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{agg}}}
		_, ok := builder.scalarAggregateGroupPos(
			agg.NodeId,
			agg,
			&plan.ColRef{RelPos: aggTag, ColPos: int32(len(agg.GroupBy))},
		)
		require.False(t, ok)
	})
}

func TestCorrelatedLimitIsPartitionedByCorrelationKey(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT n2.N_NATIONKEY
		          FROM NATION n2
		         WHERE n2.N_REGIONKEY = n1.N_REGIONKEY
		         ORDER BY n2.N_NATIONKEY DESC
		         LIMIT 1)
		  FROM NATION n1`)

	query := logicPlan.GetQuery()
	require.NotNil(t, query)
	require.NotEmpty(t, query.Steps)

	var correlatedTop *plan.WindowSpec
	for _, node := range reachableFlattenSubqueryNodes(query) {
		require.Nil(t, node.Limit, "reachable correlated subquery plan retains a global limit")
		require.Nil(t, node.Offset, "reachable correlated subquery plan retains a global offset")
		for _, expr := range node.WinSpecList {
			window := expr.GetW()
			if window != nil && window.Name == "row_number" && len(window.PartitionBy) > 0 {
				correlatedTop = window
			}
		}
	}

	require.NotNil(t, correlatedTop)
	require.Len(t, correlatedTop.PartitionBy, 1)
	require.Len(t, correlatedTop.OrderBy, 1)
	require.NotZero(t, correlatedTop.OrderBy[0].Flag&plan.OrderBySpec_DESC)
	assertReachablePlanHasNoCorrelatedExpr(t, query)
}

func TestCorrelatedZeroLimitKeepsComputedScalarBelowJoin(t *testing.T) {
	q := mustPlanSQL(t, `select (select coalesce(r.r_regionkey, 9)
		from tpch.region r where r.r_regionkey = n.n_regionkey limit 0)
		from tpch.nation n`).GetQuery()
	root := q.Nodes[q.Steps[0]]
	require.Len(t, root.ProjectList, 1)
	require.False(t, root.ProjectList[0].Typ.NotNullable)
	require.NotNil(t, root.ProjectList[0].GetCol(), "an unmatched scalar has no value on which to evaluate COALESCE")
	var scan *plan.Node
	for _, n := range reachableFlattenSubqueryNodes(q) {
		if n.NodeType == plan.Node_TABLE_SCAN && n.TableDef.GetName() == "region" {
			scan = n
		}
	}
	require.NotNil(t, scan, "keep the inner source for authorization and metadata")
	limit, ok := getLiteralUint64(scan.Limit)
	require.True(t, ok, "retain the pushed-down limit")
	require.Zero(t, limit)
}

func TestCorrelatedPaginationOuterJoinKey(t *testing.T) {
	query := mustPlanSQL(t, `
		SELECT d.id FROM (
			SELECT n1.N_NATIONKEY AS id,
			       (SELECT cosh(n2.N_REGIONKEY) FROM NATION n2
			        WHERE n2.N_NATIONKEY = n1.N_NATIONKEY LIMIT 1) AS v
			FROM NATION n1
		) d JOIN REGION r ON d.v = r.R_REGIONKEY`).GetQuery()

	for _, node := range query.Nodes {
		if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_INNER {
			continue
		}
		for _, cond := range node.OnList {
			if cond.GetF().GetFunc().GetObjName() == "=" && exprContainsFunc(cond, "cosh") {
				return
			}
		}
	}
	t.Fatal("expected the guarded scalar equality on the enclosing inner join")
}

func TestCorrelatedPaginationFilterAfterMatch(t *testing.T) {
	query := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY FROM NATION n1
		WHERE n1.N_REGIONKEY > 0 AND
		      (SELECT cosh(n2.N_REGIONKEY) FROM NATION n2
		       WHERE n2.N_NATIONKEY = n1.N_NATIONKEY LIMIT 1) = 1`).GetQuery()

	var sawWindow, sawScalar, sawScanFilter bool
	var visit func(int32) bool
	visit = func(id int32) bool {
		node := query.Nodes[id]
		afterJoin := false
		for _, child := range node.Children {
			if visit(child) {
				afterJoin = true
			}
		}
		if node.NodeType == plan.Node_WINDOW {
			sawWindow = true
		}
		if node.NodeType == plan.Node_TABLE_SCAN && len(node.FilterList) > 0 {
			sawScanFilter = true
		}
		for _, expr := range node.FilterList {
			if exprContainsFunc(expr, "cosh") {
				require.True(t, afterJoin, "unmatched partitions can overflow before the join")
				sawScalar = true
			}
		}
		return afterJoin || node.NodeType == plan.Node_JOIN
	}
	require.Len(t, query.Steps, 1)
	require.True(t, visit(query.Steps[0]))
	require.True(t, sawWindow)
	require.True(t, sawScalar)
	require.True(t, sawScanFilter, "the independent outer predicate should still push down")
}

func TestCorrelatedPaginationGuardsComputedScalar(t *testing.T) {
	for _, tt := range []struct {
		name       string
		projection string
		wantType   types.T
		guarded    bool
	}{
		{name: "computed", projection: "coalesce(n2.N_NATIONKEY, 0)", guarded: true},
		{name: "strict computed", projection: "cosh(n2.N_NATIONKEY)", wantType: types.T_float64, guarded: true},
		{name: "geometry", projection: "st_point(coalesce(n2.N_NATIONKEY, 0), 0)", wantType: types.T_geometry, guarded: true},
		{name: "base column", projection: "n2.N_NATIONKEY"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, `
				SELECT (SELECT `+tt.projection+`
				          FROM NATION n2 WHERE n2.N_NATIONKEY = n1.N_NATIONKEY LIMIT 1)
				  FROM NATION n1`)
			var window *plan.Node
			for _, node := range reachableFlattenSubqueryNodes(logicPlan.GetQuery()) {
				if node.NodeType == plan.Node_WINDOW {
					window = node
				}
			}
			require.NotNil(t, window)
			require.Len(t, logicPlan.GetQuery().Steps, 1)
			root := logicPlan.GetQuery().Nodes[logicPlan.GetQuery().Steps[0]]
			require.Len(t, root.ProjectList, 1)
			result := root.ProjectList[0]
			require.False(t, result.Typ.NotNullable)
			if !tt.guarded {
				require.NotNil(t, result.GetCol())
				return
			}
			if tt.wantType != types.T_any {
				require.Equal(t, int32(tt.wantType), result.Typ.Id)
			}
			guard := result.GetF()
			require.Equal(t, "if", guard.GetFunc().GetObjName())
			require.Len(t, guard.Args, 3)
			noMatch := guard.Args[0].GetF()
			require.Equal(t, "isnull", noMatch.GetFunc().GetObjName())
			require.Len(t, noMatch.Args, 1)
			require.NotNil(t, noMatch.Args[0].GetCol())
			require.True(t, guard.Args[1].GetLit().GetIsnull())
			require.True(t, isSameColumnType(result.Typ, guard.Args[1].Typ))
			require.NotNil(t, guard.Args[2].GetF(), "the scalar should remain in the selected IF arm")
		})
	}
}

func TestGroupedScalarSample(t *testing.T) {
	p := mustPlanSQL(t, "select (1,5) = (select 1, sample(n2.N_NATIONKEY, 1 rows) from nation n2 "+
		"where n2.N_NATIONKEY = 5 and n1.N_NATIONKEY = 1 group by n2.N_REGIONKEY) from nation n1")
	for _, node := range reachableFlattenSubqueryNodes(p.GetQuery()) {
		if node.NodeType == plan.Node_PROJECT && len(node.ProjectList) >= 2 && node.ProjectList[0].GetLit() != nil {
			return
		}
	}
	t.Fatal("sample literal must stay below the scalar join")
}

func TestGroupedScalarProjectionGuard(t *testing.T) {
	for _, tt := range []struct {
		name, expression, predicate, suffix string
		guard, extraMarker                  bool
	}{
		{"constant", "1", "=", "", true, false},
		{"fallback with having", "coalesce(sum(n2.N_REGIONKEY), 0)", "=", "having count(*) > 1", true, false},
		{"fallback with scalar having", "coalesce(sum(n2.N_REGIONKEY), 0)", "=", "having count(*) > (select max(n3.N_REGIONKEY) from nation n3)", true, true},
		{"nullable equality", "coalesce(max(n2.N_REGIONKEY), 0)", "<=>", "", true, true},
		{"bare aggregate", "sum(n2.N_REGIONKEY)", "<=>", "", false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := mustPlanSQL(t, "select (select "+tt.expression+" from nation n2 where n2.N_REGIONKEY "+
				tt.predicate+" n1.N_REGIONKEY group by n2.N_REGIONKEY "+tt.suffix+") from nation n1")
			q := p.GetQuery()
			result := q.Nodes[q.Steps[0]].ProjectList[0]
			require.False(t, result.Typ.NotNullable)
			if !tt.guard {
				require.NotNil(t, result.GetCol())
			} else {
				guard := result.GetF()
				require.Equal(t, "if", guard.GetFunc().GetObjName())
				require.Equal(t, "isnull", guard.Args[0].GetF().GetFunc().GetObjName())
				require.NotNil(t, guard.Args[0].GetF().Args[0].GetCol())
				require.True(t, guard.Args[1].GetLit().GetIsnull())
				require.True(t, isSameColumnType(result.Typ, guard.Args[1].Typ))
			}
			var markers int
			for _, node := range reachableFlattenSubqueryNodes(q) {
				for _, agg := range node.AggList {
					if IsBuiltinFunction(agg.GetF(), function.MIN) && agg.GetF().Args[0].GetLit() != nil {
						markers++
					}
				}
			}
			require.Equal(t, tt.extraMarker, markers > 0)
		})
	}
}

func TestCorrelatedPaginationGuardsGroupedAndTupleResults(t *testing.T) {
	for _, tt := range []struct {
		name       string
		projection string
		groupBy    string
		offset     string
		comparison string
		wantGuards int
	}{
		{name: "explicit group with aggregate", projection: "coalesce(max(n2.N_REGIONKEY), 0)", groupBy: "group by n2.N_NATIONKEY", wantGuards: 1},
		{name: "explicit group key", projection: "coalesce(n2.N_REGIONKEY, 0)", groupBy: "group by n2.N_REGIONKEY", wantGuards: 1},
		{name: "implicit aggregate", projection: "coalesce(max(n2.N_REGIONKEY), 0)"},
		{name: "implicit aggregate removed by offset", projection: "coalesce(max(n2.N_REGIONKEY), 0)", offset: "offset 1", wantGuards: 1},
		{name: "two computed fields", projection: "coalesce(n2.N_REGIONKEY, 0), coalesce(n2.N_REGIONKEY, 1)", comparison: "(0, 1) =", wantGuards: 2},
		{name: "computed field and base column", projection: "coalesce(n2.N_REGIONKEY, 0), n2.N_NATIONKEY", comparison: "(9, 1) =", wantGuards: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, `
				SELECT `+tt.comparison+` (SELECT `+tt.projection+`
				                          FROM NATION n2 WHERE n2.N_NATIONKEY = n1.N_NATIONKEY
				                          `+tt.groupBy+` LIMIT 1 `+tt.offset+`)
				  FROM NATION n1`)
			query := logicPlan.GetQuery()
			require.Len(t, query.Steps, 1)
			root := query.Nodes[query.Steps[0]]
			require.Len(t, root.ProjectList, 1)
			var guards int
			require.NoError(t, plan.VisitExprTree(root.ProjectList[0], func(expr *plan.Expr) error {
				f := expr.GetF()
				if f.GetFunc().GetObjName() == "if" && len(f.GetArgs()) == 3 &&
					f.Args[0].GetF().GetFunc().GetObjName() == "isnull" &&
					f.Args[1].GetLit().GetIsnull() {
					require.True(t, isSameColumnType(expr.Typ, f.Args[1].Typ))
					require.NotNil(t, f.Args[0].GetF().Args[0].GetCol())
					guards++
				}
				return nil
			}))
			require.Equal(t, tt.wantGuards, guards)
		})
	}
}

func TestCorrelatedLimitKeepsNonPartitionableRelation(t *testing.T) {
	p := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT n2.N_NATIONKEY
		          FROM NATION n2
		         WHERE n2.N_REGIONKEY < n1.N_REGIONKEY
		         ORDER BY n2.N_NATIONKEY DESC
		         LIMIT 1)
		  FROM NATION n1`)
	require.NotNil(t, p.GetQuery().Correlation)
	require.NoError(t, p.GetQuery().ValidateCorrelation())
}

func TestCorrelatedLimitKeepsCorrelatedOrdering(t *testing.T) {
	p := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT n2.N_NATIONKEY
		          FROM NATION n2
		         WHERE n2.N_REGIONKEY = n1.N_REGIONKEY
		         ORDER BY n1.N_NATIONKEY
		         LIMIT 1)
		  FROM NATION n1`)
	require.NotNil(t, p.GetQuery().Correlation)
	require.NoError(t, p.GetQuery().ValidateCorrelation())
}
func TestCorrelatedExistenceLimitIsRemoved(t *testing.T) {
	for _, test := range []struct {
		name    string
		orderBy string
	}{
		{name: "unordered"},
		{name: "inner ordering", orderBy: "ORDER BY n2.N_NATIONKEY DESC"},
		{name: "outer ordering", orderBy: "ORDER BY n1.N_NATIONKEY"},
	} {
		for _, quantifier := range []string{"EXISTS", "NOT EXISTS"} {
			t.Run(test.name+"/"+quantifier, func(t *testing.T) {
				logicPlan := mustPlanSQL(t, `
				SELECT n1.N_NATIONKEY
				  FROM NATION n1
				 WHERE `+quantifier+` (
				       SELECT 1
				         FROM NATION n2
				        WHERE n2.N_REGIONKEY < n1.N_REGIONKEY
				        `+test.orderBy+`
				        LIMIT 1)`)

				for _, node := range reachableFlattenSubqueryNodes(logicPlan.GetQuery()) {
					require.Nil(t, node.Limit)
					require.NotEqual(t, plan.Node_WINDOW, node.NodeType)
					require.NotEqual(t, plan.Node_PARTITION, node.NodeType)
				}
				assertReachablePlanHasNoCorrelatedExpr(t, logicPlan.GetQuery())
			})
		}
	}
}

func TestOnlyRootCorrelatedExistenceLimitIsRemoved(t *testing.T) {
	newBuilder := func() (*QueryBuilder, *BindContext, []*plan.Expr) {
		const (
			innerTag int32 = 10
			outerTag int32 = 20
		)
		builder := newSelectBuilder(t)
		innerKey := GetColExpr(plan.Type{Id: int32(types.T_int32)}, innerTag, 0)
		builder.qry.Nodes = []*plan.Node{
			{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{innerTag}},
			{
				NodeId:   1,
				NodeType: plan.Node_SORT,
				Children: []int32{0},
				OrderBy:  []*plan.OrderBySpec{{Expr: DeepCopyExpr(innerKey)}},
				Limit:    makePlan2Uint64ConstExprWithType(1),
			},
		}
		builder.ctxByNode = []*BindContext{nil, nil}
		predicate := plan.NewFunctionExpr(plan.Type{}, &plan.ObjectRef{ObjName: "="}, []*plan.Expr{
			innerKey,
			{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Corr{
				Corr: &plan.CorrColRef{RelPos: outerTag, ColPos: 0, Depth: 1},
			}},
		})
		return builder, &BindContext{}, []*plan.Expr{predicate}
	}

	t.Run("root", func(t *testing.T) {
		builder, ctx, predicates := newBuilder()
		nodeID, err := builder.rewriteCorrelatedPagination(
			1, builder.qry.Nodes[1], predicates, ctx, plan.SubqueryRef_EXISTS, true)
		require.NoError(t, err)
		require.Equal(t, int32(0), nodeID)
		require.Nil(t, builder.qry.Nodes[1].Limit)
		require.Len(t, builder.qry.Nodes, 2)
	})

	t.Run("nested", func(t *testing.T) {
		builder, ctx, predicates := newBuilder()
		nodeID, err := builder.rewriteCorrelatedPagination(
			1, builder.qry.Nodes[1], predicates, ctx, plan.SubqueryRef_EXISTS, false)
		require.NoError(t, err)
		require.Equal(t, plan.Node_WINDOW, builder.qry.Nodes[nodeID].NodeType)
		require.Len(t, builder.qry.Nodes, 4)
	})
}

func TestCorrelatedPaginationValidatesUnsafeBoundaries(t *testing.T) {
	const (
		innerTag int32 = 10
		outerTag int32 = 20
	)
	intType := plan.Type{Id: int32(types.T_int32)}
	newCorr := func(typ plan.Type, depth int32) *plan.Expr {
		return &plan.Expr{
			Typ: typ,
			Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
				RelPos: outerTag,
				ColPos: 0,
				Depth:  depth,
			}},
		}
	}
	equalityPredicate := func(inner, outer *plan.Expr) *plan.Expr {
		return plan.NewFunctionExpr(plan.Type{}, &plan.ObjectRef{ObjName: "="}, []*plan.Expr{inner, outer})
	}

	tests := []struct {
		name          string
		subqueryType  plan.SubqueryRef_Type
		configureNode func(*plan.Node)
		predicates    func() []*plan.Expr
		wantError     string
	}{
		{
			name: "dynamic limit",
			configureNode: func(node *plan.Node) {
				node.Limit = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
			},
			wantError: "dynamic LIMIT in correlated subquery",
		},
		{
			name: "dynamic offset",
			configureNode: func(node *plan.Node) {
				node.Offset = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
			},
			wantError: "dynamic OFFSET in correlated subquery",
		},
		{
			name: "overflowing interval",
			configureNode: func(node *plan.Node) {
				node.Limit = makePlan2Uint64ConstExprWithType(math.MaxInt64)
				node.Offset = makePlan2Uint64ConstExprWithType(1)
			},
			wantError: "correlated LIMIT or OFFSET larger than INT64_MAX",
		},
		{
			name: "rank limit",
			configureNode: func(node *plan.Node) {
				node.RankOption = &plan.RankOption{Mode: "force"}
			},
			wantError: "correlated LIMIT with BY RANK",
		},
		{
			name: "correlated ordering",
			configureNode: func(node *plan.Node) {
				node.OrderBy = []*plan.OrderBySpec{{Expr: newCorr(intType, 1)}}
			},
			wantError: "correlated columns in ORDER BY with LIMIT",
		},
		{
			name:         "deep correlation",
			subqueryType: plan.SubqueryRef_EXISTS,
			predicates: func() []*plan.Expr {
				return []*plan.Expr{equalityPredicate(
					GetColExpr(intType, innerTag, 0), newCorr(intType, 2))}
			},
			wantError: "deeply correlated LIMIT",
		},
		{
			name: "unsupported partition type",
			predicates: func() []*plan.Expr {
				tupleType := plan.Type{Id: int32(types.T_tuple)}
				return []*plan.Expr{equalityPredicate(
					GetColExpr(tupleType, innerTag, 0), newCorr(tupleType, 1))}
			},
			wantError: "correlated LIMIT partition key type",
		},
		{
			name: "malformed sort",
			configureNode: func(node *plan.Node) {
				node.NodeType = plan.Node_SORT
				node.Children = []int32{0, 0}
			},
			wantError: "correlated LIMIT sort must have one child",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			node := &plan.Node{
				NodeId:   0,
				NodeType: plan.Node_PROJECT,
				Limit:    makePlan2Uint64ConstExprWithType(1),
			}
			if test.configureNode != nil {
				test.configureNode(node)
			}
			predicates := []*plan.Expr{equalityPredicate(
				GetColExpr(intType, innerTag, 0), newCorr(intType, 1))}
			if test.predicates != nil {
				predicates = test.predicates()
			}

			builder := newSelectBuilder(t)
			builder.qry.Nodes = []*plan.Node{node}
			builder.ctxByNode = []*BindContext{nil}
			_, err := builder.rewriteCorrelatedPagination(
				0, node, predicates, &BindContext{}, test.subqueryType, false)
			require.ErrorContains(t, err, test.wantError)
		})
	}
}

func TestCorrelatedPaginationKeepsSafeGlobalLimits(t *testing.T) {
	const outerTag int32 = 20
	intType := plan.Type{Id: int32(types.T_int32)}
	outerPredicate := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
			RelPos: outerTag,
			ColPos: 0,
			Depth:  1,
		}},
	}

	for _, test := range []struct {
		name  string
		limit uint64
	}{
		{name: "empty input", limit: 0},
		{name: "outer-only predicate", limit: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			node := &plan.Node{
				NodeId:   0,
				NodeType: plan.Node_PROJECT,
				Limit:    makePlan2Uint64ConstExprWithType(test.limit),
			}
			builder := newSelectBuilder(t)
			builder.qry.Nodes = []*plan.Node{node}
			builder.ctxByNode = []*BindContext{nil}

			nodeID, err := builder.rewriteCorrelatedPagination(
				0, node, []*plan.Expr{outerPredicate}, &BindContext{}, plan.SubqueryRef_SCALAR, true)
			require.NoError(t, err)
			require.Equal(t, int32(0), nodeID)
			require.Len(t, builder.qry.Nodes, 1)
			require.NotNil(t, node.Limit)
		})
	}
}

func TestCorrelatedPaginationRootAndDeepScalarBoundaries(t *testing.T) {
	const (
		innerTag int32 = 10
		outerTag int32 = 20
	)
	intType := plan.Type{Id: int32(types.T_int32)}
	newCorr := func(depth int32) *plan.Expr {
		return &plan.Expr{
			Typ: intType,
			Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
				RelPos: outerTag,
				ColPos: 0,
				Depth:  depth,
			}},
		}
	}
	equality := func(inner, outer *plan.Expr) *plan.Expr {
		return plan.NewFunctionExpr(plan.Type{}, &plan.ObjectRef{ObjName: "="}, []*plan.Expr{inner, outer})
	}

	t.Run("existential root rejects malformed sort", func(t *testing.T) {
		builder := newSelectBuilder(t)
		node := &plan.Node{
			NodeType: plan.Node_SORT,
			Children: []int32{0, 0},
			Limit:    makePlan2Uint64ConstExprWithType(1),
		}
		builder.qry.Nodes = []*plan.Node{{NodeType: plan.Node_TABLE_SCAN}, node}

		_, err := builder.rewriteCorrelatedPagination(1, node, []*plan.Expr{
			equality(GetColExpr(intType, innerTag, 0), newCorr(1)),
		}, &BindContext{}, plan.SubqueryRef_EXISTS, true)
		require.ErrorContains(t, err, "correlated LIMIT sort must have one child")
	})

	t.Run("deep scalar keeps its boundary for established rejection", func(t *testing.T) {
		builder := newSelectBuilder(t)
		node := &plan.Node{NodeType: plan.Node_PROJECT, Limit: makePlan2Uint64ConstExprWithType(1)}
		builder.qry.Nodes = []*plan.Node{node}

		nodeID, err := builder.rewriteCorrelatedPagination(0, node, []*plan.Expr{
			equality(GetColExpr(intType, innerTag, 0), newCorr(2)),
		}, &BindContext{}, plan.SubqueryRef_SCALAR, false)
		require.NoError(t, err)
		require.Equal(t, int32(0), nodeID)
		require.NotNil(t, node.Limit)
	})
}

func TestCorrelatedPaginationProjectionCorrelationDetection(t *testing.T) {
	const projectionTag int32 = 10
	intType := plan.Type{Id: int32(types.T_int32)}
	corr := &plan.Expr{
		Typ:  intType,
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 20, ColPos: 0, Depth: 1}},
	}
	projectedCol := GetColExpr(intType, projectionTag, 0)
	builder := newSelectBuilder(t)
	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN},
		{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{0},
			BindingTags: []int32{projectionTag},
			ProjectList: []*plan.Expr{corr},
		},
	}

	require.False(t, builder.hasCorrColThroughProjection(nil, []int32{1}))
	require.True(t, builder.hasCorrColThroughProjection(corr, []int32{1}))
	require.True(t, builder.hasCorrColThroughProjection(projectedCol, []int32{1}))
	require.True(t, builder.hasCorrColThroughProjection(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Args: []*plan.Expr{makePlan2Int64ConstExprWithType(1), corr},
	}}}, []int32{1}))
	require.True(t, builder.hasCorrColThroughProjection(&plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{
		List: []*plan.Expr{makePlan2Int64ConstExprWithType(1), corr},
	}}}, []int32{1}))
	require.True(t, builder.hasCorrColThroughProjection(&plan.Expr{Expr: &plan.Expr_W{W: &plan.WindowSpec{
		PartitionBy: []*plan.Expr{corr},
	}}}, []int32{1}))
	require.False(t, builder.hasCorrColThroughProjection(&plan.Expr{Expr: &plan.Expr_Col{}}, []int32{1}))
	require.False(t, builder.hasCorrColThroughProjection(GetColExpr(intType, projectionTag+1, 0), []int32{1}))

	projected, children, ok := builder.findProjectedExpr([]int32{1}, projectedCol.GetCol())
	require.True(t, ok)
	require.Same(t, corr, projected)
	require.Equal(t, []int32{0}, children)
	_, _, ok = builder.findProjectedExpr([]int32{1}, GetColExpr(intType, projectionTag, 1).GetCol())
	require.False(t, ok)
}

func TestCorrelatedPaginationPartitionKeyHelpers(t *testing.T) {
	const (
		innerTag int32 = 10
		outerTag int32 = 20
	)
	intType := plan.Type{Id: int32(types.T_int32)}
	inner := GetColExpr(intType, innerTag, 0)
	corr := &plan.Expr{
		Typ:  intType,
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: outerTag, ColPos: 0, Depth: 1}},
	}
	equality := func(name string, left, right *plan.Expr) *plan.Expr {
		return plan.NewFunctionExpr(plan.Type{}, &plan.ObjectRef{ObjName: name}, []*plan.Expr{left, right})
	}

	keys, ok := correlatedPaginationPartitionKeys([]*plan.Expr{equality("=", corr, inner)})
	require.True(t, ok)
	require.Len(t, keys, 1)
	require.Equal(t, inner.GetCol(), keys[0].GetCol())

	keys, ok = correlatedPaginationPartitionKeys([]*plan.Expr{corr})
	require.True(t, ok)
	require.Empty(t, keys)

	_, ok = correlatedPaginationPartitionKeys([]*plan.Expr{equality("<", inner, corr)})
	require.False(t, ok)

	require.False(t, exprHasColRef(nil))
	require.True(t, exprHasColRef(&plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{inner}}}}))
	require.True(t, exprHasColRef(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{inner}}}}))
	require.False(t, allCorrColsAtDepthOne(&plan.Expr{Expr: &plan.Expr_Corr{}}))
	require.False(t, allCorrColsAtDepthOne(&plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
		{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{Depth: 2}}},
	}}}}))
}

func TestCorrelatedLimitOffsetUsesPartitionedInterval(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT n2.N_NATIONKEY
		          FROM NATION n2
		         WHERE n2.N_REGIONKEY <=> n1.N_REGIONKEY
		         ORDER BY n2.N_NATIONKEY
		         LIMIT 2 OFFSET 1)
		  FROM NATION n1`)

	var topWindow *plan.Node
	for _, node := range reachableFlattenSubqueryNodes(logicPlan.GetQuery()) {
		require.Nil(t, node.Limit)
		require.Nil(t, node.Offset)
		if node.NodeType == plan.Node_WINDOW && len(node.WinSpecList) == 1 &&
			node.WinSpecList[0].GetW().Name == "row_number" {
			topWindow = node
		}
	}
	require.NotNil(t, topWindow)
	require.Len(t, topWindow.WinSpecList[0].GetW().PartitionBy, 1)
	require.Equal(t, "and", topWindow.FilterList[0].GetF().Func.ObjName)
}

func TestCorrelatedLimitUsesEveryEqualityKey(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT n2.N_NATIONKEY
		          FROM NATION n2
		         WHERE n2.N_REGIONKEY = n1.N_REGIONKEY
		           AND n2.N_NATIONKEY = n1.N_NATIONKEY
		         LIMIT 1)
		  FROM NATION n1`)

	var topWindow *plan.WindowSpec
	for _, node := range reachableFlattenSubqueryNodes(logicPlan.GetQuery()) {
		for _, expr := range node.WinSpecList {
			if window := expr.GetW(); window != nil && window.Name == "row_number" {
				topWindow = window
			}
		}
	}
	require.NotNil(t, topWindow)
	require.Len(t, topWindow.PartitionBy, 2)
	require.Empty(t, topWindow.OrderBy)
}

func TestCorrelatedPaginationPartitionTypeSupported(t *testing.T) {
	require.True(t, correlatedPaginationPartitionTypeSupported(types.T_int32))
	require.True(t, correlatedPaginationPartitionTypeSupported(types.T_varchar))
	require.True(t, correlatedPaginationPartitionTypeSupported(types.T_geometry32))
	require.False(t, correlatedPaginationPartitionTypeSupported(types.T_tuple))
	require.False(t, correlatedPaginationPartitionTypeSupported(types.T_any))
}

func TestCorrelatedScalarAggregateLimitIsPartitioned(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT COALESCE(MAX(n2.N_NATIONKEY), 0)
		          FROM NATION n2
		         WHERE n2.N_REGIONKEY = n1.N_REGIONKEY
		         LIMIT 1)
		  FROM NATION n1`)

	var hasWindow bool
	for _, node := range reachableFlattenSubqueryNodes(logicPlan.GetQuery()) {
		require.Nil(t, node.Limit)
		if node.NodeType == plan.Node_WINDOW {
			hasWindow = true
		}
	}
	require.True(t, hasWindow)
}

func reachableFlattenSubqueryNodes(query *plan.Query) []*plan.Node {
	if query == nil {
		return nil
	}

	visited := make(map[int32]bool)
	nodes := make([]*plan.Node, 0, len(query.Nodes))
	var visit func(int32)
	visit = func(nodeID int32) {
		if nodeID < 0 || int(nodeID) >= len(query.Nodes) || visited[nodeID] {
			return
		}
		visited[nodeID] = true
		node := query.Nodes[nodeID]
		nodes = append(nodes, node)
		for _, childID := range node.Children {
			visit(childID)
		}
	}
	for _, rootID := range query.Steps {
		visit(rootID)
	}
	return nodes
}

func TestNestedCorrelatedScalarAggregatePullsUpGroupingKey(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT MAX(n2.N_REGIONKEY)
		          FROM NATION n2
		         WHERE n2.N_REGIONKEY = (
		               SELECT MAX(n3.N_REGIONKEY)
		                 FROM NATION n3
		                WHERE n3.N_NATIONKEY = n1.N_NATIONKEY))
		  FROM NATION n1`)

	query := logicPlan.GetQuery()
	require.NotNil(t, query)
	require.Nil(t, query.Correlation, "the established aggregate decorrelation must remain a set plan")
	require.NotEmpty(t, query.Steps)

	visited := make(map[int32]bool)
	var visit func(int32)
	visit = func(nodeID int32) {
		require.GreaterOrEqual(t, nodeID, int32(0))
		require.Less(t, int(nodeID), len(query.Nodes))
		if visited[nodeID] {
			return
		}
		visited[nodeID] = true

		node := query.Nodes[nodeID]
		require.NotNil(t, node)
		for _, exprs := range [][]*plan.Expr{
			node.ProjectList,
			node.OnList,
			node.FilterList,
			node.GroupBy,
			node.AggList,
		} {
			for _, expr := range exprs {
				require.False(t, hasCorrCol(expr), "reachable %s node contains a correlated expression", node.NodeType)
			}
		}
		for _, orderBy := range node.OrderBy {
			require.False(t, hasCorrCol(orderBy.Expr), "reachable SORT contains a correlated expression")
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}

	for _, rootID := range query.Steps {
		visit(rootID)
	}
}

func TestNestedCorrelatedAffineSumAggregatePullsUpGroupingKey(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT MAX(n2.N_REGIONKEY)
		          FROM NATION n2
		         WHERE (n2.N_REGIONKEY > 0) = (
		               SELECT SUM(n3.N_REGIONKEY + 3) =
		                      COALESCE(SUM(n3.N_REGIONKEY + 1), SUM(n3.N_REGIONKEY + 2), 0)
		                 FROM NATION n3
		                WHERE n3.N_NATIONKEY = n1.N_NATIONKEY
		         ))
		  FROM NATION n1`)
	require.Equal(t, 2, countPlanFunctionCalls(logicPlan, "sum"),
		"the correlated consumer must retain the two-anchor affine plan")
	assertReachablePlanHasNoCorrelatedExpr(t, logicPlan.GetQuery())
}

func TestNullPropagatesFromAggregateThroughAffineArithmetic(t *testing.T) {
	builder := newSelectBuilder(t)
	aggregateType := plan.Type{Id: int32(types.T_decimal128), Width: 38}
	anchor0 := GetColExpr(aggregateType, 11, 0)
	anchor1 := GetColExpr(aggregateType, 11, 1)

	difference := mustBindFunction(t, builder.GetContext(), "-", []*plan.Expr{DeepCopyExpr(anchor1), DeepCopyExpr(anchor0)})
	scaled := mustBindFunction(t, builder.GetContext(), "*", []*plan.Expr{difference, makePlan2Int64ConstExprWithType(3)})
	derived := mustBindFunction(t, builder.GetContext(), "+", []*plan.Expr{DeepCopyExpr(anchor0), scaled})
	require.True(t, nullPropagatesFromAggregate(derived, 11))

	coalesce := mustBindFunction(t, builder.GetContext(), "coalesce", []*plan.Expr{DeepCopyExpr(anchor0), DeepCopyExpr(anchor1)})
	require.False(t, nullPropagatesFromAggregate(coalesce, 11),
		"a NULL-observing consumer must remain a decorrelation barrier")

	division := mustBindFunction(t, builder.GetContext(), "/", []*plan.Expr{DeepCopyExpr(anchor0), makePlan2Int64ConstExprWithType(1)})
	require.False(t, nullPropagatesFromAggregate(division, 11),
		"the proof must not expand to unaudited strict arithmetic")
	require.False(t, nullPropagatesFromAggregate(
		GetColExpr(aggregateType, 12, 0), 11))
}

func TestTransparentCorrelatedDerivedTableChain(t *testing.T) {
	for _, tt := range []struct {
		name     string
		sql      string
		wantKeys int
	}{
		{
			name:     "one projection",
			wantKeys: 1,
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY) d1)
			         FROM NATION n1`,
		},
		{
			name:     "aliases reorder and local filter",
			wantKeys: 1,
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT d1.region_alias, d1.nation_alias
			                         FROM (SELECT n2.N_NATIONKEY AS nation_alias,
			                                      n2.N_REGIONKEY AS region_alias
			                                 FROM NATION n2
			                                WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                                  AND n2.N_NATIONKEY >= 0) d1) d2)
			         FROM NATION n1`,
		},
		{
			name:     "multiple correlation keys",
			wantKeys: 2,
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                          AND n1.N_NATIONKEY = n2.N_NATIONKEY) d1)
			         FROM NATION n1`,
		},
		{
			name:     "reverse correlation operands",
			wantKeys: 1,
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n2.N_REGIONKEY = n1.N_REGIONKEY) d1)
			         FROM NATION n1`,
		},
		{
			name:     "prisma json aggregate shape",
			wantKeys: 1,
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COALESCE(JSON_ARRAYAGG(__prisma_data__), CONVERT('[]', JSON))
			                 FROM (SELECT d3.__prisma_data__
			                         FROM (SELECT JSON_OBJECT('id', d2.N_NATIONKEY,
			                                                  'name', d2.N_NAME,
			                                                  'regionId', d2.N_REGIONKEY) AS __prisma_data__
			                                 FROM (SELECT n2.*
			                                         FROM NATION n2
			                                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY) d2) d3) d4)
			         FROM NATION n1`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, tt.sql)

			query := logicPlan.GetQuery()
			require.NotNil(t, query)
			var scalarJoin *plan.Node
			for _, node := range query.Nodes {
				if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_LEFT {
					scalarJoin = node
					break
				}
			}
			require.NotNil(t, scalarJoin)
			require.Len(t, scalarJoin.OnList, tt.wantKeys)
			assertReachablePlanHasNoCorrelatedExpr(t, query)
		})
	}
}

func TestCorrelatedDerivedTableLexicalVisibility(t *testing.T) {
	for _, tt := range []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "same FROM scope",
			wantErr: "missing FROM-clause entry for table 'n1'",
			sql: `SELECT n1.N_NATIONKEY
			         FROM NATION n1
			         JOIN (SELECT n2.N_NATIONKEY
			                 FROM NATION n2
			                WHERE n1.N_REGIONKEY = n2.N_REGIONKEY) d ON TRUE`,
		},
		{
			name: "join inside derived table",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2 JOIN REGION r
			                           ON n2.N_REGIONKEY = r.R_REGIONKEY
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name: "correlation in derived projection",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n1.N_REGIONKEY
			                         FROM NATION n2) d)
			         FROM NATION n1`,
		},
		{
			name: "group by",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_REGIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                        GROUP BY n2.N_REGIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name: "having",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_REGIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                        GROUP BY n2.N_REGIONKEY
			                       HAVING COUNT(*) > 0) d)
			         FROM NATION n1`,
		},
		{
			name: "distinct",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT DISTINCT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name: "window",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT ROW_NUMBER() OVER (ORDER BY n2.N_NATIONKEY) AS rn
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name: "set operation",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                       UNION ALL
			                       SELECT r.R_REGIONKEY
			                         FROM REGION r
			                        WHERE n1.N_REGIONKEY = r.R_REGIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name: "order by",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                        ORDER BY n2.N_NATIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name: "limit and offset",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                        LIMIT 1 OFFSET 1) d)
			         FROM NATION n1`,
		},
		{
			name: "or correlation",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                           OR n2.N_NATIONKEY = 0) d)
			         FROM NATION n1`,
		},
		{
			name: "non equality correlation",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY < n2.N_REGIONKEY) d)
			         FROM NATION n1`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, err := runOneStmt(newTestOptimizer(t), t, tt.sql)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, p.GetQuery().ValidateCorrelation())
		})
	}
}

func TestCorrelatedDerivedTableForwardsDeepAncestor(t *testing.T) {
	immediateParent := `SELECT n1.N_NATIONKEY
		FROM NATION n1
		WHERE EXISTS (
			SELECT 1 FROM NATION n2
			WHERE n2.N_NATIONKEY = n1.N_NATIONKEY
				AND EXISTS (
					SELECT 1 FROM (
						SELECT n3.N_NATIONKEY FROM NATION n3
						WHERE n3.N_REGIONKEY = n2.N_REGIONKEY
					) d
				)
		)`
	mustPlanSQL(t, immediateParent)

	for _, tt := range []namedSQL{
		{"empty intermediate scope",
			`SELECT n1.N_NATIONKEY
				FROM NATION n1
				WHERE EXISTS (
					SELECT 1
					WHERE EXISTS (
						SELECT 1 FROM (
							SELECT n3.N_NATIONKEY FROM NATION n3
							WHERE n3.N_NATIONKEY = n1.N_NATIONKEY
						) d
					)
				)`},
		{"empty then non-empty intermediate scopes",
			`SELECT n1.N_NATIONKEY
				FROM NATION n1
				WHERE EXISTS (
					SELECT 1
					WHERE EXISTS (
						SELECT 1 FROM NATION n2
						WHERE EXISTS (
							SELECT 1 FROM (
								SELECT n3.N_NATIONKEY FROM NATION n3
								WHERE n3.N_NATIONKEY = n1.N_NATIONKEY
							) d
						)
					)
				)`},
		{"non-empty then empty intermediate scopes",
			`SELECT n1.N_NATIONKEY
				FROM NATION n1
				WHERE EXISTS (
					SELECT 1 FROM NATION n2
					WHERE EXISTS (
						SELECT 1
						WHERE EXISTS (
							SELECT 1 FROM (
								SELECT n3.N_NATIONKEY FROM NATION n3
								WHERE n3.N_REGIONKEY = n2.N_REGIONKEY
							) d
						)
					)
				)`},
		{"grandparent only",
			`SELECT n1.N_NATIONKEY
				FROM NATION n1
				WHERE EXISTS (
					SELECT 1 FROM NATION n2
					WHERE n2.N_NATIONKEY = n1.N_NATIONKEY
						AND EXISTS (
							SELECT 1 FROM (
								SELECT n3.N_NATIONKEY FROM NATION n3
								WHERE n3.N_NATIONKEY = n1.N_NATIONKEY
							) d
						)
				)`},
		{"mixed immediate and grandparent",
			`SELECT n1.N_NATIONKEY
				FROM NATION n1
				WHERE EXISTS (
					SELECT 1 FROM NATION n2
					WHERE n2.N_NATIONKEY = n1.N_NATIONKEY
						AND EXISTS (
							SELECT 1 FROM (
								SELECT n3.N_NATIONKEY FROM NATION n3
								WHERE n3.N_REGIONKEY = n2.N_REGIONKEY
									AND n3.N_NATIONKEY = n1.N_NATIONKEY
							) d
						)
				)`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := mustPlanSQL(t, tt.sql)
			require.NoError(t, p.GetQuery().ValidateCorrelation())
		})
	}
}

func TestTransparentCorrelatedDerivedTableNormalizationIsAtomic(t *testing.T) {
	const outerTag int32 = 41

	newBuilder := func(nodes []*plan.Node) *QueryBuilder {
		builder := newSelectBuilder(t)
		builder.qry.Nodes = nodes
		return builder
	}
	newNodes := func(corr *plan.CorrColRef, tail *plan.Node) []*plan.Node {
		return []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN},
			{
				NodeType:   plan.Node_FILTER,
				Children:   []int32{2},
				FilterList: []*plan.Expr{newTransparentDerivedEquality(corr, 42)},
			},
			tail,
			{
				NodeType:    plan.Node_PROJECT,
				Children:    []int32{1},
				ProjectList: []*plan.Expr{newFlattenSubqueryTestColExpr(42)},
			},
		}
	}

	t.Run("unsupported tail leaves depth and context unchanged", func(t *testing.T) {
		corr := &plan.CorrColRef{RelPos: outerTag, Depth: 2}
		nodes := newNodes(corr, &plan.Node{NodeType: plan.Node_SORT, Children: []int32{0}})
		ctx := NewBindContext(nil, nil)
		err := newBuilder(nodes).normalizeTransparentCorrelatedDerivedTable(3, ctx)
		require.ErrorContains(t, err, "correlated subquery in FROM clause is not yet implemented")
		require.Equal(t, int32(2), corr.Depth)
		require.False(t, ctx.isCorrelated)
	})

	t.Run("scan block filter remains unsupported and atomic", func(t *testing.T) {
		corr := &plan.CorrColRef{RelPos: outerTag, Depth: 2}
		nodes := newNodes(corr, &plan.Node{NodeType: plan.Node_TABLE_SCAN})
		nodes[1].Children[0] = 0
		nodes[0].BlockFilterList = []*plan.Expr{newTransparentDerivedEquality(corr, 42)}
		ctx := NewBindContext(nil, nil)
		err := newBuilder(nodes).normalizeTransparentCorrelatedDerivedTable(3, ctx)
		require.ErrorContains(t, err, "correlated subquery in FROM clause is not yet implemented")
		require.Equal(t, int32(2), corr.Depth)
		require.False(t, ctx.isCorrelated)
	})

	t.Run("same scope remains non lateral", func(t *testing.T) {
		corr := &plan.CorrColRef{RelPos: outerTag, Depth: 1}
		nodes := newNodes(corr, &plan.Node{NodeType: plan.Node_TABLE_SCAN})
		nodes[1].Children[0] = 0
		ctx := NewBindContext(nil, nil)
		ctx.bindingByTag[outerTag] = nil
		err := newBuilder(nodes).normalizeTransparentCorrelatedDerivedTable(3, ctx)
		require.ErrorContains(t, err, "correlated subquery in FROM clause is not yet implemented")
		require.Equal(t, int32(1), corr.Depth)
		require.False(t, ctx.isCorrelated)
	})

	t.Run("ancestor correlation propagates through binderless scope", func(t *testing.T) {
		corr := &plan.CorrColRef{RelPos: outerTag, Depth: 1}
		nodes := newNodes(corr, &plan.Node{NodeType: plan.Node_TABLE_SCAN})
		nodes[1].Children[0] = 0
		ctx := NewBindContext(nil, nil)
		require.NoError(t, newBuilder(nodes).normalizeTransparentCorrelatedDerivedTable(3, ctx))
		require.Equal(t, int32(1), corr.Depth)
		require.True(t, ctx.isCorrelated)
	})

	t.Run("repeated ancestor reference decrements depth exactly once", func(t *testing.T) {
		corr := &plan.CorrColRef{RelPos: outerTag, Depth: 2}
		nodes := newNodes(corr, &plan.Node{NodeType: plan.Node_TABLE_SCAN})
		nodes[1].Children[0] = 0
		nodes[1].FilterList = append(nodes[1].FilterList, newTransparentDerivedEquality(corr, 42))
		ancestor := NewBindContext(nil, nil)
		ancestor.bindingByTag[outerTag] = nil
		ctx := NewBindContext(nil, ancestor)
		require.NoError(t, newBuilder(nodes).normalizeTransparentCorrelatedDerivedTable(3, ctx))
		require.Equal(t, int32(1), corr.Depth)
		require.True(t, ctx.isCorrelated)
	})

	t.Run("binder-backed empty ancestor is forwarded", func(t *testing.T) {
		corr := &plan.CorrColRef{RelPos: outerTag, Depth: 3}
		nodes := newNodes(corr, &plan.Node{NodeType: plan.Node_TABLE_SCAN})
		nodes[1].Children[0] = 0
		builder := newBuilder(nodes)
		owner := NewBindContext(nil, nil)
		owner.bindingByTag[outerTag] = nil
		emptyQuery := NewBindContext(nil, owner)
		emptyQuery.binder = NewWhereBinder(builder, emptyQuery)
		ctx := NewBindContext(nil, emptyQuery)
		err := builder.normalizeTransparentCorrelatedDerivedTable(3, ctx)
		require.NoError(t, err)
		require.Equal(t, int32(3), corr.Depth)
		require.True(t, ctx.isCorrelated)
	})

	t.Run("deeper ancestor is forwarded", func(t *testing.T) {
		corr := &plan.CorrColRef{RelPos: outerTag, Depth: 3}
		nodes := newNodes(corr, &plan.Node{NodeType: plan.Node_TABLE_SCAN})
		nodes[1].Children[0] = 0
		owner := NewBindContext(nil, nil)
		owner.bindingByTag[outerTag] = nil
		intermediate := NewBindContext(nil, owner)
		intermediate.bindingByTag[42] = nil
		ctx := NewBindContext(nil, intermediate)
		err := newBuilder(nodes).normalizeTransparentCorrelatedDerivedTable(3, ctx)
		require.NoError(t, err)
		require.Equal(t, int32(3), corr.Depth)
		require.True(t, ctx.isCorrelated)
	})
}

func TestNestedCorrelatedScalarUsesDependentPrograms(t *testing.T) {
	for _, sql := range []string{
		`SELECT n1.N_NATIONKEY,
		        (SELECT MAX(n2.N_REGIONKEY)
		           FROM NATION n2
		          WHERE n2.N_REGIONKEY = (
		                SELECT n3.N_REGIONKEY
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY))
		   FROM NATION n1`,
		`SELECT n1.N_NATIONKEY,
		        (SELECT MAX(n2.N_REGIONKEY)
		           FROM NATION n2
		          WHERE n2.N_REGIONKEY = (
		                SELECT COUNT(*)
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY))
		   FROM NATION n1`,
		`SELECT n1.N_NATIONKEY,
		        (SELECT MAX(n2.N_REGIONKEY)
		           FROM NATION n2
		          WHERE n2.N_REGIONKEY = (
		                SELECT APPROX_COUNT(n3.N_REGIONKEY)
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY))
		   FROM NATION n1`,
		`SELECT n1.N_NATIONKEY,
		        (SELECT MAX(n2.N_REGIONKEY)
		           FROM NATION n2
		          WHERE n2.N_REGIONKEY = (
		                SELECT APPROX_COUNT_DISTINCT(n3.N_REGIONKEY)
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY))
		   FROM NATION n1`,
		`SELECT n1.N_NATIONKEY,
		        (SELECT COUNT(COALESCE((
		                SELECT MAX(n3.N_REGIONKEY)
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY), 0))
		           FROM NATION n2)
		   FROM NATION n1`,
		`SELECT n1.N_NATIONKEY,
		        (SELECT MAX(n2.N_REGIONKEY)
		           FROM NATION n2
		          WHERE n2.N_REGIONKEY = COALESCE((
		                SELECT MAX(n3.N_REGIONKEY)
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY), 0))
		   FROM NATION n1`,
		`SELECT n1.N_NATIONKEY,
		        (SELECT MAX(n2.N_REGIONKEY)
		           FROM NATION n2
		          WHERE n2.N_REGIONKEY = (
		                SELECT COALESCE(MAX(n3.N_REGIONKEY), 0)
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY))
		   FROM NATION n1`,
		`SELECT n1.N_NATIONKEY,
		        (SELECT MAX(n2.N_REGIONKEY)
		           FROM NATION n2
		          WHERE n2.N_REGIONKEY = (
		                SELECT MAX(n3.N_REGIONKEY)
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY
		                 LIMIT 1))
		   FROM NATION n1`,
		`SELECT n1.N_NATIONKEY,
		        (SELECT MAX(n2.N_REGIONKEY)
		           FROM NATION n2
		          WHERE n2.N_REGIONKEY = (
		                SELECT MAX(n3.N_REGIONKEY)
		                  FROM NATION n3
		                 WHERE n3.N_NATIONKEY = n1.N_NATIONKEY
		                 LIMIT 1 OFFSET 1))
		   FROM NATION n1`,
	} {
		p := mustPlanSQL(t, sql)
		require.NotNil(t, p.GetQuery().Correlation)
		require.NoError(t, p.GetQuery().ValidateCorrelation())
	}
}

func TestInSubqueryJoinShapePreservesThreeValuedSemantics(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		want       plan.Node_JoinType
		forbidMark bool
	}{
		{
			name:       "where in becomes semi join",
			sql:        "select n_name from tpch.nation where n_regionkey in (select r_regionkey from tpch.region)",
			want:       plan.Node_SEMI,
			forbidMark: true,
		},
		{
			name:       "non-null where not in becomes anti join",
			sql:        "select n_name from tpch.nation where n_regionkey not in (select r_regionkey from tpch.region)",
			want:       plan.Node_ANTI,
			forbidMark: true,
		},
		{
			name: "projected in keeps mark result",
			sql:  "select n_regionkey in (select r_regionkey from tpch.region) from tpch.nation",
			want: plan.Node_MARK,
		},
		{
			name: "nullable where not in keeps null-aware mark result",
			sql:  "select n_name from tpch.nation where n_comment not in (select r_comment from tpch.region)",
			want: plan.Node_MARK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, tt.sql)

			query := logicPlan.GetQuery()
			require.NotNil(t, query)
			require.Truef(t, hasJoinType(query, tt.want), "expected %s join in plan", tt.want)
			if tt.forbidMark {
				require.False(t, hasJoinType(query, plan.Node_MARK))
			}
		})
	}
}

func TestFilteringOrOfExistsUsesOneUnionSemiJoin(t *testing.T) {
	tests := []namedSQL{
		{"different inner relations",
			`select n.n_name from tpch.nation n where
				exists (select 1 from tpch.region r where r.r_regionkey = n.n_regionkey) or
				exists (select 1 from tpch.nation n2 where n2.n_regionkey = n.n_regionkey)`},
		{"composite correlation key",
			`select n.n_name from tpch.nation n where
				exists (select 1 from tpch.nation n2 where
					n2.n_regionkey = n.n_regionkey and n2.n_name = n.n_name) or
				exists (select 1 from tpch.nation n3 where
					n3.n_regionkey = n.n_regionkey and n3.n_name = n.n_name)`},
		{"three branches",
			`select n.n_name from tpch.nation n where
				exists (select 1 from tpch.region r where r.r_regionkey = n.n_regionkey) or
				exists (select 1 from tpch.nation n2 where n2.n_regionkey = n.n_regionkey) or
				exists (select 1 from tpch.nation n3 where n3.n_regionkey = n.n_regionkey)`},
		{"independent disjunctions",
			`select n.n_name from tpch.nation n where (
				exists (select 1 from tpch.region r1 where r1.r_regionkey = n.n_regionkey) or
				exists (select 1 from tpch.nation n2 where n2.n_regionkey = n.n_regionkey)
			) and (
				exists (select 1 from tpch.nation n3 where n3.n_nationkey = n.n_nationkey) or
				exists (select 1 from tpch.nation n4 where n4.n_nationkey = n.n_nationkey)
			)`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, tt.sql)

			query := logicPlan.GetQuery()
			require.NotNil(t, query)
			require.True(t, reachablePlanHasNodeType(query, plan.Node_UNION_ALL))
			require.True(t, reachablePlanHasJoinType(query, plan.Node_SEMI))
			require.False(t, reachablePlanHasJoinType(query, plan.Node_MARK),
				"a filtering disjunction of positive EXISTS must not retain large marker builds")
		})
	}
}

func TestFilteringOrOfExistsRewriteControls(t *testing.T) {
	tests := []namedSQL{
		{"different outer keys",
			`select n.n_name from tpch.nation n where
				exists (select 1 from tpch.region r1 where r1.r_regionkey = n.n_regionkey) or
				exists (select 1 from tpch.region r2 where r2.r_regionkey = n.n_nationkey)`},
		{"negative existential",
			`select n.n_name from tpch.nation n where
				exists (select 1 from tpch.region r1 where r1.r_regionkey = n.n_regionkey) or
				not exists (select 1 from tpch.region r2 where r2.r_regionkey = n.n_regionkey)`},
		{"non equality correlation",
			`select n.n_name from tpch.nation n where
				exists (select 1 from tpch.region r1 where r1.r_regionkey = n.n_regionkey) or
				exists (select 1 from tpch.region r2 where r2.r_regionkey > n.n_regionkey)`},
		{"projected boolean",
			`select
				exists (select 1 from tpch.region r1 where r1.r_regionkey = n.n_regionkey) or
				exists (select 1 from tpch.region r2 where r2.r_regionkey = n.n_regionkey)
			from tpch.nation n`},
		{"three valued in",
			`select n.n_name from tpch.nation n where
				n.n_regionkey in (select r1.r_regionkey from tpch.region r1) or
				n.n_regionkey in (select r2.r_regionkey from tpch.region r2)`},
		{"volatile branch predicate",
			`select n.n_name from tpch.nation n where
				exists (select 1 from tpch.region r1 where
					r1.r_regionkey = n.n_regionkey and rand() > 0.5) or
				exists (select 1 from tpch.region r2 where r2.r_regionkey = n.n_regionkey)`},
		{"fallible projected key",
			`select n.n_name from tpch.nation n where
				exists (select 1 from tpch.region r1 where
					hll_cardinality(cast(r1.r_comment as varbinary)) = n.n_regionkey) or
				exists (select 1 from tpch.region r2 where
					hll_cardinality(cast(r2.r_comment as varbinary)) = n.n_regionkey)`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, tt.sql)
			query := logicPlan.GetQuery()
			require.True(t, reachablePlanHasJoinType(query, plan.Node_MARK))
			require.False(t, reachablePlanHasNodeType(query, plan.Node_UNION_ALL))
		})
	}
}

func TestFallibleExistsPredicateKeepsIsTrueBarrier(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		want      int32
	}{
		{"direct fallible key", `select exists (select 1 from tpch.region r where hll_cardinality(cast(r.r_comment as varbinary)) = n.n_regionkey) from tpch.nation n`, function.ISTRUE},
		{"sorted fallible key", `select exists (select r.r_regionkey from tpch.region r where hll_cardinality(cast(r.r_comment as varbinary)) = n.n_regionkey order by r.r_regionkey) from tpch.nation n`, function.ISTRUE},
		{"derived sorted fallible key", `select exists (select d.k from (select r.r_regionkey as k, hll_cardinality(cast(r.r_comment as varbinary)) as v from tpch.region r) d where d.v = n.n_regionkey order by d.k) from tpch.nation n`, function.ISTRUE},
		{"sorted non-null fallible key", `select exists (select r.r_regionkey from tpch.region r where coalesce(hll_cardinality(cast(r.r_comment as varbinary)), 0) = coalesce(n.n_regionkey, 0) order by r.r_regionkey) from tpch.nation n`, function.ISTRUE},
		{"sorted stored key", `select exists (select r.r_regionkey from tpch.region r where r.r_regionkey = n.n_regionkey order by r.r_regionkey) from tpch.nation n`, function.EQUAL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, tc.sql)
			var mark *plan.Node
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_MARK {
					mark = node
					break
				}
			}
			require.NotNil(t, mark)
			require.Len(t, mark.OnList, 1)
			condition := mark.OnList[0].GetF()
			require.NotNil(t, condition)
			funcID, _ := function.DecodeOverloadID(condition.Func.GetObj())
			require.Equal(t, tc.want, funcID, "only proven-total existential keys may be exposed")
		})
	}
}

func TestExistentialKeyOriginsAreTotalAndReadOnly(t *testing.T) {
	col := func(tag int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag}}}
	}
	for _, tc := range []struct {
		name       string
		mutate     func(*plan.Query)
		key, input int32
		want       bool
	}{
		{"unreferenced fallible slot", nil, 30, 4, true},
		{"referenced fallible slot", func(q *plan.Query) { q.Nodes[2].ProjectList[0] = q.Nodes[2].ProjectList[1] }, 30, 4, false},
		{"distinct forwarding", func(q *plan.Query) { q.Nodes[3].NodeType = plan.Node_DISTINCT }, 30, 4, true},
		{"partition forwarding", func(q *plan.Query) { q.Nodes[3].NodeType = plan.Node_PARTITION }, 30, 4, true},
		{"join forwarding", func(q *plan.Query) {
			q.Nodes = append(q.Nodes, &plan.Node{NodeType: plan.Node_JOIN, Children: []int32{4, 1}})
		}, 30, 5, true},
		{"unknown producer", func(q *plan.Query) {
			q.Nodes = append(q.Nodes, &plan.Node{NodeType: plan.Node_AGG, BindingTags: []int32{40}, Children: []int32{4}})
		}, 40, 5, false},
		{"unknown tag", nil, 99, 4, false},
		{"origin cycle", func(q *plan.Query) { q.Nodes[2].ProjectList[0] = col(30) }, 30, 4, false},
		{"input cycle", func(q *plan.Query) { q.Nodes[3].Children[0] = 4 }, 30, 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &plan.Query{Nodes: []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{10}, TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Typ: col(10).Typ}}}},
				{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{11}, TableDef: &plan.TableDef{Cols: []*plan.ColDef{{Typ: col(11).Typ}}}},
				{NodeType: plan.Node_PROJECT, BindingTags: []int32{20}, Children: []int32{1}, ProjectList: []*plan.Expr{col(11), {Typ: col(11).Typ, Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "fallible"}}}}}},
				{NodeType: plan.Node_SORT, Children: []int32{2}},
				{NodeType: plan.Node_PROJECT, BindingTags: []int32{30}, Children: []int32{3}, ProjectList: []*plan.Expr{col(20)}},
			}}
			if tc.mutate != nil {
				tc.mutate(q)
			}
			predicate := mustBindFunction(t, context.Background(), "=", []*plan.Expr{col(10), col(tc.key)})
			before, err := q.Marshal()
			require.NoError(t, err)
			predBefore, err := predicate.Marshal()
			require.NoError(t, err)
			builder := &QueryBuilder{qry: q}
			require.Equal(t, tc.want, builder.existentialJoinPredicatesAreTotal([]*plan.Expr{predicate}, 0, tc.input))
			// Both sides must be inspected, independent of input ordering.
			require.Equal(t, tc.want, builder.existentialJoinPredicatesAreTotal([]*plan.Expr{predicate}, tc.input, 0))
			after, err := q.Marshal()
			require.NoError(t, err)
			require.Equal(t, before, after)
			predAfter, err := predicate.Marshal()
			require.NoError(t, err)
			require.Equal(t, predBefore, predAfter)
		})
	}
}

func TestNullableNotExistsJoinPredicateNormalization(t *testing.T) {
	const correlatedNotExists = `not exists (
		select 1 from tpch.region r where r.r_comment = n.n_comment
	)`

	t.Run("filtering anti join exposes equality", func(t *testing.T) {
		logicPlan := mustPlanSQL(t, "select n.n_nationkey from tpch.nation n where "+correlatedNotExists)

		var anti *plan.Node
		for _, node := range logicPlan.GetQuery().Nodes {
			if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_ANTI {
				anti = node
				break
			}
		}
		require.NotNil(t, anti)
		require.Len(t, anti.OnList, 1)
		condition := anti.OnList[0].GetF()
		require.NotNil(t, condition)
		require.True(t, IsEqualFunc(condition.Func.GetObj()),
			"ANTI join must expose its equality as a hash key")
	})

	t.Run("projected mark join exposes equality and totalizes marker", func(t *testing.T) {
		logicPlan := mustPlanSQL(t, "select "+correlatedNotExists+" from tpch.nation n")

		var mark *plan.Node
		for _, node := range logicPlan.GetQuery().Nodes {
			if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_MARK {
				mark = node
				break
			}
		}
		require.NotNil(t, mark)
		require.True(t, mark.MarkExistenceOnly)
		require.True(t, DeepCopyNode(mark).MarkExistenceOnly)
		require.Len(t, mark.OnList, 1)
		equality := mark.OnList[0].GetF()
		require.NotNil(t, equality)
		require.True(t, IsEqualFunc(equality.Func.GetObj()),
			"existential equality must remain visible to hash MARK lowering")

		var containsIsTrue func(*plan.Expr) bool
		containsIsTrue = func(expr *plan.Expr) bool {
			fn := expr.GetF()
			if fn == nil || fn.Func == nil {
				return false
			}
			funcID, _ := function.DecodeOverloadID(fn.Func.GetObj())
			if funcID == function.ISTRUE {
				return true
			}
			for _, arg := range fn.Args {
				if containsIsTrue(arg) {
					return true
				}
			}
			return false
		}
		totalized := false
		for _, node := range logicPlan.GetQuery().Nodes {
			for _, expr := range append(append([]*plan.Expr{}, node.ProjectList...), node.FilterList...) {
				totalized = totalized || containsIsTrue(expr)
			}
		}
		require.True(t, totalized, "projected NOT EXISTS must convert a NULL marker to FALSE before negation")
	})
}

func TestDirectCorrelatedScalarProjectionUsesMatchMarker(t *testing.T) {
	for _, tt := range []struct {
		name         string
		subquery     string
		joinType     plan.Node_JoinType
		wantTruePred bool
	}{
		{
			name:     "direct",
			subquery: "select n.n_regionkey from tpch.region r where r.r_regionkey > n.n_regionkey",
			joinType: plan.Node_SINGLE,
		},
		{
			name:     "order by",
			subquery: "select n.n_regionkey from tpch.region r where r.r_regionkey > n.n_regionkey order by r.r_regionkey",
			joinType: plan.Node_SINGLE,
		},
		{
			name:     "literal limit two",
			subquery: "select n.n_regionkey from tpch.region r where r.r_regionkey > n.n_regionkey limit 2",
			joinType: plan.Node_SINGLE,
		},
		{
			name:     "order by limit two",
			subquery: "select n.n_regionkey from tpch.region r where r.r_regionkey > n.n_regionkey order by r.r_regionkey limit 2",
			joinType: plan.Node_SINGLE,
		},
		{
			name:     "distinct",
			subquery: "select distinct n.n_regionkey from tpch.region r where r.r_regionkey > n.n_regionkey",
			joinType: plan.Node_MARK,
		},
		{
			name:         "predicate-free distinct",
			subquery:     "select distinct n.n_regionkey from tpch.region r",
			joinType:     plan.Node_MARK,
			wantTruePred: true,
		},
		{
			name:     "order by limit one",
			subquery: "select n.n_regionkey from tpch.region r where r.r_regionkey > n.n_regionkey order by r.r_regionkey limit 1",
			joinType: plan.Node_MARK,
		},
		{
			name:         "predicate-free limit one",
			subquery:     "select n.n_regionkey from tpch.region r limit 1",
			joinType:     plan.Node_MARK,
			wantTruePred: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, "select n.*, ("+tt.subquery+") as x from tpch.nation n")

			query := logicPlan.GetQuery()
			require.NotNil(t, query)

			var scalarJoin *plan.Node
			hasCase := false
			for _, node := range query.Nodes {
				for _, expr := range node.ProjectList {
					require.False(t, hasCorrCol(expr), "executable PROJECT contains a correlated expression")
					if f := expr.GetF(); f != nil && f.Func.GetObjName() == "case" {
						hasCase = true
						require.Len(t, f.Args, 3)
					}
				}
				for _, expr := range node.OnList {
					require.False(t, hasCorrCol(expr), "executable JOIN contains a correlated expression")
				}
				for _, expr := range node.FilterList {
					require.False(t, hasCorrCol(expr), "executable FILTER contains a correlated expression")
				}
				for _, orderBy := range node.OrderBy {
					require.False(t, hasCorrCol(orderBy.Expr), "executable SORT contains a correlated expression")
				}
				if node.NodeType == plan.Node_JOIN && node.JoinType == tt.joinType {
					scalarJoin = node
				}
			}

			require.NotNil(t, scalarJoin)
			require.Len(t, scalarJoin.Children, 2)
			if tt.wantTruePred {
				require.NotEmpty(t, scalarJoin.OnList)
				pred := scalarJoin.OnList[0].GetLit()
				require.NotNil(t, pred)
				require.True(t, pred.GetBval())
			}
			rightProject := query.Nodes[scalarJoin.Children[1]]
			require.Equal(t, plan.Node_PROJECT, rightProject.NodeType)
			require.NotEmpty(t, rightProject.ProjectList)
			require.Nil(t, rightProject.Limit)
			if tt.joinType == plan.Node_SINGLE {
				marker := rightProject.ProjectList[0].GetLit()
				require.NotNil(t, marker)
				require.True(t, marker.GetBval())
			}
			require.True(t, hasCase)
		})
	}
}

func TestCorrelatedScalarAggregateProjectionRunsAfterJoin(t *testing.T) {
	logicPlan := mustPlanSQL(t, "select n.n_nationkey, (select coalesce(sum(r.r_regionkey), 0) from tpch.region r where r.r_regionkey = n.n_regionkey) as total from tpch.nation n")

	query := logicPlan.GetQuery()
	require.NotNil(t, query)

	var rightAggregate *plan.Node
	for _, node := range query.Nodes {
		if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_LEFT || len(node.Children) != 2 {
			continue
		}
		candidate := query.Nodes[node.Children[1]]
		if candidate.NodeType != plan.Node_AGG || len(candidate.AggList) == 0 {
			continue
		}
		rightAggregate = candidate
		break
	}

	require.NotNil(t, rightAggregate)
	require.Equal(t, "sum", rightAggregate.AggList[0].GetF().Func.GetObjName())
	assertReachablePlanHasNoCorrelatedExpr(t, query)
}

func TestCorrelatedDistinctAggregateProjectionRunsAfterJoin(t *testing.T) {
	for _, test := range []struct {
		name      string
		aggregate string
	}{
		{name: "count", aggregate: "count(distinct r.r_name)"},
		{name: "sum", aggregate: "sum(distinct r.r_regionkey)"},
		{name: "avg", aggregate: "avg(distinct r.r_regionkey)"},
		{name: "group concat", aggregate: "group_concat(distinct r.r_name order by r.r_name)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, "select n.n_nationkey, (select "+test.aggregate+
				" from tpch.region r where r.r_regionkey = n.n_regionkey) from tpch.nation n")
			require.True(t, hasCorrelatedAggregatePostJoinProjection(logicPlan.GetQuery()))
			assertReachablePlanHasNoCorrelatedExpr(t, logicPlan.GetQuery())
		})
	}
}

func assertReachablePlanHasNoCorrelatedExpr(t *testing.T, query *plan.Query) {
	t.Helper()
	visited := make(map[int32]bool)
	var visit func(int32)
	visit = func(nodeID int32) {
		if visited[nodeID] {
			return
		}
		visited[nodeID] = true
		node := query.Nodes[nodeID]
		exprs := make([]*plan.Expr, 0, len(node.ProjectList)+len(node.FilterList)+len(node.OnList)+len(node.GroupBy)+len(node.AggList)+len(node.WinSpecList)+2)
		exprs = append(exprs, node.ProjectList...)
		exprs = append(exprs, node.FilterList...)
		exprs = append(exprs, node.OnList...)
		exprs = append(exprs, node.GroupBy...)
		exprs = append(exprs, node.AggList...)
		for _, windowExpr := range node.WinSpecList {
			window := windowExpr.GetW()
			require.NotNil(t, window, "reachable WINDOW node %d has a non-window expression", nodeID)
			exprs = append(exprs, window.WindowFunc)
			exprs = append(exprs, window.PartitionBy...)
			for _, order := range window.OrderBy {
				if order != nil {
					exprs = append(exprs, order.Expr)
				}
			}
		}
		for _, order := range node.OrderBy {
			if order != nil {
				exprs = append(exprs, order.Expr)
			}
		}
		if node.Limit != nil {
			exprs = append(exprs, node.Limit)
		}
		if node.Offset != nil {
			exprs = append(exprs, node.Offset)
		}
		for _, expr := range exprs {
			require.False(t, hasCorrCol(expr), "reachable %s node %d contains a correlated expression", node.NodeType.String(), nodeID)
		}
		for _, child := range node.Children {
			visit(child)
		}
	}
	for _, root := range query.Steps {
		visit(root)
	}
}

func TestCorrelatedScalarAggregatePostJoinProjectionEligibility(t *testing.T) {
	for _, tt := range []struct {
		name string
		sql  string
		want bool
	}{
		{
			name: "ifnull aggregate",
			sql:  "select n.n_nationkey, (select ifnull(avg(r.r_regionkey), 7) from tpch.region r where r.r_regionkey = n.n_regionkey) from tpch.nation n",
			want: true,
		},
		{
			name: "mixed sum and count",
			sql:  "select n.n_nationkey, (select sum(r.r_regionkey) + count(*) from tpch.region r where r.r_regionkey = n.n_regionkey) from tpch.nation n",
			want: true,
		},
		{
			name: "null-safe equality",
			sql:  "select n.n_nationkey, (select coalesce(max(r.r_regionkey), 0) from tpch.region r where r.r_regionkey <=> n.n_regionkey) from tpch.nation n",
			want: true,
		},
		{
			name: "cte aggregate input",
			sql:  "with r as (select r_regionkey from tpch.region) select n.n_nationkey, (select coalesce(min(r.r_regionkey), 0) from r where r.r_regionkey = n.n_regionkey) from tpch.nation n",
			want: true,
		},
		{
			name: "json aggregate",
			sql:  "select n.n_nationkey, (select coalesce(json_arrayagg(r.r_regionkey), convert('[]', json)) from tpch.region r where r.r_regionkey = n.n_regionkey) from tpch.nation n",
			want: true,
		},
		{
			name: "explicit group by",
			sql:  "select n.n_nationkey, (select coalesce(sum(r.r_regionkey), 0) from tpch.region r where r.r_regionkey = n.n_regionkey group by r.r_regionkey) from tpch.nation n",
		},
		{
			name: "having can remove aggregate row",
			sql:  "select n.n_nationkey, (select coalesce(sum(r.r_regionkey), 0) from tpch.region r where r.r_regionkey = n.n_regionkey having sum(r.r_regionkey) > 100) from tpch.nation n",
			want: true,
		},
		{
			name: "neutral aggregate",
			sql:  "select n.n_nationkey, (select coalesce(bit_or(r.r_regionkey), 0) from tpch.region r where r.r_regionkey = n.n_regionkey) from tpch.nation n",
			want: true,
		},
		{
			name: "raw neutral aggregate",
			sql:  "select n.n_nationkey, (select bit_and(r.r_regionkey) from tpch.region r where r.r_regionkey = n.n_regionkey) from tpch.nation n",
			want: true,
		},
		{
			name: "raw approximate count aggregate",
			sql:  "select n.n_nationkey, (select approx_count_distinct(r.r_regionkey) from tpch.region r where r.r_regionkey = n.n_regionkey) from tpch.nation n",
			want: true,
		},
		{
			name: "limited aggregate",
			sql:  "select n.n_nationkey, (select coalesce(sum(r.r_regionkey), 0) from tpch.region r where r.r_regionkey = n.n_regionkey limit 1) from tpch.nation n",
		},
		{
			name: "sorted aggregate",
			sql:  "select n.n_nationkey, (select coalesce(sum(r.r_regionkey), 0) from tpch.region r where r.r_regionkey = n.n_regionkey order by sum(r.r_regionkey)) from tpch.nation n",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, tt.sql)
			require.Equal(t, tt.want, hasCorrelatedAggregatePostJoinProjection(logicPlan.GetQuery()))
		})
	}
}

func TestPrepareCorrelatedScalarAggregatePostJoinProjection(t *testing.T) {
	const (
		groupTag     int32 = 10
		aggregateTag int32 = 11
		projectTag   int32 = 12
		outerTag     int32 = 13
	)

	aggregateType := func(id types.T) plan.Type {
		return plan.Type{Id: int32(id), NotNullable: true}
	}
	aggregates := []*plan.Expr{
		newFlattenSubqueryTestAggregate("sum", aggregateType(types.T_decimal128)),
		newFlattenSubqueryTestAggregate("avg", aggregateType(types.T_float64)),
		newFlattenSubqueryTestAggregate("min", aggregateType(types.T_int32)),
		newFlattenSubqueryTestAggregate("max", aggregateType(types.T_int64)),
		newFlattenSubqueryTestAggregate("json_arrayagg", aggregateType(types.T_json)),
		newFlattenSubqueryTestAggregate("count", aggregateType(types.T_int64)),
		newFlattenSubqueryTestAggregate("starcount", aggregateType(types.T_int64)),
	}
	projectionArgs := make([]*plan.Expr, 0, len(aggregates)+1)
	for i, aggregate := range aggregates {
		projectionArgs = append(projectionArgs, GetColExpr(aggregate.Typ, aggregateTag, int32(i)))
	}
	projectionArgs = append(projectionArgs, &plan.Expr{
		Typ: aggregateType(types.T_int64),
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
			RelPos: outerTag,
			ColPos: 3,
			Depth:  1,
		}},
	})
	projection := plan.NewFunctionExpr(aggregateType(types.T_int64), &plan.ObjectRef{ObjName: "case"}, projectionArgs)
	correlationKey := GetColExpr(plan.Type{Id: int32(types.T_int32)}, groupTag, 0)

	builder := newSelectBuilder(t)
	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_AGG,
			AggList:     aggregates,
			BindingTags: []int32{groupTag, aggregateTag},
		},
		{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{0},
			BindingTags: []int32{projectTag},
			ProjectList: []*plan.Expr{projection, correlationKey},
		},
	}
	ctx := &BindContext{
		hasSingleRow: true,
		aggregateTag: aggregateTag,
		aggregates:   aggregates,
		results:      []*plan.Expr{projection},
	}

	newSubID, postJoinProjections, ok, err := builder.prepareCorrelatedScalarAggregatePostJoinProjection(1, ctx, []*plan.Expr{newSubqueryBoolConst(true)}, nil, false)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int32(0), newSubID)
	require.Len(t, postJoinProjections, 1)
	require.Len(t, builder.qry.Nodes[1].ProjectList, 2)
	require.Same(t, projection, builder.qry.Nodes[1].ProjectList[0])
	require.Equal(t, groupTag, builder.qry.Nodes[1].ProjectList[1].GetCol().RelPos)
	require.Equal(t, int32(0), builder.qry.Nodes[1].ProjectList[1].GetCol().ColPos)

	postJoinArgs := postJoinProjections[0].GetF().Args
	require.Len(t, postJoinArgs, len(aggregates)+1)
	for i := 0; i < 5; i++ {
		require.Equal(t, aggregateTag, postJoinArgs[i].GetCol().RelPos)
		require.Equal(t, int32(i), postJoinArgs[i].GetCol().ColPos)
		require.False(t, postJoinArgs[i].Typ.NotNullable)
	}
	for i := 5; i < 7; i++ {
		countFallback := postJoinArgs[i].GetF()
		require.Equal(t, "case", countFallback.Func.GetObjName())
		require.Equal(t, aggregateTag, countFallback.Args[2].GetCol().RelPos)
		require.Equal(t, int32(i), countFallback.Args[2].GetCol().ColPos)
	}
	require.Nil(t, postJoinArgs[7].GetCorr())
	require.Equal(t, outerTag, postJoinArgs[7].GetCol().RelPos)
	require.Equal(t, int32(3), postJoinArgs[7].GetCol().ColPos)
}

func TestMakeAggregateEmptyResultExpr(t *testing.T) {
	for _, tt := range []struct {
		name string
		kind aggexec.EmptyResultKind
		typ  plan.Type
		want any
	}{
		{name: "uint64 zero", kind: aggexec.EmptyResultZero, typ: plan.Type{Id: int32(types.T_uint64)}, want: uint64(0)},
		{name: "uint64 all bits set", kind: aggexec.EmptyResultAllBitsSet, typ: plan.Type{Id: int32(types.T_uint64)}, want: uint64(math.MaxUint64)},
		{name: "binary zero", kind: aggexec.EmptyResultZero, typ: plan.Type{Id: int32(types.T_binary), Width: 3}, want: string([]byte{0, 0, 0})},
		{name: "varbinary all bits set", kind: aggexec.EmptyResultAllBitsSet, typ: plan.Type{Id: int32(types.T_varbinary), Width: 3}, want: string([]byte{0xff, 0xff, 0xff})},
		{name: "int64 zero", kind: aggexec.EmptyResultZero, typ: plan.Type{Id: int32(types.T_int64)}, want: int64(0)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			expr, err := makeAggregateEmptyResultExpr(tt.kind, tt.typ)
			require.NoError(t, err)
			require.Equal(t, tt.typ.Id, expr.Typ.Id)
			require.Equal(t, tt.typ.Width, expr.Typ.Width)
			require.True(t, expr.Typ.NotNullable)
			switch want := tt.want.(type) {
			case uint64:
				require.Equal(t, want, expr.GetLit().GetU64Val())
			case int64:
				require.Equal(t, want, expr.GetLit().GetI64Val())
			case string:
				require.Equal(t, want, expr.GetLit().GetSval())
			}
		})
	}

	_, err := makeAggregateEmptyResultExpr(aggexec.EmptyResultAllBitsSet, plan.Type{Id: int32(types.T_int64)})
	require.Error(t, err)
}

func TestRestoreAggregateEmptyResultIgnoresDistinctFlag(t *testing.T) {
	builder := newSelectBuilder(t)
	for _, test := range []struct {
		name     string
		typ      plan.Type
		wantCase bool
	}{
		{name: "count", typ: plan.Type{Id: int32(types.T_int64)}, wantCase: true},
		{name: "sum", typ: plan.Type{Id: int32(types.T_int64)}},
		{name: "avg", typ: plan.Type{Id: int32(types.T_float64)}},
		{name: "group_concat", typ: plan.Type{Id: int32(types.T_text)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			aggregate := newFlattenSubqueryTestAggregate(test.name, test.typ)
			aggregate.GetF().Func.Obj = int64(uint64(aggregate.GetF().Func.Obj) | function.Distinct)
			projected := GetColExpr(test.typ, 10, 0)
			projected.Typ.NotNullable = false

			restored, err := builder.restoreAggregateEmptyResult(projected, aggregate, test.name)
			require.NoError(t, err)
			if test.wantCase {
				require.Equal(t, "case", restored.GetF().Func.ObjName)
				require.Equal(t, int64(0), restored.GetF().Args[1].GetLit().GetI64Val())
			} else {
				require.Same(t, projected, restored)
			}
		})
	}
}

func TestPrepareCorrelatedScalarAggregatePostJoinProjectionRejectsUnsupportedShapes(t *testing.T) {
	const (
		aggregateTag int32 = 21
		projectTag   int32 = 22
	)

	for _, tt := range []struct {
		name      string
		aggregate string
		wantErr   bool
		mutate    func(*BindContext, []*plan.Node)
	}{
		{name: "unsupported aggregate", aggregate: "hll_add_agg", wantErr: true},
		{
			name:      "explicit group",
			aggregate: "sum",
			mutate: func(ctx *BindContext, _ []*plan.Node) {
				ctx.groups = []*plan.Expr{makePlan2Int64ConstExprWithType(1)}
			},
		},
		{
			name:      "limit",
			aggregate: "sum",
			mutate: func(_ *BindContext, nodes []*plan.Node) {
				nodes[1].Limit = makePlan2Uint64ConstExprWithType(1)
			},
		},
		{
			name:      "deep correlation",
			aggregate: "sum",
			mutate: func(_ *BindContext, nodes []*plan.Node) {
				nodes[1].ProjectList[0] = &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_int64)},
					Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 30, Depth: 2}},
				}
			},
		},
		{
			name:      "non aggregate inner column",
			aggregate: "sum",
			mutate: func(_ *BindContext, nodes []*plan.Node) {
				nodes[1].ProjectList[0] = GetColExpr(plan.Type{Id: int32(types.T_int64)}, 99, 0)
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			aggregate := newFlattenSubqueryTestAggregate(tt.aggregate, plan.Type{Id: int32(types.T_int64)})
			nodes := []*plan.Node{
				{NodeType: plan.Node_AGG, AggList: []*plan.Expr{aggregate}, BindingTags: []int32{20, aggregateTag}},
				{
					NodeType:    plan.Node_PROJECT,
					Children:    []int32{0},
					BindingTags: []int32{projectTag},
					ProjectList: []*plan.Expr{GetColExpr(aggregate.Typ, aggregateTag, 0)},
				},
				{NodeType: plan.Node_FILTER, Children: []int32{0}},
			}
			ctx := &BindContext{
				hasSingleRow: true,
				aggregateTag: aggregateTag,
				aggregates:   []*plan.Expr{aggregate},
				results:      []*plan.Expr{nodes[1].ProjectList[0]},
			}
			if tt.mutate != nil {
				tt.mutate(ctx, nodes)
			}
			builder := newSelectBuilder(t)
			builder.qry.Nodes = nodes

			newSubID, postJoinProjections, ok, err := builder.prepareCorrelatedScalarAggregatePostJoinProjection(1, ctx, []*plan.Expr{newSubqueryBoolConst(true)}, nil, false)
			require.Equal(t, int32(1), newSubID)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.False(t, ok)
			require.Nil(t, postJoinProjections)
			require.Len(t, builder.qry.Nodes[1].ProjectList, 1)
		})
	}
}

func TestPrepareCorrelatedScalarAggregatePostJoinProjectionRejectsUnsupportedDirectAggregate(t *testing.T) {
	aggregate := newFlattenSubqueryTestAggregate("hll_add_agg", plan.Type{Id: int32(types.T_varbinary)})
	builder := newSelectBuilder(t)
	builder.qry.Nodes = []*plan.Node{{
		NodeType:    plan.Node_AGG,
		AggList:     []*plan.Expr{aggregate},
		BindingTags: []int32{20, 21},
	}}
	ctx := &BindContext{
		hasSingleRow: true,
		aggregateTag: 21,
		aggregates:   []*plan.Expr{aggregate},
		results:      []*plan.Expr{GetColExpr(aggregate.Typ, 21, 0)},
	}

	newSubID, postJoinProjections, ok, err := builder.prepareCorrelatedScalarAggregatePostJoinProjection(0, ctx, []*plan.Expr{newSubqueryBoolConst(true)}, nil, false)
	require.Equal(t, int32(0), newSubID)
	require.Error(t, err)
	require.False(t, ok)
	require.Nil(t, postJoinProjections)
}

func hasCorrelatedAggregatePostJoinProjection(query *plan.Query) bool {
	if query == nil {
		return false
	}
	for _, node := range query.Nodes {
		if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_LEFT || len(node.Children) != 2 {
			continue
		}
		right := query.Nodes[node.Children[1]]
		if right.NodeType == plan.Node_AGG {
			return true
		}
		if right.NodeType != plan.Node_PROJECT || len(right.Children) != 1 || len(right.ProjectList) == 0 {
			continue
		}
		agg := query.Nodes[right.Children[0]]
		if agg.NodeType != plan.Node_AGG || len(agg.BindingTags) < 2 {
			continue
		}
		first := right.ProjectList[0].GetCol()
		if first != nil && first.RelPos == agg.BindingTags[1] && first.ColPos == 0 {
			return true
		}
	}
	return false
}

func newFlattenSubqueryTestAggregate(name string, typ plan.Type) *plan.Expr {
	ids := map[string]int64{
		"sum":           aggexec.AggIdOfSum,
		"avg":           aggexec.AggIdOfAvg,
		"group_concat":  aggexec.AggIdOfGroupConcat,
		"min":           aggexec.AggIdOfMin,
		"max":           aggexec.AggIdOfMax,
		"json_arrayagg": aggexec.AggIdOfJsonArrayAgg,
		"count":         aggexec.AggIdOfCountColumn,
		"starcount":     aggexec.AggIdOfCountStar,
		"bit_or":        aggexec.AggIdOfBitOr,
		"hll_add_agg":   aggexec.AggIdOfHllAdd,
	}
	return &plan.Expr{
		Typ: typ,
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name, Obj: ids[name]},
		}},
	}
}

func TestWrappedCorrelatedScalarProjectionIsEvaluatedAfterJoin(t *testing.T) {
	for _, projection := range []string{
		"n.n_regionkey + 1",
		"cast(n.n_regionkey as signed)",
		"coalesce(n.n_regionkey, 0)",
		"if(n.n_regionkey > 0, n.n_regionkey, 0)",
		"case when n.n_regionkey > 0 then n.n_regionkey else 0 end",
	} {
		logicPlan, err := runOneStmt(newTestOptimizer(t), t, `
			SELECT n.n_nationkey,
			       (SELECT `+projection+`
			          FROM region r
			         WHERE r.r_regionkey > n.n_regionkey
			         LIMIT 1)
			  FROM nation n`)
		require.NoError(t, err, projection)
		assertReachablePlanHasNoCorrelatedExpr(t, logicPlan.GetQuery())
	}

	_, err := runOneStmt(newTestOptimizer(t), t, `
		SELECT n.n_nationkey,
		       (SELECT rand() + n.n_regionkey
		          FROM region r
		         WHERE r.r_regionkey > n.n_regionkey
		         LIMIT 1)
		  FROM nation n`)
	require.ErrorContains(t, err, "wrapped correlated scalar projection cannot be safely decorrelated")
}

func TestMixedCorrelatedScalarProjectionUsesPerOuterLimit(t *testing.T) {
	logicPlan, err := runOneStmt(newTestOptimizer(t), t, `
		SELECT n.n_nationkey,
		       (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		          FROM region r
		         WHERE r.r_regionkey > n.n_regionkey
		         LIMIT 1)
		  FROM nation n`)
	require.NoError(t, err)

	query := logicPlan.GetQuery()
	assertReachablePlanHasNoCorrelatedExpr(t, query)
	var leftJoin, boundedPartition, perOuterWindow bool
	for _, node := range reachableFlattenSubqueryNodes(query) {
		if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_LEFT {
			leftJoin = true
		}
		if node.NodeType == plan.Node_PARTITION {
			limit, literal := getLiteralUint64(node.Limit)
			if literal && limit == 1 && node.PartitionByCount == 1 && len(node.OrderBy) == 2 {
				boundedPartition = true
			}
		}
		if node.NodeType == plan.Node_WINDOW && len(node.WinSpecList) == 1 {
			window := node.WinSpecList[0].GetW()
			if window != nil && window.Name == "row_number" && len(window.PartitionBy) == 1 &&
				len(window.OrderBy) == 1 {
				perOuterWindow = true
			}
		}
	}
	require.True(t, leftJoin)
	require.True(t, boundedPartition)
	require.True(t, perOuterWindow)

	preparedStmt := mustParseStmt(t, context.Background(), `
		SELECT n.n_nationkey,
		       (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		          FROM region r
		         WHERE r.r_regionkey > n.n_regionkey
		         LIMIT 1)
		  FROM nation n`)
	_, err = BuildPlan(newTestCompiler(t, true), preparedStmt, true, nil)
	require.ErrorContains(t, err, "wrapped correlated scalar projection cannot be safely decorrelated")

	_, err = runOneStmt(newTestOptimizer(t), t, `
		SELECT n.n_nationkey,
		       (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		          FROM region r
		         WHERE r.r_regionkey > n.n_regionkey
		         LIMIT 1)
		  FROM (SELECT n_nationkey, n_regionkey FROM nation) n`)
	require.ErrorContains(t, err, "outer input without a stable row identity")

	for _, sql := range []string{
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN r.d > 0 THEN n.n_regionkey ELSE 0 END
		           FROM (SELECT max(r_regionkey) AS d FROM region) r
		          WHERE r.d > n.n_regionkey
		          LIMIT 1)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN r.d > 0 THEN n.n_regionkey ELSE 0 END
		           FROM (SELECT r_name, max(r_regionkey) AS d FROM region GROUP BY r_name) r
		          WHERE r.d > n.n_regionkey
		          LIMIT 1)
		   FROM nation n`,
	} {
		_, err = runOneStmt(newTestOptimizer(t), t, sql)
		require.ErrorContains(t, err, "wrapped correlated scalar projection cannot be safely decorrelated")
		require.NotContains(t, err.Error(), "Column remapping failed")
	}

	for _, sql := range []string{
		`SELECT n.n_regionkey,
		        (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey > n.n_regionkey
		          LIMIT 1)
		   FROM nation n
		  GROUP BY n.n_regionkey`,
		`SELECT n.n_regionkey
		   FROM nation n
		  GROUP BY n.n_regionkey
		 HAVING (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey > n.n_regionkey
		          LIMIT 1) >= 0`,
	} {
		_, err = runOneStmt(newTestOptimizer(t), t, sql)
		require.ErrorContains(t, err, "outer input without a stable row identity")
	}

	for _, sql := range []string{
		`DELETE FROM nation n
		  WHERE (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey > n.n_regionkey
		          LIMIT 1) >= 0`,
		`UPDATE nation n
		    SET n_regionkey = (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		                           FROM region r
		                          WHERE r.r_regionkey > n.n_regionkey
		                          LIMIT 1)`,
	} {
		_, err = runOneStmt(newTestOptimizer(t), t, sql)
		require.ErrorContains(t, err, "wrapped correlated scalar projection cannot be safely decorrelated")
	}
}

func TestWrappedCorrelatedScalarProjectionAdmission(t *testing.T) {
	t.Run("deep projection uses dependent execution", func(t *testing.T) {
		p := mustPlanSQL(t, `SELECT n.n_nationkey,
		        (SELECT (SELECT CASE WHEN n.n_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		                          FROM region r
		                          LIMIT 1)
		           FROM region r2
		          LIMIT 1)
		   FROM nation n`)
		require.NotNil(t, p.GetQuery().Correlation)
		require.NoError(t, p.GetQuery().ValidateCorrelation())
	})

	for _, sql := range []string{
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey = n.n_regionkey
		          ORDER BY r.r_name
		          LIMIT 1)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT DISTINCT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey = n.n_regionkey
		          LIMIT 1)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey = n.n_regionkey
		          LIMIT 1 OFFSET 1)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN rand() > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey = n.n_regionkey
		          LIMIT 1)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN r.d > 0 THEN n.n_regionkey ELSE 0 END
		           FROM (SELECT max(r_regionkey) AS d FROM region) r
		          WHERE r.d = n.n_regionkey
		          LIMIT 1)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey = n.n_regionkey
		          GROUP BY r.r_regionkey
		          LIMIT 1)
		   FROM nation n`,
		`DELETE FROM nation n
		  WHERE (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey = n.n_regionkey
		          LIMIT 1) >= 0`,
		`UPDATE nation n
		    SET n_regionkey = (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		                           FROM region r
		                          WHERE r.r_regionkey = n.n_regionkey
		                          LIMIT 1)`,
	} {
		_, err := runOneStmt(newTestOptimizer(t), t, sql)
		require.ErrorContains(t, err, "wrapped correlated scalar projection cannot be safely decorrelated")
	}

	for _, sql := range []string{
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN count(*) > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN count(*) > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          LIMIT 1)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN count(*) > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          LIMIT 1 OFFSET 1)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT DISTINCT CASE WHEN count(*) > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN count(*) > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		         HAVING count(*) > 0)
		   FROM nation n`,
	} {
		_, err := runOneStmt(newTestOptimizer(t), t, sql)
		require.ErrorContains(t, err, "wrapped correlated aggregate projection cannot be safely decorrelated")
	}

	preparedStmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, `
		SELECT n.n_nationkey,
		       (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		          FROM region r
		         WHERE r.r_regionkey = n.n_regionkey
		         LIMIT 1)
		  FROM nation n`, 1)
	require.NoError(t, err)
	defer preparedStmt.Free()
	_, err = BuildPlan(newTestCompiler(t, true), preparedStmt, true, nil)
	require.ErrorContains(t, err, "wrapped correlated scalar projection cannot be safely decorrelated")

	for _, sql := range []string{
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN r.r_regionkey > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey = n.n_regionkey)
		   FROM nation n`,
		`SELECT n.n_nationkey,
		        (SELECT CASE WHEN count(*) > 0 THEN n.n_regionkey ELSE 0 END
		           FROM region r
		          WHERE r.r_regionkey = n.n_regionkey)
		   FROM nation n`,
	} {
		logicPlan := mustPlanSQL(t, sql)
		assertReachablePlanHasNoCorrelatedExpr(t, logicPlan.GetQuery())
	}
}

func TestDirectCorrelatedScalarProjectionCasePreservesType(t *testing.T) {
	builder := newSelectBuilder(t)

	for _, tt := range []struct {
		name string
		typ  plan.Type
		want bool
	}{
		{name: "integer", typ: plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1}, want: true},
		{name: "enum coerces to ordinal", typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "small,large"}},
		{name: "rowid unsupported", typ: plan.Type{Id: int32(types.T_Rowid)}},
		{name: "vector", typ: plan.Type{Id: int32(types.T_array_float32), Width: 3}, want: true},
		{name: "bit width changes", typ: plan.Type{Id: int32(types.T_bit), Width: 8}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, builder.casePreservesType(&plan.Expr{Typ: tt.typ}))
		})
	}
}

func TestNormalizeCorrelatedScalarProjectionFallsBack(t *testing.T) {
	const (
		projectTag int32 = 10
		outerTag   int32 = 20
	)

	newCorr := func(relPos, colPos, depth int32) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Corr{
				Corr: &plan.CorrColRef{RelPos: relPos, ColPos: colPos, Depth: depth},
			},
		}
	}
	validProject := func() *plan.Node {
		return &plan.Node{
			NodeType:    plan.Node_PROJECT,
			BindingTags: []int32{projectTag},
			ProjectList: []*plan.Expr{newCorr(outerTag, 0, 1)},
		}
	}

	for _, tt := range []struct {
		name     string
		results  []*plan.Expr
		projects []*plan.Expr
		nodes    []*plan.Node
		subID    int32
	}{
		{
			name:     "missing result",
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes:    []*plan.Node{validProject()},
		},
		{
			name:     "top-level offset",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				validProject(),
				{NodeType: plan.Node_SORT, Children: []int32{0}, Offset: makePlan2Uint64ConstExprWithType(1)},
			},
			subID: 1,
		},
		{
			name:     "nested offset",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				validProject(),
				{NodeType: plan.Node_SORT, Children: []int32{0}, Offset: makePlan2Uint64ConstExprWithType(1)},
				{NodeType: plan.Node_SORT, Children: []int32{1}},
			},
			subID: 2,
		},
		{
			name:     "dynamic limit below rim",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				{NodeType: plan.Node_PROJECT, BindingTags: []int32{projectTag}, ProjectList: []*plan.Expr{newCorr(outerTag, 0, 1)}, Limit: &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}},
				{NodeType: plan.Node_SORT, Children: []int32{0}},
			},
			subID: 1,
		},
		{
			name:     "limit zero",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				{NodeType: plan.Node_PROJECT, BindingTags: []int32{projectTag}, ProjectList: []*plan.Expr{newCorr(outerTag, 0, 1)}, Limit: makePlan2Uint64ConstExprWithType(0)},
			},
		},
		{
			name:     "rank option",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				validProject(),
				{NodeType: plan.Node_SORT, Children: []int32{0}, RankOption: &plan.RankOption{Mode: "force"}},
			},
			subID: 1,
		},
		{
			name:     "empty project list",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				{NodeType: plan.Node_PROJECT, BindingTags: []int32{projectTag}},
			},
		},
		{
			name:     "mismatched projected column",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				{NodeType: plan.Node_PROJECT, BindingTags: []int32{projectTag}, ProjectList: []*plan.Expr{newCorr(outerTag, 1, 1)}},
			},
		},
		{
			name:     "non-unary wrapper",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				{NodeType: plan.Node_SORT, Children: []int32{0, 1}},
			},
		},
		{
			name:     "unsupported wrapper",
			results:  []*plan.Expr{newFlattenSubqueryTestColExpr(projectTag)},
			projects: []*plan.Expr{newCorr(outerTag, 0, 1)},
			nodes: []*plan.Node{
				validProject(),
				{NodeType: plan.Node_FILTER, Children: []int32{0}},
			},
			subID: 1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder := newSelectBuilder(t)
			builder.qry.Nodes = tt.nodes
			ctx := &BindContext{
				projectTag: projectTag,
				results:    tt.results,
				projects:   tt.projects,
			}

			nodeID, match, outerResult, existential, perOuterOrderKey, status :=
				builder.normalizeCorrelatedScalarProjection(tt.subID, ctx)
			require.Equal(t, tt.subID, nodeID)
			require.Nil(t, match)
			require.Nil(t, outerResult)
			require.False(t, existential)
			require.Nil(t, perOuterOrderKey)
			require.NotEqual(t, scalarProjectionNormalized, status)
		})
	}
}

func TestGenerateRowComparisonBuildsBalancedTree(t *testing.T) {
	builder := newSelectBuilder(t)
	subqueryCtx := NewBindContext(builder, nil)
	subqueryCtx.projectTag = 2
	subqueryCtx.results = make([]*plan.Expr, TableColumnCountLimit)

	childItems := make([]*plan.Expr, TableColumnCountLimit)
	for i := range childItems {
		childItems[i] = newRowComparisonTestColumn(1, int32(i))
		subqueryCtx.results[i] = newRowComparisonTestColumn(subqueryCtx.projectTag, int32(i))
	}
	child := &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{List: childItems},
		},
	}

	for _, tt := range []struct {
		name      string
		op        string
		logicalOp string
	}{
		{name: "tuple in equality", op: "=", logicalOp: "and"},
		{name: "tuple not in inequality", op: "<>", logicalOp: "or"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			expr, err := builder.generateRowComparison(tt.op, child, subqueryCtx, false, false)
			require.NoError(t, err)
			require.Equal(t, tt.logicalOp, expr.GetF().Func.GetObjName())

			depth, leaves := planExprDepthAndLeaves(expr)
			require.Equal(t, TableColumnCountLimit*2, leaves)
			require.LessOrEqual(t, depth, 14)
		})
	}
}

func TestGenerateRowComparisonRejectsEmptyTuple(t *testing.T) {
	builder := newSelectBuilder(t)
	subqueryCtx := NewBindContext(builder, nil)

	_, err := builder.generateRowComparison("=", &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{},
		},
	}, subqueryCtx, false, false)
	require.ErrorContains(t, err, "row comparison requires at least one column")
}

func newRowComparisonTestColumn(relPos, colPos int32) *plan.Expr {
	return GetColExpr(plan.Type{Id: int32(types.T_int64), NotNullable: true}, relPos, colPos)
}

func hasJoinType(query *plan.Query, joinType plan.Node_JoinType) bool {
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_JOIN && node.JoinType == joinType {
			return true
		}
	}
	return false
}

func reachablePlanHasNodeType(query *plan.Query, nodeType plan.Node_NodeType) bool {
	return reachablePlanHasNode(query, func(node *plan.Node) bool {
		return node.NodeType == nodeType
	})
}

func reachablePlanHasJoinType(query *plan.Query, joinType plan.Node_JoinType) bool {
	return reachablePlanHasNode(query, func(node *plan.Node) bool {
		return node.NodeType == plan.Node_JOIN && node.JoinType == joinType
	})
}

func reachablePlanHasNode(query *plan.Query, match func(*plan.Node) bool) bool {
	visited := make(map[int32]bool)
	var visit func(int32) bool
	visit = func(nodeID int32) bool {
		if nodeID < 0 || int(nodeID) >= len(query.Nodes) || visited[nodeID] {
			return false
		}
		visited[nodeID] = true
		node := query.Nodes[nodeID]
		if match(node) {
			return true
		}
		for _, childID := range node.Children {
			if visit(childID) {
				return true
			}
		}
		return false
	}
	for _, rootID := range query.Steps {
		if visit(rootID) {
			return true
		}
	}
	return false
}

func newFlattenSubqueryTestColExpr(tag int32) *plan.Expr {
	return GetColExpr(plan.Type{}, tag, 0)
}

func newTransparentDerivedEquality(corr *plan.CorrColRef, localTag int32) *plan.Expr {
	return plan.NewFunctionExpr(plan.Type{}, &plan.ObjectRef{ObjName: "="}, []*plan.Expr{
		{Expr: &plan.Expr_Corr{Corr: corr}},
		newFlattenSubqueryTestColExpr(localTag),
	})
}

func TestPullupPreservesFoldableScalars(t *testing.T) {
	target := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
	constant := mustBindFunction(t, context.Background(), "cast", []*plan.Expr{makePlan2StringConstExprWithType("change", false), target})
	volatile := mustBindFunction(t, context.Background(), "rand", nil)
	inner := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 7}}}
	computed := mustBindFunction(t, context.Background(), "abs", []*plan.Expr{inner})
	for _, agg := range []bool{false, true} {
		for _, tc := range []struct {
			name   string
			expr   *plan.Expr
			inline bool
		}{
			{"literal cast", constant, true}, {"inner function", computed, false}, {"volatile", volatile, false},
		} {
			t.Run(fmt.Sprintf("agg=%t/%s", agg, tc.name), func(t *testing.T) {
				builder := &QueryBuilder{nameByColRef: make(map[[2]int32]string)}
				node := &plan.Node{}
				var got *plan.Expr
				if agg {
					got = builder.pullupThroughAgg(nil, node, 9, tc.expr)
				} else {
					got = builder.pullupThroughProj(nil, node, 9, tc.expr)
				}
				if tc.inline {
					require.Same(t, tc.expr, got)
					require.Empty(t, node.GroupBy)
					require.Empty(t, node.ProjectList)
				} else {
					require.Equal(t, int32(9), got.GetCol().RelPos)
					require.Equal(t, 1, len(node.GroupBy)+len(node.ProjectList))
				}
			})
		}
	}
}

func TestCorrelatedCaseLimitKeepsConstantOwnership(t *testing.T) {
	logicPlan := mustPlanSQL(t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT n2.N_NATIONKEY FROM NATION n2
		         WHERE n2.N_NAME = concat_ws('', CASE WHEN n1.N_NAME = 'edit'
		                                      THEN 'change' ELSE n1.N_NAME END, '_page')
		         ORDER BY n2.N_NAME LIMIT 1)
		FROM NATION n1`)
	query := logicPlan.GetQuery()
	partitioned := false
	for _, node := range reachableFlattenSubqueryNodes(query) {
		require.Nil(t, node.Limit)
		for _, expr := range node.WinSpecList {
			if window := expr.GetW(); window != nil && window.Name == "row_number" && len(window.PartitionBy) > 0 {
				partitioned = true
			}
		}
	}
	require.True(t, partitioned)
	assertReachablePlanHasNoCorrelatedExpr(t, query)
}

func TestExistenceMarkProducerProof(t *testing.T) {
	for _, tc := range []struct {
		name, expression string
		want             bool
	}{
		{"exists", "exists(select 1 from region r where r.r_regionkey=n.n_regionkey)", true},
		{"not exists", "not exists(select 1 from region r where r.r_regionkey=n.n_regionkey)", true},
		{"build-only volatile filter", "exists(select 1 from region r where r.r_regionkey=n.n_regionkey and rand()>0)", true},
		{"volatile correlation", "exists(select 1 from region r where r.r_regionkey=n.n_regionkey+rand())", false},
		{"scalar existence consumer", "(select distinct n.n_nationkey from region r where r.r_regionkey=n.n_regionkey)", true},
		{"fallible key", "exists(select 1 from region r where r.r_regionkey=cast(n.n_comment as int))", false},
		{"in", "n.n_regionkey in(select r.r_regionkey from region r where r.r_comment=n.n_comment)", false},
		{"not in", "n.n_regionkey not in(select r.r_regionkey from region r where r.r_comment=n.n_comment)", false},
		{"any", "n.n_regionkey=any(select r.r_regionkey from region r where r.r_comment=n.n_comment)", false},
		{"all", "n.n_regionkey=all(select r.r_regionkey from region r where r.r_comment=n.n_comment)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := mustPlanSQL(t, "select "+tc.expression+" from nation n")
			marks := 0
			buildHasRand := false
			hasRand := func(expr *plan.Expr) bool {
				found := false
				_ = plan.VisitExprTree(expr, func(e *plan.Expr) error {
					if f := e.GetF(); f != nil && f.Func != nil && f.Func.ObjName == "rand" {
						found = true
					}
					return nil
				})
				return found
			}
			for _, node := range p.GetQuery().Nodes {
				for _, filter := range node.FilterList {
					buildHasRand = buildHasRand || hasRand(filter)
				}
				if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_MARK {
					marks++
					require.Equal(t, tc.want, node.MarkExistenceOnly)
					if tc.name == "build-only volatile filter" {
						for _, predicate := range node.OnList {
							require.False(t, hasRand(predicate))
						}
					}
				}
			}
			if tc.name == "build-only volatile filter" {
				require.True(t, buildHasRand, "RAND is evaluated in the unchanged input filter, not a join key")
			}
			require.Positive(t, marks)
		})
	}
}

func TestCorrelatedScalarRootZeroKeepsInnerScan(t *testing.T) {
	for _, tc := range []namedSQL{
		{"filtered", `select n.n_nationkey, (select n.n_nationkey from tpch.region r where r.r_regionkey > n.n_nationkey limit 0) as v from tpch.nation n`},
		{"arithmetic in comparison", `select n.n_nationkey, (select n.n_nationkey from tpch.region r where r.r_regionkey > n.n_nationkey + 1 limit 0) as v from tpch.nation n`},
		{"unfiltered", `select n.n_nationkey, (select n.n_nationkey from tpch.region r limit 0) as v from tpch.nation n`},
		{"projection alias with hidden order key", `select n.n_nationkey, (select n.n_nationkey as alias_value from tpch.region r where r.r_regionkey > n.n_nationkey order by r.r_regionkey limit 0) as v from tpch.nation n`},
		{"typed value projection", `select n.n_nationkey, (select cast(concat(n.n_nationkey, char(120)) as signed) from tpch.region r limit 0) as v from tpch.nation n`},
		{"alias", `select n.n_nationkey, (select n.n_nationkey as x from tpch.region r limit 0) as v from tpch.nation n`},
		{"hidden sort", `select n.n_nationkey, (select n.n_nationkey from tpch.region r order by r.r_regionkey limit 0) as v from tpch.nation n`},
		{"cast and sort", `select n.n_nationkey, (select cast(n.n_nationkey as signed) from tpch.region r order by r.r_regionkey limit 0) as v from tpch.nation n`},
		{"unrelated outer CTE", `with unused as (select 1) select n.n_nationkey, (select n.n_nationkey from tpch.region r where r.r_regionkey > n.n_nationkey limit 0) as v from tpch.nation n`},
		{"unqualified table with unrelated CTE", `with unused as (select 1) select n.n_nationkey, (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) as v from tpch.nation n`},
		{"qualified table with shadowing CTE", `with region as (select 1 as r_regionkey) select n.n_nationkey, (select n.n_nationkey from tpch.region r where r.r_regionkey > n.n_nationkey limit 0) as v from tpch.nation n`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := mustPlanSQL(t, tc.sql)
			q := result.GetQuery()
			require.NotNil(t, q)
			found := false
			require.NoError(t, plan.WalkQueryNodes(q, func(_ int32, node *plan.Node) error {
				if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef.GetName() == "region" {
					found = true
				}
				return nil
			}))
			require.True(t, found, "the inner scan must remain reachable for authorization and metadata")
		})
	}
}

func TestZeroLimitScalarSourceRejectsVisibleCTE(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		safe bool
	}{
		{"select a from region limit 0", false},
		{"select a from tpch.region limit 0", true},
		{"select a from nation limit 0", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt := mustParseStmt(t, t.Context(), tc.sql)
			defer stmt.Free()
			outer := &BindContext{cteByName: map[string]*CTERef{"region": {}}}
			inner := &BindContext{parent: outer}
			require.Equal(t, tc.safe, zeroLimitScalarSourceSafe(stmt.(*tree.Select), inner))
		})
	}
}

func TestZeroLimitScalarControlCheckVisitsSiblings(t *testing.T) {
	for _, tc := range []struct {
		expr string
		want bool
	}{
		{"abs(mo_ctl('CN', 'PING', '')) + abs(1)", true},
		{"abs(1) + abs(mo_ctl('CN', 'PING', ''))", true},
		{"abs(fault_inject('x', 'y')) + abs(1)", true},
		{"abs(1) + abs(2)", false},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			stmt := mustParseStmt(t, context.Background(), "select "+tc.expr+" limit 0")
			defer stmt.Free()
			require.Equal(t, tc.want, zeroLimitScalarHasControlFunction(stmt.(*tree.Select)))
		})
	}
}

func TestZeroLimitScalarSourceSafety(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sql   string
		safe  bool
		remap bool
	}{
		{name: "direct table", sql: "select a from t2 limit 0", safe: true},
		{name: "projection alias", sql: "select a as x from t2 limit 0", safe: true},
		{name: "filtered correlated shape", sql: "select a from t2 where d > a limit 0", safe: true},
		{name: "audited value expression", sql: "select cast(concat(a, char(120)) as signed) from t2 limit 0", safe: true},
		{name: "parenthesized projection", sql: "select (a) from t2 limit 0", safe: true},
		{name: "binary value operation", sql: "select a + 1 from t2 limit 0", safe: true},
		{name: "unary value operation", sql: "select -a from t2 limit 0", safe: true},
		{name: "coalesce value function", sql: "select coalesce(a, 1) from t2 limit 0", safe: true},
		{name: "ifnull value function", sql: "select ifnull(a, 1) from t2 limit 0", safe: true},
		{name: "compound null predicate", sql: "select a from t2 where (d > a) and (a is not null) limit 0", safe: true},
		{name: "disjunction predicate", sql: "select a from t2 where d > 1 or a is null limit 0", safe: true},
		{name: "safe order key", sql: "select a from t2 order by d limit 0", safe: true},
		{name: "unsafe order key", sql: "select a from t2 order by random_bytes(4) limit 0"},
		{name: "aggregate projection", sql: "select sum(a) from t2 limit 0"},
		{name: "predicate parameter retained", sql: "select a from t2 where d > ? limit 0", safe: true},
		{name: "random function", sql: "select random_bytes(4) from t2 limit 0"},
		{name: "UDF with hidden nested argument", sql: "select r32869_keep_second((select s from secret limit 1), a) from t2 limit 0"},
		{name: "CTE", sql: "with q as (select a from t2) select a from q limit 0"},
		{name: "index hint", sql: "select a from t2 use index (idx) limit 0"},
		{name: "dynamic offset", sql: "select a from t2 limit 0 offset ?"},
		{name: "join", sql: "select t2.a from t2 join t3 on t2.a = t3.a limit 0"},
		{name: "inherited rewrite", sql: "select a from t2 limit 0", remap: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParseStmt(t, t.Context(), tc.sql)
			defer stmt.Free()
			selectStmt, ok := stmt.(*tree.Select)
			require.True(t, ok, "unexpected parser result %T", stmt)
			ctx := &BindContext{}
			if tc.remap {
				ctx.remapOption = &tree.RewriteOption{}
			}
			require.Equal(t, tc.safe, zeroLimitScalarSourceSafe(selectStmt, ctx))
		})
	}
}

func TestValidateUDFArgumentTableScansKeepsUnregisteredWrapperSource(t *testing.T) {
	dependent := &plan.Expr{Expr: &plan.Expr_Dependent{Dependent: &plan.DependentExpr{ProgramId: 1}}}
	builder := &QueryBuilder{compCtx: &MockCompilerContext{ctx: t.Context()}, qry: &plan.Query{
		Nodes: []*plan.Node{
			{NodeId: 0, NodeType: plan.Node_TABLE_SCAN},
			{NodeId: 1, NodeType: plan.Node_TABLE_SCAN},
			{NodeId: 2, NodeType: plan.Node_PROJECT, Children: []int32{1}},
			{NodeId: 3, NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: []*plan.Expr{dependent}},
		},
		Correlation: &plan.CorrelationSpec{Programs: []*plan.CorrelationProgram{{RootNode: 2}}},
	}}
	arg := &plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{NodeId: 3}}}

	required, err := collectUDFArgumentAuthorizationSources(builder, []*plan.Expr{arg}, nil)
	require.NoError(t, err)

	// The inner program root is globally retained, but the wrapper scan is not
	// retained when the UDF body uses only the dependent scalar.
	err = validateUDFArgumentAuthorizationSources(builder, required, dependent)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unretained correlated scalar LIMIT 0 source")

	// Keeping the original argument root retains both its wrapper and program
	// sources, so an identity UDF can use it safely.
	err = validateUDFArgumentAuthorizationSources(builder, required, arg)
	require.NoError(t, err)
}

func TestZeroScalarDiscardedWrapperRetainsAuthorizationSource(t *testing.T) {
	sql := `select n.n_nationkey, null + (select (select c.c_custkey from region r where r.r_regionkey > c.c_custkey limit 0) from customer c limit 1) from nation n`
	stmt := mustParseStmt(t, context.Background(), sql)
	defer stmt.Free()
	ctx := newTestCompiler(t, true)
	query, err := NewBaseOptimizer(ctx).Optimize(stmt, false, nil)
	require.NoError(t, err)
	require.False(t, queryHasReachableTable(query, "customer"))
	found := false
	for _, node := range query.Nodes {
		if IsValidationPrivilegeCarrier(node) && node.GetObjRef().GetObjName() == "customer" {
			found = true
		}
	}
	require.True(t, found, "discarded wrapper must retain its authorization source")
}

func TestValidationCarrierPreservesCatalogIdentity(t *testing.T) {
	def := &plan.TableDef{Name: "t", TblId: 4, Version: 5, DbId: 6, DbName: "db", TableType: "ordinary"}
	node := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: def}
	carrier := validationPrivilegeCarrier(node)
	require.NotNil(t, carrier)
	require.Equal(t, def, carrier.TableDef)
	require.NotSame(t, def, carrier.TableDef)

	node.NodeType = plan.Node_FUNCTION_SCAN
	node.TableDef = &plan.TableDef{TblFunc: &plan.TableFunction{Name: "table_changes"}}
	carrier = validationPrivilegeCarrier(node)
	require.NotNil(t, carrier)
	require.Equal(t, plan.Node_FUNCTION_SCAN, carrier.NodeType)
	require.Equal(t, "table_changes", carrier.GetTableDef().GetTblFunc().GetName())
	require.Equal(t, node.ObjRef, carrier.ObjRef)
}

func TestCorrelatedExistsAggregateBoundary(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sql      string
		reducer  plan.SubqueryRef_Type
		groups   int
		captures int
		having   string
		offset   bool
	}{
		{
			name: "grouped having",
			sql: `SELECT o.n_nationkey FROM nation o WHERE EXISTS (
				SELECT MAX(i.n_nationkey) FROM nation i WHERE i.n_nationkey < o.n_nationkey
				GROUP BY i.n_regionkey HAVING COUNT(*) >= 2)`,
			reducer: plan.SubqueryRef_EXISTS, groups: 1, captures: 1, having: ">=",
		},
		{
			name: "grouped offset and two captures",
			sql: `SELECT NOT EXISTS (
				SELECT MAX(i.n_nationkey) FROM nation i
				WHERE i.n_regionkey <=> o.n_regionkey AND i.n_nationkey < o.n_nationkey + 1
				GROUP BY i.n_regionkey LIMIT 1 OFFSET 1) FROM nation o`,
			reducer: plan.SubqueryRef_NOT_EXISTS, groups: 1, captures: 2, offset: true,
		},
		{
			name: "implicit group and empty input HAVING",
			sql: `SELECT EXISTS (SELECT COUNT(*) FROM nation i WHERE i.n_nationkey < o.n_nationkey
				HAVING COUNT(*) = 0) FROM nation o`,
			reducer: plan.SubqueryRef_EXISTS, captures: 1, having: "=",
		},
		{
			name: "implicit group and empty input without HAVING",
			sql: `SELECT EXISTS (SELECT COUNT(*) FROM nation i WHERE i.n_nationkey < o.n_nationkey)
				FROM nation o`,
			reducer: plan.SubqueryRef_EXISTS, captures: 1,
		},
		{
			name: "grouped equality",
			sql: `SELECT o.n_nationkey FROM nation o WHERE EXISTS (
				SELECT MAX(i.n_nationkey) FROM nation i WHERE i.n_nationkey = o.n_nationkey
				GROUP BY i.n_regionkey HAVING COUNT(*) >= 2)`,
		},
		{
			name: "grouped null-safe equality",
			sql: `SELECT o.n_nationkey FROM nation o WHERE EXISTS (
				SELECT MAX(i.n_nationkey) FROM nation i WHERE i.n_nationkey <=> o.n_nationkey
				GROUP BY i.n_regionkey HAVING COUNT(*) >= 2)`,
		},
		{
			name: "grouped expression equality",
			sql: `SELECT o.n_nationkey FROM nation o WHERE EXISTS (
				SELECT MAX(i.n_nationkey) FROM nation i WHERE i.n_nationkey + 1 = o.n_nationkey
				GROUP BY i.n_regionkey HAVING COUNT(*) >= 2)`,
		},
		{
			name: "grouped two-key equality",
			sql: `SELECT o.n_nationkey FROM nation o WHERE EXISTS (
				SELECT MAX(i.n_nationkey) FROM nation i
				WHERE i.n_nationkey = o.n_nationkey AND i.n_regionkey = o.n_regionkey
				GROUP BY i.n_regionkey HAVING COUNT(*) >= 2)`,
		},
		{
			name: "correlation above an independent aggregate",
			sql: `SELECT o.n_nationkey FROM nation o WHERE EXISTS (
				SELECT d.k FROM (SELECT MAX(i.n_nationkey) AS k FROM nation i) d WHERE d.k < o.n_nationkey)`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := mustPlanSQL(t, tc.sql)
			q := p.GetQuery()
			if tc.captures == 0 {
				require.Empty(t, q.GetCorrelation().GetPrograms())
				require.True(t, reachablePlanHasNodeType(q, plan.Node_AGG))
				require.True(t, reachablePlanHasJoinType(q, plan.Node_SEMI) || reachablePlanHasJoinType(q, plan.Node_MARK))
				return
			}

			require.NoError(t, q.ValidateCorrelation())
			programs := q.GetCorrelation().GetPrograms()
			require.Len(t, programs, 1)
			program := programs[0]
			require.Len(t, program.InputTypes, tc.captures)
			var calls []*plan.DependentExpr
			require.NoError(t, plan.WalkQueryNodes(q, func(_ int32, node *plan.Node) error {
				return plan.VisitExpressionsInOwner(node, func(expr *plan.Expr) error {
					return plan.VisitExprTree(expr, func(e *plan.Expr) error {
						if call := e.GetDependent(); call != nil {
							calls = append(calls, call)
						}
						return nil
					})
				})
			}))
			require.Len(t, calls, 1)
			require.Equal(t, tc.reducer, calls[0].Reducer)
			require.Len(t, calls[0].Inputs, tc.captures)

			child := func(n *plan.Node) *plan.Node {
				t.Helper()
				require.Len(t, n.Children, 1)
				return q.Nodes[n.Children[0]]
			}
			root := q.Nodes[program.RootNode]
			require.Equal(t, plan.Node_PROJECT, root.NodeType)
			if tc.offset {
				limit, ok := getLiteralUint64(root.Limit)
				require.True(t, ok)
				require.EqualValues(t, 1, limit)
				offset, ok := getLiteralUint64(root.Offset)
				require.True(t, ok)
				require.EqualValues(t, 1, offset)
			}
			agg := child(root)
			if tc.having != "" {
				require.Equal(t, plan.Node_FILTER, agg.NodeType)
				require.Len(t, agg.FilterList, 1)
				having := agg.FilterList[0].GetF()
				require.NotNil(t, having)
				require.Equal(t, tc.having, having.Func.ObjName)
				require.NotNil(t, having.Args[0].GetCol())
				agg = child(agg)
			}
			require.Equal(t, plan.Node_AGG, agg.NodeType)
			require.Len(t, agg.GroupBy, tc.groups)
			if tc.groups != 0 {
				require.Regexp(t, `(?i)(^|\.)n_regionkey$`, agg.GroupBy[0].GetCol().GetName())
			}
			filter := child(agg)
			require.Equal(t, plan.Node_FILTER, filter.NodeType)
			require.Equal(t, plan.Node_TABLE_SCAN, child(filter).NodeType)
			slots := make(map[uint32]bool)
			var comparisons []string
			for _, predicate := range filter.FilterList {
				comparisons = append(comparisons, predicate.GetF().GetFunc().GetObjName())
				require.NoError(t, plan.VisitExprTree(predicate, func(e *plan.Expr) error {
					if slot := e.GetSlot(); slot != nil {
						require.Equal(t, calls[0].ProgramId, slot.ProgramId)
						slots[slot.Ordinal] = true
					}
					return nil
				}))
			}
			require.Len(t, slots, tc.captures)
			require.Contains(t, comparisons, "<")
			if tc.captures == 2 {
				require.Contains(t, comparisons, "<=>")
			}
		})
	}
}

func TestCorrelatedExistsVolatileAggregateSibling(t *testing.T) {
	const sql = `SELECT o.k FROM (
		SELECT n_nationkey AS k FROM nation UNION ALL SELECT n_nationkey FROM nation
	) o WHERE EXISTS (
		SELECT MAX(i.n_nationkey) FROM nation i
		WHERE i.n_nationkey = o.k AND nextval('aggregate_sibling_seq') = '1'
		GROUP BY i.n_regionkey HAVING COUNT(*) = 1)`
	p := mustPlanSQL(t, sql)
	q := p.GetQuery()
	require.True(t, reachablePlanHasNodeType(q, plan.Node_UNION_ALL))
	require.NoError(t, q.ValidateCorrelation())
	programs := q.GetCorrelation().GetPrograms()
	require.Len(t, programs, 1, "repeated outer keys must invoke the aggregate independently")
	require.Len(t, programs[0].InputTypes, 1)

	n := q.Nodes[programs[0].RootNode]
	for n.NodeType != plan.Node_AGG {
		require.Len(t, n.Children, 1)
		n = q.Nodes[n.Children[0]]
	}
	require.Len(t, n.Children, 1)
	filter := q.Nodes[n.Children[0]]
	require.Equal(t, plan.Node_FILTER, filter.NodeType)
	require.Len(t, filter.FilterList, 2)
	var sequence, slot bool
	for _, predicate := range filter.FilterList {
		sequence = sequence || ContainsSequenceFunction(predicate)
		require.NoError(t, plan.VisitExprTree(predicate, func(e *plan.Expr) error {
			slot = slot || e.GetSlot() != nil
			return nil
		}))
	}
	require.True(t, sequence, "the sequence must stay below the invocation's aggregate")
	require.True(t, slot, "the equality must stay below the invocation's aggregate")
}

func TestCorrelatedExistsAggregateVolatility(t *testing.T) {
	const aggregate = `SELECT MAX(i.k) FROM %s WHERE i.k = o.k %s GROUP BY i.g HAVING %s`
	const table = `(SELECT n_nationkey AS k, n_regionkey AS g FROM nation) i`
	for _, tc := range []struct {
		name, with, source, filter, having string
		programs                           int
	}{
		{name: "having", source: table, having: "COUNT(*) = 1 AND NEXTVAL('s') = '1'", programs: 1},
		{name: "aggregate in having", source: table, having: "MAX(NEXTVAL('s')) = '1'", programs: 1},
		{name: "local CTE", with: `WITH r AS (
			SELECT n_nationkey AS k, n_regionkey AS g FROM nation WHERE NEXTVAL('s') = '1') `,
			source: "r i JOIN r j ON i.k = j.k", having: "COUNT(*) = 1", programs: 1},
		{name: "values", source: "(VALUES ROW(3, 1, NEXTVAL('s'))) i(k, g, v)",
			filter: "AND i.v = '1'", having: "COUNT(*) = 1", programs: 1},
		{name: "window", source: `(SELECT n_nationkey AS k, n_regionkey AS g,
			FIRST_VALUE(NEXTVAL('s')) OVER (ORDER BY n_nationkey) AS v FROM nation) i`,
			filter: "AND i.v = '1'", having: "COUNT(*) = 1", programs: 1},
		{name: "count distinct", source: table, having: "COUNT(DISTINCT i.k) = 1"},
		{name: "sum distinct", source: table, having: "SUM(DISTINCT i.k) > 0"},
		{name: "volatile distinct", source: table, having: "COUNT(DISTINCT NEXTVAL('s')) = 1", programs: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := `SELECT o.k FROM (SELECT n_nationkey AS k FROM nation
				UNION ALL SELECT n_nationkey FROM nation) o WHERE EXISTS (` +
				tc.with + fmt.Sprintf(aggregate, tc.source, tc.filter, tc.having) + ")"
			p := mustPlanSQL(t, sql)
			q := p.GetQuery()
			require.NoError(t, q.ValidateCorrelation())
			require.Len(t, q.GetCorrelation().GetPrograms(), tc.programs)
			if tc.programs == 0 {
				require.True(t, reachablePlanHasJoinType(q, plan.Node_MARK) || reachablePlanHasJoinType(q, plan.Node_SEMI))
			}
		})
	}
}

func TestCorrelatedExistsAggregateEnclosingCTE(t *testing.T) {
	const volatile = "SELECT n_nationkey k, n_regionkey g FROM nation WHERE RAND() >= 0"
	const counted = "SELECT n_nationkey k, n_regionkey g, COUNT(%s) c FROM nation GROUP BY n_nationkey, n_regionkey"
	const stableHaving = "COUNT(*) = 1"
	const effectfulHaving = stableHaving + " AND MAX(i.c) = MAX(j.c) AND NEXTVAL('s') = '1'"
	for _, tc := range []struct {
		name, cte, project, having string
		programs                   int
		captureError               bool
	}{
		{name: "constant projection", cte: volatile, project: "1", having: stableHaving},
		{name: "unused UUID projection", cte: volatile, project: "UUID()", having: stableHaving},
		{name: "unused sequence projection", cte: volatile, project: "NEXTVAL('s')", having: stableHaving},
		{name: "unused UUID aggregate", cte: volatile, project: "MAX(UUID())", having: stableHaving},
		{name: "unused window and aggregate", cte: volatile, project: "MAX(UUID()), ROW_NUMBER() OVER ()", having: stableHaving},
		{name: "unused partitioned window", cte: volatile, project: "ROW_NUMBER() OVER (PARTITION BY MAX(UUID()) ORDER BY COUNT(*))", having: stableHaving},
		{name: "consumed window", cte: volatile, project: "ROW_NUMBER() OVER (ORDER BY MAX(UUID())) AS rn",
			having: stableHaving + " ORDER BY rn LIMIT 1", captureError: true},
		{name: "unused sequence aggregate", cte: volatile, project: "MAX(NEXTVAL('s'))", having: stableHaving},
		{name: "order by another aggregate", cte: volatile, project: "MAX(UUID()) AS m, COUNT(*) AS c",
			having: stableHaving + " ORDER BY c LIMIT 1"},
		{name: "aggregate having alias", cte: volatile, project: "MAX(UUID()) AS m",
			having: stableHaving + " AND m IS NOT NULL", captureError: true},
		{name: "aggregate order alias", cte: volatile, project: "COUNT(*) AS c, MAX(UUID()) AS m",
			having: stableHaving + " ORDER BY m LIMIT 1", captureError: true},
		{name: "distinct aggregate result", cte: volatile, project: "DISTINCT MAX(UUID())",
			having: stableHaving, captureError: true},
		{name: "observed UUID alias", cte: volatile, project: "UUID() AS v",
			having: stableHaving + " AND v <> ''", captureError: true},
		{name: "plain count", cte: fmt.Sprintf(counted, "n_name"), project: "1", having: effectfulHaving, programs: 1},
		{name: "distinct count", cte: fmt.Sprintf(counted, "DISTINCT n_name"), project: "1", having: effectfulHaving, programs: 1},
		{name: "distinct count volatile input", cte: fmt.Sprintf(counted, "DISTINCT UUID()"),
			project: "1", having: effectfulHaving, captureError: true},
		{name: "volatile capture", cte: volatile, project: "1",
			having: stableHaving + " AND NEXTVAL('s') = '1'", captureError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := fmt.Sprintf(`WITH e AS (%s)
				SELECT o.n_nationkey FROM nation o WHERE EXISTS (
					SELECT %s FROM e i JOIN e j ON i.k = j.k WHERE i.k = o.n_nationkey
					GROUP BY i.g HAVING %s)`, tc.cte, tc.project, tc.having)
			p, err := runOneStmt(newTestOptimizer(t), t, query)
			if tc.captureError {
				require.ErrorContains(t, err, "shared CTE capture across dependent invocations")
				return
			}
			require.NoError(t, err)
			q := p.GetQuery()
			require.NoError(t, q.ValidateCorrelation())
			require.Len(t, q.GetCorrelation().GetPrograms(), tc.programs)
			if tc.programs == 0 {
				require.True(t, reachablePlanHasJoinType(q, plan.Node_MARK) || reachablePlanHasJoinType(q, plan.Node_SEMI))
				var sourceSteps []int32
				for _, node := range reachableFlattenSubqueryNodes(q) {
					if node.NodeType == plan.Node_AGG {
						for _, agg := range node.AggList {
							require.False(t, ContainsVolatileFunction(agg), "unused aggregates must not execute")
						}
					}
					if node.NodeType == plan.Node_SINK_SCAN {
						require.Len(t, node.SourceStep, 1)
						sourceSteps = append(sourceSteps, node.SourceStep[0])
					}
				}
				require.Len(t, sourceSteps, 2)
				require.Equal(t, sourceSteps[0], sourceSteps[1], "both readers must use the same publication")
			}
		})
	}
}

func TestCorrelatedExistsAggregateDemandBoundaries(t *testing.T) {
	ctx := newTestCompiler(t, true)
	random := makeVolatileJoinFilter(t, ctx, nil).GetF().Args[0]
	maximum := mustBindFunction(t, ctx.GetContext(), "max", []*plan.Expr{random})
	result := GetColExpr(maximum.Typ, 2, 0)
	root := &plan.Node{NodeType: plan.Node_PROJECT, BindingTags: []int32{3},
		Children: []int32{1}, ProjectList: []*plan.Expr{result}}
	agg := &plan.Node{NodeType: plan.Node_AGG, BindingTags: []int32{1, 2}, Children: []int32{2},
		GroupBy: []*plan.Expr{GetColExpr(random.Typ, 4, 0)}, AggList: []*plan.Expr{maximum}}
	builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{root, agg, {NodeType: plan.Node_TABLE_SCAN}}}}
	volatile := func() bool {
		return builder.planSubtreeContainsVolatile(0, &existenceDemand{owner: &BindContext{}})
	}
	require.False(t, volatile())
	require.True(t, builder.planSubtreeContainsVolatile(0, nil), "ordinary consumers keep the projection")
	agg.FilterList = []*plan.Expr{result}
	require.True(t, volatile(), "HAVING attached directly to AGG")
	agg.FilterList = nil
	root.Limit = result
	require.True(t, volatile(), "page bound")
	root.Limit, root.Offset = nil, result
	require.True(t, volatile(), "offset")
	root.Offset, root.RankOption = nil, &plan.RankOption{}
	require.True(t, volatile(), "opaque ranking")
	root.RankOption = nil
	builder.qry.Steps = []int32{1}
	require.True(t, volatile(), "aggregate shared by another step")
}

func TestCorrelatedExistsUnobservedGroups(t *testing.T) {
	const grouped = `(SELECT MAX(i.n_nationkey) FROM nation i
		WHERE i.n_nationkey < o.n_nationkey GROUP BY i.n_regionkey`
	for _, tc := range []struct {
		name, predicate string
		dependent       bool
	}{
		{"exists", "EXISTS " + grouped + ")", false},
		{"not exists", "NOT EXISTS " + grouped + ")", false},
		{"not exists unused aggregate", "NOT EXISTS (SELECT MAX(UUID()) FROM nation i WHERE i.n_nationkey < o.n_nationkey GROUP BY i.n_regionkey)", false},
		{"sorted positive limit", "EXISTS " + grouped + " ORDER BY MAX(i.n_nationkey) LIMIT 1)", false},
		{"limit zero", "EXISTS " + grouped + " LIMIT 0)", false},
		{"offset", "EXISTS " + grouped + " LIMIT 1 OFFSET 1)", true},
		{"dynamic offset", "EXISTS " + grouped + " LIMIT 1 OFFSET ?)", true},
		{"having", "EXISTS " + grouped + " HAVING COUNT(*) >= 2)", true},
		{"implicit aggregate", "EXISTS (SELECT COUNT(*) FROM nation i WHERE i.n_nationkey < o.n_nationkey)", true},
		{"rollup", "EXISTS " + grouped + " WITH ROLLUP)", true},
		{"volatile input filter", "EXISTS (SELECT MAX(i.n_nationkey) FROM nation i WHERE i.n_nationkey < o.n_nationkey + RAND() GROUP BY i.n_regionkey)", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "SELECT o.n_nationkey FROM nation o WHERE " + tc.predicate
			if tc.name == "dynamic offset" {
				sql = "PREPARE grouped_page FROM '" + sql + "'"
			}
			p := mustPlanSQL(t, sql)
			if tc.name == "dynamic offset" {
				p = p.GetDcl().GetPrepare().GetPlan()
			}
			q := p.GetQuery()
			if tc.dependent {
				require.NoError(t, q.ValidateCorrelation())
				require.Len(t, q.GetCorrelation().GetPrograms(), 1)
			} else {
				require.Empty(t, q.GetCorrelation().GetPrograms())
				if tc.name != "limit zero" {
					require.True(t, reachablePlanHasJoinType(q, plan.Node_MARK) ||
						reachablePlanHasJoinType(q, plan.Node_SEMI) || reachablePlanHasJoinType(q, plan.Node_ANTI))
				}
			}
		})
	}
}

func TestCorrelatedExistsBoundEqualityDomain(t *testing.T) {
	for _, tc := range []struct {
		name        string
		inner       plan.Type
		outer       plan.Type
		op          string
		wantProgram bool
	}{
		{"JSON and BOOL equality", plan.Type{Id: int32(types.T_json)}, plan.Type{Id: int32(types.T_bool)}, "=", true},
		{"JSON and BOOL null-safe equality", plan.Type{Id: int32(types.T_json)}, plan.Type{Id: int32(types.T_bool)}, "<=>", true},
		{"JSON and FLOAT", plan.Type{Id: int32(types.T_json)}, plan.Type{Id: int32(types.T_float32)}, "=", true},
		{"JSON and VARCHAR", plan.Type{Id: int32(types.T_json)}, plan.Type{Id: int32(types.T_varchar), Width: 32}, "=", false},
		{"DATETIME and TIMESTAMP equality normalized by the binder", plan.Type{Id: int32(types.T_datetime), Scale: 6}, plan.Type{Id: int32(types.T_timestamp)}, "=", false},
		{"nullable integers", plan.Type{Id: int32(types.T_int32)}, plan.Type{Id: int32(types.T_int32)}, "<=>", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newTestOptimizer(t)
			nation := opt.ctxt.tables["nation"]
			for _, col := range nation.Cols {
				switch col.Name {
				case "n_name":
					col.Typ = tc.inner
				case "n_comment":
					col.Typ = tc.outer
				}
			}
			p := mustPlan(t, opt, fmt.Sprintf(`SELECT o.n_nationkey FROM nation o
				WHERE EXISTS (SELECT COUNT(*) FROM nation i WHERE i.n_name %s o.n_comment
				GROUP BY i.n_regionkey HAVING COUNT(*) >= 2)`, tc.op))
			q := p.GetQuery()
			if tc.wantProgram {
				require.NoError(t, q.ValidateCorrelation())
				programs := q.GetCorrelation().GetPrograms()
				require.Len(t, programs, 1)
				require.Len(t, programs[0].InputTypes, 1)
				require.Equal(t, tc.outer.Id, programs[0].InputTypes[0].Id)
			} else {
				require.Empty(t, q.GetCorrelation().GetPrograms())
				require.True(t, reachablePlanHasJoinType(q, plan.Node_MARK) || reachablePlanHasJoinType(q, plan.Node_SEMI))
			}
		})
	}
}

func TestCorrelatedExistsMixedDomainPagination(t *testing.T) {
	for _, consumer := range []struct {
		sql     string
		reducer plan.SubqueryRef_Type
	}{
		{"EXISTS", plan.SubqueryRef_EXISTS},
		{"NOT EXISTS", plan.SubqueryRef_NOT_EXISTS},
	} {
		for _, domain := range []struct {
			name         string
			inner, outer types.T
			ops          []string
		}{
			{"json-bool", types.T_json, types.T_bool, []string{"=", "<=>"}},
			{"integer", types.T_int32, types.T_int32, []string{"="}},
		} {
			for _, op := range domain.ops {
				for _, page := range []string{"LIMIT 1", "LIMIT 1 OFFSET 0", "LIMIT 1 OFFSET 1", "LIMIT 0", "LIMIT 0 OFFSET 1"} {
					t.Run(consumer.sql+"/"+domain.name+"/"+op+"/"+page, func(t *testing.T) {
						opt := newTestOptimizer(t)
						for _, col := range opt.ctxt.tables["nation"].Cols {
							switch col.Name {
							case "n_name":
								col.Typ = plan.Type{Id: int32(domain.inner)}
							case "n_comment":
								col.Typ = plan.Type{Id: int32(domain.outer)}
							}
						}
						p := mustPlan(t, opt, fmt.Sprintf(`SELECT o.n_nationkey FROM nation o
							WHERE %s (SELECT 1 FROM nation i WHERE i.n_name %s o.n_comment %s)`,
							consumer.sql, op, page))
						q := p.GetQuery()
						nodes := reachableFlattenSubqueryNodes(q)
						var partitioned bool
						for _, node := range nodes {
							for _, expr := range node.WinSpecList {
								if window := expr.GetW(); window != nil && window.Name == "row_number" && len(window.PartitionBy) > 0 {
									partitioned = true
								}
							}
						}

						hasPositivePageOffset := page == "LIMIT 1 OFFSET 1"
						if domain.inner == domain.outer || !hasPositivePageOffset {
							require.Empty(t, q.GetCorrelation().GetPrograms())
							require.Equal(t, hasPositivePageOffset, partitioned)
							assertReachablePlanHasNoCorrelatedExpr(t, q)
							return
						}

						require.False(t, partitioned)
						require.NoError(t, q.ValidateCorrelation())
						programs := q.GetCorrelation().GetPrograms()
						require.Len(t, programs, 1)
						require.Len(t, programs[0].InputTypes, 1)
						require.Equal(t, int32(domain.outer), programs[0].InputTypes[0].Id)
						var reducers []plan.SubqueryRef_Type
						for _, node := range nodes {
							require.NoError(t, plan.VisitExpressionsInOwner(node, func(expr *plan.Expr) error {
								return plan.VisitExprTree(expr, func(expr *plan.Expr) error {
									if call := expr.GetDependent(); call != nil {
										reducers = append(reducers, call.Reducer)
									}
									return nil
								})
							}))
						}
						require.Equal(t, []plan.SubqueryRef_Type{consumer.reducer}, reducers)
					})
				}
			}
		}
	}
}

func TestCorrelatedRootPaginationWithSharedVolatileCTE(t *testing.T) {
	emptyPages := []string{"LIMIT 0", "LIMIT 0 OFFSET 2", "LIMIT 0 OFFSET 18446744073709551615", "LIMIT 0 OFFSET ?"}
	existentialPages := append([]string{"LIMIT 1", "LIMIT 1 OFFSET 0"}, emptyPages...)
	for _, tc := range []struct {
		consumer     string
		pages        []string
		captureError bool
	}{
		{"EXISTS", existentialPages, false},
		{"NOT EXISTS", existentialPages, false},
		{"10 IN", emptyPages, false},
		{"10 NOT IN", emptyPages, false},
		{"9 < ANY", emptyPages, false},
		{"19 > ALL", emptyPages, false},
		{"10 =", emptyPages, true},
	} {
		for _, page := range tc.pages {
			t.Run(tc.consumer+"/"+page, func(t *testing.T) {
				opt := NewEmptyMockOptimizer(testutil.NewPlanProcess(t))
				opt.ctxt.dbs = map[string]bool{"tpch": true}
				opt.ctxt.tables["inner_json"] = &plan.TableDef{TblId: 1, Name: "inner_json", Cols: []*plan.ColDef{
					{Name: "k", Typ: plan.Type{Id: int32(types.T_json)}},
					{Name: "g", Typ: plan.Type{Id: int32(types.T_int32)}},
				}}
				opt.ctxt.tables["outer_bool"] = &plan.TableDef{TblId: 2, Name: "outer_bool", Cols: []*plan.ColDef{
					{Name: "k", Typ: plan.Type{Id: int32(types.T_bool)}},
				}}
				opt.ctxt.objects["inner_json"] = &plan.ObjectRef{Obj: 1, ObjName: "inner_json"}
				opt.ctxt.objects["outer_bool"] = &plan.ObjectRef{Obj: 2, ObjName: "outer_bool"}
				sql := fmt.Sprintf(`WITH shared AS (SELECT k, g, RAND() AS r FROM inner_json)
					SELECT COUNT(*) FROM outer_bool o WHERE %s
						(SELECT i.g FROM shared i WHERE i.k <=> o.k AND i.r >= 0 %s)`, tc.consumer, page)
				prepared := page == "LIMIT 0 OFFSET ?"
				if prepared {
					sql = "PREPARE page FROM '" + sql + "'"
				}
				p, err := runOneStmt(opt, t, sql)
				if tc.captureError {
					require.ErrorContains(t, err, "shared CTE capture across dependent invocations")
					return
				}
				require.NoError(t, err)
				if prepared {
					p = p.GetDcl().GetPrepare().GetPlan()
				}
				q := p.GetQuery()
				require.NotNil(t, q)
				require.Empty(t, q.GetCorrelation().GetPrograms())
				assertReachablePlanHasNoCorrelatedExpr(t, q)
			})
		}
	}
}

func TestCorrelatedPaginationBoundsAndCTE(t *testing.T) {
	const direct = "SELECT 1 FROM nation i WHERE i.n_name <=> o.n_comment "
	const cte = "WITH matches AS (SELECT i.n_nationkey FROM nation i WHERE i.n_name <=> o.n_comment"
	for _, tc := range []struct {
		name, subquery string
		prepared       bool
		dependent      bool
	}{
		{"parameter limit", direct + "LIMIT ?", true, true},
		{"parameter offset", direct + "LIMIT 1 OFFSET ?", true, true},
		{"derived page below literal root", "SELECT * FROM (" + direct + "LIMIT 1 OFFSET 1) d LIMIT 1", false, true},
		{"CTE page below literal root", cte + " AND RAND() >= 0 LIMIT 1 OFFSET 1) SELECT * FROM matches LIMIT 1", false, true},
		{"standalone offset", direct + "OFFSET 1", false, true},
		// RAND forces CTE publication, so admission must follow a source step.
		{"source step", cte + " AND RAND() >= 0) SELECT * FROM matches LIMIT 1 OFFSET 1", false, true},
		{"integer CTE", cte + ") SELECT * FROM matches LIMIT 1 OFFSET 1", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner, outer := types.T_int32, types.T_int32
			if tc.dependent {
				inner, outer = types.T_json, types.T_bool
			}
			opt := newTestOptimizer(t)
			for _, col := range opt.ctxt.tables["nation"].Cols {
				switch col.Name {
				case "n_name":
					col.Typ = plan.Type{Id: int32(inner)}
				case "n_comment":
					col.Typ = plan.Type{Id: int32(outer)}
				}
			}
			sql := "SELECT o.n_nationkey FROM nation o WHERE EXISTS (" + tc.subquery + ")"
			if tc.prepared {
				sql = "PREPARE page FROM '" + sql + "'"
			}
			p := mustPlan(t, opt, sql)
			if tc.prepared {
				p = p.GetDcl().GetPrepare().GetPlan()
			}
			q := p.GetQuery()
			require.NotNil(t, q)
			require.NoError(t, q.ValidateCorrelation())
			programs := q.GetCorrelation().GetPrograms()
			if tc.dependent {
				require.Len(t, programs, 1)
				require.Len(t, programs[0].InputTypes, 1)
				require.Equal(t, int32(outer), programs[0].InputTypes[0].Id)
				if tc.name == "source step" || tc.name == "CTE page below literal root" {
					require.Contains(t, q.GetCorrelation().GetStepOwners(), uint32(1))
				}
				return
			}
			require.Empty(t, programs)
			var partitioned bool
			for _, node := range reachableFlattenSubqueryNodes(q) {
				for _, expr := range node.WinSpecList {
					if window := expr.GetW(); window != nil && window.Name == "row_number" && len(window.PartitionBy) > 0 {
						partitioned = true
					}
				}
			}
			require.True(t, partitioned)
		})
	}
}

func TestCorrelatedPaginationSourceStepAdmission(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		inner, outer            types.T
		rootLimit, rootOffset   uint64
		deepPage, throughSource bool
		wantDependent           bool
	}{
		{"mixed with root offset", types.T_json, types.T_bool, 1, 1, false, true, true},
		{"mixed with only root limit", types.T_json, types.T_bool, 1, 0, false, true, false},
		{"mixed with source page under root limit", types.T_json, types.T_bool, 1, 0, true, true, true},
		{"mixed with nested page under zero root limit", types.T_json, types.T_bool, 0, 2, true, false, true},
		{"same domain with source page under root limit", types.T_int32, types.T_int32, 1, 0, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Isolate the depth-one filter from the deeper lexical references
			// that can independently make a correlated CTE dependent.
			inner := GetColExpr(plan.Type{Id: int32(tc.inner)}, 1, 0)
			outer := &plan.Expr{
				Typ:  plan.Type{Id: int32(tc.outer)},
				Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 2, Depth: 1}},
			}
			equality := mustBindFunction(t, t.Context(), "<=>", []*plan.Expr{inner, outer})
			source := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{1}}
			if tc.deepPage {
				source.Limit = MakePlan2Uint64ConstExprWithType(1)
			}
			root := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{2}, Limit: MakePlan2Uint64ConstExprWithType(tc.rootLimit)}
			if tc.throughSource {
				root.Children[0] = 4
			}
			if tc.rootOffset != 0 {
				root.Offset = MakePlan2Uint64ConstExprWithType(tc.rootOffset)
			}
			builder := &QueryBuilder{qry: &plan.Query{
				Steps: []int32{3},
				Nodes: []*plan.Node{
					{NodeType: plan.Node_TABLE_SCAN},
					{NodeType: plan.Node_FILTER, Children: []int32{0}, FilterList: []*plan.Expr{equality}},
					source,
					{NodeType: plan.Node_SINK, Children: []int32{2}},
					{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},
					root,
				},
			}}
			require.Equal(t, tc.wantDependent, builder.subqueryNeedsDependent(&plan.SubqueryRef{
				NodeId: 5, Typ: plan.SubqueryRef_EXISTS,
			}))
		})
	}
}

func TestCorrelatedQuantifiedMixedDomainPagination(t *testing.T) {
	const input = " (SELECT i.n_nationkey FROM nation i WHERE i.n_name <=> o.n_comment "
	for _, tc := range []struct {
		name, sql string
		outer     types.T
		prepared  bool
	}{
		{"in", "SELECT 1 IN (SELECT i.n_nationkey FROM nation i WHERE i.n_name = o.n_comment LIMIT 1) FROM nation o", types.T_bool, false},
		{"not-in", "SELECT 1 NOT IN" + input + "LIMIT 1 OFFSET 1) FROM nation o", types.T_bool, false},
		{"any", "SELECT 0 < ANY (SELECT i.n_nationkey FROM nation i WHERE o.n_comment <=> i.n_name LIMIT 1) FROM nation o", types.T_bool, false},
		{"all", "SELECT 0 < ALL" + input + "LIMIT 1) FROM nation o", types.T_bool, false},
		{"all with JSON/numeric", "SELECT 0 < ALL (SELECT i.n_nationkey FROM nation i WHERE i.n_name = o.n_comment LIMIT 1 OFFSET 1) FROM nation o", types.T_float32, false},
		{"scalar", "SELECT (SELECT i.n_nationkey FROM nation i WHERE i.n_name = o.n_comment LIMIT 1 OFFSET 1) FROM nation o", types.T_bool, false},
		{"scalar with outer projection", "SELECT (SELECT o.n_nationkey + i.n_nationkey FROM nation i WHERE i.n_name <=> o.n_comment LIMIT 2) FROM nation o", types.T_bool, false},
		{"in with parameter limit", "SELECT 1 IN" + input + "LIMIT ?) FROM nation o", types.T_bool, true},
		{"any with parameter limit", "SELECT 0 < ANY" + input + "LIMIT ?) FROM nation o", types.T_bool, true},
		{"all with parameter limit", "SELECT 0 < ALL" + input + "LIMIT ?) FROM nation o", types.T_bool, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newTestOptimizer(t)
			for _, col := range opt.ctxt.tables["nation"].Cols {
				switch col.Name {
				case "n_name":
					col.Typ = plan.Type{Id: int32(types.T_json)}
				case "n_comment":
					col.Typ = plan.Type{Id: int32(tc.outer)}
				}
			}
			sql := tc.sql
			if tc.prepared {
				sql = "PREPARE page FROM '" + sql + "'"
			}
			p := mustPlan(t, opt, sql)
			if tc.prepared {
				p = p.GetDcl().GetPrepare().GetPlan()
			}
			q := p.GetQuery()
			require.NotNil(t, q)
			require.NoError(t, q.ValidateCorrelation())
			require.Len(t, q.GetCorrelation().GetPrograms(), 1)
		})
	}
}
