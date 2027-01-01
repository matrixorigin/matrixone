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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestDecreaseDepthInExpressionLists(t *testing.T) {
	corr := func(depth int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 9, Depth: depth}}}
	}
	shallow, shared := corr(1), corr(2)
	extra := make([]*plan.Expr, 5)
	for i := range extra {
		extra[i] = corr(2)
	}
	list := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
		shallow, shared, shared,
	}}}}
	list.GetList().List = append(list.GetList().List, extra...)
	list.GetList().List = append(list.GetList().List, extra[len(extra)-1])
	pred := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{list}}}}
	filters, joins := decreaseDepthAndDispatch([]*plan.Expr{pred, shared, corr(1)})

	require.Len(t, filters, 2)
	require.Len(t, joins, 1)
	require.NotNil(t, shallow.GetCol())
	require.Equal(t, int32(1), shared.GetCorr().Depth)
	for _, expr := range extra {
		require.Equal(t, int32(1), expr.GetCorr().Depth)
	}
	require.NotNil(t, joins[0].GetCol())
}

func TestRowComparisonLowersSharedCorrelatedResultsOnce(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	shared := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 9, Depth: 2}}}
	ctx := &BindContext{results: []*plan.Expr{shared, shared}}
	child := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
		makePlan2Int64ConstExprWithType(1), makePlan2Int64ConstExprWithType(2),
	}}}}
	comparison, err := builder.generateRowComparison("=", child, ctx, true)
	require.NoError(t, err)
	for _, term := range comparison.GetF().Args {
		correlated := term.GetF().Args[1].GetCorr()
		require.NotNil(t, correlated)
		require.Equal(t, int32(1), correlated.Depth)
	}
}

func TestPullupCorrelatedPredicateLists(t *testing.T) {
	for _, aggregate := range []bool{false, true} {
		name := "project"
		if aggregate {
			name = "aggregate"
		}
		t.Run(name, func(t *testing.T) {
			builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
			const inputTag, outputTag = 1, 2
			local := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: inputTag}}}
			outer := &plan.Expr{Typ: local.Typ, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 3, Depth: 1}}}
			constant := &plan.Expr{Typ: local.Typ, Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{makePlan2Int64ConstExprWithType(1)}}}}
			nestedLocal := &plan.Expr{Typ: local.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: inputTag, ColPos: 1}}}
			nested := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{nestedLocal}}}}
			list := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{local, outer, constant, nested}}}}
			predicate := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{list}}}}
			node := &plan.Node{}
			if aggregate {
				predicate = builder.pullupThroughAgg(nil, node, outputTag, predicate)
				require.Len(t, node.GroupBy, 2)
				require.EqualValues(t, inputTag, node.GroupBy[0].GetCol().RelPos)
				require.EqualValues(t, 1, node.GroupBy[1].GetCol().ColPos)
			} else {
				predicate = builder.pullupThroughProj(nil, node, outputTag, predicate)
				require.Len(t, node.ProjectList, 2)
				require.EqualValues(t, inputTag, node.ProjectList[0].GetCol().RelPos)
				require.EqualValues(t, 1, node.ProjectList[1].GetCol().ColPos)
			}
			items := predicate.GetF().Args[0].GetList().List
			require.EqualValues(t, outputTag, items[0].GetCol().RelPos)
			require.NotNil(t, items[1].GetCorr())
			require.Same(t, constant, items[2], "a constant list item must retain its evaluation boundary")
			require.EqualValues(t, outputTag, items[3].GetList().List[0].GetCol().RelPos)
		})
	}
}

func TestPullupSharedCorrelatedExpressionOnce(t *testing.T) {
	for _, aggregate := range []bool{false, true} {
		name := "project"
		if aggregate {
			name = "aggregate"
		}
		t.Run(name, func(t *testing.T) {
			builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
			local := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1}}}
			outer := &plan.Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 3, Depth: 1}}}
			shared := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{local, outer}}}}
			list := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{shared}}}}
			predicate := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{shared, list}}}}
			node := &plan.Node{}
			if aggregate {
				builder.pullupThroughAgg(nil, node, 2, predicate)
				require.Len(t, node.GroupBy, 1)
				require.EqualValues(t, 1, node.GroupBy[0].GetCol().RelPos)
			} else {
				builder.pullupThroughProj(nil, node, 2, predicate)
				require.Len(t, node.ProjectList, 1)
				require.EqualValues(t, 1, node.ProjectList[0].GetCol().RelPos)
			}
			require.EqualValues(t, 2, shared.GetF().Args[0].GetCol().RelPos)
		})
	}
}

func TestScalarProjectionLiftableSpecialDomains(t *testing.T) {
	display := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 9, Depth: 1}},
	}
	framed, encoding, err := types.EncodeEnumMembers([]string{"a,b", "c"})
	require.NoError(t, err)
	for _, typ := range []plan.Type{
		{Id: int32(types.T_enum), Enumvalues: "a,b"},
		{Id: int32(types.T_enum), Enumvalues: framed, EnumEncoding: encoding},
		{Id: int32(types.T_enum), Enumvalues: "A,a", EnumCollation: types.EnumCollationUTF8Bin},
		{Id: int32(types.T_uint64), Enumvalues: "x,y"},
		{Id: int32(types.T_uint64), Enumvalues: "x,y", EnumCollation: types.EnumCollationUTF8Bin},
		{Id: int32(types.T_uint64), Enumvalues: "x,y", EnumCollation: types.EnumCollationGeneralCI},
	} {
		expr, err := makeMySQLSpecialNumericValue(context.Background(), display, &typ)
		require.NoError(t, err)
		require.True(t, scalarProjectionLiftable(expr), "%v", typ)
	}

	for _, tc := range []struct {
		identity int64
		want     bool
	}{
		{int64(types.EnumCollationLegacy), true},
		{int64(types.EnumCollationUTF8Bin), true},
		{int64(types.EnumCollationGeneralCI), true},
		{-1, false},
		{255, false},
	} {
		expr, err := BindFuncExprImplByPlanExpr(context.Background(), moSetCastValueToIndexFun, []*plan.Expr{
			mysqlSpecialDomainConst("x,y"), DeepCopyExpr(display), makePlan2Int64ConstExprWithType(tc.identity),
		})
		require.NoError(t, err)
		require.Equal(t, tc.want, scalarProjectionLiftable(expr), "SET collation %d", tc.identity)
	}

	base, err := makeMySQLSpecialNumericValue(context.Background(), display, &plan.Type{
		Id: int32(types.T_enum), Enumvalues: "a,b",
	})
	require.NoError(t, err)
	findConversion := func(expr *plan.Expr) *plan.Expr {
		var found *plan.Expr
		walkPlanExpr(expr, func(e *plan.Expr) {
			if f := e.GetF(); f != nil && f.Func != nil && f.Func.ObjName == moEnumDisplayToIndexFun {
				found = e
			}
		})
		return found
	}
	for _, tc := range []struct {
		name   string
		mutate func(*plan.Expr)
	}{
		{"overload out of range", func(e *plan.Expr) {
			e.GetF().Func.Obj = function.EncodeOverloadID(function.ENUM_DISPLAY_TO_INDEX, 12345)
		}},
		{"overload arity", func(e *plan.Expr) { e.GetF().Args = e.GetF().Args[:2] }},
		{"domain type", func(e *plan.Expr) { e.GetF().Args[0] = makePlan2Int64ConstExprWithType(1) }},
		{"domain mismatch", func(e *plan.Expr) { e.GetF().Args[0].GetLit().Value = &plan.Literal_Sval{Sval: "b,a"} }},
		{"encoding mismatch", func(e *plan.Expr) { e.Typ.EnumEncoding = types.EnumEncodingFramed }},
		{"literal source", func(e *plan.Expr) { e.GetF().Args[0].GetLit().Src = DeepCopyExpr(display) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr := DeepCopyExpr(base)
			conversion := findConversion(expr)
			require.NotNil(t, conversion)
			tc.mutate(conversion)
			require.False(t, scalarProjectionLiftable(expr))
		})
	}
	require.False(t, scalarProjectionLiftable(&plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{display}}}}))
}

func TestDirectCorrelatedEnumDisplay(t *testing.T) {
	domain, encoding, err := types.EncodeEnumMembers([]string{"a,b", ""})
	require.NoError(t, err)
	ordinal := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: domain, EnumEncoding: encoding},
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 7, Depth: 1}},
	}
	display, err := makeEnumOrSetDisplayValue(t.Context(), ordinal)
	require.NoError(t, err)
	require.Same(t, ordinal.GetCorr(), directScalarProjectionCorr(display))
	require.True(t, paginationExpressionSafe(display))
	require.True(t, emptyCorrelatedScalarResultSafe(display))
	require.False(t, detectedExprWhetherTimeRelated(display, nil))
	require.False(t, scalarResultMayChangeWhenRepeated(display))

	for _, mutate := range []func(*plan.Expr){
		func(e *plan.Expr) { e.GetF().Func.Obj = function.EncodeOverloadID(function.CAST_INDEX_TO_VALUE, 0) },
		func(e *plan.Expr) { e.GetF().Args[0].GetLit().Src = DeepCopyExpr(ordinal) },
		func(e *plan.Expr) { e.GetF().Args[1].GetCorr().Depth = 2 },
		func(e *plan.Expr) { e.GetF().Func.Obj = function.EncodeOverloadID(function.CONCAT, 0) },
	} {
		bad := DeepCopyExpr(display)
		mutate(bad)
		require.Nil(t, directScalarProjectionCorr(bad))
		require.False(t, paginationExpressionSafe(bad))
		require.False(t, emptyCorrelatedScalarResultSafe(bad))
	}
}

func TestSpecialDisplayRepeatabilityRequiresFixedDomain(t *testing.T) {
	for _, typ := range []plan.Type{
		{Id: int32(types.T_enum), Enumvalues: "a,b"},
		{Id: int32(types.T_uint64), Enumvalues: "a,b"},
	} {
		raw := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1}}}
		display, err := makeEnumOrSetDisplayValue(t.Context(), raw)
		require.NoError(t, err)
		require.False(t, scalarResultMayChangeWhenRepeated(display))

		// An independently evaluated domain cannot be treated as a fixed one.
		dynamic := DeepCopyExpr(display)
		dynamic.GetF().Args[0].GetLit().Src = DeepCopyExpr(raw)
		require.True(t, scalarResultMayChangeWhenRepeated(dynamic))
	}
}

func TestLiftCorrelatedScalarProjectionReusesInnerColumn(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	ctx := &BindContext{projectTag: 10}
	inner := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 20, ColPos: 1}}}
	outer := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 30, ColPos: 2, Depth: 1}}}
	expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{inner, DeepCopyExpr(inner), outer}}}}
	node := &plan.Node{ProjectList: []*plan.Expr{DeepCopyExpr(expr)}}
	lifted := builder.liftCorrelatedScalarProjection(ctx, node, expr)
	require.Len(t, node.ProjectList, 2)
	args := lifted.GetF().Args
	require.Equal(t, int32(10), args[0].GetCol().RelPos)
	require.Equal(t, int32(1), args[0].GetCol().ColPos)
	require.Equal(t, args[0].GetCol(), args[1].GetCol())
	require.Equal(t, int32(30), args[2].GetCol().RelPos)
	require.NotNil(t, expr.GetF().Args[2].GetCorr(), "the source expression must remain unchanged")
}

func TestFlattenSubqueryReusesOnlyStableCompatibleScalar(t *testing.T) {
	newFixture := func(project *plan.Expr) (*QueryBuilder, *BindContext, *plan.Expr) {
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
		subCtx := &BindContext{
			projects: []*plan.Expr{DeepCopyExpr(project)},
			results:  []*plan.Expr{{Typ: project.Typ}},
		}
		builder.qry = &plan.Query{Nodes: []*plan.Node{
			{NodeType: plan.Node_PROJECT, Children: []int32{1}, ProjectList: []*plan.Expr{DeepCopyExpr(project)}},
			{NodeType: plan.Node_VALUE_SCAN},
			{NodeType: plan.Node_PROJECT},
		}}
		builder.ctxByNode = []*BindContext{subCtx}
		ref := func() *plan.Expr {
			return &plan.Expr{
				Typ: project.Typ,
				Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{
					NodeId: 0, RowSize: 1, Typ: plan.SubqueryRef_SCALAR,
				}},
			}
		}
		return builder, subCtx, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.AND, 0)},
			Args: []*plan.Expr{ref(), ref()},
		}}}
	}

	t.Run("same unconditional scalar is deep-copied", func(t *testing.T) {
		project := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
				RelPos: 9, ColPos: 4, Depth: 1,
			}},
		}
		builder, _, expr := newFixture(project)
		_, flattened, err := builder.flattenSubqueries(2, expr, &BindContext{})
		require.NoError(t, err)
		first, second := flattened.GetF().Args[0], flattened.GetF().Args[1]
		require.Equal(t, first.GetCol(), second.GetCol())
		require.NotSame(t, first, second)
		first.GetCol().ColPos = 99
		require.Equal(t, int32(4), second.GetCol().ColPos)
	})

	for _, tc := range []struct {
		name     string
		function string
		args     []*plan.Expr
		wrapped  bool
		varying  bool
	}{
		{name: "statement timestamp", function: "now", args: []*plan.Expr{makePlan2Int64ConstExprWithType(6)}},
		{name: "statement date", function: "current_date"},
		{name: "nested statement timestamp", function: "now", wrapped: true},
		{name: "random result", function: "rand", varying: true},
		{name: "wall clock result", function: "sysdate", varying: true},
		{name: "random bytes result", function: "random_bytes", args: []*plan.Expr{makePlan2Int64ConstExprWithType(4)}, varying: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			project, err := BindFuncExprImplByPlanExpr(context.Background(), tc.function, tc.args)
			require.NoError(t, err)
			if tc.wrapped {
				project, err = BindFuncExprImplByPlanExpr(context.Background(), "isnull", []*plan.Expr{project})
				require.NoError(t, err)
			}
			builder, _, expr := newFixture(project)
			_, flattened, err := builder.flattenSubqueries(2, expr, &BindContext{})
			if tc.varying {
				require.ErrorContains(t, err, "repeated scalar subquery in incompatible evaluation contexts")
				return
			}
			require.NoError(t, err)
			first, second := flattened.GetF().Args[0], flattened.GetF().Args[1]
			require.Equal(t, first, second)
			require.NotSame(t, first, second)
		})
	}

	t.Run("selective reuse is rejected", func(t *testing.T) {
		project := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
				RelPos: 9, ColPos: 4, Depth: 1,
			}},
		}
		builder, _, expr := newFixture(project)
		expr.GetF().Func.Obj = function.EncodeOverloadID(function.CASE, 0)
		_, _, err := builder.flattenSubqueries(2, expr, &BindContext{})
		require.ErrorContains(t, err, "repeated scalar subquery in incompatible evaluation contexts")
	})
}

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

func TestNestedCorrelatedScalarAggregatePullsUpGroupingKey(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(true), t, `
		SELECT n1.N_NATIONKEY,
		       (SELECT MAX(n2.N_REGIONKEY)
		          FROM NATION n2
		         WHERE n2.N_REGIONKEY = (
		               SELECT MAX(n3.N_REGIONKEY)
		                 FROM NATION n3
		                WHERE n3.N_NATIONKEY = n1.N_NATIONKEY))
		  FROM NATION n1`)
	require.NoError(t, err)

	query := logicPlan.GetQuery()
	require.NotNil(t, query)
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
			name:     "distinct",
			wantKeys: 1,
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT DISTINCT n2.N_NATIONKEY
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name:     "set operation",
			wantKeys: 1,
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
			logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tt.sql)
			require.NoError(t, err)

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

func TestTransparentCorrelatedDerivedTableRejectsUnsafeShapes(t *testing.T) {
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
			name: "window",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT ROW_NUMBER() OVER (ORDER BY n2.N_NATIONKEY) AS rn
			                         FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name: "set operand with non-equality correlation",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n2.N_NATIONKEY FROM NATION n2
			                        WHERE n1.N_REGIONKEY < n2.N_REGIONKEY
			                       UNION ALL
			                       SELECT r.R_REGIONKEY FROM REGION r
			                        WHERE n1.N_REGIONKEY = r.R_REGIONKEY) d)
			         FROM NATION n1`,
		},
		{
			name: "set operand with correlated projection",
			sql: `SELECT n1.N_NATIONKEY,
			              (SELECT COUNT(*)
			                 FROM (SELECT n1.N_REGIONKEY FROM NATION n2
			                        WHERE n1.N_REGIONKEY = n2.N_REGIONKEY
			                       UNION ALL
			                       SELECT r.R_REGIONKEY FROM REGION r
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
			_, err := runOneStmt(NewMockOptimizer(true), t, tt.sql)
			if tt.wantErr == "" {
				tt.wantErr = "correlated subquery in FROM clause is not yet implemented"
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestTransparentCorrelatedDerivedTableRejectsDeepAncestor(t *testing.T) {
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
	_, err := runOneStmt(NewMockOptimizer(true), t, immediateParent)
	require.NoError(t, err)

	for _, tt := range []struct {
		name string
		sql  string
	}{
		{
			name: "empty intermediate scope",
			sql: `SELECT n1.N_NATIONKEY
				FROM NATION n1
				WHERE EXISTS (
					SELECT 1
					WHERE EXISTS (
						SELECT 1 FROM (
							SELECT n3.N_NATIONKEY FROM NATION n3
							WHERE n3.N_NATIONKEY = n1.N_NATIONKEY
						) d
					)
				)`,
		},
		{
			name: "empty then non-empty intermediate scopes",
			sql: `SELECT n1.N_NATIONKEY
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
				)`,
		},
		{
			name: "non-empty then empty intermediate scopes",
			sql: `SELECT n1.N_NATIONKEY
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
				)`,
		},
		{
			name: "grandparent only",
			sql: `SELECT n1.N_NATIONKEY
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
				)`,
		},
		{
			name: "mixed immediate and grandparent",
			sql: `SELECT n1.N_NATIONKEY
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
				)`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(true), t, tt.sql)
			require.ErrorContains(t, err, "correlated subquery in FROM clause is not yet implemented")
		})
	}
}

func TestTransparentCorrelatedDerivedTableNormalizationIsAtomic(t *testing.T) {
	const outerTag int32 = 41

	newBuilder := func(nodes []*plan.Node) *QueryBuilder {
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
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

	t.Run("binder-backed empty ancestor is rejected atomically", func(t *testing.T) {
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
		require.ErrorContains(t, err, "correlated subquery in FROM clause is not yet implemented")
		require.Equal(t, int32(3), corr.Depth)
		require.False(t, ctx.isCorrelated)
	})

	t.Run("deeper ancestor is rejected atomically", func(t *testing.T) {
		corr := &plan.CorrColRef{RelPos: outerTag, Depth: 3}
		nodes := newNodes(corr, &plan.Node{NodeType: plan.Node_TABLE_SCAN})
		nodes[1].Children[0] = 0
		owner := NewBindContext(nil, nil)
		owner.bindingByTag[outerTag] = nil
		intermediate := NewBindContext(nil, owner)
		intermediate.bindingByTag[42] = nil
		ctx := NewBindContext(nil, intermediate)
		err := newBuilder(nodes).normalizeTransparentCorrelatedDerivedTable(3, ctx)
		require.ErrorContains(t, err, "correlated subquery in FROM clause is not yet implemented")
		require.Equal(t, int32(3), corr.Depth)
		require.False(t, ctx.isCorrelated)
	})
}

func TestNestedCorrelatedScalarStillRejectsUnsafeShapes(t *testing.T) {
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
		_, err := runOneStmt(NewMockOptimizer(true), t, sql)
		require.ErrorContains(t, err, "correlated columns in SCALAR subquery deeper than 1 level")
	}
}

func TestRepeatedMixedCorrelatedScalarFailsClosedWhenItCanVary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		query   string
		wantErr bool
	}{
		{
			name: "tuple IN with varying inner filter",
			query: `SELECT ((SELECT CASE WHEN i.N_NATIONKEY = 5 THEN o.N_NATIONKEY ELSE 100 END
				FROM NATION i WHERE i.N_REGIONKEY = o.N_REGIONKEY AND RAND() < 0.5), 0)
				IN ((1,0),(100,0)) FROM NATION o`,
			wantErr: true,
		},
		{
			name: "NOT BETWEEN with varying inner filter",
			query: `SELECT ((SELECT CASE WHEN i.N_NATIONKEY = 5 THEN o.N_NATIONKEY ELSE 100 END
				FROM NATION i WHERE i.N_REGIONKEY = o.N_REGIONKEY AND RAND() < 0.5), 0)
				NOT BETWEEN (1,0) AND (100,0) FROM NATION o`,
			wantErr: true,
		},
		{
			name: "tuple ordering repeats an earlier component",
			query: `SELECT ((SELECT CASE WHEN i.N_NATIONKEY = 5 THEN o.N_NATIONKEY ELSE 100 END
				FROM NATION i WHERE i.N_REGIONKEY = o.N_REGIONKEY AND RAND() < 0.5), o.N_NATIONKEY)
				< (1,0) FROM NATION o`,
			wantErr: true,
		},
		{
			name: "single tuple candidate",
			query: `SELECT ((SELECT CASE WHEN i.N_NATIONKEY = 5 THEN o.N_NATIONKEY ELSE 100 END
				FROM NATION i WHERE i.N_REGIONKEY = o.N_REGIONKEY AND RAND() < 2), 0)
				IN ((1,0)) FROM NATION o`,
		},
		{
			name: "stable multi-candidate tuple IN",
			query: `SELECT ((SELECT CASE WHEN i.N_NATIONKEY = 5 THEN o.N_NATIONKEY ELSE 100 END
				FROM NATION i WHERE i.N_REGIONKEY = o.N_REGIONKEY AND i.N_NATIONKEY = 5), 0)
				IN ((1,0),(100,0)) FROM NATION o`,
		},
		{
			name: "stable tuple ordering",
			query: `SELECT ((SELECT CASE WHEN i.N_NATIONKEY = 5 THEN o.N_NATIONKEY ELSE 100 END
				FROM NATION i WHERE i.N_REGIONKEY = o.N_REGIONKEY AND i.N_NATIONKEY = 5), o.N_NATIONKEY)
				< (1,0) FROM NATION o`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(true), t, tc.query)
			if tc.wantErr {
				require.ErrorContains(t, err, "repeated correlated scalar operand may vary")
			} else {
				require.NoError(t, err)
			}
		})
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
			name:       "non-empty group aggregate permits anti join",
			sql:        "select n_name from tpch.nation where n_regionkey not in (select min(r_regionkey) from tpch.region group by r_name)",
			want:       plan.Node_ANTI,
			forbidMark: true,
		},
		{
			name:       "non-empty group any value permits anti join",
			sql:        "select n_name from tpch.nation where n_regionkey not in (select any_value(r_regionkey) from tpch.region group by r_name)",
			want:       plan.Node_ANTI,
			forbidMark: true,
		},
		{
			name:       "lossless round-trip cast permits anti join",
			sql:        "select n_name from tpch.nation where cast(n_regionkey as signed) not in (select min(r_regionkey) from tpch.region group by r_name)",
			want:       plan.Node_ANTI,
			forbidMark: true,
		},
		{
			name: "narrowing cast retains null-aware mark join",
			sql:  "select n_name from tpch.nation where cast(n_regionkey as tinyint) not in (select min(r_regionkey) from tpch.region group by r_name)",
			want: plan.Node_MARK,
		},
		{
			name: "scalar aggregate can be null on empty input",
			sql:  "select n_name from tpch.nation where n_regionkey not in (select min(r_regionkey) from tpch.region)",
			want: plan.Node_MARK,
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
			logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tt.sql)
			require.NoError(t, err)

			query := logicPlan.GetQuery()
			require.NotNil(t, query)
			require.Truef(t, hasJoinType(query, tt.want), "expected %s join in plan", tt.want)
			if tt.forbidMark {
				require.False(t, hasJoinType(query, plan.Node_MARK))
			}
		})
	}
}

func TestScalarUnionProjectsAfterCorrelation(t *testing.T) {
	for _, op := range []string{"union all", "union"} {
		for _, comparison := range []string{"<", "="} {
			t.Run(op+comparison, func(t *testing.T) {
				arm := "select cast(r.r_name as signed) from tpch.region r where r.r_regionkey" + comparison + "n.n_regionkey"
				sql := "select (" + arm + " " + op + " " + arm + " and r.r_regionkey>100) from tpch.nation n where n.n_regionkey=2"
				logical, err := runOneStmt(NewMockOptimizer(true), t, sql)
				require.NoError(t, err)
				query := logical.GetQuery()
				foundSet := false
				for id := range reachablePlanNodes(query) {
					node := query.Nodes[id]
					if !isSetOperation(node.NodeType) {
						continue
					}
					foundSet = true
					for _, child := range node.Children {
						// Each arm must depend on the outer input before it
						// produces values, even for an equality correlation.
						arm := &plan.Query{Nodes: query.Nodes, Steps: []int32{child}}
						hasDomain := false
						for input := range reachablePlanNodes(arm) {
							scan := query.Nodes[input]
							if scan.NodeType == plan.Node_TABLE_SCAN && scan.GetTableDef().GetName() == "nation" {
								hasDomain = true
								break
							}
						}
						require.True(t, hasDomain, "arm %d evaluates CAST without outer parameters", child)
					}
				}
				require.True(t, foundSet)
			})
		}
	}
}

// A new session only populates the cache when Stats is called.
type coldSetStatsContext struct {
	*perTableStatsCompilerContext
	cache *StatsCache
}

func (ctx *coldSetStatsContext) GetStatsCache() *StatsCache { return ctx.cache }

func (ctx *coldSetStatsContext) Stats(obj *ObjectRef, snapshot *Snapshot) (*statsinfo.StatsInfo, error) {
	stats, err := ctx.perTableStatsCompilerContext.Stats(obj, snapshot)
	if stats != nil {
		ctx.cache.Set(uint64(obj.Obj), stats)
	}
	return stats, err
}

func TestUnionExistsRuntimeFilterChoice(t *testing.T) {
	// A hashable correlation alone does not justify building a MARK join
	// over the entire inner table. Each arm can probe a small outer domain.
	for _, tc := range []struct {
		name, predicate, set, page, hints string
		rows, ndv                         float64
		filter                            bool
	}{
		{"unpaged", "exists", "union", "", "", 128, 200000, true},
		{"unpaged anti", "not exists", "union all", "", "", 128, 200000, true},
		{"first page", "exists", "union", " limit 1", "", 128, 200000, true},
		{"first page anti", "not exists", "union all", " limit 3 offset 0", "", 128, 200000, true},
		{"disabled", "exists", "union all", " limit 1", "runtimeFilter=1", 128, 200000, false},
		{"dense keys", "exists", "union", " limit 1", "", 128, 128, false},
		{"outside filter budget", "exists", "union all", " limit 1", "", float64(InFilterCardLimitNonPK + 1), 200000, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &coldSetStatsContext{
				perTableStatsCompilerContext: &perTableStatsCompilerContext{MockCompilerContext: NewMockCompilerContext(true), statsCache: NewStatsCache()},
				cache:                        NewStatsCache(),
			}
			defaults := NewMockCompilerContext(true)
			ctx.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				if name == "optimizer_hints" {
					return tc.hints, nil
				}
				return defaults.ResolveVariable(name, system, global)
			}
			outer, inner := NewStatsInfo(), NewStatsInfo()
			outer.TableCnt = tc.rows
			outer.NdvMap["n_nationkey"], outer.NdvMap["n_regionkey"] = tc.rows, tc.rows
			inner.TableCnt, inner.NdvMap["o_custkey"] = 1200000, tc.ndv
			ctx.statsCache.Set(ctx.tables["nation"].TblId, outer)
			ctx.statsCache.Set(ctx.tables["orders"].TblId, inner)
			sql := "select n.n_nationkey from tpch.nation n where " + tc.predicate + ` (
				select a.o_shippriority from tpch.orders a where a.o_custkey=n.n_regionkey ` + tc.set + `
				select b.o_shippriority from tpch.orders b where b.o_custkey=n.n_nationkey` + tc.page + ")"
			stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			logical, err := BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
			q := logical.GetQuery()
			scans := 0
			for id := range reachablePlanNodes(q) {
				scan := q.Nodes[id]
				if scan.NodeType == plan.Node_TABLE_SCAN && scan.TableDef.GetName() == "orders" {
					require.Equal(t, tc.filter, len(scan.RuntimeFilterProbeList) > 0)
					scans++
				}
			}
			require.Equal(t, 2, scans)
			if !tc.filter {
				require.True(t, hasJoinType(q, plan.Node_MARK))
			}
		})
	}
}

func TestCorrelatedUnionPageCardinality(t *testing.T) {
	for _, tc := range []struct {
		name       string
		set        string
		offset     string
		wantCounts int
		wantScans  int
	}{
		{"different keys", "union all select r.r_regionkey from tpch.region r where r.r_regionkey=n.n_nationkey", "offset 2", 2, 1},
		{"identical arms", "union all select r.r_regionkey from tpch.region r where r.r_regionkey=n.n_regionkey", "offset 1", 2, 1},
		{"constant arm", "union all select null", "offset 1", 1, 1},
		{"deduplicate first", "union select r.r_regionkey from tpch.region r where r.r_regionkey=n.n_nationkey", "offset 1", 1, 3},
		{"overlapping arms", "union all select null union select r.r_regionkey from tpch.region r where r.r_regionkey=n.n_nationkey", "offset 3", 1, 4},
		{"existence only", "union all select r.r_regionkey from tpch.region r where r.r_regionkey=n.n_nationkey", "", 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "select n.n_regionkey, exists (select r.r_regionkey from tpch.region r where r.r_regionkey=n.n_regionkey " + tc.set + " limit 1 " + tc.offset + ") from tpch.nation n"
			logical, err := runOneStmt(NewMockOptimizer(true), t, sql)
			require.NoError(t, err)
			q := logical.GetQuery()
			counts, scans, windows := 0, 0, 0
			for id := range reachablePlanNodes(q) {
				n := q.Nodes[id]
				switch n.NodeType {
				case plan.Node_WINDOW:
					windows++
				case plan.Node_TABLE_SCAN:
					if n.GetTableDef().GetName() == "nation" {
						scans++
					}
				case plan.Node_AGG:
					for _, agg := range n.AggList {
						if agg.GetF().GetFunc().GetObjName() == "starcount" {
							counts++
						}
					}
				}
			}
			require.Equal(t, tc.wantCounts, counts)
			require.Zero(t, windows)
			require.Equal(t, tc.wantScans, scans)
		})
	}
}

func TestCorrelatedUnionPageHaving(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	ctx := NewBindContext(builder, nil)
	one := makePlan2Int64ConstExprWithType(1)
	tag := builder.genNewBindTag()
	source := builder.appendNode(&plan.Node{NodeType: plan.Node_VALUE_SCAN}, ctx)
	page := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{source}, BindingTags: []int32{tag},
		ProjectList: []*Expr{one}, Limit: makePlan2Uint64ConstExprWithType(1), Offset: makePlan2Uint64ConstExprWithType(1),
	}, ctx)
	root, key, err := builder.filterExistentialSetPage(page, GetColExpr(one.Typ, tag, 0), ctx)
	require.NoError(t, err)
	inferred, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{key, one})
	require.NoError(t, err)

	// A semi join pushes an inferred key first, then visits the same input
	// again with the local predicates. Only the latter replaces the child.
	builder.pushdownFilters(root, []*Expr{inferred}, false)
	root, residual := builder.pushdownFilters(root, nil, false)
	require.Empty(t, residual)
	agg := builder.qry.Nodes[root]
	require.Equal(t, plan.Node_AGG, agg.NodeType)
	require.Len(t, agg.FilterList, 1)
	require.Equal(t, agg.BindingTags[1], agg.FilterList[0].GetF().Args[0].GetCol().RelPos)
}

func TestCorrelatedUnionCountProbe(t *testing.T) {
	const sql = `select n.n_nationkey from tpch.nation n where exists (
		select a.r_regionkey from tpch.nation2 a where a.r_regionkey=n.n_regionkey
		union all select b.r_regionkey from tpch.nation2 b where b.r_regionkey=n.n_nationkey
		limit 1 offset 1)`
	for _, tc := range []struct {
		name   string
		rows   float64
		probes int
	}{
		{"small domain", 100, 2},
		{"above exact IN limit", float64(InFilterCardLimitNonPK + 1), 0},
		{"large domain", 500000, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &perTableStatsCompilerContext{MockCompilerContext: NewMockCompilerContext(true), statsCache: NewStatsCache()}
			for table, rows := range map[string]float64{"nation2": 600000, "nation": tc.rows} {
				stats := NewStatsInfo()
				stats.TableCnt = rows
				for _, col := range ctx.tables[table].Cols {
					stats.NdvMap[col.Name] = rows
				}
				ctx.statsCache.Set(ctx.tables[table].TblId, stats)
			}
			stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			logical, err := BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
			q := logical.GetQuery()
			probes := 0
			for id := range reachablePlanNodes(q) {
				n := q.Nodes[id]
				if n.NodeType != plan.Node_TABLE_SCAN {
					continue
				}
				if n.TableDef.Name != "nation2" {
					require.Empty(t, n.RuntimeFilterProbeList, "the outer rows must be preserved")
					continue
				}
				for _, spec := range n.RuntimeFilterProbeList {
					col := spec.Expr.GetCol()
					require.NotNil(t, col)
					require.Equal(t, "r_regionkey", n.TableDef.Cols[col.ColPos].Name, "the probe must read the grouping column")
					require.True(t, n.Stats.ForceOneCN)
					probes++
				}
			}
			require.Equal(t, tc.probes, probes)
		})
	}
}

func TestSetCountDomainUsesKeyRange(t *testing.T) {
	ctx := &perTableStatsCompilerContext{MockCompilerContext: NewMockCompilerContext(true), statsCache: NewStatsCache()}
	table := ctx.tables["nation"]
	pk := table.Pkey.PkeyColName
	table.Name2ColIndex = map[string]int32{pk: 0}
	stats := NewStatsInfo()
	stats.TableCnt = 60000
	stats.MinValMap[pk], stats.MaxValMap[pk] = 1, stats.TableCnt
	stats.DataTypeMap[pk] = uint64(table.Cols[0].Typ.Id)
	ctx.statsCache.Set(table.TblId, stats)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	tag := builder.genNewBindTag()
	scan := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{tag}, TableDef: table,
		Stats: &plan.Stats{TableCnt: stats.TableCnt},
	}
	builder.qry.Nodes = []*plan.Node{scan}
	builder.tag2Table[tag], builder.tag2NodeID[tag] = table, 0
	key := GetColExpr(table.Cols[2].Typ, tag, 2)
	for _, tc := range []struct {
		last int32
		want bool
	}{
		{100, true},
		{60000, false}, // An inclusive upper bound at the maximum covers the full domain.
	} {
		filter, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=", []*Expr{
			GetColExpr(table.Cols[0].Typ, tag, 0), makePlan2Int32ConstExprWithType(tc.last),
		})
		require.NoError(t, err)
		scan.FilterList = []*Expr{filter}
		require.Equal(t, tc.want, builder.smallSetCountDomain(key, 1000), "upper bound %d", tc.last)
	}
}

func TestDistinctSetPageProbe(t *testing.T) {
	const sql = `select n.n_nationkey from tpch.nation n where exists (
		select a.o_shippriority from tpch.orders a where a.o_custkey=n.n_regionkey
		union select b.o_shippriority from tpch.orders b where n.n_nationkey=b.o_custkey
		limit 1 offset 1)`
	for _, tc := range []struct {
		name, query string
		want        int
	}{
		{"distinct", sql, 2},
		{"all", strings.Replace(sql, "union select", "union all select", 1), 0},
		{"computed arm", strings.ReplaceAll(sql, "o_shippriority from", "o_shippriority is null from"), 0},
		{"non-equality", strings.ReplaceAll(sql, "=", ">"), 0},
		{"unrelated union", `select a.o_shippriority from tpch.orders a join tpch.nation n on a.o_custkey=n.n_regionkey
			union select b.o_shippriority from tpch.orders b`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Both columns repeat but every (customer, priority) pair can be
			// distinct. A filter may also exceed its budget at execution time.
			ctx := &perTableStatsCompilerContext{MockCompilerContext: NewMockCompilerContext(true), statsCache: NewStatsCache()}
			outer, inner := NewStatsInfo(), NewStatsInfo()
			outer.TableCnt = float64(InFilterCardLimitNonPK + 1)
			outer.NdvMap["n_nationkey"], outer.NdvMap["n_regionkey"] = outer.TableCnt, outer.TableCnt
			inner.TableCnt = 1200000
			inner.NdvMap["o_custkey"], inner.NdvMap["o_shippriority"] = 200000, 6
			ctx.statsCache.Set(ctx.tables["nation"].TblId, outer)
			ctx.statsCache.Set(ctx.tables["orders"].TblId, inner)
			stmts, err := mysql.Parse(ctx.GetContext(), tc.query, 1)
			require.NoError(t, err)
			logical, err := BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
			q := logical.GetQuery()
			probes, unions := 0, 0
			for id := range reachablePlanNodes(q) {
				node := q.Nodes[id]
				if node.NodeType == plan.Node_UNION {
					unions++
				}
				if node.ExtraOptions == UnionDistinctProbe {
					require.Equal(t, plan.Node_JOIN, node.NodeType)
					require.Equal(t, plan.Node_INNER, node.JoinType)
					require.Equal(t, plan.Node_TABLE_SCAN, q.Nodes[node.Children[0]].NodeType)
					probes++
				}
			}
			require.Equal(t, tc.want, probes)
			if tc.want > 0 {
				require.Equal(t, 1, unions)
			}
		})
	}
}

// Computed projections keep the planner fallback, including its NDV and key checks.
func TestDistinctSetPageGrouping(t *testing.T) {
	const sql = `select o.n_nationkey, exists (
		select a.n_regionkey is null from tpch.nation a where a.n_regionkey=o.n_regionkey
		union select b.n_regionkey is null from tpch.nation b where b.n_regionkey=o.n_nationkey
		limit 1 offset 1) from tpch.nation o`
	for _, tc := range []struct {
		name       string
		ndv        float64
		wantGroups int
	}{
		{"no estimate", 0, 0},
		{"invalid estimate", math.NaN(), 0},
		{"repeated inner keys", 10, 2},
		{"nearly unique inner keys", 990, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &perTableStatsCompilerContext{MockCompilerContext: NewMockCompilerContext(true), statsCache: NewStatsCache()}
			stats := NewStatsInfo()
			stats.TableCnt = 1000
			stats.NdvMap["n_regionkey"] = tc.ndv
			stats.NdvMap["n_nationkey"] = 1000
			ctx.statsCache.Set(ctx.tables["nation"].TblId, stats)
			stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			logical, err := BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
			q := logical.GetQuery()
			groups := 0
			for id := range reachablePlanNodes(q) {
				node := q.Nodes[id]
				if node.NodeType == plan.Node_AGG && len(node.GroupBy) > 0 && len(node.AggList) == 0 && q.Nodes[node.Children[0]].NodeType == plan.Node_TABLE_SCAN {
					require.Len(t, node.GroupBy, 1, "a key used in both the filter and projection must be grouped only once")
					groups++
				}
			}
			require.Equal(t, tc.wantGroups, groups)
		})
	}
}

func TestDistinctSetPageFiltersBeforeGrouping(t *testing.T) {
	// All outer rows can use the same customer key even if the inner
	// table is nearly unique. The projection still distinguishes priorities.
	const sql = `select n.n_nationkey from tpch.nation n where exists (
		select a.o_shippriority is null from tpch.orders a where a.o_custkey=n.n_regionkey
		union select b.o_shippriority is null from tpch.orders b where b.o_custkey=n.n_nationkey
		limit 1 offset 1)`
	for _, tc := range []struct {
		name           string
		rows, ndv      float64
		groups, probes int
		unique         []string
	}{
		{"small domain", 128, 30001, 2, 2, nil},
		{"nearly unique with a hot key", 128, 118801, 2, 2, nil},
		{"outside filter budget", float64(InFilterCardLimitNonPK + 1), 30001, 2, 0, nil},
		{"nearly unique outside filter budget", float64(InFilterCardLimitNonPK + 1), 118801, 0, 0, nil},
		{"unique input", 128, 120000, 0, 0, nil},
		{"full declared key", 128, 30001, 0, 0, []string{"o_custkey", "o_shippriority"}},
		{"partial declared key", 128, 30001, 2, 2, []string{"o_custkey", "o_orderkey"}},
		{"nullable projected key", 128, 30001, 2, 2, []string{"o_shippriority"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &perTableStatsCompilerContext{MockCompilerContext: NewMockCompilerContext(true), statsCache: NewStatsCache()}
			outer := NewStatsInfo()
			outer.TableCnt = tc.rows
			outer.NdvMap["n_nationkey"], outer.NdvMap["n_regionkey"] = tc.rows, 1
			ctx.statsCache.Set(ctx.tables["nation"].TblId, outer)
			orders := ctx.tables["orders"]
			if tc.unique != nil {
				orders.Indexes = []*plan.IndexDef{{Unique: true, Parts: tc.unique}}
				orders.Name2ColIndex = make(map[string]int32)
				for i, col := range orders.Cols {
					orders.Name2ColIndex[col.Name] = int32(i)
				}
				orders.Cols[orders.Name2ColIndex["o_custkey"]].Typ.NotNullable = false
				orders.Cols[orders.Name2ColIndex["o_shippriority"]].Typ.NotNullable = len(tc.unique) > 1
			}
			inner := NewStatsInfo()
			inner.TableCnt = 120000
			inner.NdvMap["o_custkey"], inner.NdvMap["o_shippriority"] = tc.ndv, tc.ndv
			ctx.statsCache.Set(orders.TblId, inner)
			stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			logical, err := BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
			q := logical.GetQuery()
			groups, probes := 0, 0
			for id := range reachablePlanNodes(q) {
				node := q.Nodes[id]
				if node.NodeType != plan.Node_AGG || len(node.AggList) != 0 {
					continue
				}
				scan := q.Nodes[node.Children[0]]
				if scan.GetTableDef().GetName() != "orders" {
					continue
				}
				require.Len(t, node.GroupBy, 2)
				groups++
				for _, spec := range scan.RuntimeFilterProbeList {
					col := spec.Expr.GetCol()
					require.NotNil(t, col)
					require.Equal(t, "o_custkey", scan.TableDef.Cols[col.ColPos].Name)
					require.True(t, scan.Stats.ForceOneCN)
					probes++
				}
			}
			require.Equal(t, tc.groups, groups)
			require.Equal(t, tc.probes, probes)
		})
	}
}

func TestIndependentUnionMembershipDoesNotReplicateOuterScan(t *testing.T) {
	for _, arm := range []string{
		"union all select r.r_regionkey from tpch.region r where r.r_regionkey>1",
		"union select r.r_regionkey from tpch.region r where r.r_regionkey>1",
		"union all select null",
		"union select null",
	} {
		t.Run(arm, func(t *testing.T) {
			sql := `select n.n_regionkey in (
				select r.r_regionkey from tpch.region r where r.r_regionkey=n.n_regionkey ` + arm + `
			) from tpch.nation n`
			logical, err := runOneStmt(NewMockOptimizer(true), t, sql)
			require.NoError(t, err)
			query := logical.GetQuery()
			require.NotNil(t, query)
			outerScans := 0
			hashKey := false
			for id := range reachablePlanNodes(query) {
				node := query.Nodes[id]
				if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_MARK && len(node.OnList) == 1 {
					eq := node.OnList[0].GetF()
					if eq.GetFunc().GetObjName() == "=" && len(eq.Args) == 2 && eq.Args[0].GetF().GetFunc().GetObjName() == "serial" {
						hashKey = true
					}
				}
				if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil && node.TableDef.Name == "nation" {
					outerScans++
				}
			}
			require.Equal(t, strings.HasSuffix(arm, "select null"), hashKey)
			require.Equal(t, 1, outerScans, "the independent arm must not be joined with an outer-row copy")
		})
	}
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
			logicPlan, err := runOneStmt(NewMockOptimizer(true), t,
				"select n.*, ("+tt.subquery+") as x from tpch.nation n")
			require.NoError(t, err)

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

func TestReboundScalarAggregateRedundantLimit(t *testing.T) {
	for _, clause := range []string{"limit 1", "order by 1 limit 1", "order by 1 limit 2 offset 0"} {
		t.Run(clause, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(true), t,
				"select n.n_regionkey, sum((select sum(r.r_regionkey) from tpch.region r "+
					"where r.r_regionkey = n.n_regionkey "+clause+")) from tpch.nation n group by n.n_regionkey")
			require.NoError(t, err)
		})
	}
}

func TestCorrelatedScalarAggregateProjectionRunsAfterJoin(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(true), t,
		"select n.n_nationkey, (select coalesce(sum(r.r_regionkey), 0) from tpch.region r where r.r_regionkey = n.n_regionkey) as total from tpch.nation n")
	require.NoError(t, err)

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
		exprs = append(exprs, node.WinSpecList...)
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
			name: "sorted aggregate",
			sql:  "select n.n_nationkey, (select coalesce(sum(r.r_regionkey), 0) from tpch.region r where r.r_regionkey = n.n_regionkey order by sum(r.r_regionkey)) from tpch.nation n",
			want: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(true), t, tt.sql)
			require.NoError(t, err)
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
	projection := &plan.Expr{
		Typ: aggregateType(types.T_int64),
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "case"},
			Args: projectionArgs,
		}},
	}
	correlationKey := GetColExpr(plan.Type{Id: int32(types.T_int32)}, groupTag, 0)

	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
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
	}

	postJoinProjection, ok, err := builder.prepareCorrelatedScalarAggregatePostJoinProjection(1, ctx, []*plan.Expr{constTrue})
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, builder.qry.Nodes[1].ProjectList, len(aggregates)+1)
	require.Equal(t, groupTag, builder.qry.Nodes[1].ProjectList[1].GetCol().RelPos)
	require.Equal(t, int32(0), builder.qry.Nodes[1].ProjectList[1].GetCol().ColPos)
	rawPositions := []int{0, 2, 3, 4, 5, 6, 7}
	for i, pos := range rawPositions {
		raw := builder.qry.Nodes[1].ProjectList[pos]
		require.Equal(t, aggregateTag, raw.GetCol().RelPos)
		require.Equal(t, int32(i), raw.GetCol().ColPos)
	}

	postJoinArgs := postJoinProjection.GetF().Args
	require.Len(t, postJoinArgs, len(aggregates)+1)
	for i := 0; i < 5; i++ {
		require.Equal(t, projectTag, postJoinArgs[i].GetCol().RelPos)
		projectPos := int32(i + 1)
		if i == 0 {
			projectPos = 0
		}
		require.Equal(t, projectPos, postJoinArgs[i].GetCol().ColPos)
		require.False(t, postJoinArgs[i].Typ.NotNullable)
	}
	for i := 5; i < 7; i++ {
		countFallback := postJoinArgs[i].GetF()
		require.Equal(t, "case", countFallback.Func.GetObjName())
		require.Equal(t, projectTag, countFallback.Args[2].GetCol().RelPos)
		require.Equal(t, int32(i+1), countFallback.Args[2].GetCol().ColPos)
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
			name:      "having filter",
			aggregate: "sum",
			mutate: func(_ *BindContext, nodes []*plan.Node) {
				nodes[1].Children[0] = 2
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
			ctx := &BindContext{hasSingleRow: true, aggregateTag: aggregateTag, aggregates: []*plan.Expr{aggregate}}
			if tt.mutate != nil {
				tt.mutate(ctx, nodes)
			}
			builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
			builder.qry.Nodes = nodes

			postJoinProjection, ok, err := builder.prepareCorrelatedScalarAggregatePostJoinProjection(1, ctx, []*plan.Expr{constTrue})
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.False(t, ok)
			require.Nil(t, postJoinProjection)
			require.Len(t, builder.qry.Nodes[1].ProjectList, 1)
		})
	}
}

func TestPrepareCorrelatedScalarAggregatePostJoinProjectionRejectsUnsupportedDirectAggregate(t *testing.T) {
	aggregate := newFlattenSubqueryTestAggregate("hll_add_agg", plan.Type{Id: int32(types.T_varbinary)})
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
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

	postJoinProjection, ok, err := builder.prepareCorrelatedScalarAggregatePostJoinProjection(0, ctx, []*plan.Expr{constTrue})
	require.Error(t, err)
	require.False(t, ok)
	require.Nil(t, postJoinProjection)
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

func TestNullExtendScalarValuePreservesSetDomain(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	typ := plan.Type{Id: int32(types.T_uint64), NotNullable: true, Enumvalues: "x,y"}
	value := GetColExpr(typ, 9, 0)
	result, err := builder.nullExtendScalarValue(DeepCopyExpr(constTrue), value)
	require.NoError(t, err)
	typ.NotNullable = false
	require.Equal(t, typ, result.Typ)
}

func TestDirectCorrelatedScalarProjectionCasePreservesType(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)

	for _, tt := range []struct {
		name string
		typ  plan.Type
		want bool
	}{
		{name: "integer", typ: plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1}, want: true},
		{name: "enum", typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "small,large"}, want: true},
		{name: "rowid unsupported", typ: plan.Type{Id: int32(types.T_Rowid)}},
		{name: "vector unsupported", typ: plan.Type{Id: int32(types.T_array_float32), Width: 3}},
		{name: "bit width changes", typ: plan.Type{Id: int32(types.T_bit), Width: 8}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, builder.casePreservesType(&plan.Expr{Typ: tt.typ}))
		})
	}
}

func TestNormalizeDirectCorrelatedScalarProjectionFallsBack(t *testing.T) {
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
			builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
			builder.qry.Nodes = tt.nodes
			ctx := &BindContext{
				projectTag: projectTag,
				results:    tt.results,
				projects:   tt.projects,
			}

			nodeID, match, outerResult, existential, err :=
				builder.normalizeCorrelatedScalarProjection(tt.subID, ctx, false)
			require.NoError(t, err)
			require.Equal(t, tt.subID, nodeID)
			require.Nil(t, match)
			require.Nil(t, outerResult)
			require.False(t, existential)
		})
	}
}

func TestGenerateRowComparisonBuildsBalancedTree(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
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
			expr, err := builder.generateRowComparison(tt.op, child, subqueryCtx, false)
			require.NoError(t, err)
			require.Equal(t, tt.logicalOp, expr.GetF().Func.GetObjName())

			depth, leaves := planExprDepthAndLeaves(expr)
			require.Equal(t, TableColumnCountLimit*2, leaves)
			require.LessOrEqual(t, depth, 14)
		})
	}
}

func TestGenerateRowComparisonRejectsEmptyTuple(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	subqueryCtx := NewBindContext(builder, nil)

	_, err := builder.generateRowComparison("=", &plan.Expr{
		Expr: &plan.Expr_List{
			List: &plan.ExprList{},
		},
	}, subqueryCtx, false)
	require.ErrorContains(t, err, "row comparison requires at least one column")
}

func newRowComparisonTestColumn(relPos, colPos int32) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_int64),
			NotNullable: true,
		},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: relPos,
				ColPos: colPos,
			},
		},
	}
}

func hasJoinType(query *plan.Query, joinType plan.Node_JoinType) bool {
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_JOIN && node.JoinType == joinType {
			return true
		}
	}
	return false
}

func newFlattenSubqueryTestColExpr(tag int32) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: tag,
			},
		},
	}
}

func newTransparentDerivedEquality(corr *plan.CorrColRef, localTag int32) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "="},
				Args: []*plan.Expr{
					{Expr: &plan.Expr_Corr{Corr: corr}},
					newFlattenSubqueryTestColExpr(localTag),
				},
			},
		},
	}
}

func TestCorrelatedGroupedExistsPlan(t *testing.T) {
	const body = "select max(i.r_regionkey) from tpch.region i "
	const suffix = ") from tpch.nation o"
	bind := func(t *testing.T, sql string) (*QueryBuilder, *plan.Node, error) {
		t.Helper()
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
		stmts, err := mysql.Parse(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmts[0].Free()
		root, err := builder.bindSelect(stmts[0].(*tree.Select), NewBindContext(builder, nil), true)
		if err != nil {
			return builder, nil, err
		}
		return builder, builder.qry.Nodes[root], nil
	}
	for _, tc := range []struct {
		name, inner string
		groupKeys   int
		tupleOp     string
		page        bool
	}{
		{"range", body + "where i.r_regionkey < o.n_nationkey group by i.r_name having count(*) >= 2", 2, "<", false},
		{"unobserved_groups", body + "where i.r_regionkey < o.n_nationkey group by i.r_name limit 1", 2, "", false},
		{"offset", body + "where i.r_regionkey < o.n_nationkey group by i.r_name having count(*) >= 2 order by max(i.r_regionkey) limit 1 offset 1", 2, "<", true},
		{"equality", body + "where i.r_regionkey = o.n_nationkey group by i.r_name having count(*) >= 2", 2, "", false},
		{"null_safe_equality", body + "where i.r_regionkey <=> o.n_nationkey group by i.r_name having count(*) >= 2", 2, "<=>", false},
		{"above_aggregate", "select d.m from (select max(i.r_regionkey) as m from tpch.region i group by i.r_name) d where d.m < o.n_nationkey", 1, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, root, err := bind(t, "select exists ("+tc.inner+suffix)
			require.NoError(t, err)
			require.Len(t, root.Children, 1)
			mark := builder.qry.Nodes[root.Children[0]]
			require.Equal(t, plan.Node_JOIN, mark.NodeType)
			require.Equal(t, plan.Node_MARK, mark.JoinType)
			require.Len(t, mark.Children, 2)
			require.Equal(t, "nation", builder.qry.Nodes[mark.Children[0]].TableDef.Name)
			require.Len(t, mark.OnList, 1)

			var aggregate, having, window *plan.Node
			for id := mark.Children[1]; ; {
				node := builder.qry.Nodes[id]
				if node.NodeType == plan.Node_AGG {
					aggregate = node
					break
				}
				switch node.NodeType {
				case plan.Node_FILTER:
					having = node
				case plan.Node_WINDOW:
					window = node
				}
				require.Len(t, node.Children, 1)
				id = node.Children[0]
			}
			require.Len(t, aggregate.GroupBy, tc.groupKeys)
			input := builder.qry.Nodes[aggregate.Children[0]]
			if tc.tupleOp == "" {
				require.Equal(t, plan.Node_TABLE_SCAN, input.NodeType)
				require.Nil(t, window)
				return
			}

			require.Equal(t, plan.Node_JOIN, input.NodeType)
			require.Equal(t, plan.Node_INNER, input.JoinType)
			require.Len(t, input.OnList, 1)
			require.Equal(t, tc.tupleOp, input.OnList[0].GetF().Func.ObjName)
			scan, domain := builder.qry.Nodes[input.Children[0]], builder.qry.Nodes[input.Children[1]]
			require.Equal(t, "region", scan.TableDef.Name)
			require.Equal(t, plan.Node_DISTINCT, domain.NodeType)
			domainProject := builder.qry.Nodes[domain.Children[0]]
			tuple := aggregate.GroupBy[1].GetCol()
			require.Equal(t, domainProject.BindingTags[0], tuple.RelPos)
			require.EqualValues(t, 0, tuple.ColPos)
			require.Equal(t, function.SerialFullFunctionName, domainProject.ProjectList[0].GetF().Func.ObjName)
			require.Equal(t, scan.BindingTags[0], aggregate.GroupBy[0].GetCol().RelPos)
			require.EqualValues(t, 1, aggregate.GroupBy[0].GetCol().ColPos)
			require.Equal(t, scan.BindingTags[0], input.OnList[0].GetF().Args[0].GetCol().RelPos)
			require.Equal(t, domainProject.BindingTags[0], input.OnList[0].GetF().Args[1].GetCol().RelPos)
			require.NotNil(t, having)
			require.Equal(t, aggregate.NodeId, having.Children[0])
			require.Equal(t, aggregate.BindingTags[1], having.FilterList[0].GetF().Args[0].GetCol().RelPos)
			require.Equal(t, "=", mark.OnList[0].GetF().Func.ObjName)
			require.Equal(t, function.SerialFullFunctionName, mark.OnList[0].GetF().Args[0].GetF().Func.ObjName)
			witnessKey := mark.OnList[0].GetF().Args[1].GetCol()
			if tc.page {
				require.NotNil(t, window)
				spec := window.WinSpecList[0].GetW()
				require.Equal(t, "row_number", spec.Name)
				require.Len(t, spec.PartitionBy, 1)
				key := spec.PartitionBy[0].GetCol()
				project := builder.qry.Nodes[builder.tag2NodeID[key.RelPos]]
				require.Equal(t, aggregate.BindingTags[0], project.ProjectList[key.ColPos].GetCol().RelPos)
				require.EqualValues(t, 1, project.ProjectList[key.ColPos].GetCol().ColPos)
				require.Equal(t, []string{">", "<="}, []string{
					window.FilterList[0].GetF().Func.ObjName, window.FilterList[1].GetF().Func.ObjName,
				})
			} else {
				require.Nil(t, window)
			}
			require.NotNil(t, witnessKey)
		})
	}
	t.Run("zero_limit_retains_dependency", func(t *testing.T) {
		builder, root, err := bind(t, "select exists ("+body+
			"where i.r_regionkey < o.n_nationkey group by i.r_name having sum(i.r_regionkey) > 0 "+
			"order by max(i.r_regionkey) limit 0 offset 7"+suffix)
		require.NoError(t, err)
		mark := builder.qry.Nodes[root.Children[0]]
		require.Equal(t, plan.Node_MARK, mark.JoinType)
		right := mark.Children[1]
		require.True(t, builder.subqueryRootLimitIsZero(right))
		require.True(t, builder.subtreeContains(right, func(node *plan.Node) bool {
			return node.NodeType == plan.Node_TABLE_SCAN && node.TableDef.Name == "region"
		}))
		require.False(t, builder.subtreeContains(right, func(node *plan.Node) bool {
			return node.NodeType == plan.Node_WINDOW
		}))
	})
	t.Run("set_domain", func(t *testing.T) {
		_, _, err := bind(t, "select exists (("+body+
			"where i.r_regionkey < o.n_nationkey group by i.r_name having count(*) >= 2) union all ("+body+
			"where i.r_regionkey > o.n_nationkey group by i.r_name having count(*) >= 2)"+suffix)
		require.NoError(t, err)
	})
	t.Run("volatile", func(t *testing.T) {
		_, _, err := bind(t, "select exists ("+body+"where i.r_regionkey < o.n_nationkey + rand() group by i.r_name"+suffix)
		require.ErrorContains(t, err, "without a safe tuple domain")
	})
	t.Run("wrapper_demand", func(t *testing.T) {
		const from = " from tpch.region i where i.r_regionkey = o.n_nationkey"
		const group = " group by i.r_name"
		const having = " having cast(min(i.r_name) as json) is not null"
		for _, tc := range []struct{ name, selectList, local, tail string }{
			{"having", "1", "", having},
			{"project", "cast(min(i.r_name) as json)", "", ""},
			{"sort", "1", "", " order by cast(min(i.r_name) as json) limit 1"},
			{"like", "1", " and i.r_name like '%'", having},
			{"like_escape", "1", " and i.r_name like '%' escape '!'", having},
			{"like_escape_null", "1", " and i.r_name like '%' escape null", having},
			{"distinct", "distinct min(i.r_name)", "", having},
			{"sum_like", "1", " and i.r_name like 'a%'", " having sum(i.r_regionkey)>0"},
			{"sum_distinct", "distinct sum(i.r_regionkey)", "", " having sum(i.r_regionkey)>0"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				builder, root, err := bind(t, "select exists (select "+tc.selectList+from+tc.local+group+tc.tail+suffix)
				require.NoError(t, err)
				mark := builder.qry.Nodes[root.Children[0]]
				require.Equal(t, plan.Node_MARK, mark.JoinType)
				require.Equal(t, function.SerialFullFunctionName, mark.OnList[0].GetF().Args[0].GetF().GetFunc().GetObjName())
				if tc.local != "" {
					join := builder.qry.Nodes[mark.Children[1]]
					for join.NodeType != plan.Node_JOIN {
						require.Len(t, join.Children, 1)
						join = builder.qry.Nodes[join.Children[0]]
					}
					require.Len(t, join.OnList, 1)
					require.Equal(t, "=", join.OnList[0].GetF().GetFunc().GetObjName())
					filter := builder.qry.Nodes[join.Children[0]]
					require.Equal(t, plan.Node_FILTER, filter.NodeType)
					require.Len(t, filter.FilterList, 1)
					scan := builder.qry.Nodes[filter.Children[0]]
					like := filter.FilterList[0].GetF()
					require.Equal(t, "like", like.GetFunc().GetObjName())
					require.Equal(t, scan.BindingTags[0], like.Args[0].GetCol().RelPos)
				}
				if tc.name == "distinct" || tc.name == "sum_distinct" {
					distinct := builder.qry.Nodes[mark.Children[1]]
					key := mark.OnList[0].GetF().Args[1].GetCol()
					for distinct.NodeType == plan.Node_PROJECT {
						require.Equal(t, distinct.BindingTags[0], key.RelPos)
						key = distinct.ProjectList[key.ColPos].GetCol()
						require.NotNil(t, key)
						distinct = builder.qry.Nodes[distinct.Children[0]]
					}
					require.Equal(t, plan.Node_DISTINCT, distinct.NodeType)
					project := builder.qry.Nodes[distinct.Children[0]]
					require.Len(t, project.ProjectList, 2)
					require.Equal(t, project.BindingTags[0], key.RelPos)
					require.EqualValues(t, 1, key.ColPos)
				}
			})
		}
		for _, tc := range []struct {
			name, op, value string
			charset         uint8
			want            bool
		}{
			{"invalid_like_escape", "like", "!!", types.CharsetUTF8, false},
			{"empty_like_escape", "like", "", types.CharsetUTF8, false},
			{"invalid_utf8_like_escape", "like", "\xff", types.CharsetUTF8, false},
			{"unicode_like_escape", "like", "界", types.CharsetUTF8, true},
			{"binary_like_escape", "like", "界", types.CharsetBinary, false},
			{"unicode_ilike_escape", "ilike", "界", types.CharsetUTF8, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				input, pattern := makePlan2StringConstExprWithType("value"), makePlan2StringConstExprWithType("%")
				input.Typ.EnumEncoding = uint32(tc.charset)
				pattern.Typ.EnumEncoding = uint32(tc.charset)
				predicate, err := BindFuncExprImplByPlanExpr(t.Context(), tc.op, []*plan.Expr{
					input, pattern, makePlan2StringConstExprWithType(tc.value),
				})
				require.NoError(t, err)
				require.Equal(t, tc.want, existsAggregateExprErrorFree(predicate))
			})
		}
		t.Run("guarded_total_volatile", func(t *testing.T) {
			builder, root, err := bind(t, "select case when o.n_nationkey = 1 then exists (select 1"+from+group+
				" having rand() >= 0) else false end from tpch.nation o")
			require.NoError(t, err)
			mark := builder.qry.Nodes[root.Children[0]]
			require.Equal(t, plan.Node_MARK, mark.JoinType)
			require.NotNil(t, mark.OnList[0].GetF().Args[0].GetCol())
		})
		for _, tc := range []struct{ name, sql string }{
			{"opaque_guard", "select case when rand() < 0 then exists (select 1" + from + group + having +
				") else false end from tpch.nation o"},
			{"erroring_volatile", "select exists (select 1" + from + group +
				" having case when rand() >= 0 then cast(min(i.r_name) as json) is not null else false end" + suffix},
			{"range_volatile", "select exists (select 1 from tpch.region i where i.r_regionkey <= o.n_nationkey" +
				group + " having rand() >= 0" + suffix},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, _, err := bind(t, tc.sql)
				require.ErrorContains(t, err, "without a safe tuple domain")
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI))
			})
		}
	})
	t.Run("outer_union_domain_empty_arm", func(t *testing.T) {
		builder, root, err := bind(t, "select exists (select 1 from tpch.region i "+
			"where i.r_regionkey < o.n_nationkey group by i.r_name having count(*)>=1) "+
			"from (select n_nationkey from tpch.nation where n_nationkey<0 "+
			"union all select n_nationkey from tpch.nation) o")
		require.NoError(t, err)
		mark := builder.qry.Nodes[root.Children[0]]
		require.Equal(t, plan.Node_MARK, mark.JoinType)
		require.True(t, builder.subtreeContains(mark.Children[1], func(node *plan.Node) bool {
			return node.NodeType == plan.Node_UNION_ALL
		}))
	})
}

func TestCorrelatedGroupedExistsExactEqualityDomains(t *testing.T) {
	intType := plan.Type{Id: int32(types.T_int32)}
	outer := &plan.Expr{Typ: intType, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 1, Depth: 1}}}
	inner := GetColExpr(intType, 2, 0)
	equality, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*plan.Expr{inner, outer})
	require.NoError(t, err)
	require.True(t, existsAggregateExactEquality(equality))

	// Exercise the partition proof directly without requiring a cast overload
	// for a mixed JSON comparison.
	for _, arg := range equality.GetF().Args {
		arg.Typ.Id = int32(types.T_json)
		require.False(t, existsAggregateExactEquality(equality))
		arg.Typ = intType
	}
}

func TestQuantifiedCorrelatedAggregateCardinality(t *testing.T) {
	const inner = "select count(*) from tpch.region i where i.r_regionkey = o.n_nationkey"
	for _, tc := range []struct {
		name, suffix        string
		wantMark, copyOuter bool
	}{
		{"implicit group", "", false, false},
		{"ordered implicit group", " order by 1", false, false},
		{"ordered positive limit", " order by 1 desc limit 1", false, false},
		{"ordered empty page", " order by 1 limit 0", true, false},
		{"explicit groups", " group by i.r_name", true, false},
		{"zero rejected", " having count(*) > 0", true, false},
		{"NULL rejected", " having max(i.r_regionkey) > 0", true, false},
		{"empty group retained", " having count(*) = 0", true, true},
		{"empty page", " limit 0", true, false},
		{"positive limit", " limit 1", false, false},
		{"skipped group", " limit 1 offset 1", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
			sql := "select o.n_regionkey in (" + inner + tc.suffix + ") from tpch.nation o"
			stmts, err := mysql.Parse(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			root, err := builder.bindSelect(stmts[0].(*tree.Select), NewBindContext(builder, nil), true)
			require.NoError(t, err)
			var mark bool
			outerScans := 0
			builder.subtreeContains(root, func(n *plan.Node) bool {
				mark = mark || n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_MARK
				if n.NodeType == plan.Node_TABLE_SCAN && n.TableDef.Name == "nation" {
					outerScans++
				}
				return false
			})
			require.Equal(t, tc.wantMark, mark)
			require.Equal(t, tc.copyOuter, outerScans > 1)
		})
	}
}

func TestLegacyWriteAggregateDomainRequiresRepeatableSource(t *testing.T) {
	const predicate = " where o.n_regionkey in (select count(*) from tpch.region i where i.r_regionkey < o.n_nationkey)"
	for _, tc := range []struct {
		sql    string
		unsafe bool
	}{
		{"update tpch.nation o set o.n_regionkey = 1", false},
		{"delete from tpch.nation o", false},
		{"update tpch.nation o join tpch.region r on o.n_regionkey = r.r_regionkey set o.n_regionkey=1", false},
		{"delete o from tpch.nation o join tpch.region r on o.n_regionkey = r.r_regionkey", false},
		{"update tpch.nation o join (select r_regionkey from tpch.region) r on o.n_regionkey=r.r_regionkey set o.n_regionkey=1", false},
		{"delete o from tpch.nation o join (select r_regionkey from tpch.region) r on o.n_regionkey=r.r_regionkey", false},
		{"update tpch.nation o join (select r_regionkey+0 k from tpch.region) r on o.n_regionkey=r.k set o.n_regionkey=1", false},
		// A derived table must pass the same repeatability check below its projection.
		{"delete o from tpch.nation o join (select r_regionkey+9223372036854775807 k from tpch.region) r on o.n_regionkey=r.k", true},
		{"update tpch.nation o join (select r_regionkey from tpch.region where rand()>0.5) r on o.n_regionkey=r.r_regionkey set o.n_regionkey=1", true},
		{"delete o from tpch.nation o join (select r_regionkey from tpch.region limit 1) r on o.n_regionkey=r.r_regionkey", true},
		// Replaying a volatile join could choose different rows for the domain.
		{"update tpch.nation o join tpch.region r on rand()>0.5 set o.n_regionkey=1", true},
		{"delete o from tpch.nation o join tpch.region r on rand()>0.5", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmts, err := mysql.Parse(t.Context(), tc.sql+predicate, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			ctx := NewMockCompilerContext(true)
			switch stmt := stmts[0].(type) {
			case *tree.Update:
				_, err = buildTableUpdate(stmt, ctx, false)
			case *tree.Delete:
				_, err = buildDelete(stmt, ctx, false)
			}
			if tc.unsafe {
				require.ErrorContains(t, err, "non-equality scalar aggregate shape cannot be safely decorrelated")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestQuantifiedCorrelatedAggregateGuard(t *testing.T) {
	const prefix = `select sum(case when o.n_regionkey in
		(select sum(r.r_regionkey) from tpch.region r where r.r_regionkey = o.n_regionkey)
		then case when o.n_regionkey `
	const suffix = ` then 1 else 0 end else 0 end) from tpch.nation o`
	const lookup = "(select sum(i.r_regionkey) from tpch.region i where i.r_regionkey = o.n_regionkey)"
	for _, op := range []string{"in", "not in", "= any", "<> all"} {
		_, err := runOneStmt(NewMockOptimizer(true), t, prefix+op+" "+lookup+suffix)
		require.NoError(t, err, op)
	}
	// Grouping by an unrelated column does not rebind either lookup.
	_, err := runOneStmt(NewMockOptimizer(true), t, prefix+"in "+lookup+suffix+" group by o.n_name")
	require.NoError(t, err)

	// The EXISTS result controls the aggregate even when the lookup itself
	// uses a different column. Replaying a volatile guard could change it.
	for _, guard := range []string{
		"exists (select 1 from tpch.region g where g.r_regionkey = o.n_nationkey and rand() > 0.5)",
		"exists (select 1 from tpch.region g where g.r_regionkey = o.n_nationkey) and rand() > 0.5",
	} {
		sql := "select sum(case when " + guard + " then case when o.n_regionkey in " + lookup + suffix + " group by o.n_nationkey"
		_, err := runOneStmt(NewMockOptimizer(true), t, sql)
		require.ErrorContains(t, err, "without a safe input domain", sql)
	}

	// The original scalar, a computed result and a range do not qualify
	// for the direct equality lookup used by quantified comparisons.
	for _, comparison := range []string{
		"= " + lookup,
		"in (select sum(i.r_regionkey)+1 from tpch.region i where i.r_regionkey = o.n_regionkey)",
		"in (select sum(i.r_regionkey) from tpch.region i where i.r_regionkey < o.n_regionkey)",
		"in (select sum(i.r_regionkey) from tpch.region i where i.r_regionkey = o.n_regionkey limit 1)",
	} {
		_, err := runOneStmt(NewMockOptimizer(true), t, prefix+comparison+suffix)
		require.Error(t, err, comparison)
	}
}

const independentDeepNotExistsBody = `select 1 from tpch.nation2 b
where b.n_nationkey = a.n_nationkey and b.r_regionkey = 1
and not exists (select 1 from tpch.nation c where c.n_name = a.n_name and c.n_regionkey = 1)`

func TestIndependentDeepNotExists(t *testing.T) {
	const exists = "exists (" + independentDeepNotExistsBody + ")"
	const branch = "a.n_regionkey = 1 or (a.n_regionkey = 0 and " + exists + ")"
	const prefix = "select count(*) from tpch.nation a where "
	t.Run("foreground_select", func(t *testing.T) {
		result, err := buildOrdinaryDeepExistsPublishedSelect(t, NewMockCompilerContext(false), prefix+branch, false)
		require.NoError(t, err)
		assertReachablePlanHasNoCorrelatedExpr(t, result.GetQuery())
	})

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"original", prefix + branch},
		{"outer_join_reordered_and_commuted", `select a.n_nationkey
			from tpch.nation a left join tpch.region r on r.r_regionkey = a.n_regionkey
			where a.n_regionkey = 1 or (a.n_regionkey = 0 and exists (
				select 1 from tpch.nation2 allocation where not exists (
					select 1 from tpch.nation account
					where account.n_regionkey = 1 and a.n_comment = account.n_comment
				) and 1 = allocation.r_regionkey and a.n_nationkey = allocation.n_nationkey
			)) order by a.n_nationkey limit 3 offset 1`},
		{"two_candidates", prefix + branch + " or " + exists},
		{"outer_full_join_without_candidate", `select a.n_nationkey from tpch.nation a
			full outer join tpch.region d on a.n_regionkey = d.r_regionkey where
			exists (select 1 from tpch.nation2 b where b.n_nationkey = a.n_nationkey)`},
		{"single_level_not_exists", prefix + "not exists (select 1 from tpch.nation2 b where b.n_nationkey = a.n_nationkey)"},
		{"only_parent_reference", prefix + strings.Replace(exists, "c.n_name = a.n_name", "c.n_name = b.n_name", 1)},
		{"ancestor_gate", prefix + strings.Replace(exists, "c.n_name = a.n_name", "a.n_regionkey = 1", 1)},
		{"positive_witness", prefix + strings.Replace(
			strings.Replace(exists, "not exists", "exists", 1), "b.n_nationkey = a.n_nationkey and ", "", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := runOneStmt(NewMockOptimizer(false), t, tc.sql)
			require.NoError(t, err)
			assertReachablePlanHasNoCorrelatedExpr(t, result.GetQuery())
		})
	}

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"outer_full_join", "select a.n_nationkey from tpch.nation a full outer join tpch.region d on a.n_regionkey = d.r_regionkey where " + exists},
		{"outer_full_join_in_derived_table", `select a.n_nationkey from (
			select n.n_nationkey, n.n_name from tpch.nation n full outer join tpch.region d on n.n_regionkey = d.r_regionkey
		) a where ` + exists},
		{"direct_intermediate_dependency", prefix + strings.Replace(exists, "c.n_name = a.n_name", "c.n_name = a.n_name and c.n_nationkey = b.n_nationkey", 1)},
		{"implicit_intermediate_dependency", prefix + strings.Replace(exists, "c.n_name = a.n_name", "c.n_name = a.n_name and c.n_regionkey = r_regionkey", 1)},
		{"positive_inner_with_intermediate_key", prefix + strings.Replace(exists, "not exists", "exists", 1)},
		{"intermediate_or", prefix + strings.Replace(exists, "and not exists", "or not exists", 1)},
		{"outer_negation", prefix + "not " + exists},
		{"outer_case", prefix + "case when " + exists + " then true else false end"},
		{"outer_comparison", prefix + exists + " = true"},
		{"intermediate_page", prefix + "exists (" + independentDeepNotExistsBody + " limit 1 offset 1)"},
		{"inner_page", prefix + strings.Replace(exists, "c.n_regionkey = 1)", "c.n_regionkey = 1 limit 1 offset 1)", 1)},
		{"intermediate_distinct", prefix + strings.Replace(exists, "select 1", "select distinct b.n_nationkey", 1)},
		{"inner_aggregate", prefix + strings.Replace(exists, "select 1 from tpch.nation c", "select count(*) from tpch.nation c", 1)},
		{"inner_having_false", prefix + strings.Replace(exists, "c.n_regionkey = 1)", "c.n_regionkey = 1 having false)", 1)},
		{"inner_order_by", prefix + strings.Replace(exists, "c.n_regionkey = 1)", "c.n_regionkey = 1 order by c.n_name)", 1)},
		{"inner_volatile_filter", prefix + strings.Replace(exists, "c.n_regionkey = 1", "c.n_regionkey = 1 and rand() > 0.1", 1)},
		{"inner_row_conversion", prefix + strings.Replace(exists, "c.n_regionkey = 1", "cast(c.n_comment as signed) = 1", 1)},
		{"no_intermediate_key", prefix + strings.Replace(exists, "b.n_nationkey = a.n_nationkey and ", "", 1)},
		{"two_inner_subqueries", prefix + "exists (" + independentDeepNotExistsBody + " and not exists (select 1 from tpch.nation d where d.n_name = a.n_name))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(false), t, tc.sql)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
		})
	}
}

func TestIndependentDeepNotExistsIntegerStrings(t *testing.T) {
	const sql = `select count(*) from tpch.nation a
		where a.n_regionkey = 60003 or (a.n_regionkey = 0 and exists (
			select 1 from tpch.nation2 b where b.n_nationkey = a.n_nationkey and %s
			and not exists (select 1 from tpch.nation c where c.n_name = a.n_name and %s)
		))`
	for _, tc := range []struct {
		name, middle, inner string
		reject              bool
	}{
		{"middle", "b.r_regionkey = '60003'", "c.n_regionkey = 60003", false},
		{"inner", "b.r_regionkey = 60003", "c.n_regionkey = '60003'", false},
		{"both", "b.r_regionkey = '60003'", "c.n_regionkey = '60003'", false},
		{"commuted_limits", "'9223372036854775807' = b.r_regionkey", "'-9223372036854775808' = c.n_regionkey", false},
		{"out_of_range", "b.r_regionkey = '9223372036854775808'", "c.n_regionkey = 1", true},
		{"invalid", "b.r_regionkey = 1", "c.n_regionkey = '1x'", true},
		{"computed", "b.r_regionkey = 1", "c.n_regionkey = concat('6000', '3')", true},
		{"explicit", "b.r_regionkey = 1", "c.n_regionkey = cast('1' as bigint)", true},
		{"mixed", "b.r_regionkey = '1'", "c.n_regionkey = '1' and c.n_nationkey = b.n_nationkey", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			// Match BIGINT columns built from DDL, including their display metadata.
			for table, column := range map[string]string{"nation": "n_regionkey", "nation2": "r_regionkey"} {
				col := setDeepExistenceTestColumnType(t, ctx, table, column, types.T_int64)
				col.Typ.Width, col.Typ.Scale = 64, -1
			}
			result, err := buildOrdinaryDeepExistsPublishedSelect(t, ctx, fmt.Sprintf(sql, tc.middle, tc.inner), false)
			if tc.reject {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
				return
			}
			require.NoError(t, err)
			assertReachablePlanHasNoCorrelatedExpr(t, result.GetQuery())
		})
	}
}

func TestIndependentDeepNotExistsPrepare(t *testing.T) {
	const sql = `select a.n_nationkey from tpch.nation a
		where a.n_regionkey = ? or (a.n_regionkey = ? and exists (
			select 1 from tpch.nation2 b where b.n_nationkey = a.n_nationkey and b.r_regionkey = ?
			and not exists (select 1 from tpch.nation c where c.n_name = a.n_name and c.n_regionkey = ?)
		))`
	newContext := func() *MockCompilerContext {
		ctx := NewMockCompilerContext(false)
		for table, column := range map[string]string{"nation": "n_regionkey", "nation2": "r_regionkey"} {
			setDeepExistenceTestColumnType(t, ctx, table, column, types.T_int64)
		}
		return ctx
	}
	ctx := newContext()
	for _, tc := range []struct {
		name, sql string
	}{
		{"explicit_signed_cast", strings.Replace(sql, "c.n_regionkey = ?", "c.n_regionkey = cast(? as signed)", 1)},
		{"explicit_bigint_cast", strings.Replace(sql, "c.n_regionkey = ?", "c.n_regionkey = cast(? as bigint)", 1)},
		{"intermediate_explicit_bigint_cast", strings.Replace(sql, "b.r_regionkey = ?", "b.r_regionkey = cast(? as bigint)", 1)},
		{"inner_having_parameter", strings.Replace(sql, "c.n_regionkey = ?)", "c.n_regionkey = ? having ? = 1)", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildOrdinaryDeepExistsPublishedSelect(t, ctx, tc.sql, true)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
		})
	}
	t.Run("explicit_date_cast", func(t *testing.T) {
		dateCtx := newContext()
		setDeepExistenceTestColumnType(t, dateCtx, "nation", "n_comment", types.T_date)
		dateSQL := strings.Replace(sql, "c.n_regionkey = ?", "c.n_comment = ?", 1)
		_, err := buildOrdinaryDeepExistsPublishedSelect(t, dateCtx, dateSQL, true)
		require.NoError(t, err)
		_, err = buildOrdinaryDeepExistsPublishedSelect(t, dateCtx,
			strings.Replace(dateSQL, "c.n_comment = ?", "c.n_comment = cast(? as date)", 1), true)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
	})

	result, err := buildOrdinaryDeepExistsPublishedSelect(t, ctx, sql, true)
	require.NoError(t, err)
	query := result.GetQuery()
	assertReachablePlanHasNoCorrelatedExpr(t, query)
	deps, parameterTypes, err := ResetPreparePlanWithParameters(ctx, result, &tree.ParameterRange{First: 1, Count: 4})
	require.NoError(t, err)
	require.Len(t, parameterTypes, 4)
	tables := make([]string, 0, len(deps))
	for _, dep := range deps {
		tables = append(tables, dep.ObjName)
	}
	require.ElementsMatch(t, []string{"nation", "nation2", "nation"}, tables)

	paramsByScan := make(map[string][]int32)
	allPositions := make(map[int32]bool)
	walker := &QueryBuilder{qry: query}
	for _, root := range query.Steps {
		require.False(t, walker.subtreeContains(root, func(node *plan.Node) bool {
			for _, exprs := range [][]*Expr{node.FilterList, node.BlockFilterList, node.ProjectList, node.OnList} {
				for _, expr := range exprs {
					require.NoError(t, visitPlanExprTree(expr, func(expr *Expr) error {
						require.Nil(t, expr.GetSub())
						if param := expr.GetP(); param != nil {
							allPositions[param.Pos] = true
							if node.NodeType == plan.Node_TABLE_SCAN {
								table := node.TableDef.Name
								paramsByScan[table] = append(paramsByScan[table], param.Pos)
							}
						}
						return nil
					}))
				}
			}
			return false
		}))
	}
	require.Equal(t, map[int32]bool{0: true, 1: true, 2: true, 3: true}, allPositions)
	require.Contains(t, paramsByScan["nation2"], int32(2))
	require.NotContains(t, paramsByScan["nation2"], int32(3))
	require.Contains(t, paramsByScan["nation"], int32(3))
	require.NotContains(t, paramsByScan["nation"], int32(2))
}

func buildOrdinaryDeepExistsPublishedSelect(t *testing.T, ctx CompilerContext, sql string, prepare bool) (*Plan, error) {
	t.Helper()
	stmts, err := mysql.Parse(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	result, err := BuildPublishedViewSelect(ctx, stmts[0].(*tree.Select), prepare,
		func(string, string, *SubscriptionMeta, *ObjectRef, *TableDef, func(PublishedViewBindingMapping, PublishedViewBindingAccess) error) error {
			t.Fatal("local relation requested published-view access")
			return nil
		})
	if err != nil {
		return nil, err
	}
	require.Empty(t, result.Requirements)
	return result.Plan, nil
}

func TestIndependentDeepNotExistsMarkScope(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(false), false, false)
	ctx := NewBindContext(builder, nil)
	ctx.allowDeepNotExists = true
	stmts, err := mysql.Parse(t.Context(),
		"select a.n_nationkey from tpch.nation a where a.n_regionkey = 1 or (a.n_regionkey = 0 and exists ("+
			independentDeepNotExistsBody+"))", 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	root, err := builder.bindSelect(stmts[0].(*tree.Select), ctx, true)
	require.NoError(t, err)
	require.Nil(t, ctx.deepNotExistsCandidates)
	require.Len(t, ctx.whereFilters, 1)
	condition := ctx.whereFilters[0].GetF()
	require.Equal(t, "or", condition.GetFunc().GetObjName())
	require.Len(t, condition.Args, 2)

	var marks []*plan.Node
	require.False(t, builder.subtreeContains(root, func(node *plan.Node) bool {
		if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_MARK {
			marks = append(marks, node)
		}
		for _, exprs := range [][]*Expr{node.OnList, node.FilterList, node.ProjectList, node.BlockFilterList} {
			for _, expr := range exprs {
				require.False(t, hasSubquery(expr))
				require.False(t, paginationHasCorrCol(expr))
			}
		}
		return false
	}))
	require.Len(t, marks, 2)
	for _, mark := range marks {
		require.Len(t, mark.BindingTags, 1)
		hasMark := func(col *plan.ColRef) bool { return col.RelPos == mark.BindingTags[0] }
		require.Nil(t, findFilterColRef(condition.Args[0], hasMark))
		require.NotNil(t, findFilterColRef(condition.Args[1], hasMark))
		outerTag := ctx.bindings[0].tag
		require.Len(t, mark.OnList, 1)
		require.NotNil(t, findFilterColRef(mark.OnList[0], func(col *plan.ColRef) bool {
			return col.RelPos == outerTag
		}))
	}
}

func TestIndependentDeepNotExistsOuterJoinKeys(t *testing.T) {
	const prefix = "select a.n_nationkey from tpch.nation a "
	const filter = " where a.n_regionkey = 1 or (a.n_regionkey = 0 and exists (" + independentDeepNotExistsBody + "))"
	for _, tc := range []struct {
		name, join, middleKey, innerKey   string
		wantMiddleIsTrue, wantInnerIsTrue bool
	}{
		{"middle_and_inner_null_extension",
			"left join tpch.nation d on d.n_nationkey = a.n_nationkey and a.n_nationkey = 2",
			"b.n_nationkey = d.n_nationkey", "c.n_nationkey = d.n_nationkey", true, true},
		{"inner_commuted",
			"left join tpch.nation d on d.n_nationkey = a.n_nationkey and a.n_nationkey = 2",
			"b.n_nationkey = a.n_nationkey", "d.n_nationkey = c.n_nationkey", false, true},
		{"preserved_side",
			"left join tpch.nation d on d.n_nationkey = a.n_nationkey and a.n_nationkey = 2",
			"b.n_nationkey = a.n_nationkey", "c.n_nationkey = a.n_nationkey", false, false},
		{"inner_join",
			"join tpch.nation d on d.n_nationkey = a.n_nationkey",
			"b.n_nationkey = d.n_nationkey", "c.n_nationkey = d.n_nationkey", false, false},
		{"already_nullable",
			"left join tpch.nation d on d.n_nationkey = a.n_nationkey",
			"b.n_nationkey = a.n_nationkey", "c.n_comment = d.n_comment", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := prefix + tc.join + strings.NewReplacer(
				"b.n_nationkey = a.n_nationkey", tc.middleKey,
				"c.n_name = a.n_name", tc.innerKey,
			).Replace(filter)
			assertDeepExistenceMarkPredicates(t, NewMockCompilerContext(false), sql,
				[]bool{tc.wantInnerIsTrue}, []bool{tc.wantMiddleIsTrue})
		})
	}
}

func TestIndependentDeepNotExistsHashEquality(t *testing.T) {
	const prefix = "select a.n_nationkey from tpch.nation a where a.n_regionkey = 1 or exists ("
	for _, tc := range []struct {
		name string
		typ  types.T
	}{
		{"json", types.T_json},
		{"double", types.T_float64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			for _, table := range []string{"nation", "nation2"} {
				col := setDeepExistenceTestColumnType(t, ctx, table, "n_comment", tc.typ)
				col.Typ.NotNullable = true
				col.Default.NullAbility = false
			}
			for _, site := range []struct {
				name, sql string
				want      []bool
			}{
				{"inner", strings.Replace(independentDeepNotExistsBody, "c.n_name = a.n_name", "c.n_comment = a.n_comment", 1), []bool{true, false}},
				{"middle", strings.NewReplacer("b.n_nationkey = a.n_nationkey", "b.n_comment = a.n_comment",
					"c.n_name = a.n_name", "c.n_nationkey = a.n_nationkey").Replace(independentDeepNotExistsBody), []bool{false, true}},
			} {
				t.Run(site.name, func(t *testing.T) {
					assertDeepExistenceMarkPredicates(t, ctx, prefix+site.sql+")", site.want[:1], site.want[1:])
				})
			}
		})
	}
}

func TestIndependentDeepNotExistsRepeatedLocalKey(t *testing.T) {
	const prefix = `select a.n_nationkey, d.n_nationkey from tpch.nation a
		left join tpch.nation2 d on d.n_nationkey = a.n_nationkey and d.n_nationkey = a.n_regionkey
		where exists (`
	const body = `select b.n_nationkey from tpch.nation2 b where b.n_nationkey = a.n_nationkey
		and not exists (select c.n_nationkey from tpch.nation2 c where c.n_nationkey = a.n_regionkey)`
	t.Run("middle", func(t *testing.T) {
		sql := prefix + strings.Replace(body, "b.n_nationkey = a.n_nationkey", "b.n_nationkey = a.n_nationkey and a.n_regionkey = b.n_nationkey", 1) + ")"
		assertDeepExistenceMarkPredicates(t, NewMockCompilerContext(false), sql, []bool{false}, []bool{false, true})
	})
	t.Run("inner", func(t *testing.T) {
		sql := prefix + strings.Replace(body, "c.n_nationkey = a.n_regionkey", "c.n_nationkey = a.n_nationkey and a.n_regionkey = c.n_nationkey", 1) + ")"
		assertDeepExistenceMarkPredicates(t, NewMockCompilerContext(false), sql, []bool{false, true}, []bool{false})
	})
}

func TestIndependentDeepNotExistsViewDefinition(t *testing.T) {
	const selectSQL = "select a.n_nationkey from tpch.nation a where exists (" + independentDeepNotExistsBody + ")"
	for _, tc := range []struct {
		name, sql string
	}{
		{"direct", "create view v as " + selectSQL},
		{"parenthesized", "create view v as (" + selectSQL + ")"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := mysql.Parse(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			_, err = BuildPlan(NewMockCompilerContext(false), stmts[0], false)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
		})
	}
}

func TestIndependentDeepNotExistsValuesKeys(t *testing.T) {
	const sql = `select a.id from (values row(2,cast(null as signed)), row(3,cast(3 as signed))) a(id,k)
		where a.id = 99 or exists (
			select 1 from tpch.nation2 b where b.n_nationkey = a.id
			and not exists (select 1 from tpch.nation c where c.n_nationkey = a.k)
		) order by a.id`
	ctx := NewMockCompilerContext(false)
	for _, table := range []string{"nation", "nation2"} {
		setDeepExistenceTestColumnType(t, ctx, table, "n_nationkey", types.T_int64)
	}
	assertDeepExistenceMarkPredicates(t, ctx, sql, []bool{true}, []bool{true})
}

func setDeepExistenceTestColumnType(t *testing.T, ctx *MockCompilerContext, table, name string, typ types.T) *ColDef {
	t.Helper()
	def := ctx.tables[table]
	require.NotNil(t, def)
	for _, column := range def.Cols {
		if column.Name == name {
			column.Typ.Id = int32(typ)
			column.Typ.Width = 0
			column.Typ.Scale = 0
			return column
		}
	}
	t.Fatalf("column %s.%s not found", table, name)
	return nil
}

func assertDeepExistenceMarkPredicates(t *testing.T, ctx CompilerContext, sql string, wantWrappers ...[]bool) {
	t.Helper()
	stmts, err := mysql.Parse(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	bindCtx := NewBindContext(builder, nil)
	bindCtx.allowDeepNotExists = true
	root, err := builder.bindSelect(stmts[0].(*tree.Select), bindCtx, true)
	require.NoError(t, err)
	var wrappers [][]bool
	require.False(t, builder.subtreeContains(root, func(node *plan.Node) bool {
		if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_MARK {
			return false
		}
		var matches []bool
		for _, pred := range node.OnList {
			wrapped := pred.GetF().GetFunc().GetObjName() == "istrue"
			matches = append(matches, wrapped)
			if wrapped {
				require.Len(t, pred.GetF().Args, 1)
				pred = pred.GetF().Args[0]
			}
			require.Equal(t, "=", pred.GetF().GetFunc().GetObjName())
		}
		wrappers = append(wrappers, matches)
		return false
	}))
	// The outermost mark is from the innermost NOT EXISTS in the SQL.
	require.Equal(t, wantWrappers, wrappers)
}

func TestPullupPreservesConditionalArguments(t *testing.T) {
	const mixed = "case when o_orderkey < l_orderkey then cast(o_comment as signed) > length(reverse(o_comment)) else false end"
	const query = "select exists(select 1 from orders where %s) from lineitem"
	for _, tc := range []struct {
		condition string
		function  string
		inJoin    bool
	}{
		{"case when o_orderkey < l_orderkey then cast(o_comment as signed) > 0 else false end", "cast", true},
		{"if(o_orderkey < l_orderkey, cast(trim(o_comment) as signed) > 0, false)", "cast", true},
		{"coalesce(case when o_orderkey >= l_orderkey then false end, cast(o_comment as signed) > 0)", "cast", true},
		{"ifnull(case when o_orderkey >= l_orderkey then false end, cast(o_comment as signed) > 0)", "cast", true},
		{"case when o_orderkey < l_orderkey then length(o_comment) > 0 else false end", "length", false},
		{mixed, "cast", true},
		{mixed, "length", false},
		{"if(o_orderkey < l_orderkey, rand() > length(o_comment), false)", "rand", true},
	} {
		p, err := runOneStmt(NewMockOptimizer(false), t, fmt.Sprintf(query, tc.condition))
		require.NoError(t, err)
		var inJoin, inProject bool
		for _, node := range p.GetQuery().Nodes {
			for _, pred := range node.OnList {
				inJoin = inJoin || exprContainsFuncName(pred, tc.function)
			}
			for _, expr := range node.ProjectList {
				inProject = inProject || exprContainsFuncName(expr, tc.function)
			}
		}
		require.Equal(t, tc.inJoin, inJoin, tc.condition)
		require.Equal(t, !tc.inJoin, inProject, tc.condition)
	}
}

func TestCorrelatedExistsGuardsFallibleLocalFilters(t *testing.T) {
	hasJoinCast := func(p *plan.Plan) (inJoin, inScanFilter, inProject bool, outerScans int) {
		nodes := p.GetQuery().Nodes
		visited := make(map[int32]bool)
		var walk func(id int32)
		walk = func(id int32) {
			if visited[id] || id < 0 || int(id) >= len(nodes) {
				return
			}
			visited[id] = true
			node := nodes[id]
			if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil && node.TableDef.Name == "lineitem" {
				outerScans++
			}
			for _, pred := range node.OnList {
				if exprContainsFuncName(pred, "cast") {
					inJoin = true
				}
			}
			for _, pred := range node.FilterList {
				if exprContainsFuncName(pred, "cast") {
					inScanFilter = true
				}
			}
			for _, expr := range node.ProjectList {
				if exprContainsFuncName(expr, "cast") {
					inProject = true
				}
			}
			for _, child := range node.Children {
				walk(child)
			}
		}
		for _, root := range p.GetQuery().Steps {
			walk(root)
		}
		return
	}

	t.Run("range and equality EXISTS/NOT EXISTS lift fallible CAST in both orders", func(t *testing.T) {
		cases := []struct {
			name     string
			sql      string
			wantEqui bool
			joinType plan.Node_JoinType
		}{
			{
				name:     "select exists range corr-first",
				sql:      "select exists(select 1 from orders where o_orderkey < l_orderkey and cast(o_comment as signed) > 0) from lineitem",
				joinType: plan.Node_MARK,
			},
			{
				name:     "select exists range cast-first",
				sql:      "select exists(select 1 from orders where cast(o_comment as signed) > 0 and o_orderkey < l_orderkey) from lineitem",
				joinType: plan.Node_MARK,
			},
			{
				name:     "select not exists range",
				sql:      "select not exists(select 1 from orders where o_orderkey < l_orderkey and cast(o_comment as signed) > 0) from lineitem",
				joinType: plan.Node_MARK,
			},
			{
				name:     "where exists range",
				sql:      "select l_orderkey from lineitem where exists(select 1 from orders where cast(o_comment as signed) > 0 and o_orderkey < l_orderkey) order by l_orderkey limit 10",
				joinType: plan.Node_SEMI,
			},
			{
				name:     "where not exists range",
				sql:      "select l_orderkey from lineitem where not exists(select 1 from orders where cast(o_comment as signed) > 0 and o_orderkey < l_orderkey)",
				joinType: plan.Node_ANTI,
			},
			{
				name:     "select exists equality corr-first",
				sql:      "select exists(select 1 from orders where o_orderkey = l_orderkey and cast(o_comment as signed) > 0) from lineitem",
				joinType: plan.Node_MARK,
			},
			{
				name:     "select exists equality cast-first",
				sql:      "select exists(select 1 from orders where cast(o_comment as signed) > 0 and o_orderkey = l_orderkey) from lineitem",
				joinType: plan.Node_MARK,
			},
			{
				name:     "where exists equality uses hash semi",
				sql:      "select l_orderkey from lineitem where exists(select 1 from orders where cast(o_comment as signed) > 0 and o_orderkey = l_orderkey)",
				wantEqui: true,
				joinType: plan.Node_SEMI,
			},
			{
				name:     "where not exists equality uses hash anti",
				sql:      "select l_orderkey from lineitem where not exists(select 1 from orders where cast(o_comment as signed) > 0 and o_orderkey = l_orderkey)",
				wantEqui: true,
				joinType: plan.Node_ANTI,
			},
			{
				name:     "where exists decimal cast stays in join",
				sql:      "select l_orderkey from lineitem where exists(select 1 from orders where cast(o_comment as decimal(10,2)) > 0 and o_orderkey = l_orderkey)",
				wantEqui: true,
				joinType: plan.Node_SEMI,
			},
			{
				name:     "where exists unsigned cast stays in join",
				sql:      "select l_orderkey from lineitem where exists(select 1 from orders where cast(o_comment as unsigned) > 0 and o_orderkey < l_orderkey)",
				joinType: plan.Node_SEMI,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				p, err := runOneStmt(NewMockOptimizer(false), t, tc.sql)
				require.NoError(t, err)
				inJoin, inScanFilter, inProject, outerScans := hasJoinCast(p)
				require.True(t, inJoin, "CAST must be evaluated in join OnList")
				require.False(t, inScanFilter, "CAST must not stay on inner scan/filter")
				require.False(t, inProject, "CAST must not be eagerly projected")
				require.Equal(t, 1, outerScans, "must not duplicate outer scan")

				var foundJoin *plan.Node
				for _, node := range p.GetQuery().Nodes {
					if node.NodeType == plan.Node_JOIN && node.JoinType == tc.joinType {
						foundJoin = node
						break
					}
				}
				require.NotNil(t, foundJoin, "expected join type %v", tc.joinType)
				require.GreaterOrEqual(t, len(foundJoin.OnList), 2)
				// Correlated predicate must precede the lifted CAST so logical AND short-circuits.
				require.False(t, exprContainsFuncName(foundJoin.OnList[0], "cast"), "correlated predicate must come before lifted CAST")
				if tc.wantEqui {
					require.True(t, IsEquiJoin2(foundJoin.OnList), "equality EXISTS/NOT EXISTS must preserve hash join key")
				}
			})
		}
	})

	t.Run("safe local predicates stay pushed down and uncorrelated EXISTS stays untouched", func(t *testing.T) {
		p, err := runOneStmt(NewMockOptimizer(false), t,
			"select l_orderkey from lineitem where exists(select 1 from orders where o_orderkey < l_orderkey and length(o_comment) > 0 and cast(o_comment as signed) > 0)")
		require.NoError(t, err)
		inJoin, inScanFilter, inProject, _ := hasJoinCast(p)
		require.True(t, inJoin)
		require.False(t, inScanFilter)
		require.False(t, inProject)

		var lengthOnScan, lengthOnJoin bool
		for _, node := range p.GetQuery().Nodes {
			if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil && node.TableDef.Name == "orders" {
				for _, f := range node.FilterList {
					lengthOnScan = lengthOnScan || exprContainsFuncName(f, "length")
				}
			}
			if node.NodeType == plan.Node_JOIN {
				for _, f := range node.OnList {
					lengthOnJoin = lengthOnJoin || exprContainsFuncName(f, "length")
				}
			}
		}
		require.True(t, lengthOnScan, "safe local predicate should remain pushed to inner scan")
		require.False(t, lengthOnJoin, "safe local predicate should not be lifted to join")

		uncorr, err := runOneStmt(NewMockOptimizer(false), t,
			"select exists(select 1 from orders where cast(o_comment as signed) > 0) from lineitem")
		require.NoError(t, err)
		uJoin, uScan, _, _ := hasJoinCast(uncorr)
		require.False(t, uJoin, "uncorrelated EXISTS must not lift local CAST")
		require.True(t, uScan, "uncorrelated EXISTS keeps local CAST on inner scan")
	})
}
