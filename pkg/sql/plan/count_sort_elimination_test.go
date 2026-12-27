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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestCountEliminatesUnobservedSort(t *testing.T) {
	for _, tt := range []struct {
		name         string
		sql          string
		distinctKeys int
	}{
		{"star", "select count(*) from (select ename from constraint_test.emp order by ename) s", 0},
		{"constant", "select count(1) from (select ename from constraint_test.emp order by ename) s", 0},
		{"nullable column", "select count(comm) from (select comm from constraint_test.emp order by comm) s", 0},
		{"distinct tuples", "select count(*) from (select distinct ename, deptno from constraint_test.emp order by ename, deptno) s", 2},
		{"aliases", "select count(name) from (select ename as name from constraint_test.emp order by name) s", 0},
		{"multiple counts", "select count(*), count(comm) from (select comm from constraint_test.emp order by comm) s", 0},
		{"mixed exact bigint sum", "select count(*), sum(a) from (select a from bvt_test1.t1 order by a) s", 0},
		{"mixed exact bigint sum non-key", "select count(*), sum(b) from (select b from bvt_test2.t2 order by b) s", 0},
		{"join", `select count(1) from (
			select distinct e.ename, d.dname from constraint_test.emp e
			join constraint_test.dept d on e.deptno = d.deptno order by e.ename, d.dname
		) s`, 2},
		// An effect-free LEFT JOIN branch released by the Sort may still be
		// pruned: its unique-key right side cannot raise or filter rows.
		{"effect-free left join", `select count(*) from (
			select e.ename from constraint_test.emp e
			left join constraint_test.dept d on e.deptno = d.deptno order by d.deptno
		) s`, 0},
		// INNER JOIN branches are never pruned for missing references, so a
		// released failing expression on the inner side stays observable in
		// the plan. Explicit text casts are lenient per MySQL (0 + warning),
		// so the runtime-raising witness uses an invalid regexp pattern,
		// which still errors at execution.
		{"diagnostic inner join", `select count(*) from (
			select e.ename from constraint_test.emp e
			join constraint_test.dept d on e.deptno = d.deptno and length(regexp_substr(d.dname, '[')) > 0
			order by d.deptno
		) s`, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tt.sql)
			require.NoError(t, err)
			query := logical.GetQuery()
			require.NotNil(t, query)
			require.False(t, reachableNodeType(query, planpb.Node_SORT), "COUNT or exact BIGINT SUM must not retain an unobserved Sort:\n%s", query)
			count := firstReachableNode(query, planpb.Node_AGG)
			require.NotNil(t, count)
			require.Empty(t, count.GroupBy)
			if tt.distinctKeys != 0 {
				require.Equal(t, 2, reachableNodeTypeCount(query, planpb.Node_AGG))
				distinct := query.Nodes[count.Children[0]]
				require.Equal(t, planpb.Node_AGG, distinct.NodeType)
				require.Len(t, distinct.GroupBy, tt.distinctKeys, "removing Sort must not prune DISTINCT tuple keys")
			}
		})
	}
}

func TestCountAndExactBigIntSumEliminateUnionAllInputSort(t *testing.T) {
	for _, tt := range []struct {
		name string
		sql  string
	}{
		{"count only", `select count(*), count(a) from (
			(select a from bvt_test1.t1 order by a+0)
			union all
			select a from bvt_test1.t1
		) q`},
		{"exact bigint sums and total expressions", `select count(*), sum(a), sum(mod(a,7)) from (
			(select a from bvt_test1.t1 order by a+0)
			union all
			select a from bvt_test1.t1
		) q`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tt.sql)
			require.NoError(t, err)
			query := logical.GetQuery()
			require.NotNil(t, query)
			require.True(t, reachableNodeType(query, planpb.Node_UNION_ALL))
			require.False(t, reachableNodeType(query, planpb.Node_SORT), "an eligible UNION ALL input must not retain an unobserved Sort")
			agg := firstReachableNode(query, planpb.Node_AGG)
			require.NotNil(t, agg)
			require.Empty(t, agg.GroupBy)
		})
	}
}

func TestCountKeepsObservableOrUnsafeSort(t *testing.T) {
	for _, tt := range []struct {
		name string
		sql  string
	}{
		{"limit", "select count(comm) from (select comm from constraint_test.emp order by comm limit 2) s"},
		{"offset", "select count(*) from (select ename from constraint_test.emp order by ename limit 2 offset 1) s"},
		// sal is DECIMAL(7,2), not the exact BIGINT SUM admitted by this rule.
		{"mixed aggregate", "select count(*), sum(sal) from (select sal from constraint_test.emp order by sal) s"},
		{"floating sum", "select count(*), sum(cast(a as double)) from (select a from bvt_test1.t1 order by a) s"},
		{"distinct sum", "select count(*), sum(distinct a) from (select a from bvt_test1.t1 order by a) s"},
		{"unrelated aggregate", "select count(*), avg(a) from (select a from bvt_test1.t1 order by a) s"},
		{"overflowing sum", "select count(*), sum(a+1) from (select a from bvt_test1.t1 order by a) s"},
		{"overflowing order", "select count(*), sum(a) from (select a from bvt_test1.t1 order by a+1) s"},
		{"zero modulus", "select count(*), sum(mod(a,0)) from (select a from bvt_test1.t1 order by a) s"},
		{"bounded union branch", `select count(*), sum(a) from (
			(select a from bvt_test1.t1 order by a+0 limit 2)
			union all
			select a from bvt_test1.t1
		) q`},
		{"distinct union", `select count(*), sum(a) from (
			(select a from bvt_test1.t1 order by a+0)
			union
			select a from bvt_test1.t1
		) q`},
		{"volatile union order", `select count(*), sum(a) from (
			(select a from bvt_test1.t1 order by rand())
			union all
			select a from bvt_test1.t1
		) q`},
		{"count distinct", "select count(distinct deptno) from (select deptno from constraint_test.emp order by deptno) s"},
		{"volatile order", "select count(*) from (select ename from constraint_test.emp order by rand()) s"},
		// Explicit text casts are lenient per MySQL (0 + warning), so the
		// runtime-raising witness is an invalid regexp pattern, which errors
		// at execution instead of returning a value.
		{"failing order", "select count(*) from (select ename from constraint_test.emp order by regexp_substr(ename, '[')) s"},
		{"failing alias", "select count(*) from (select regexp_substr(ename, '[') as n from constraint_test.emp order by n) s"},
		{"volatile count", "select count(rand()) from (select ename from constraint_test.emp order by ename) s"},
		{"failing count", "select count(regexp_substr(ename, '[')) from (select ename from constraint_test.emp order by ename) s"},
		{"window output", "select count(*) from (select row_number() over (order by empno) as rn from constraint_test.emp order by rn) s"},
		{"non count consumer", "select ename from (select ename from constraint_test.emp order by ename) s"},
		// Removing the Sort would release the last outside reference to the
		// LEFT JOIN right branch, letting removeEffectlessLeftJoins prune the
		// failing ON expression.
		{"diagnostic left join", `select count(*) from (
			select e.ename from constraint_test.emp e
			left join constraint_test.dept d on e.deptno = d.deptno and length(regexp_substr(d.dname, '[')) > 0
			order by d.deptno
		) s`},
		// A released LEFT JOIN branch keeps its failing scan filter too:
		// pruning the branch would discard that evaluation.
		{"left join filtered branch", `select count(*) from (
			select e.ename from constraint_test.emp e
			left join (select deptno from constraint_test.dept where length(regexp_substr(dname, '[')) > 0) d
			on e.deptno = d.deptno order by d.deptno
		) s`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tt.sql)
			require.NoError(t, err)
			require.True(t, reachableNodeType(logical.GetQuery(), planpb.Node_SORT))
		})
	}
}

// The Sort may hold the last outside reference to a LEFT JOIN right branch.
// Eliminating it would let removeEffectlessLeftJoins prune that branch and hide
// the failing ON cast, so both nodes must stay reachable.
func TestCountSortKeepsReleasedDiagnosticLeftJoin(t *testing.T) {
	logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `select count(*) from (
		select e.ename from constraint_test.emp e
		left join constraint_test.dept d on e.deptno = d.deptno and cast(d.dname as decimal(10,0)) > 0
		order by d.deptno
	) s`)
	require.NoError(t, err)
	query := logical.GetQuery()
	require.True(t, reachableNodeType(query, planpb.Node_SORT), "diagnostic Sort subtree must not be eliminated")
	join := firstReachableNode(query, planpb.Node_JOIN)
	require.NotNil(t, join, "LEFT JOIN owning the released diagnostic branch must survive")
	require.Equal(t, planpb.Node_LEFT, join.JoinType)
	require.NotEmpty(t, join.OnList, "the failing ON predicate must stay evaluable")
}

// A LEFT JOIN right branch holding a join whose operator can fail by itself
// (SINGLE raises on a second match) or is not proven error-free is not
// effect-closed, even though every expression in it is total.
func TestLeftJoinPruneRejectsFallibleJoinInRightBranch(t *testing.T) {
	typ := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	eq := func(l, r int32) *planpb.Expr {
		expr, err := BindFuncExprImplByPlanExpr(newPlanTestProcess(t).Ctx, "=",
			[]*planpb.Expr{GetColExpr(typ, l, 0), GetColExpr(typ, r, 0)})
		require.NoError(t, err)
		return expr
	}
	for _, tt := range []struct {
		joinType planpb.Node_JoinType
		closed   bool
	}{
		{planpb.Node_INNER, true},
		{planpb.Node_LEFT, true},
		{planpb.Node_RIGHT, true},
		{planpb.Node_OUTER, true},
		{planpb.Node_SEMI, true},
		{planpb.Node_ANTI, true},
		{planpb.Node_MARK, true},
		{planpb.Node_SINGLE, false},
		{planpb.Node_INDEX, false},
		{planpb.Node_L2, false},
		{planpb.Node_DEDUP, false},
		{planpb.Node_ASOF, false},
		{planpb.Node_ASOF_LEFT, false},
		{planpb.Node_JoinType(99), false},
	} {
		t.Run(tt.joinType.String(), func(t *testing.T) {
			builder := &QueryBuilder{qry: &planpb.Query{Nodes: []*planpb.Node{
				{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{1}},
				{NodeId: 1, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{2}},
				{NodeId: 2, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{3}},
				{NodeId: 3, NodeType: planpb.Node_JOIN, JoinType: tt.joinType, Children: []int32{1, 2},
					OnList: []*planpb.Expr{eq(2, 3)}},
				{NodeId: 4, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT, Children: []int32{0, 3},
					OnList: []*planpb.Expr{eq(1, 2)}},
			}}}
			require.Equal(t, tt.closed, builder.leftJoinPruneIsEffectClosed(builder.qry.Nodes[4]))
		})
	}
}

func TestCountSortEliminationPreservesOuterOrder(t *testing.T) {
	for _, tt := range []struct {
		name string
		sql  string
	}{
		{"direct count", "select count(*) from (select ename from constraint_test.emp order by ename) s order by count(*)"},
		{"union mixed aggregate", `select count(*), sum(a) from (
			(select a from bvt_test1.t1 order by a+0)
			union all
			select a from bvt_test1.t1
		) q order by sum(a)`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tt.sql)
			require.NoError(t, err)
			query := logical.GetQuery()
			require.Equal(t, 1, reachableNodeTypeCount(query, planpb.Node_SORT))
			agg := firstReachableNode(query, planpb.Node_AGG)
			require.NotNil(t, agg)
			require.NotEqual(t, planpb.Node_SORT, query.Nodes[agg.Children[0]].NodeType)
		})
	}
}

func newCountSortTestBuilder(t *testing.T) *QueryBuilder {
	t.Helper()
	typ := planpb.Type{Id: int32(types.T_int64)}
	count, err := BindFuncExprImplByPlanExpr(newPlanTestProcess(t).Ctx, "count",
		[]*planpb.Expr{GetColExpr(typ, 20, 0)})
	require.NoError(t, err)
	return &QueryBuilder{qry: &planpb.Query{
		Steps: []int32{3},
		Nodes: []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{10},
				TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "a", Typ: typ}}}},
			{NodeId: 1, NodeType: planpb.Node_PROJECT, BindingTags: []int32{20},
				Children: []int32{0}, ProjectList: []*planpb.Expr{GetColExpr(typ, 10, 0)}},
			{NodeId: 2, NodeType: planpb.Node_SORT, Children: []int32{1},
				OrderBy: []*planpb.OrderBySpec{{Expr: GetColExpr(typ, 20, 0)}}},
			{NodeId: 3, NodeType: planpb.Node_AGG, BindingTags: []int32{30, 31},
				Children: []int32{2}, AggList: []*planpb.Expr{count}},
		},
	}}
}

func TestCountSortEliminationRejectsProjectedSort(t *testing.T) {
	builder := newCountSortTestBuilder(t)
	builder.qry.Nodes[2].ProjectList = builder.qry.Nodes[1].ProjectList
	builder.removeUnobservedCountSorts(3)
	require.Equal(t, []int32{2}, builder.qry.Nodes[3].Children)
}

func newCountSortPositionalTestBuilder(t *testing.T) *QueryBuilder {
	t.Helper()
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	typ := planpb.Type{Id: int32(types.T_int64), Scale: -1}
	sum, err := BindFuncExprImplByPlanExpr(optimizer.CurrentContext().GetContext(), "sum",
		[]*planpb.Expr{GetColExpr(typ, 0, 0)})
	require.NoError(t, err)
	return &QueryBuilder{compCtx: optimizer.CurrentContext(), qry: &planpb.Query{
		Steps: []int32{2},
		Nodes: []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{10},
				TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "a", Typ: typ}, {Name: "b", Typ: typ}}}},
			{NodeId: 1, NodeType: planpb.Node_SORT, Children: []int32{0},
				OrderBy: []*planpb.OrderBySpec{{Expr: GetColExpr(typ, 10, 0)}}},
			{NodeId: 2, NodeType: planpb.Node_AGG, BindingTags: []int32{20, 21},
				Children: []int32{1}, AggList: []*planpb.Expr{sum}},
		},
	}}
}

func TestCountSortEliminationRejectsNonIdentitySortProjection(t *testing.T) {
	for _, tt := range []struct {
		name       string
		projection func(planpb.Type) []*planpb.Expr
	}{
		{"swap columns", func(typ planpb.Type) []*planpb.Expr {
			return []*planpb.Expr{GetColExpr(typ, 10, 1), GetColExpr(typ, 10, 0)}
		}},
		{"nonzero column", func(typ planpb.Type) []*planpb.Expr {
			return []*planpb.Expr{GetColExpr(typ, 10, 1)}
		}},
		{"constant", func(typ planpb.Type) []*planpb.Expr {
			return []*planpb.Expr{makePlan2Int64ConstExprWithType(7)}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder := newCountSortPositionalTestBuilder(t)
			typ := planpb.Type{Id: int32(types.T_int64), Scale: -1}
			builder.qry.Nodes[1].ProjectList = tt.projection(typ)
			builder.removeUnobservedCountSorts(2)
			require.Equal(t, []int32{1}, builder.qry.Nodes[2].Children,
				"the positional SUM must not bypass a value-changing Sort projection")
		})
	}
}

func TestCountSortEliminationRejectsUnsafeTraversedProjection(t *testing.T) {
	for _, tt := range []struct {
		name string
		expr func(*testing.T, *QueryBuilder) *planpb.Expr
	}{
		{"volatile", func(t *testing.T, builder *QueryBuilder) *planpb.Expr {
			expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "rand", nil)
			require.NoError(t, err)
			return expr
		}},
		{"diagnostic", func(t *testing.T, builder *QueryBuilder) *planpb.Expr {
			expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "regexp_substr",
				[]*planpb.Expr{makePlan2StringConstExprWithType("abc"), makePlan2StringConstExprWithType("[")})
			require.NoError(t, err)
			return expr
		}},
		{"prepared metadata", func(t *testing.T, builder *QueryBuilder) *planpb.Expr {
			expr := makePlan2Int64ConstExprWithType(1)
			expr.PreparedNumeric = &planpb.PreparedNumericMetadata{}
			return expr
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder := newCountSortPositionalTestBuilder(t)
			typ := planpb.Type{Id: int32(types.T_int64), Scale: -1}
			builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
				NodeId: 3, NodeType: planpb.Node_PROJECT, Children: []int32{1},
				ProjectList: []*planpb.Expr{GetColExpr(typ, 10, 0), tt.expr(t, builder)},
			})
			builder.qry.Nodes[2].Children[0] = 3
			builder.removeUnobservedCountSorts(2)
			require.Equal(t, []int32{1}, builder.qry.Nodes[3].Children,
				"every expression in a traversed PROJECT must be safe across ordering")
		})
	}
}

func TestCountSortEliminationSkipsUnrelatedStepsWithoutOwnershipNeed(t *testing.T) {
	for _, tt := range []struct {
		name    string
		prepare func(*QueryBuilder)
	}{
		{"direct candidate", func(builder *QueryBuilder) {}},
		{"no candidate", func(builder *QueryBuilder) {
			builder.qry.Nodes[3].Children[0] = 1
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder := newCountSortTestBuilder(t)
			tt.prepare(builder)
			// An unrelated step is irrelevant unless a candidate needs ownership
			// analysis. This sentinel makes an eager all-step walk fail here.
			builder.qry.Steps = append(builder.qry.Steps, 99)
			builder.removeUnobservedCountSorts(3)
			require.Equal(t, []int32{1}, builder.qry.Nodes[3].Children)
		})
	}
}

func TestCountSortEliminationRewiresOnlyItsConsumer(t *testing.T) {
	builder := newCountSortTestBuilder(t)
	builder.qry.Steps = append(builder.qry.Steps, 2) // another consumer observes the Sort
	builder.removeUnobservedCountSorts(3)
	require.Equal(t, []int32{1}, builder.qry.Nodes[3].Children)
	require.Equal(t, []int32{1}, builder.qry.Nodes[2].Children)
	require.Len(t, builder.qry.Nodes[2].OrderBy, 1)
	require.Equal(t, 1, reachableNodeTypeCount(builder.qry, planpb.Node_SORT))
	builder.removeUnobservedCountSorts(3) // idempotent on the rewritten edge
	require.Equal(t, []int32{1}, builder.qry.Nodes[3].Children)
}

func newCountSortUnionTestBuilder(t *testing.T) *QueryBuilder {
	t.Helper()
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	// Native bound BIGINT keeps the unspecified scale sentinel.
	typ := planpb.Type{Id: int32(types.T_int64), Scale: -1}
	sum, err := BindFuncExprImplByPlanExpr(optimizer.CurrentContext().GetContext(), "sum",
		[]*planpb.Expr{GetColExpr(typ, 60, 0)})
	require.NoError(t, err)
	return &QueryBuilder{compCtx: optimizer.CurrentContext(), qry: &planpb.Query{
		Steps: []int32{6},
		Nodes: []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{10},
				TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "a", Typ: typ}}}},
			{NodeId: 1, NodeType: planpb.Node_PROJECT, BindingTags: []int32{20},
				Children: []int32{0}, ProjectList: []*planpb.Expr{GetColExpr(typ, 10, 0)}},
			{NodeId: 2, NodeType: planpb.Node_SORT, Children: []int32{1},
				OrderBy: []*planpb.OrderBySpec{{Expr: GetColExpr(typ, 20, 0)}}},
			{NodeId: 3, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{40},
				TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "a", Typ: typ}}}},
			{NodeId: 4, NodeType: planpb.Node_PROJECT, BindingTags: []int32{50},
				Children: []int32{3}, ProjectList: []*planpb.Expr{GetColExpr(typ, 40, 0)}},
			{NodeId: 5, NodeType: planpb.Node_UNION_ALL, BindingTags: []int32{60},
				Children: []int32{2, 4}, ProjectList: []*planpb.Expr{GetColExpr(typ, 20, 0)}},
			{NodeId: 6, NodeType: planpb.Node_AGG, BindingTags: []int32{70, 71},
				Children: []int32{5}, AggList: []*planpb.Expr{sum}},
		},
	}}
}

func TestCountSortEliminationRewiresUnionAllInput(t *testing.T) {
	builder := newCountSortUnionTestBuilder(t)
	builder.removeUnobservedCountSorts(6)
	require.Equal(t, []int32{1, 4}, builder.qry.Nodes[5].Children)
	require.Equal(t, []int32{5}, builder.qry.Nodes[6].Children)
}

func TestCountSortEliminationKeepsSharedUnionAllInput(t *testing.T) {
	builder := newCountSortUnionTestBuilder(t)
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeId: 7, NodeType: planpb.Node_PROJECT, Children: []int32{5},
		ProjectList: []*planpb.Expr{GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 60, 0)},
	})
	builder.qry.Steps = append(builder.qry.Steps, 7)
	builder.removeUnobservedCountSorts(6)
	require.Equal(t, []int32{2, 4}, builder.qry.Nodes[5].Children)
	require.Equal(t, []int32{1}, builder.qry.Nodes[2].Children)
	require.Len(t, builder.qry.Nodes[2].OrderBy, 1)
}

func TestCountSortEliminationKeepsSharedUnionBranchProjection(t *testing.T) {
	builder := newCountSortUnionTestBuilder(t)
	typ := planpb.Type{Id: int32(types.T_int64), Scale: -1}
	builder.qry.Nodes = append(builder.qry.Nodes,
		&planpb.Node{NodeId: 7, NodeType: planpb.Node_PROJECT, Children: []int32{2},
			ProjectList: []*planpb.Expr{GetColExpr(typ, 20, 0)}},
		&planpb.Node{NodeId: 8, NodeType: planpb.Node_PROJECT, Children: []int32{7},
			ProjectList: []*planpb.Expr{GetColExpr(typ, 0, 0)}},
	)
	builder.qry.Nodes[5].Children[0] = 7
	builder.qry.Steps = append(builder.qry.Steps, 8)
	builder.removeUnobservedCountSorts(6)
	require.Equal(t, []int32{2}, builder.qry.Nodes[7].Children,
		"rewiring a shared branch projection would remove another step's Sort")
	require.Equal(t, []int32{7, 4}, builder.qry.Nodes[5].Children)
	require.Len(t, builder.qry.Nodes[2].OrderBy, 1)
}

func TestCountSortEliminationRejectsUnprovenBoundaries(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*QueryBuilder)
	}{
		{"found rows", func(b *QueryBuilder) { b.sqlCalcFoundRows = true }},
		{"for update", func(b *QueryBuilder) { b.isForUpdate = true }},
		{"sort limit", func(b *QueryBuilder) { b.qry.Nodes[2].Limit = makePlan2Uint64ConstExprWithType(1) }},
		{"sort rank option", func(b *QueryBuilder) { b.qry.Nodes[2].RankOption = &planpb.RankOption{Mode: "force"} }},
		{"sort offset", func(b *QueryBuilder) { b.qry.Nodes[2].Offset = makePlan2Uint64ConstExprWithType(1) }},
		{"sort filter", func(b *QueryBuilder) {
			b.qry.Nodes[2].FilterList = []*planpb.Expr{makePlan2BoolConstExprWithType(true)}
		}},
		{"count limit", func(b *QueryBuilder) { b.qry.Nodes[3].Limit = makePlan2Uint64ConstExprWithType(1) }},
		{"grouped count", func(b *QueryBuilder) { b.qry.Nodes[3].GroupBy = b.qry.Nodes[1].ProjectList }},
		{"distinct count", func(b *QueryBuilder) {
			fn := b.qry.Nodes[3].AggList[0].GetF()
			fn.Func.Obj = int64(uint64(fn.Func.Obj) | function.Distinct)
		}},
		{"runtime literal", func(b *QueryBuilder) {
			expr := makePlan2Int64ConstExprWithType(1)
			expr.GetLit().Src = makePlan2Int64ConstExprWithType(1)
			b.qry.Nodes[2].OrderBy[0].Expr = expr
		}},
		{"unsupported key type", func(b *QueryBuilder) { b.qry.Nodes[2].OrderBy[0].Expr.Typ.Id = int32(types.T_json) }},
		{"unknown producer", func(b *QueryBuilder) { b.qry.Nodes[1].ProjectList[0].GetCol().RelPos = 99 }},
		{"ambiguous producer", func(b *QueryBuilder) { b.qry.Nodes[0].BindingTags = []int32{20} }},
		{"alias cycle", func(b *QueryBuilder) { b.qry.Nodes[1].ProjectList[0].GetCol().RelPos = 20 }},
		{"materialized producer", func(b *QueryBuilder) { b.qry.Nodes[1].NodeType = planpb.Node_SINK_SCAN }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder := newCountSortTestBuilder(t)
			tt.mutate(builder)
			builder.removeUnobservedCountSorts(3)
			require.Equal(t, []int32{2}, builder.qry.Nodes[3].Children)
		})
	}
}
