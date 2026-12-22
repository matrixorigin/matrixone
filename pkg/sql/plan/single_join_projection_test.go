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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// A SINGLE join returns NULL for the subquery's columns when an outer row has no
// match. An expression that can turn NULL into a value must not give an unmatched
// row that value (#35522).
func TestSingleJoinUnmatchedRowIsNull(t *testing.T) {
	const (
		join  = `from tpch.region r join tpch.supplier s on r.r_regionkey = s.s_suppkey where r.r_regionkey = n.n_regionkey) as v`
		table = `from tpch.region r where r.r_regionkey = n.n_regionkey) as v`
	)
	const (
		guarded = iota // CASE WHEN key IS NOT NULL THEN expr END above the join
		plain          // expr above the join
		column         // a column of the inner scan
		lifted         // guarded, over a PROJECT that computes nothing but join keys
	)
	for _, test := range []struct {
		name, subquery string
		want           int
	}{
		{"literal over a join", "(select 5 " + join, guarded},
		{"coalesce over a join", "(select coalesce(r.r_name, 'x') " + join, guarded},
		{"coalesce over a table", "(select coalesce(r.r_name, 'x') " + table, guarded},
		{"coalesce as an argument", "(select coalesce(r.r_regionkey, 1) + 1 " + table, guarded},
		{"function not known to propagate NULL", "(select abs(r.r_regionkey) " + table, guarded},
		{"arithmetic", "(select r.r_regionkey + 1 " + table, plain},
		{"coalesce of columns", "(select coalesce(r.r_name, r.r_comment) " + table, plain},
		// NULL <=> NULL matches, so no column proves a match.
		{"NULL-safe comparison", "(select coalesce(r.r_name, 'x') from tpch.region r where r.r_regionkey <=> n.n_regionkey) as v", lifted},
		{"key is not NULL for a missing row", `(select v.x from (select coalesce(r.r_regionkey, 1) k, coalesce(r.r_name, 'x') x
			from tpch.region r) v where v.k = n.n_regionkey) as v`, lifted},
		// The first comparison has no usable key, the second one has.
		{"later key", `(select r.r_name from tpch.region r
			where coalesce(r.r_name, 'x') > n.n_name and r.r_regionkey = n.n_regionkey) as v`, column},
		// Computing the whole key for a missing row could fail.
		{"computed key", `(select abs(r.r_regionkey) from tpch.region r
			where r.r_regionkey + abs(coalesce(r.r_regionkey, 5) - 1) = n.n_regionkey) as v`, guarded},
		// The second argument of a cast only gives a type, so its NULL proves nothing.
		{"type argument in a key", "(select abs(r.r_regionkey) from tpch.region r where cast_strict(1, r.r_regionkey) = n.n_regionkey) as v", lifted},
		{"type argument in a value", "(select cast_strict(7, r.r_regionkey) " + table, guarded},
		{"CHAR result of IF", "(select if(abs(r.r_regionkey) > 0, cast('a' as char(3)), cast('b' as char(3))) " + table, guarded},
		// IF selects a GEOMETRY value without coercing it.
		{"GEOMETRY value", "(select st_point(coalesce(r.r_regionkey, 7), 2) " + table, guarded},
		{"GEOMETRY value, NULL without a match", "(select st_point(r.r_regionkey, 2) " + table, guarded},
		{"GEOMETRY constant over a join", "(select st_point(7, 2) " + join, guarded},
		// A computed residual condition stays in the join, which evaluates it only
		// for candidate matches. A plain column needs no guard, so nothing stays below.
		{"computed residual condition", `(select r.r_regionkey from tpch.region r
			where r.r_regionkey div 2 = n.n_regionkey and abs(r.r_regionkey) > n.n_regionkey) as v`, column},
		{"no condition", "(select coalesce(r.r_name, 'x') from tpch.region r) as v", lifted},
		{"aggregate below", `(select abs(d.m) from (select r_name, min(r_regionkey) m, max(r_regionkey) k from tpch.region group by r_name) d
			where abs(d.k) = n.n_regionkey) as v`, lifted},
		{"full join below", `(select abs(coalesce(s.s_suppkey, r.r_regionkey)) from tpch.region r
			full join tpch.supplier s on r.r_regionkey = s.s_suppkey where r.r_regionkey <=> n.n_regionkey) as v`, lifted},
	} {
		t.Run(test.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
				"select n.n_nationkey, "+test.subquery+" from tpch.nation n")
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			root := query.Nodes[query.Steps[len(query.Steps)-1]]
			value := root.ProjectList[1]
			single := query.Nodes[root.Children[0]]
			require.Equal(t, plan.Node_SINGLE, single.JoinType)
			nullChild := 1
			if nodeNullExtendsChild(single, 0) {
				nullChild = 0
			}
			inner := query.Nodes[single.Children[nullChild]]

			if test.want == lifted {
				require.Equal(t, plan.Node_PROJECT, inner.NodeType)
				for i, expr := range inner.ProjectList {
					if expr.GetF() == nil {
						continue
					}
					inCondition := false
					for _, cond := range single.OnList {
						for _, arg := range cond.GetF().Args {
							col := arg.GetCol()
							inCondition = inCondition || col != nil && int(col.RelPos) == nullChild && int(col.ColPos) == i
						}
					}
					require.True(t, inCondition, "a value is computed below the join")
				}
			} else {
				// No PROJECT hides the inner scan or join from later rules.
				require.NotEqual(t, plan.Node_PROJECT, inner.NodeType)
			}
			if test.want == column {
				require.NotNil(t, value.GetCol())
				return
			}
			require.NotNil(t, value.GetF())
			if test.want == plain {
				require.NotEqual(t, "case", value.GetF().Func.ObjName)
				return
			}
			require.True(t, isGuardedValue(value), "the value is guarded")
			require.False(t, value.Typ.NotNullable)
			matched := value.GetF().Args[0].GetF()
			require.Equal(t, "isnotnull", matched.Func.ObjName)
			require.NotNil(t, matched.Args[0].GetCol(), "the guard reads a column and computes nothing")
			key := single.ProjectList[matched.Args[0].GetCol().ColPos].GetCol()
			require.Equal(t, int32(nullChild), key.RelPos, "the key comes from the NULL-extended child")
		})
	}
}

// A value that could fail is computed above the join, where only matched rows
// reach it: below it, it would also run for inner rows that no outer row selects.
// A PROJECT kept below would also hide the scan from a runtime filter.
func TestSingleJoinComputesValuesAboveTheJoin(t *testing.T) {
	for _, test := range []struct {
		name, value string
		guarded     bool
	}{
		// CASE would turn these CHAR results into VARCHAR: IF with a CHAR NULL guards
		// the whole value, so no argument runs for an unmatched row.
		{"CHAR date arithmetic", "date_add(cast('2024-01-01' as char(10)), interval abs(r.r_regionkey) day)", true},
		{"CHAR date arithmetic, NULL-tolerant", "date_sub(cast('2024-01-01' as char(10)), interval coalesce(r.r_regionkey - 1, 1) day)", true},
		{"CHAR date arithmetic, fallible interval", "date_add(cast('2024-01-01' as char(10)), interval abs(coalesce(r.r_regionkey, -9223372036854775807) - 1) day)", true},
		{"CHAR result of IF", "if(abs(r.r_regionkey) > 0, cast('a' as char(3)), cast('b' as char(3)))", true},
	} {
		for _, op := range []string{"=", "<=>"} {
			t.Run(test.name+" "+op, func(t *testing.T) {
				logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
					"select (select "+test.value+" from tpch.region r where r.r_regionkey "+op+" n.n_regionkey) from tpch.nation n")
				require.NoError(t, err)
				query := logicPlan.GetQuery()
				root := query.Nodes[query.Steps[len(query.Steps)-1]]
				value := root.ProjectList[0]
				require.NotNil(t, value.GetF(), "the value is computed below the join")
				require.Equal(t, test.guarded, isGuardedValue(value), "the whole value is guarded")
				require.Equal(t, int32(types.T_char), value.Typ.Id, "the guard keeps the CHAR type")
			})
		}
	}
}

func isGuardedValue(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	fid, _ := function.DecodeOverloadID(fn.Func.GetObj())
	return (fid == function.CASE || fid == function.IFF) && isMatchGuard(fn)
}

// A right-sided SINGLE join has its children swapped when the last pass runs, so
// the null-extended input is child 0. Without a join condition there is no match
// key, so its projection stays below the join.
func TestSingleJoinWithoutKeyKeepsProjectionOfNullChild(t *testing.T) {
	for _, rightJoin := range []bool{false, true} {
		t.Run(fmt.Sprintf("right=%v", rightJoin), func(t *testing.T) {
			outer := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 11}}}
			inner := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 12}}}
			join := &plan.Node{NodeId: 6, NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE, Children: []int32{2, 5}}
			if rightJoin {
				join.IsRightJoin = true
				join.Children = []int32{5, 2}
			}
			project := func(id, child, tag int32) *plan.Node {
				return &plan.Node{NodeId: id, NodeType: plan.Node_PROJECT, BindingTags: []int32{tag}, Children: []int32{child},
					ProjectList: []*plan.Expr{newSubqueryBoolConst(true)}}
			}
			builder := &QueryBuilder{compCtx: NewMockOptimizer(false, newPlanTestProcess(t)).CurrentContext(), qry: &plan.Query{Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}},
				{NodeId: 1, NodeType: plan.Node_FILTER, Children: []int32{0}},
				project(2, 1, 11),
				{NodeId: 3, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}},
				{NodeId: 4, NodeType: plan.Node_FILTER, Children: []int32{3}},
				project(5, 4, 12),
				join,
				{NodeId: 7, NodeType: plan.Node_PROJECT, BindingTags: []int32{13}, Children: []int32{6}, ProjectList: []*plan.Expr{outer, inner}},
			}}}
			refs := make(map[[2]int32]int)
			builder.countColRefs(7, refs)
			builder.removeSimpleProjections(7, plan.Node_UNKNOWN, false, refs)

			want := []int32{1, 5}
			if rightJoin {
				want = []int32{5, 1}
			}
			require.Equal(t, want, join.Children, "only the projection of the null-extended child stays")
			top := builder.qry.Nodes[7].ProjectList
			require.NotNil(t, top[0].GetLit())
			require.NotNil(t, top[1].GetCol())
		})
	}
}

// The match marker of a lifted correlated projection must be NULL for a missing
// row too. A constant marker is always true.
func TestSingleJoinKeepsMatchMarkerBelow(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select n.n_nationkey, (select if(n.n_nationkey = 1, r.r_regionkey, 0)
			from tpch.region r join tpch.supplier s on r.r_regionkey = s.s_suppkey
			where r.r_regionkey = n.n_regionkey) as v
		from tpch.nation n`)
	require.NoError(t, err)

	cases := 0
	var visit func(expr *plan.Expr)
	visit = func(expr *plan.Expr) {
		fn := expr.GetF()
		if fn == nil {
			return
		}
		if fn.Func.ObjName == "case" {
			cases++
			require.Nil(t, fn.Args[0].GetLit(), "the match marker is a constant")
		}
		for _, arg := range fn.Args {
			visit(arg)
		}
	}
	for _, node := range logicPlan.GetQuery().Nodes {
		for _, expr := range node.ProjectList {
			visit(expr)
		}
	}
	require.NotZero(t, cases)
}

// The guard must not change the type of the value.
func TestSingleJoinGuardKeepsType(t *testing.T) {
	for _, value := range []string{"'x'", "1.5", "cast(abs(r.r_regionkey) as char(20))", "cast('2024-01-02' as date)",
		"concat(r.r_name, 'x')", "coalesce(r.r_name, 'x')", "abs(r.r_regionkey) / 3", "r.r_name like 'A%'"} {
		t.Run(value, func(t *testing.T) {
			var types []plan.Type
			for _, sql := range []string{
				"select " + value + " from tpch.region r join tpch.supplier s on r.r_regionkey = s.s_suppkey",
				"select (select " + value + " from tpch.region r join tpch.supplier s on r.r_regionkey = s.s_suppkey where r.r_regionkey = n.n_regionkey) from tpch.nation n",
			} {
				logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
				require.NoError(t, err)
				query := logicPlan.GetQuery()
				root := query.Nodes[query.Steps[len(query.Steps)-1]]
				types = append(types, root.ProjectList[0].Typ)
				for _, node := range query.Nodes {
					if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_SINGLE {
						require.NotEqual(t, plan.Node_PROJECT, query.Nodes[node.Children[1]].NodeType, "the value is computed below the join")
						require.False(t, root.ProjectList[0].Typ.NotNullable)
					}
				}
			}
			require.True(t, sameValueType(types[0], types[1]), "%v changed to %v", types[0], types[1])
		})
	}
}

// A PROJECT that stays for the match marker computes no join key: the join would
// evaluate a residual condition only for candidate matches.
func TestSingleJoinComputesNoKeyBelow(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select (select coalesce(r.r_name, 'x') from tpch.region r
			where r.r_regionkey div 2 = n.n_regionkey and abs(r.r_regionkey) > n.n_regionkey)
		from tpch.nation n`)
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	root := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.True(t, isGuardedValue(root.ProjectList[0]), "the value is guarded")
	single := query.Nodes[root.Children[0]]
	require.Equal(t, plan.Node_SINGLE, single.JoinType)
	nullChild := 1
	if nodeNullExtendsChild(single, 0) {
		nullChild = 0
	}
	inner := query.Nodes[single.Children[nullChild]]
	require.Equal(t, plan.Node_PROJECT, inner.NodeType)
	for _, expr := range inner.ProjectList {
		require.Nil(t, expr.GetF(), "the PROJECT computes %s", expr.String())
	}
}
