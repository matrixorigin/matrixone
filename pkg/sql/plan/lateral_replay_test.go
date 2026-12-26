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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestLateralReplayGuards(t *testing.T) {
	const from = "select * from nation n "
	const corr = "select r_name from region where r_regionkey=n.n_regionkey "
	for _, tc := range []struct{ name, sql string }{
		{"right", from + "right join (region r join lateral (select n.n_regionkey+r.r_regionkey j) x on true) on true"},
		{"full", from + "full join (region r join lateral (select n.n_regionkey j) x on true) on true"},
		{"limit", from + ", lateral (" + corr + "limit nextval('1')) x"},
		{"offset", from + ", lateral (" + corr + "limit 1 offset nextval('1')) x"},
		{"rand", from + ", lateral (" + corr + "limit cast(floor(rand()*3) as unsigned)) x"},
		{"set_boundary", from + ", lateral ((select n.n_name) union all (" + corr + "limit nextval('1'))) x"},
		{"row_warning", from + ", lateral (select str_to_date(n.n_name,'%Y-%m-%d')) x"},
		{"values", from + "join lateral (values row(n.n_regionkey),row(n.n_regionkey+1)) x(v) on true"},
		{"rand_values", "select * from (values row(rand()),row(rand())) t(a) join lateral (select t.a as v) x on true"},
		{"empty_bitmap", from + "join lateral (select bitmap_construct_agg(cast(r_regionkey as unsigned)) b from region where r_regionkey=n.n_regionkey) x on true"},
		{"ordered_aggregate", "select * from (select group_concat(n_name) v from nation) a join lateral (select a.v v) x on true"},
		{"volatile_projection", from + ", lateral (select n.n_regionkey,nextval('1')) x"},
		{"opaque_branch", "select case when rand()>0.5 then (select d.v from (select r_name v from region where r_regionkey=n.n_regionkey limit 2) d) else null end from nation n"},
		{"volatile_window", from + ", lateral (select row_number() over(order by rand()) r from region where r_regionkey=n.n_regionkey) x"},
		{"volatile_filter", from + ", lateral (" + corr + "and rand()>0) x"},
		{"volatile_sort", from + ", lateral (" + corr + "order by rand() limit 1) x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			switch tc.name {
			case "rand":
				// The ordinary binder already rejects this nested FLOAT.
				// Also test the bound expression directly below.
				require.ErrorContains(t, err, "only uint64 support in LIMIT clause")
			case "right", "full":
				require.ErrorContains(t, err, "dependent LATERAL")
			default:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s: %v", tc.sql, err)
			}
		})
	}
}

func TestLateralReplayPlans(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"parens", "select * from nation n join (lateral (select n.n_regionkey k) x) on true"},
		{"comma", "select * from nation n, (lateral (select n.n_regionkey k) x)"},
		{"left", "select * from nation n left join (lateral (select n.n_regionkey k) x) on true"},
		{"independent", "select x.k from nation n right join lateral (select 7 k) x on false"},
		{"outer_agg", "select n.n_nationkey,(select count(*) from (select r_name from region where r_regionkey=n.n_regionkey limit 1) d) from nation n group by n.n_nationkey"},
		{"transparent", "select o.n_name from nation o where exists (select 1 from (select r_regionkey k from region where r_name=o.n_name) a join lateral (select a.k + 1 v) x on x.v>0)"},
		{"on_lookup", "select * from nation n join lateral (select n.n_regionkey k) x on exists(select 1 from (select r_regionkey from region where r_regionkey=x.k limit 1) d)"},
		{"set_page", "select n.n_name,x.v from nation n join lateral ((select n.n_name v) union all (select r_name from region where r_regionkey=n.n_regionkey limit 1)) x on true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.NoError(t, err)
			assertReachablePlanHasNoCorrelatedExpr(t, p.GetQuery())
		})
	}
}

func TestLateralReplayClone(t *testing.T) {
	t.Run("dedup", func(t *testing.T) {
		require.False(t, repeatableDerivedNode(&plan.Node{DedupJoinCtx: &plan.DedupJoinCtx{}}))
	})
	t.Run("unsupported_empty_result", func(t *testing.T) {
		_, err := makeAggregateEmptyResultExpr(aggexec.EmptyResultUnsupported, plan.Type{Id: int32(types.T_varbinary)})
		require.Error(t, err)
	})
	for _, tc := range []struct {
		name  string
		input func(*Expr) *plan.Node
	}{
		{"volatile_rowset", func(e *Expr) *plan.Node {
			return &plan.Node{NodeType: plan.Node_VALUE_SCAN, RowsetData: &plan.RowsetData{Cols: []*plan.ColData{{Data: []*plan.RowsetExpr{{Expr: e}}}}}}
		}},
		{"volatile_limit", func(e *Expr) *plan.Node { return &plan.Node{Limit: e} }},
		{"volatile_offset", func(e *Expr) *plan.Node { return &plan.Node{Offset: e} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			draw, err := BindFuncExprImplByPlanExpr(t.Context(), "rand", nil)
			require.NoError(t, err)
			require.False(t, repeatableDerivedNode(tc.input(draw)))
		})
	}
	t.Run("rowset_limit_offset", func(t *testing.T) {
		val := makePlan2Int64ConstExprWithType
		n := &plan.Node{Limit: val(1), Offset: val(2), RowsetData: &plan.RowsetData{Cols: []*plan.ColData{{Data: []*plan.RowsetExpr{{Expr: val(3)}, {Expr: val(4)}}}}}}
		var seen []int64
		visitDerivedExprs(n, func(e *Expr) { seen = append(seen, e.GetLit().GetI64Val()) })
		require.ElementsMatch(t, []int64{1, 2, 3, 4}, seen)
	})
	t.Run("shared_window_tag", func(t *testing.T) {
		b := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
		ctx := NewBindContext(b, nil)
		tag := b.genNewBindTag()
		id := b.appendNode(&plan.Node{NodeType: plan.Node_VALUE_SCAN}, ctx)
		for i := int32(0); i < 2; i++ {
			id = b.appendNode(&plan.Node{NodeType: plan.Node_WINDOW, Children: []int32{id}, WindowIdx: i, BindingTags: []int32{tag}}, ctx)
		}
		tags := map[int32]int32{}
		copied := b.qry.Nodes[b.copyCorrelatedSetInput(id, ctx, tags)]
		require.Equal(t, int32(1), copied.WindowIdx)
		require.NotEqual(t, tag, copied.BindingTags[0])
		require.Equal(t, copied.BindingTags, b.qry.Nodes[copied.Children[0]].BindingTags)
	})
	t.Run("single_distinct_key", func(t *testing.T) {
		b := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
		ctx := NewBindContext(b, nil)
		tag := b.genNewBindTag()
		l := b.appendNode(&plan.Node{NodeType: plan.Node_VALUE_SCAN, BindingTags: []int32{tag}}, ctx)
		r := b.appendNode(&plan.Node{NodeType: plan.Node_VALUE_SCAN}, ctx)
		key := GetColExpr(plan.Type{Id: int32(types.T_int64)}, tag, 0)
		id := b.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE, Children: []int32{l, r}, SingleJoinDistinctKey: key}, ctx)
		tags := map[int32]int32{}
		copied := b.qry.Nodes[b.copyCorrelatedSetInput(id, ctx, tags)]
		require.Equal(t, tags[tag], copied.SingleJoinDistinctKey.GetCol().RelPos)
		require.Equal(t, tag, key.GetCol().RelPos)
	})
	for _, group := range []bool{false, true} {
		name := "implicit_group"
		if group {
			name = "aggregate_tag"
		}
		t.Run(name, func(t *testing.T) {
			b := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
			ctx := NewBindContext(b, nil)
			id := b.appendNode(&plan.Node{NodeType: plan.Node_VALUE_SCAN}, ctx)
			g, a := b.genNewBindTag(), b.genNewBindTag()
			n := &plan.Node{NodeType: plan.Node_AGG, Children: []int32{id}, BindingTags: []int32{g, a}}
			if group {
				n.GroupBy = []*Expr{makePlan2Int64ConstExprWithType(1)}
			}
			id = b.appendNode(n, ctx)
			col := &Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: a}}}
			copied, tags := b.copyCorrelatedDomainInput(id, ctx, nil, []*Expr{col})
			require.Equal(t, plan.Node_AGG, b.qry.Nodes[copied].NodeType)
			require.Contains(t, tags, a)
		})
	}
}

// Parallel scans can arrive in opposite orders. Check the tie breaker in
// every replayed window instead of depending on a particular scan schedule.
func TestLateralReplayOrder(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"page", "select p.k,x.v,y.z from page_src p join lateral (select v from page_src c where c.v=p.k limit 1) x on true join lateral (select p.k+x.v z) y on true"},
		{"window", "select w.k,w.rn,x.z from (select k,row_number() over() rn from page_src) w join lateral (select w.k+w.rn z) x on true"},
		{"ties", "select w.k,w.rn,x.z from (select k,row_number() over(order by v) rn from page_src) w join lateral (select w.k+w.rn z) x on true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			typ := plan.Type{Id: int32(types.T_int64), NotNullable: true}
			ctx.tables["page_src"] = &plan.TableDef{Name: "page_src", TblId: 9876, Cols: []*plan.ColDef{{Name: "k", Typ: typ}, {Name: "v", Typ: typ}}, Pkey: &plan.PrimaryKeyDef{PkeyColName: "k", Names: []string{"k"}}, Name2ColIndex: map[string]int32{"k": 0, "v": 1}}
			ctx.objects["page_src"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: "page_src", Obj: 9876}
			q := buildSetPageQuery(t, ctx, tc.sql, false)
			count := 0
			var check func(int32)
			check = func(id int32) {
				n := q.Nodes[id]
				for _, w := range n.WinSpecList {
					count++
					minKeys := 1
					if tc.name == "ties" {
						minKeys = 2
					}
					require.GreaterOrEqual(t, len(w.GetW().OrderBy), minKeys)
				}
				for _, child := range n.Children {
					check(child)
				}
			}
			check(q.Steps[len(q.Steps)-1])
			require.Positive(t, count)
		})
	}
}

// An ON subquery that reads both sides copies this join before final
// column remapping. Both copies must already match the lateral tuple.
func TestLateralReplayOnInput(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	stmt, err := mysql.ParseOne(t.Context(), `select n.n_name from nation n
 join lateral (select n.n_regionkey k) x on exists
 (select 1 from (select r_name from region where r_regionkey=x.k+n.n_nationkey limit 1) d)`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
	require.NoError(t, err)
	copies := 0
	for _, n := range builder.qry.Nodes {
		if n.NodeType != plan.Node_JOIN || n.JoinType != plan.Node_INNER {
			continue
		}
		left := builder.qry.Nodes[n.Children[0]]
		if left.NodeType == plan.Node_TABLE_SCAN && left.TableDef.Name == "nation" {
			copies++
			require.NotEmpty(t, n.OnList, "domain copy must see the parameter lookup")
		}
	}
	require.GreaterOrEqual(t, copies, 2)
}

// The transparent derived table is correlated with o. Binding x to a.k
// consumes the local dependency only. The containing query still owns o.
func TestLateralReplayTransparentOwner(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	stmt, err := mysql.ParseOne(t.Context(), `select o.n_name from nation o where exists
 (select 1 from (select r_regionkey k from region where r_name=o.n_name) a
 join lateral (select a.k + 1 v) x on x.v>0)`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
	require.NoError(t, err)
	for _, ctx := range builder.ctxByNode {
		if ctx != nil && ctx.bindingByTable["a"] != nil && ctx.bindingByTable["x"] != nil && ctx.derivedDomain && ctx.isCorrelated {
			return
		}
	}
	t.Fatal("missing correlated owner of the lateral join")
}
