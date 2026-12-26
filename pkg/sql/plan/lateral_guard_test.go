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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func collectSubtreeNodesByType(b *QueryBuilder, rootID int32, typ plan.Node_NodeType) []*plan.Node {
	seen := make(map[int32]bool)
	var out []*plan.Node
	var visit func(int32)
	visit = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		n := b.qry.Nodes[id]
		if n.NodeType == typ {
			out = append(out, n)
		}
		for _, child := range n.Children {
			visit(child)
		}
	}
	visit(rootID)
	return out
}

func planHasSinkScan(p *plan.Plan) bool {
	for _, n := range p.GetQuery().GetNodes() {
		if n.NodeType == plan.Node_SINK_SCAN {
			return true
		}
	}
	return false
}

func TestLateralGuardCTE(t *testing.T) {
	t.Run("window_orderby_mutated", func(t *testing.T) {
		const sql = "with w as (select s_suppkey k, s_nationkey v, row_number() over (order by s_nationkey) rn from supplier where s_suppkey < 10) " +
			"select b.k, y.z from w b join (select a.k, x.z from w a join lateral (select a.rn z) x on true) y on b.k = y.k"
		b, id := bindLateralBoundary(t, sql)
		require.Len(t, b.cteRefs, 1)
		ref := b.cteRefs[0]
		require.Len(t, ref.occurrences, 2)
		for _, occ := range ref.occurrences {
			require.Len(t, b.qry.Nodes[occ.rootID].ProjectList, len(occ.types))
		}
		wins0 := collectSubtreeNodesByType(b, ref.occurrences[0].rootID, plan.Node_WINDOW)
		wins1 := collectSubtreeNodesByType(b, ref.occurrences[1].rootID, plan.Node_WINDOW)
		require.Len(t, wins0, 1)
		require.Len(t, wins1, 1)
		require.Len(t, wins0[0].WinSpecList[0].GetW().OrderBy, 1)
		require.Len(t, wins1[0].WinSpecList[0].GetW().OrderBy, 2)
		require.False(t, b.canReuseCTE(ref, id))

		p, err := runOneStmt(NewMockOptimizer(true), t, sql)
		require.NoError(t, err)
		require.False(t, planHasSinkScan(p))
	})

	t.Run("descendant_project_mutated", func(t *testing.T) {
		const sql = "with w as (select s.v, row_number() over (order by s.v) rn from (select s_nationkey v from supplier where s_suppkey < 10) s) " +
			"select b.rn, y.z from w b join (select a.rn, x.z from w a join lateral (select a.rn z) x on true) y on b.rn = y.rn"
		b, id := bindLateralBoundary(t, sql)
		require.Len(t, b.cteRefs, 1)
		ref := b.cteRefs[0]
		require.Len(t, ref.occurrences, 2)
		for _, occ := range ref.occurrences {
			require.Len(t, b.qry.Nodes[occ.rootID].ProjectList, len(occ.types))
		}
		projs0 := collectSubtreeNodesByType(b, ref.occurrences[0].rootID, plan.Node_PROJECT)
		projs1 := collectSubtreeNodesByType(b, ref.occurrences[1].rootID, plan.Node_PROJECT)
		require.GreaterOrEqual(t, len(projs0), 2)
		require.GreaterOrEqual(t, len(projs1), 2)
		require.Len(t, projs0[len(projs0)-1].ProjectList, 1)
		require.Len(t, projs1[len(projs1)-1].ProjectList, 2)
		require.False(t, b.canReuseCTE(ref, id))

		p, err := runOneStmt(NewMockOptimizer(true), t, sql)
		require.NoError(t, err)
		require.False(t, planHasSinkScan(p))
	})

	t.Run("descendant_project_only", func(t *testing.T) {
		const sql = "with w as (select s.v from (select s_nationkey v from supplier where s_suppkey < 10) s) " +
			"select a.v, b.v from w a join w b on a.v = b.v"
		b, id := bindLateralBoundary(t, sql)
		require.Len(t, b.cteRefs, 1)
		ref := b.cteRefs[0]
		require.Len(t, ref.occurrences, 2)
		require.True(t, b.canReuseCTE(ref, id))

		projs := collectSubtreeNodesByType(b, ref.occurrences[1].rootID, plan.Node_PROJECT)
		require.GreaterOrEqual(t, len(projs), 2)
		desc := projs[len(projs)-1]
		require.NotEqual(t, ref.occurrences[1].rootID, desc.NodeId)
		require.Len(t, desc.ProjectList, 1)

		d := &derivedDomain{QueryBuilder: b, ctx: ref.occurrences[1].ctx}
		keys := d.replayKeys(desc.NodeId)
		require.Len(t, keys, 1)
		require.Len(t, desc.ProjectList, 2)
		require.Len(t, b.qry.Nodes[ref.occurrences[1].rootID].ProjectList, len(ref.occurrences[1].types))
		require.False(t, b.canReuseCTE(ref, id))
	})
}

func TestLateralGuardAggregates(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"var_pop_decimal", "select a.s, x.z from (select var_pop(l_extendedprice) s from lineitem) a join lateral (select a.s z) x on true"},
		{"stddev_pop_decimal", "select a.s, x.z from (select stddev_pop(l_extendedprice) s from lineitem) a join lateral (select a.s z) x on true"},
		{"var_samp_decimal", "select a.s, x.z from (select var_samp(l_extendedprice) s from lineitem) a join lateral (select a.s z) x on true"},
		{"stddev_samp_decimal", "select a.s, x.z from (select stddev_samp(l_extendedprice) s from lineitem) a join lateral (select a.s z) x on true"},
		{"approx_percentile_decimal", "select a.s, x.z from (select approx_percentile(l_extendedprice, 0.5) s from lineitem) a join lateral (select a.s z) x on true"},
		{"avg_tw_cache_double", "select a.s, x.z from (select avg_tw_cache(cast(n_regionkey as double)) s from nation) a join lateral (select a.s z) x on true"},
		{"index_prefix_frequencies", "select a.s, x.z from (select _index_prefix_frequencies(n_name) s from nation) a join lateral (select a.s z) x on true"},
		{"min_float", "select a.s, x.z from (select min(cast(n_regionkey as double)) s from nation) a join lateral (select a.s z) x on true"},
		{"median_float", "select a.s, x.z from (select median(n_regionkey) s from nation) a join lateral (select a.s z) x on true"},
		{"union_float", "select a.v, x.z from (select cast(n_regionkey as double) v from nation union select cast(r_regionkey as double) v from region) a join lateral (select a.v z) x on true"},
		{"groupby_float", "select a.k, x.z from (select cast(n_regionkey as double) k, count(*) c from nation group by cast(n_regionkey as double)) a join lateral (select a.k z) x on true"},
		{"bitmap_construct_agg", "select a.s, x.z from (select bitmap_construct_agg(cast(n_regionkey as bigint unsigned)) s from nation) a join lateral (select a.s z) x on true"},
		{"bitmap_or_agg", "select a.s, x.z from (select bitmap_or_agg(cast(n_name as varbinary)) s from nation) a join lateral (select a.s z) x on true"},
	} {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s: %v", tc.sql, err)
		})
	}

	for _, tc := range []struct{ name, sql string }{
		{"count", "select a.s, x.z from (select count(*) s from nation) a join lateral (select a.s z) x on true"},
		{"sum_decimal", "select a.s, x.z from (select sum(l_extendedprice) s from lineitem) a join lateral (select a.s z) x on true"},
		{"avg_decimal", "select a.s, x.z from (select avg(l_extendedprice) s from lineitem) a join lateral (select a.s z) x on true"},
		{"min_max_decimal", "select a.lo, a.hi, x.z from (select min(l_extendedprice) lo, max(l_extendedprice) hi from lineitem) a join lateral (select a.lo + a.hi z) x on true"},
		{"median_decimal", "select a.s, x.z from (select median(l_extendedprice) s from lineitem) a join lateral (select a.s z) x on true"},
		{"bit_aggs", "select a.b1, a.b2, a.b3, x.z from (select bit_and(n_regionkey) b1, bit_or(n_regionkey) b2, bit_xor(n_regionkey) b3 from nation) a join lateral (select a.b1 + a.b2 + a.b3 z) x on true"},
		{"single_row_bitmap_construct_agg", "select a.k, a.s, x.z from (select n_nationkey k, bitmap_construct_agg(cast(n_regionkey as bigint unsigned)) s from nation group by n_nationkey) a join lateral (select a.s z) x on true"},
		{"single_row_bitmap_or_agg", "select a.k, a.s, x.z from (select n_nationkey k, bitmap_or_agg(cast(n_name as varbinary)) s from nation group by n_nationkey) a join lateral (select a.s z) x on true"},
		{"hll_add_agg", "select a.s, x.z from (select hll_add_agg(n_regionkey) s from nation) a join lateral (select a.s z) x on true"},
		{"hll_merge_agg", "select a.s, x.z from (select hll_merge_agg(cast(n_name as varbinary)) s from nation) a join lateral (select a.s z) x on true"},
		{"approx_count", "select a.s, a.d, x.z from (select approx_count(n_regionkey) s, approx_count_distinct(n_regionkey) d from nation) a join lateral (select a.s + a.d z) x on true"},
		{"union_int", "select a.v, x.z from (select n_regionkey v from nation union select r_regionkey v from region) a join lateral (select a.v z) x on true"},
		{"single_row_var_pop", "select a.k, a.s, x.z from (select n_nationkey k, var_pop(cast(n_regionkey as decimal(12,0))) s from nation group by n_nationkey) a join lateral (select a.s z) x on true"},
	} {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.NoError(t, err, tc.sql)
		})
	}
}

func collectLikeCalls(p *plan.Plan) []*plan.Function {
	nodes := p.GetQuery().GetNodes()
	seen := make(map[int32]bool)
	var out []*plan.Function
	var visit func(int32)
	visit = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		n := nodes[id]
		visitDerivedExprs(n, func(e *Expr) {
			if f := e.GetF(); f != nil {
				name := f.GetFunc().GetObjName()
				if name == "like" || name == "_unicode_ci_like" {
					out = append(out, f)
				}
			}
		})
		for _, child := range n.Children {
			visit(child)
		}
	}
	for _, step := range p.GetQuery().GetSteps() {
		visit(step)
	}
	return out
}

func TestLateralGuardLike0900Collation(t *testing.T) {
	newMock := func() *MockOptimizer {
		mock := NewMockOptimizer(true)
		mock.ctxt.tables["nation"].Createsql = "create table nation (n_nationkey int primary key, n_name varchar(25) collate utf8mb4_0900_ai_ci, n_regionkey int, n_comment varchar(152) collate utf8mb4_0900_as_cs)"
		mock.ctxt.tables["region"].Createsql = "create table region (r_regionkey int primary key, r_name varchar(25), r_comment varchar(152)) default collate = utf8mb4_0900_ai_ci"
		return mock
	}
	type wantLike struct {
		fnName string
		cs     bool
	}
	for _, tc := range []struct {
		name string
		sql  string
		want []wantLike
	}{
		{
			name: "direct_column",
			sql:  "select n_name like 'a', n_comment like 'a' from nation",
			want: []wantLike{{"_unicode_ci_like", false}, {"_unicode_ci_like", true}},
		},
		{
			name: "lateral_column",
			sql:  "select x.m1, x.m2 from nation q join lateral (select q.n_name like 'a' m1, q.n_comment like 'a' m2) x on true",
			want: []wantLike{{"_unicode_ci_like", false}, {"_unicode_ci_like", true}},
		},
		{
			name: "lateral_not_like_and_escape",
			sql:  "select x.m1, x.m2 from nation q join lateral (select q.n_name not like 'a' m1, q.n_comment like 'a!' escape '!' m2) x on true",
			want: []wantLike{{"_unicode_ci_like", false}, {"_unicode_ci_like", true}},
		},
		{
			name: "lateral_table_default",
			sql:  "select x.m1 from region q join lateral (select q.r_name like 'a' m1) x on true",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "lateral_comma_prefix",
			sql:  "select x.m1 from region r, nation q join lateral (select q.n_name like 'a' m1) x on true",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "lateral_nested_subquery",
			sql:  "select x.m1 from nation q join lateral (select (select q.n_name like 'a') m1) x on true",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "lateral_explicit_pattern_override",
			sql:  "select x.m1 from nation q join lateral (select q.n_name like ('a' collate utf8mb4_0900_as_cs) m1) x on true",
			want: []wantLike{{"_unicode_ci_like", true}},
		},
		{
			name: "lateral_computed_subject_ordinary",
			sql:  "select x.m1 from nation q join lateral (select concat(q.n_name, '') like 'a' m1) x on true",
			want: []wantLike{{"like", false}},
		},
		{
			name: "having_agg_not_in_binding",
			sql:  "select max(n_name) s from nation having s like 'a'",
			want: []wantLike{{"like", false}},
		},
		{
			name: "lateral_chained_alias",
			sql:  "select x.direct_hit, x.via_alias from nation q join lateral (select q.n_name as z) a on true join lateral (select q.n_name like 'a' as direct_hit, a.z like 'a' as via_alias) x on true",
			want: []wantLike{{"_unicode_ci_like", false}, {"_unicode_ci_like", false}},
		},
		{
			name: "derived_table_prefix",
			sql:  "select x.hit from (select n_name as z from nation) a join lateral (select a.z like 'a' as hit) x on true",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "outer_groupby_key",
			sql:  "select q.n_name, (select d.hit from lateral (select q.n_name like 'a' as hit) d) from nation q group by q.n_name",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "derived_groupby_key",
			sql:  "select x.hit from (select n_name as z from nation group by n_name) a join lateral (select a.z like 'a' as hit) x on true",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "swapped_reordered_columns",
			sql:  "select x.m1, x.m2 from (select n_comment as z, n_name as y from nation) a join lateral (select a.z like 'a' as m1, a.y like 'a' as m2) x on true",
			want: []wantLike{{"_unicode_ci_like", true}, {"_unicode_ci_like", false}},
		},
		{
			name: "multi_level_renamed_derived",
			sql:  "select x.hit from (select b.w as k from (select n_name as w from nation) b) a join lateral (select a.k like 'a' as hit) x on true",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "derived_distinct_order_limit",
			sql:  "select a.z like 'a' as hit from (select distinct n_name as z from nation order by n_name limit 1) a",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "derived_table_default_0900",
			sql:  "select x.hit from (select r_name as z from region) a join lateral (select a.z like 'a' as hit) x on true",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "derived_not_like",
			sql:  "select x.hit from (select n_name as z from nation) a join lateral (select a.z not like 'a' as hit) x on true",
			want: []wantLike{{"_unicode_ci_like", false}},
		},
		{
			name: "derived_explicit_collate_override_0900",
			sql:  "select x.hit from (select (n_name collate utf8mb4_0900_as_cs) as z from nation) a join lateral (select a.z like 'a' as hit) x on true",
			want: []wantLike{{"_unicode_ci_like", true}},
		},
		{
			name: "chained_lateral_explicit_collate_0900",
			sql:  "select x.hit from nation q join lateral (select (q.n_name collate utf8mb4_0900_as_cs) as z) a on true join lateral (select a.z as y) b on true join lateral (select b.y like 'a' as hit) x on true",
			want: []wantLike{{"_unicode_ci_like", true}},
		},
		{
			name: "derived_explicit_collate_bin_suppresses_0900",
			sql:  "select x.hit from (select (n_name collate utf8mb4_bin) as z from nation) a join lateral (select a.z like 'a' as hit) x on true",
			want: []wantLike{{"like", false}},
		},
		{
			name: "derived_concat_negative",
			sql:  "select x.hit from (select concat(n_name, '') as z from nation) a join lateral (select a.z like 'a' as hit) x on true",
			want: []wantLike{{"like", false}},
		},
		{
			name: "derived_aggregate_negative",
			sql:  "select x.hit from (select max(n_name) as z from nation) a join lateral (select a.z like 'a' as hit) x on true",
			want: []wantLike{{"like", false}},
		},
		{
			name: "derived_union_negative",
			sql:  "select x.hit from (select n_name as z from nation union select r_name as z from region) a join lateral (select a.z like 'a' as hit) x on true",
			want: []wantLike{{"like", false}},
		},
		{
			name: "derived_explicit_outer_override",
			sql:  "select x.hit from (select n_name as z from nation) a join lateral (select a.z like ('a' collate utf8mb4_0900_as_cs) as hit) x on true",
			want: []wantLike{{"_unicode_ci_like", true}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newMock(), t, tc.sql)
			require.NoError(t, err, tc.sql)
			calls := collectLikeCalls(p)
			require.Len(t, calls, len(tc.want), tc.sql)
			for i, w := range tc.want {
				require.Equal(t, w.fnName, calls[i].GetFunc().GetObjName())
				if w.fnName == "_unicode_ci_like" {
					require.Len(t, calls[i].Args, 4)
					require.Equal(t, w.cs, calls[i].Args[3].GetLit().GetBval())
				}
			}
		})
	}
	t.Run("lateral_explicit_conflict", func(t *testing.T) {
		_, err := runOneStmt(newMock(), t, "select x.m1 from nation q join lateral (select (q.n_name collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs) m1) x on true")
		require.ErrorContains(t, err, "Illegal mix of collations")
	})
	t.Run("derived_explicit_outer_conflict", func(t *testing.T) {
		_, err := runOneStmt(newMock(), t, "select x.hit from (select n_name as z from nation) a join lateral (select (a.z collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs) as hit) x on true")
		require.ErrorContains(t, err, "Illegal mix of collations")
	})
}
