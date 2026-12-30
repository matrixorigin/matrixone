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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func globalAggregates(q *plan.Query) []*Node {
	var aggs []*Node
	for _, node := range q.Nodes {
		if node.NodeType == plan.Node_AGG && len(node.GroupBy) == 0 {
			aggs = append(aggs, node)
		}
	}
	return aggs
}

func TestGlobalAggregatePrunesOnlyRejectedBranches(t *testing.T) {
	for _, tc := range []struct {
		predicate string
		pruned    int
	}{
		{"tag = 1", 1},
		{"tag = 3", 2},
		{"tag = 1 OR tag = 2", 0},
		{"tag = NULL", 2},
		{"tag = ?", 0},
		{"tag = 1 and abs(n) > 0", 1},
		{"n + 0 > 0 and tag = 1", 1},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			sql := fmt.Sprintf(`select * from (
				select 1 as tag, sum(n_nationkey) as n from nation
				union all select 2, sum(n_nationkey) from nation join region on n_regionkey = r_regionkey
			) u where n > 0 and (%s)`, tc.predicate)
			stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			q, err := NewPrepareOptimizer(ctx).Optimize(stmt, true)
			require.NoError(t, err)
			aggs := globalAggregates(q)
			require.Len(t, aggs, 2)
			pruned := 0
			for _, node := range aggs {
				if RejectsGlobalAggregate(node, nil) {
					require.True(t, CanSkipAggregateInput(q.Nodes[node.Children[0]], q.Nodes))
					pruned++
				}
			}
			require.Equal(t, tc.pruned, pruned)
		})
	}
}

func TestGlobalAggregateKeepsRefreshableFilter(t *testing.T) {
	filter := MakeFalseExpr()
	filter.GetLit().Src = &plan.Expr{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "enabled"}}}
	agg := &plan.Node{NodeType: plan.Node_AGG, Children: []int32{0}, FilterList: []*plan.Expr{filter}}
	require.False(t, RejectsGlobalAggregate(agg, nil))
	filter.GetLit().Src = nil
	require.True(t, RejectsGlobalAggregate(agg, nil))
}

func TestRejectedAggregatePreservesRequiredEvaluations(t *testing.T) {
	for _, sql := range []string{
		"select count(*) from (select distinct n_nationkey, nextval('s') x from nation) d having false",
		"select count(*) from nation join (select distinct r_regionkey, nextval('s') x from region) r on n_regionkey = r_regionkey having false",
	} {
		t.Run(sql, func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			q, err := NewBaseOptimizer(ctx).Optimize(stmt, false)
			require.NoError(t, err)
			aggs := globalAggregates(q)
			require.NotEmpty(t, aggs)
			var rejected int
			for _, n := range aggs {
				if RejectsGlobalAggregate(n, nil) {
					rejected++
					require.False(t, CanSkipAggregateInput(q.Nodes[n.Children[0]], q.Nodes))
				}
			}
			require.Equal(t, 1, rejected)
		})
	}
}

func TestRejectedAggregateChecksBothInputs(t *testing.T) {
	scan := &plan.Node{NodeType: plan.Node_TABLE_SCAN}
	shared := &plan.Node{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}}
	union := &plan.Node{NodeType: plan.Node_UNION_ALL, Children: []int32{0, 1}}

	for _, inputs := range [][]*plan.Node{{scan, shared}, {shared, scan}} {
		require.False(t, CanSkipAggregateInput(union, inputs))
	}
}

func TestGlobalAggregatePruningUsesCurrentParameters(t *testing.T) {
	q := buildPreparedAggregatePlan(t, `select * from (
		select 1 tag, sum(n_nationkey * 1.0 * n_nationkey) n from nation
		union all select 2, sum(n_nationkey * 1.0 * n_nationkey) from nation join region on n_regionkey = r_regionkey
	) u where tag = ? and n > 0`).GetPlan().GetQuery()
	aggs := globalAggregates(q)
	require.Len(t, aggs, 2)
	proc := testutil.NewProcess(t)
	defer proc.SetPrepareParams(nil)
	for _, tc := range []struct {
		value string
		skip  [2]bool
	}{
		{"1", [2]bool{false, true}},
		{"2", [2]bool{true, false}},
		{"3", [2]bool{true, true}},
		{"", [2]bool{true, true}},      // NULL
		{"bad", [2]bool{false, false}}, // failed cast
		{"1", [2]bool{false, true}},
	} {
		params := testutil.NewStringVector(1, types.T_text.ToType(), proc.Mp(), false, []bool{tc.value == ""}, []string{tc.value})
		proc.SetOwnedPrepareParamsWithIsBin(params, nil)
		for i, agg := range aggs {
			require.False(t, RejectsGlobalAggregate(agg, nil))
			require.Equal(t, tc.skip[i], RejectsGlobalAggregate(agg, proc), "parameter %q, branch %d", tc.value, i)
			require.Nil(t, agg.Limit)
		}
	}
}

func TestGlobalAggregateOrderedFilters(t *testing.T) {
	for _, tc := range []struct {
		predicate     string
		first, second string
		skip          [2]bool
	}{
		{"tag = ? and v = ?", "1", "10", [2]bool{false, true}},
		{"tag = ? and v = ?", "1", "20", [2]bool{true, true}},
		{"tag = ? and v = ?", "3", "invalid", [2]bool{true, true}},
		{"tag = ? and v = ?", "", "invalid", [2]bool{true, true}},
		{"v = ? and tag = ?", "invalid", "3", [2]bool{}},
		{"v = ? and tag = ?", "10", "1", [2]bool{false, true}},
		{"tag = ? and n > ?", "1", "0", [2]bool{false, true}},
		{"n > ? and tag = ?", "0", "1", [2]bool{false, true}},
		{"abs(n) > 0 and tag = ? and v = ?", "3", "invalid", [2]bool{true, true}},
	} {
		t.Run(tc.predicate+"/"+tc.first+"/"+tc.second, func(t *testing.T) {
			q := buildPreparedAggregatePlan(t, `select * from (
				select 1 tag, 10 v, sum(n_nationkey * 1.0 * n_nationkey) n from nation
				union all select 2, 20, sum(n_nationkey * 1.0 * n_nationkey) from nation
			) u where `+tc.predicate).GetPlan().GetQuery()
			proc := testutil.NewProcess(t)
			defer proc.SetPrepareParams(nil)
			params := testutil.NewStringVector(2, types.T_text.ToType(), proc.Mp(), false,
				[]bool{tc.first == "", false}, []string{tc.first, tc.second})
			proc.SetOwnedPrepareParamsWithIsBin(params, nil)
			var got []bool
			for _, n := range globalAggregates(q) {
				got = append(got, RejectsGlobalAggregate(n, proc))
			}
			require.Equal(t, tc.skip[:], got)
		})
	}
}

func TestGlobalAggregateDependentHavingKeepsPreparedPipeline(t *testing.T) {
	q := buildPreparedAggregatePlan(t, "select count(*) from nation having count(*) > ?").GetPlan().GetQuery()
	aggs := globalAggregates(q)
	require.Len(t, aggs, 1)
	guard, deferred := PreparedAggregateGuard(aggs[0], q.Nodes)
	require.Nil(t, guard)
	require.False(t, deferred)
	require.False(t, RejectsGlobalAggregate(aggs[0], nil))
}

func TestGlobalAggregatePreparedFilterPlacement(t *testing.T) {
	for _, tc := range []struct {
		source, filter string
		guardScan      bool
	}{
		{"nation", "tag = ? and n > 0", true},
		{"nation", "n > 0 and tag = ?", true},
		{"nation join region on n_regionkey = r_regionkey", "n > 0 and tag = ?", true},
		{"(select n_nationkey from nation union all select 1) s", "tag = ?", false},
		{"nation", "cast(n as double(2,0)) > 0 and tag = ?", false},
		{"(select sum(n_nationkey) as n_nationkey from nation group by n_regionkey) s", "tag = ?", false},
		// An inlined expression runs inside SUM, after the scan.
		{"(select n_nationkey + 1 as n_nationkey from nation limit 1) s", "tag = ?", true},
		// DISTINCT computes its key before the outer reduction.
		{"(select distinct n_nationkey + n_regionkey as n_nationkey from nation) s", "tag = ?", false},
	} {
		t.Run(tc.source+"/"+tc.filter, func(t *testing.T) {
			q := buildPreparedAggregatePlan(t, "select * from (select 1 tag, sum(n_nationkey) n from "+tc.source+") u where "+tc.filter).GetPlan().GetQuery()
			aggs := globalAggregates(q)
			require.Len(t, aggs, 1)
			agg := aggs[0]
			guard, deferred := PreparedAggregateGuard(agg, q.Nodes)
			require.Equal(t, tc.guardScan, guard != nil)
			require.Equal(t, !tc.guardScan, deferred)
		})
	}
}

func TestGlobalAggregateEarlierCastMustBeTotal(t *testing.T) {
	for _, tc := range []struct {
		predicate string
		skip      bool
	}{
		{"cast(max(n_nationkey) as double) > 0 and false", true},
		{"cast(max(n_nationkey) as double(2,0)) > 0 and false", false},
		{"cast(max(n_nationkey) as double(3,1)) > 0 and false", false},
		{"cast(cast(max(n_nationkey) as double(3,1)) as double) > 0 and false", false},
		{"false and cast(max(n_nationkey) as double(3,1)) > 0", true},
		{"max(n_nationkey) > 0 and false", true},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			stmt, err := mysql.ParseOne(ctx.GetContext(), "select count(*) from nation having "+tc.predicate, 1)
			require.NoError(t, err)
			defer stmt.Free()
			q, err := NewBaseOptimizer(ctx).Optimize(stmt, false)
			require.NoError(t, err)
			aggs := globalAggregates(q)
			require.Len(t, aggs, 1)
			require.Equal(t, tc.skip, RejectsGlobalAggregate(aggs[0], nil))
		})
	}
}

func TestGlobalAggregateGuardDiagnostics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.SetPrepareParams(nil)
	warnings := process.NewWarningProbe()
	proc.SetWarningDiagnosticBatch(warnings)
	for _, tc := range []struct {
		predicate, rejected, selected, invalid string
	}{
		{"cast(? as signed) = 1", "0", "1", "2x"},
		{`str_to_date(?, "%Y-%m-%d") = "2024-01-01"`, "2024-02-01", "2024-01-01", "2024-02-31"},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			q := buildPreparedAggregatePlan(t, "select sum(n_nationkey) from nation having "+tc.predicate).GetPlan().GetQuery()
			aggs := globalAggregates(q)
			require.Len(t, aggs, 1)
			agg := aggs[0]
			require.Len(t, agg.FilterList, 1)
			// Only the speculative evaluator can isolate the diagnostic.
			require.False(t, function.IsRuntimeConstant(agg.FilterList[0]))
			require.True(t, function.CanProbeRuntimeConstant(agg.FilterList[0]))
			for _, v := range []string{tc.rejected, tc.invalid, tc.selected, tc.rejected} {
				params := testutil.NewStringVector(1, types.T_text.ToType(), proc.Mp(), false, []bool{false}, []string{v})
				proc.SetOwnedPrepareParamsWithIsBin(params, nil)
				require.Equal(t, v == tc.rejected, RejectsGlobalAggregate(agg, proc), v)
				require.False(t, warnings.Warned(), v)
			}
		})
	}
}
