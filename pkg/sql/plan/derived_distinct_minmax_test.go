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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestRemoveDerivedDistinctBelowScalarMinMax(t *testing.T) {
	for _, tc := range []struct {
		name             string
		sql              string
		groupingOnlyAggs int
	}{
		{
			name:             "min and max",
			sql:              "select min(d), max(d) from (select distinct n_regionkey as d from nation) q",
			groupingOnlyAggs: 0,
		},
		{
			name:             "min only",
			sql:              "select min(d) from (select distinct n_regionkey as d from nation) q",
			groupingOnlyAggs: 0,
		},
		{
			name:             "max only",
			sql:              "select max(d) from (select distinct n_regionkey as d from nation) q",
			groupingOnlyAggs: 0,
		},
		{
			name:             "count observes duplicates",
			sql:              "select count(d) from (select distinct n_regionkey as d from nation) q",
			groupingOnlyAggs: 1,
		},
		{
			name:             "sum observes duplicates",
			sql:              "select sum(d) from (select distinct n_regionkey as d from nation) q",
			groupingOnlyAggs: 1,
		},
		{
			name:             "avg observes duplicates",
			sql:              "select avg(d) from (select distinct n_regionkey as d from nation) q",
			groupingOnlyAggs: 1,
		},
		{
			name:             "expression evaluation count is preserved",
			sql:              "select min(d) from (select distinct n_regionkey + 1 as d from nation) q",
			groupingOnlyAggs: 1,
		},
		{
			name:             "volatile expression is preserved",
			sql:              "select min(d) from (select distinct rand() as d from nation) q",
			groupingOnlyAggs: 1,
		},
		{
			name:             "grouped consumer is preserved",
			sql:              "select d, min(d) from (select distinct n_regionkey as d from nation) q group by d",
			groupingOnlyAggs: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)

			groupingOnlyAggs := 0
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.NodeType == plan.Node_AGG && len(node.AggList) == 0 {
					groupingOnlyAggs++
				}
			}
			require.Equal(t, tc.groupingOnlyAggs, groupingOnlyAggs,
				"unexpected grouping-only aggregates:\n%s", logicPlan.GetQuery().String())
		})
	}
}

func TestRemoveDerivedDistinctBelowScalarMinMaxRejectsSharedInput(t *testing.T) {
	builder, nodes := newDerivedDistinctMinMaxSharedPlan()

	require.False(t, builder.rewriteDerivedScalarExtrema(4, 0))
	require.Equal(t, plan.Node_AGG, nodes[1].NodeType,
		"a shared derived relation must remain distinct for its other consumers")
}

func TestRemoveDerivedDistinctBelowScalarMinMaxRejectsCrossStepSharedInput(t *testing.T) {
	builder, nodes := newDerivedDistinctMinMaxSharedPlan()
	builder.qry.Steps = []int32{2, 3}

	require.False(t, builder.rewriteDerivedScalarExtrema(2, 0))
	require.Equal(t, plan.Node_AGG, nodes[1].NodeType,
		"a derived relation shared by another Step must remain distinct")
}

func TestRemoveDerivedDistinctBelowScalarMinMaxUsesCurrentRootForOwnership(t *testing.T) {
	builder, nodes := newDerivedDistinctMinMaxSharedPlan()
	// Step zero is stale: its old root cannot reach the candidate, while the
	// current root and step one both consume it.
	builder.qry.Steps = []int32{0, 3}

	require.False(t, builder.rewriteDerivedScalarExtrema(2, 0))
	require.Equal(t, []int32{0, 3}, builder.qry.Steps,
		"ownership analysis must not publish the current root before the caller does")
	require.Equal(t, plan.Node_AGG, nodes[1].NodeType)
}

func TestCollapseDerivedBigintMax(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		grouped bool
	}{
		{"direct bigint", "select max(m) as result from (select max(l_orderkey) as m from lineitem where l_orderkey%2=0 group by l_partkey) q", false},
		{"inner min", "select max(m) from (select min(l_orderkey) as m from lineitem group by l_partkey) q", true},
		{"outer min", "select min(m) from (select max(l_orderkey) as m from lineitem group by l_partkey) q", true},
		{"different outer argument", "select max(m+1) from (select max(l_orderkey) as m from lineitem group by l_partkey) q", true},
		{"additional derived output", "select max(m) from (select l_partkey, max(l_orderkey) as m from lineitem group by l_partkey) q", true},
		{"additional consumer output", "select max(m), count(m) from (select max(l_orderkey) as m from lineitem group by l_partkey) q", true},
		{"inner distinct", "select max(m) from (select max(distinct l_orderkey) as m from lineitem group by l_partkey) q", true},
		{"outer distinct", "select max(distinct m) from (select max(l_orderkey) as m from lineitem group by l_partkey) q", true},
		{"having", "select max(m) from (select max(l_orderkey) as m from lineitem group by l_partkey having max(l_orderkey)<50) q", true},
		{"having folded away", "select max(m) from (select max(l_orderkey) as m from lineitem group by l_partkey having true) q", true},
		{"floating point", "select max(m) from (select max(cast(l_orderkey as double)) as m from lineitem group by l_partkey) q", true},
		{"computed argument", "select max(m) from (select max(l_orderkey+1) as m from lineitem group by l_partkey) q", true},
		{"computed grouping key", "select max(m) from (select max(l_orderkey) as m from lineitem group by cast(l_comment as bigint)) q", true},
		{"pagination", "select max(m) from (select max(l_orderkey) as m from lineitem group by l_partkey limit 1 offset 1) q", true},
		{"grouping sets", "select max(m) from (select max(l_orderkey) as m from lineitem group by grouping sets ((l_partkey), ())) q", true},
		{"join input", "select max(m) from (select max(l_orderkey) as m from lineitem join nation on l_partkey=n_nationkey group by l_partkey) q", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true, newPlanTestProcess(t))
			p, err := runOneStmt(opt, t, tc.sql)
			require.NoError(t, err)
			grouped := false
			visitGroupedCountPlan(p.GetQuery(), func(node *plan.Node) {
				grouped = grouped || node.NodeType == plan.Node_AGG && len(node.GroupBy) != 0
			})
			require.Equal(t, tc.grouped, grouped)
			if !tc.grouped {
				control, err := runOneStmt(opt, t, "select max(l_orderkey) as result from lineitem where l_orderkey%2=0")
				require.NoError(t, err)
				got, want := GetResultColumnsFromPlan(p), GetResultColumnsFromPlan(control)
				require.Len(t, got, 1)
				require.Equal(t, want[0].Name, got[0].Name)
				require.Equal(t, want[0].Typ, got[0].Typ)
				require.False(t, got[0].Typ.NotNullable)
			}
		})
	}
}

func newDerivedDistinctMinMaxSharedPlan() (*QueryBuilder, []*plan.Node) {
	columnType := plan.Type{Id: int32(types.T_int64), NotNullable: true}
	column := GetColExpr(columnType, 1, 0)
	scalarMin := func() *plan.Expr {
		return &plan.Expr{
			Typ: columnType,
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "min"},
				Args: []*plan.Expr{DeepCopyExpr(column)},
			}},
		}
	}

	nodes := []*plan.Node{
		{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}},
		{
			NodeId:      1,
			NodeType:    plan.Node_AGG,
			Children:    []int32{0},
			GroupBy:     []*plan.Expr{DeepCopyExpr(column)},
			ProjectList: []*plan.Expr{GetColExpr(columnType, -1, 0)},
		},
		{NodeId: 2, NodeType: plan.Node_AGG, Children: []int32{1}, AggList: []*plan.Expr{scalarMin()}},
		{NodeId: 3, NodeType: plan.Node_AGG, Children: []int32{1}, AggList: []*plan.Expr{scalarMin()}},
		{NodeId: 4, NodeType: plan.Node_JOIN, Children: []int32{2, 3}},
	}
	return &QueryBuilder{qry: &Query{Nodes: nodes}}, nodes
}
