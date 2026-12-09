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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestGroupedCountHavingFilter(t *testing.T) {
	for _, tc := range []struct {
		having string
		keep   bool
	}{
		{"count(*) > 0", false},
		{"count(*) >= 1", false},
		{"count(1) > 0", false},
		{"count(1) >= 1", false},
		{"count(*) > 100", true},
		{"count(*) = 0", true},
		{"count(*) <= 0", true},
		{"0 < count(*)", true},
		{"count(n_comment) > 0", true},
		{"count(n_regionkey) > 0", true},
		{"count(distinct 1) > 0", true},
		{"count(*) > 0 and count(*) < 100", true},
	} {
		t.Run(tc.having, func(t *testing.T) {
			opt := NewMockOptimizer(true, newPlanTestProcess(t))
			const query = "select n_regionkey, count(*) from nation group by n_regionkey"
			q, err := runOneStmt(opt, t, query+" having "+tc.having)
			require.NoError(t, err)
			var grouped, havingFilter bool
			visitGroupedCountPlan(q.GetQuery(), func(node *plan.Node) {
				if node.NodeType == plan.Node_AGG && len(node.GroupBy) != 0 {
					grouped = true
					havingFilter = havingFilter || len(node.FilterList) != 0
				}
				if node.NodeType == plan.Node_FILTER {
					havingFilter = true
				}
			})
			require.True(t, grouped)
			require.Equal(t, tc.keep, havingFilter)
			if !tc.keep {
				control, err := runOneStmt(opt, t, query)
				require.NoError(t, err)
				for i, column := range GetResultColumnsFromPlan(q) {
					want := GetResultColumnsFromPlan(control)[i]
					require.Equal(t, want.Name, column.Name)
					require.Equal(t, want.Typ, column.Typ)
				}
			}
		})
	}
}

func TestCollapseBoundedDerivedCount(t *testing.T) {
	const consumer = "coalesce(cast(sum(c) as bigint), cast(0 as bigint))"
	const bounded = "select o_custkey, count(*) as c from orders where o_orderkey between 1 and 8192 group by o_custkey"
	const crossZero = "select o_custkey, count(*) as c from orders where o_orderkey between -8192 and 8192 group by o_custkey"
	const overflowing = "select o_custkey, count(*) as c from orders where o_orderkey between -1 and 9223372036854775807 group by o_custkey"

	for _, tc := range []struct {
		name, consumer, derived string
		grouped                 bool
	}{
		{"bounded", consumer, bounded, false},
		{"interval crossing zero", consumer, crossZero, false},
		{"interval wider than bigint", consumer, overflowing, true},
		{"bare sum", "sum(c)", bounded, true},
		{"unbounded", consumer, "select o_custkey, count(*) as c from orders group by o_custkey", true},
		{"nonunique range", consumer, "select o_custkey, count(*) as c from orders where o_custkey between 1 and 8192 group by o_custkey", true},
		{"observable grouping expression", consumer, "select o_custkey + 1 as d, count(*) as c from orders where o_orderkey between 1 and 8192 group by o_custkey + 1", true},
		{"nonzero fallback", "coalesce(cast(sum(c) as bigint), cast(1 as bigint))", bounded, true},
		{"pagination", consumer, bounded + " limit 2", true},
		{"HAVING", consumer, bounded + " having count(*) > 2", true},
		{"additional consumer", consumer + ", max(c)", bounded, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true, newPlanTestProcess(t))
			q, err := runOneStmt(opt, t, "select "+tc.consumer+" as total from ("+tc.derived+") q")
			require.NoError(t, err)
			var grouped, scalarCount bool
			visitGroupedCountPlan(q.GetQuery(), func(node *plan.Node) {
				if node.NodeType != plan.Node_AGG {
					return
				}
				if len(node.GroupBy) != 0 {
					grouped = true
				} else if len(node.AggList) == 1 {
					fn := node.AggList[0].GetF()
					if fn != nil && fn.Func != nil {
						id, _ := function.DecodeOverloadID(fn.Func.Obj)
						scalarCount = id == function.STARCOUNT
					}
				}
			})
			require.Equal(t, tc.grouped, grouped)
			if !tc.grouped {
				require.True(t, scalarCount)
				control, err := runOneStmt(opt, t, "select count(*) as total from orders where o_orderkey between 1 and 8192")
				require.NoError(t, err)
				got, want := GetResultColumnsFromPlan(q)[0], GetResultColumnsFromPlan(control)[0]
				require.Equal(t, want.Name, got.Name)
				require.Equal(t, want.Typ, got.Typ)
			}
		})
	}
}

func visitGroupedCountPlan(q *plan.Query, visit func(*plan.Node)) {
	seen := make(map[int32]bool)
	var walk func(int32)
	walk = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		node := q.Nodes[id]
		visit(node)
		for _, child := range node.Children {
			walk(child)
		}
	}
	for _, id := range q.Steps {
		walk(id)
	}
}
