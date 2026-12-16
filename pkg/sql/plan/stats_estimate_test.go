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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// An extrapolated NDV must not exceed the values an integer column's zone-map
// span can hold (TPC-H l_suppkey: 5.3M guessed, 1..500000 possible).
func TestAdjustNDVBoundsIntegerColumnsBySpan(t *testing.T) {
	tableDef := &TableDef{Cols: []*plan.ColDef{
		{Name: "k"}, {Name: "s"}, {Name: "nk"}, {Name: "f"}, {Name: "__mo_rowid"},
	}}
	info := NewTableStatsInfo(4)
	info.AccurateObjectNumber = 1
	info.TableRowCount = 10_000_000
	info.ColumnNDVs = []float64{5_000_000, 5_000_000, 5_000_000, 5_000_000}
	info.DataTypes = []types.Type{types.T_int32.ToType(), types.T_varchar.ToType(), types.T_int64.ToType(), types.T_float64.ToType()}
	s := NewStatsInfo()
	s.TableCnt = 10_000_000
	for _, col := range []string{"k", "s", "f"} {
		s.MinValMap[col], s.MaxValMap[col] = 1, 500_000
	}
	s.MinValMap["nk"], s.MaxValMap["nk"] = -5, 4
	s.NullCntMap["nk"] = 3

	AdjustNDV(info, tableDef, s)
	require.Equal(t, float64(500_000), s.NdvMap["k"])
	require.Equal(t, float64(11), s.NdvMap["nk"], "ten values and NULL")
	require.Equal(t, float64(5_000_000), s.NdvMap["s"], "no integer span for strings")
	require.Equal(t, float64(5_000_000), s.NdvMap["f"], "no integer span for floats")
}

// `x = (select max(...))` joins with a scalar aggregate: a filter on the
// other input, not a key join every row of the other input survives.
func TestSingleRowEquiJoinRows(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(false, nil), false, false)
	col := func(rel int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel}}}
	}
	cond := func(fid int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0)}, Args: []*plan.Expr{col(1), col(2)},
		}}}
	}
	// Nodes: 0 scan (many rows), 1 scalar aggregate, 2 project over it,
	// 3 grouped aggregate, 4 scan estimated at one row.
	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN},
		{NodeType: plan.Node_AGG},
		{NodeType: plan.Node_PROJECT, Children: []int32{1}},
		{NodeType: plan.Node_AGG, GroupBy: []*plan.Expr{col(1)}},
		{NodeType: plan.Node_TABLE_SCAN},
	}
	many, one := &plan.Stats{Outcnt: 500_000}, &plan.Stats{Outcnt: 1}
	eq := []*plan.Expr{cond(function.EQUAL)}

	for _, tc := range []struct {
		name        string
		on          []*plan.Expr
		children    []int32
		left, right *plan.Stats
		want        float64
		ok          bool
	}{
		{"scalar-build", eq, []int32{0, 1}, many, one, 5_000, true},
		{"scalar-probe", eq, []int32{1, 0}, one, many, 5_000, true},
		{"scalar-under-project", eq, []int32{0, 2}, many, one, 5_000, true},
		{"two-keys", []*plan.Expr{cond(function.EQUAL), cond(function.EQUAL)}, []int32{0, 1}, many, one, 50, true},
		{"empty-scalar", eq, []int32{0, 1}, many, &plan.Stats{}, 0, true},
		{"grouped-aggregate", eq, []int32{0, 3}, many, one, 0, false},
		{"tiny-table", eq, []int32{0, 4}, many, one, 0, false},
		{"non-equality", []*plan.Expr{cond(function.GREAT_THAN)}, []int32{0, 1}, many, one, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &plan.Node{OnList: tc.on, Children: tc.children}
			got, ok := singleRowEquiJoinRows(node, builder, tc.left, tc.right)
			require.Equal(t, tc.ok, ok)
			if ok {
				require.InDelta(t, tc.want, got, 1e-9)
			}
		})
	}
}

// Each partial Group sees its worker's share of the input: 200M rows into 2M
// groups is a 100x reduction overall but only 12.5x per worker on 8 workers,
// which leaves 8 x 2M partial groups for one MergeGroup. The worker count is
// given explicitly: the planner caps it by the host's CPUs.
func TestGroupShuffleUsesPerWorkerReduction(t *testing.T) {
	const groups, reduction = 2_000_000, 2_000_000.0 / 200_000_000
	require.True(t, groupShuffleByCardinality(groups, reduction, 8), "eight workers")
	require.False(t, groupShuffleByCardinality(groups, reduction, 1), "one worker")
	require.False(t, groupShuffleByCardinality(groups, reduction, 0), "no worker count")
	require.True(t, groupShuffleByCardinality(groups, 0.5, 8), "a reduction past 1 per worker counts as 1")
	require.Equal(t, groupShuffleByCardinality(groups, 0.5, 8), groupShuffleByCardinality(groups, 1, 1))

	// The planner applies it with the workers MaxDop allows: one worker
	// whatever the host's CPUs.
	child := &plan.Node{NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{Outcnt: 200_000_000, Selectivity: 1, BlockNum: 25_000}}
	key := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Ndv: groups, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1}}}
	node := &plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{0}, GroupBy: []*plan.Expr{key},
		Stats: &plan.Stats{Outcnt: groups, Selectivity: 1, HashmapStats: &plan.HashMapStats{HashmapSize: groups}},
	}
	builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{child, node}, MaxDop: 1}}
	require.Equal(t, int32(1), groupShuffleWorkers(child, builder))
	determineShuffleForGroupBy(node, builder, false)
	require.False(t, node.Stats.HashmapStats.Shuffle)
}
