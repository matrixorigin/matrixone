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

package compile

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func TestScanRangeAffinityUsesActualSourceAndOwner(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int32)}
	col := func(rel, pos int32) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: pos}}}
	}
	scan := &plan.Node{NodeId: 0, NodeType: plan.Node_TABLE_SCAN,
		TableDef:    &plan.TableDef{Cols: []*plan.ColDef{{Name: "key", Typ: typ}, {Name: "other", Typ: typ}}, Pkey: &plan.PrimaryKeyDef{PkeyColName: "key", Names: []string{"key"}}},
		ProjectList: []*plan.Expr{col(0, 0), col(0, 1)},
		Stats: &plan.Stats{TableCnt: 10000, HashmapStats: &plan.HashMapStats{Shuffle: true, ShuffleType: plan.ShuffleType_Range,
			ShuffleColIdx: typ.Id, ShuffleColMin: 1, ShuffleColMax: 1000, Ranges: []float64{100, 200, 500, 700, 800, 900}}},
	}
	join := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1},
		Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}, ProjectList: []*plan.Expr{col(0, 0), col(0, 1), col(1, 0)}}
	project := &plan.Node{NodeId: 3, NodeType: plan.Node_PROJECT, Children: []int32{2}, ProjectList: []*plan.Expr{col(0, 0), col(0, 1), col(0, 2)}}
	q := &plan.Query{Nodes: []*plan.Node{scan, {}, join, project}}
	workers := engine.Nodes{{Id: "a", Addr: "a:1"}, {Id: "b", Addr: "b:1"}}
	scopes := []*Scope{{DataSource: &Source{node: scan}, NodeInfo: engine.Node{Id: "b", Addr: "b:1", CNCNT: 2, CNIDX: 1}},
		{DataSource: &Source{node: scan}, NodeInfo: engine.Node{Id: "a", Addr: "a:1", CNCNT: 2, CNIDX: 0}}}
	review := func(slot int32) scanRangeAffinity {
		return scanAffinity(q, project, slot, typ.Id, scopes, workers)
	}
	got := review(0)
	require.True(t, got.Known)
	require.Equal(t, []string{"a", "b"}, got.Owners)
	require.Equal(t, []int64{500}, got.SignedCuts)
	require.False(t, review(1).Known, "non-sort key")
	require.False(t, review(2).Known, "build-side key")
	join.Stats.HashmapStats.Shuffle = true
	require.False(t, review(0).Known, "intervening repartition")
	join.Stats.HashmapStats.Shuffle = false
	scopes[0].NodeInfo.CNIDX = 0
	require.False(t, review(0).Known, "same owner set but wrong scan index")
	scopes[0].NodeInfo.CNIDX = 1
	scopes[0].DataSource = nil
	require.False(t, review(0).Known, "missing actual scan input")
}
