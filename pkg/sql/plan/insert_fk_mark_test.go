// Copyright 2021 Matrix Origin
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
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestNullableInsertFKMarkPlan(t *testing.T) {
	const source = "select id, if(id % 65537 = 0, null, id) from replace_fk_p "
	for _, tc := range []struct {
		name, input               string
		missing, optimistic, hash bool
	}{
		{"range", source + "where id <= 8192", false, false, true},
		{"optimistic", source + "where id <= 8192", false, true, true},
		{"point", source + "where id = 1", false, false, false},
		{"short range", source + "where id <= 32", false, false, false},
		{"limited", source + "limit 1", false, false, false},
		{"unknown", source, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true)
			mode := txnpb.TxnMode_Pessimistic
			if tc.optimistic {
				mode = txnpb.TxnMode_Optimistic
			}
			setMockTxnMode(mock, mode)
			cleanupMockProcess(t, mock.ctxt.GetProcess())
			cache := NewStatsCache()
			if !tc.missing {
				stats := NewStatsInfo()
				stats.TableName = "replace_fk_p"
				stats.TableCnt = 16384
				stats.BlockNumber = 2
				stats.DataTypeMap["id"] = uint64(types.T_int32)
				stats.MinValMap["id"] = 1
				stats.MaxValMap["id"] = stats.TableCnt
				stats.NdvMap["id"] = stats.TableCnt
				parent := mock.ctxt.tables[stats.TableName]
				mock.ctxt.objects[stats.TableName].Obj = int64(parent.TblId)
				cache.Set(parent.TblId, stats)
			}
			ctx := &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{
				MockCompilerContext: &mock.ctxt, statsCache: cache,
			}}
			stmts, err := mysql.Parse(ctx.GetContext(), "insert into replace_fk_c "+tc.input, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			p, err := BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
			q := p.GetQuery()
			var mark *Node
			var check *Expr
			for id := range cteReachablePlanNodes(q) {
				n := q.Nodes[id]
				if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_MARK {
					require.Nil(t, mark)
					mark = n
				}
				for _, filter := range n.FilterList {
					if filter.GetF().GetFunc().GetObjName() == "assert" {
						check = filter.GetF().Args[0]
					}
				}
			}
			require.NotNil(t, mark)
			require.Len(t, mark.OnList, 1)
			left := q.Nodes[mark.Children[0]]
			if !tc.optimistic {
				require.Equal(t, plan.Node_SINK_SCAN, left.NodeType)
			}
			require.Equal(t, tc.hash, IsEquiJoin2(mark.OnList), "probe %v, parent %v, ON %s", left.Stats.Outcnt, q.Nodes[mark.Children[1]].Stats.Outcnt, mark.OnList[0])
			require.NotNil(t, check)
			if tc.hash {
				require.Equal(t, "or", check.GetF().Func.ObjName)
				matched := check.GetF().Args[0].GetF()
				require.Equal(t, "istrue", matched.GetFunc().GetObjName())
				require.NotNil(t, matched.Args[0].GetCol())
				require.Equal(t, "isnull", check.GetF().Args[1].GetF().GetFunc().GetObjName())
			}
		})
	}
}

// The first MARK's added parent cost must not turn an unknown child
// cardinality into evidence for hashing a second parent.
func TestNullableInsertFKMarkCost(t *testing.T) {
	stats := func(rows float64) *Stats { return &Stats{Outcnt: rows} }
	for _, tc := range []struct {
		name        string
		left, right *Stats
		key         types.T
		hash        bool
	}{
		{"short probe", stats(16), stats(65536), types.T_int32, false},
		{"fractional estimate", stats(32.001), stats(65536), types.T_int32, false},
		{"large parent", stats(128), stats(65536), types.T_int32, true},
		{"small parent", stats(8192), stats(2), types.T_int32, false},
		{"missing probe", DefaultStats(), stats(65536), types.T_int32, false},
		{"missing parent", stats(8192), DefaultStats(), types.T_int32, false},
		{"invalid probe", stats(math.NaN()), stats(65536), types.T_int32, false},
		{"invalid parent", stats(8192), stats(math.Inf(1)), types.T_int32, false},
		{"inexact key", stats(8192), stats(65536), types.T_float64, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eq := makeShuffleJoinEquality(t, tc.key, 0, 10, 20, 0)
			eq.Typ.NotNullable = false
			eq.GetF().Args[0].Typ.NotNullable = false
			qualified, err := BindFuncExprImplByPlanExpr(context.Background(), "istrue", []*Expr{eq})
			require.NoError(t, err)
			b := &QueryBuilder{qry: &Query{Nodes: []*Node{
				{NodeType: plan.Node_SINK_SCAN, Stats: tc.left},
				{NodeType: plan.Node_TABLE_SCAN, Stats: tc.right},
				{NodeType: plan.Node_JOIN, JoinType: plan.Node_MARK, Children: []int32{0, 1}, Stats: &Stats{Cost: 90000, Outcnt: tc.left.Outcnt}},
			}}}
			node := &Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_MARK, Children: []int32{2, 1}, OnList: []*Expr{qualified}}
			b.selectInsertFKMarkKey(node)
			if tc.hash {
				require.Same(t, eq, node.OnList[0])
			} else {
				require.Same(t, qualified, node.OnList[0])
			}
		})
	}
}
