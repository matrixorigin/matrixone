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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/stretchr/testify/require"
)

func TestGuardedSumUnionDomain(t *testing.T) {
	mock := NewMockCompilerContext(true, newPlanTestProcess(t))
	// The subtotal and the nullable CASE must have the same result type.
	for _, col := range mock.tables["orders"].Cols {
		if col.Name == "o_totalprice" {
			col.Typ.NotNullable = false
		}
	}
	cache := NewStatsCache()
	cache.Set(mock.tables["orders"].TblId, &statsinfo.StatsInfo{
		TableCnt: 1_000_000, NdvMap: map[string]float64{"o_custkey": 100},
	})
	cache.Set(mock.tables["customer"].TblId, &statsinfo.StatsInfo{TableCnt: 100})
	ctx := &groupingSetStatsCompilerContext{MockCompilerContext: mock, statsCache: cache}

	// UNION ALL preserves duplicates. Five 64-bit PK domains fit in the
	// subtotal's 20 extra digits, six do not, regardless of the estimates.
	const arm = "select o_custkey, o_totalprice from orders"
	for _, arms := range []int{5, 6} {
		q := buildSharedGroupingSetPlanWithContext(t, `select c_name,
			sum(case when c_mktsegment = 'A' then o_totalprice else null end),
			sum(case when c_mktsegment = 'B' then o_totalprice else null end)
			from (`+arm+strings.Repeat(" union all "+arm, arms-1)+`) u
			join customer on o_custkey = c_custkey group by c_name`, ctx)
		partial := reachablePlanHasNode(q, func(n *plan.Node) bool {
			return n.NodeType == plan.Node_AGG && q.Nodes[n.Children[0]].NodeType == plan.Node_UNION_ALL
		})
		require.Equal(t, arms == 5, partial, "UNION ALL with %d arms", arms)
	}
}

func TestSharedConditionalMeasure(t *testing.T) {
	for _, mode := range []string{"shared", "orphan-domain", "filtered-dimension", "non-null-else", "unbounded-input"} {
		t.Run(mode, func(t *testing.T) {
			b, root := groupedSumTestBuilder(t)
			agg, join := b.qry.Nodes[3], b.qry.Nodes[2]
			dim := b.qry.Nodes[join.Children[1]]
			fact := b.qry.Nodes[join.Children[0]].TableDef
			if mode != "unbounded-input" {
				// A unique transaction identifier bounds the subtotal without
				// restricting the number of rows that can share a department.
				fact.Cols = append(fact.Cols, &plan.ColDef{Name: "txn", Typ: fact.Cols[0].Typ})
				fact.Name2ColIndex = map[string]int32{"key": 0, "value": 1, "txn": 2}
				fact.Pkey = &plan.PrimaryKeyDef{Names: []string{"txn"}, PkeyColName: "txn"}
			}
			val := agg.AggList[0].GetF().Args[0]
			label := agg.GroupBy[0]
			key := join.OnList[0].GetF().Args[0]
			c := key.GetCol()
			if b.syntheticNDVCols == nil {
				b.syntheticNDVCols = make(map[[2]int32]struct{})
			}
			b.syntheticNDVCols[[2]int32{c.RelPos, c.ColPos}] = struct{}{}
			key.Ndv = 5
			if mode == "orphan-domain" {
				key.Ndv = 10000
				dim.Stats.Outcnt = 1
			}
			bind := func(s string, args ...*plan.Expr) *plan.Expr {
				x, e := BindFuncExprImplByPlanExpr(b.GetContext(), s, args)
				require.NoError(t, e)
				return x
			}
			agg.AggList = nil
			for _, name := range []string{"cash", "credit"} {
				cond := bind("=", DeepCopyExpr(label), makePlan2StringConstExprWithType(name))
				otherwise := makePlan2NullConstExprWithType()
				if mode == "non-null-else" {
					otherwise = DeepCopyExpr(val)
				}
				if mode == "filtered-dimension" {
					dim.FilterList = []*plan.Expr{DeepCopyExpr(cond)}
				}
				agg.AggList = append(agg.AggList, bind("sum", bind("case", cond, DeepCopyExpr(val), otherwise)))
			}
			orig := agg.AggList[0].Typ
			n := len(b.qry.Nodes)
			b.pushDownGroupedMeasures(root)
			if mode != "shared" {
				require.Len(t, b.qry.Nodes, n)
				return
			}
			p := b.qry.Nodes[join.Children[0]]
			require.Equal(t, plan.Node_AGG, p.NodeType)
			require.Len(t, p.AggList, 1)
			require.Len(t, agg.AggList, 2)
			for _, m := range agg.AggList {
				branch := m.GetF().Args[0].GetF()
				require.Equal(t, "case", branch.GetFunc().GetObjName())
				require.Equal(t, p.BindingTags[1], branch.Args[1].GetCol().RelPos)
				require.Zero(t, branch.Args[1].GetCol().ColPos)
			}
			proj := b.qry.Nodes[b.qry.Nodes[root].Children[0]]
			require.Equal(t, orig, proj.ProjectList[1].Typ)
		})
	}
}
