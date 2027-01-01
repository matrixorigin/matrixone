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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// The estimated ten surviving rows make the prefix worthwhile only if a
// filter is available. Without it the scan would evaluate all hundred rows.
func probePrefixQueryFixture(t *testing.T) *plan.Query {
	t.Helper()
	key := types.T_int64.ToType().PlanType()
	text := types.NewWithCharset(types.T_varchar, 20, 0, types.CharsetUTF8).PlanType()
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		expr, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), name, args)
		require.NoError(t, err)
		return expr
	}
	col := plan2.GetColExpr
	pattern := plan2.MakePlan2StringConstExprWithType("sale%")
	pattern.Typ.Width = text.Width // the optimizer has folded the literal cast
	predicate := bind("like", col(text, 0, 0), pattern)
	sum := bind("sum", bind("case", predicate, col(key, 0, 1), plan2.MakePlan2Int64ConstExprWithType(0)))
	probe := &plan.Node{NodeId: 0, NodeType: plan.Node_TABLE_SCAN,
		ProjectList: []*plan.Expr{col(key, 0, 0), col(text, 0, 1)},
		TableDef:    &plan.TableDef{Cols: []*plan.ColDef{{Name: "id", Typ: key}, {Name: "category", Typ: text}}},
		Stats:       &plan.Stats{Outcnt: 100, TableCnt: 100}}
	build := &plan.Node{NodeId: 1, NodeType: plan.Node_TABLE_SCAN,
		ProjectList: []*plan.Expr{col(key, 0, 0)},
		TableDef:    &plan.TableDef{Cols: []*plan.ColDef{{Name: "fk", Typ: key}}},
		Stats:       &plan.Stats{Outcnt: 10, TableCnt: 10}}
	join := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1},
		OnList:                 []*plan.Expr{bind("=", col(key, 0, 0), col(key, 1, 0))},
		ProjectList:            []*plan.Expr{col(text, 0, 1), col(key, 1, 0)},
		RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{plan2.MakeRuntimeFilter(8, false, 0, nil, false)},
		RuntimeFilterProbeList: []*plan.RuntimeFilterSpec{plan2.MakeRuntimeFilter(8, false, 0, nil, false)},
		Stats:                  &plan.Stats{Outcnt: 10, HashmapStats: &plan.HashMapStats{HashmapSize: 10, Shuffle: true}}}
	agg := &plan.Node{NodeId: 3, NodeType: plan.Node_AGG, Children: []int32{2}, AggList: []*plan.Expr{sum}}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{3}, Nodes: []*plan.Node{probe, build, join, agg}}
	q.LocalRuntimeFilterDomains = plan2.LocalRuntimeFilterDomains(q, func(*plan.Node, string) float64 { return 100 })
	require.Len(t, plan2.ValidLocalRuntimeFilterDomains(q), 1)
	return q
}

func TestProbePrefixPlacement(t *testing.T) {
	q := probePrefixQueryFixture(t)
	local := engine.Node{Addr: "local:6001", Mcpu: 2}
	peer := engine.Node{Addr: "peer:6001", Mcpu: 2}
	for _, tc := range []struct {
		name string
		want bool
	}{
		{"one scheduled local CN", true}, {"multi CN shuffle", false}, {"remote only", false},
		{"no workers", false}, {"no message board", false}, {"preparing", false}, {"prepared plan", false},
		{"TP", false}, {"explain analyze", true}, {"explain phyplan", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			defer proc.Free()
			proc.SetMessageBoard(message.NewMessageBoard())
			c := &Compile{addr: local.Addr, cnList: engine.Nodes{local}, proc: proc,
				execType: plan2.ExecTypeAP_MULTICN, stmt: &tree.Select{},
				pn: &plan.Plan{Plan: &plan.Plan_Query{Query: q}}}
			switch tc.name {
			case "multi CN shuffle":
				c.cnList = append(c.cnList, peer)
			case "remote only":
				c.cnList = engine.Nodes{peer}
			case "no workers":
				c.cnList = nil
			case "no message board":
				proc.SetMessageBoard(nil)
			case "preparing":
				c.isPrepare = true
			case "prepared plan":
				c.pn.IsPrepare = true
			case "TP":
				c.execType = plan2.ExecTypeTP
			case "explain analyze":
				c.stmt = tree.NewExplainAnalyze(c.stmt, "")
				defer c.stmt.Free()
			case "explain phyplan":
				c.stmt = tree.NewExplainPhyPlan(c.stmt, "")
				defer c.stmt.Free()
			}
			c.initAnalyzeModule(q)
			defer c.anal.release()
			require.Equal(t, tc.want, c.canSpecializeLocalDomains(q), "placement for prefix and ordered bitmap")
			physical := c.probePrefixQuery(q)
			require.Len(t, plan2.ValidLocalRuntimeFilterDomains(physical), 1)
			require.Same(t, q, c.pn.GetQuery())
			require.NotNil(t, q.Nodes[0].ProjectList[1].GetCol())
			for i, node := range physical.Nodes {
				require.Same(t, q.Nodes[i].AnalyzeInfo, node.AnalyzeInfo)
			}
			if !tc.want {
				require.Same(t, q, physical)
			}
			build := hashbuild.NewArgument()
			defer build.Release()
			build.IsShuffle, build.NeedHashMap = true, true
			build.Conditions = physical.Nodes[1].ProjectList
			build.SetIdx(2)
			scan := table_scan.NewArgument()
			defer scan.Release()
			scan.SetIdx(0)
			source := &Scope{Magic: Remote, NodeInfo: local, Proc: proc, RootOp: build}
			probe := &Scope{Magic: Remote, NodeInfo: local, Proc: proc, RootOp: scan,
				DataSource: &Source{node: physical.Nodes[0]}, PreScopes: []*Scope{source}}
			roots := c.compileTableScanFiltersAndProjection(physical.Nodes[0], []*Scope{probe})
			c.bindLocalRuntimeFilterDomains(physical, roots)
			defer func() {
				for _, d := range c.localRuntimeDomains {
					d.Close()
				}
			}()
			if tc.want {
				require.Len(t, scan.LocalDomainProbes, 1)
				require.Same(t, build.LocalDomain, scan.LocalDomainProbes[0].Domain)
				require.Equal(t, int32(types.T_bool), scan.ProjectList[1].Typ.Id)
			} else {
				require.Equal(t, int32(types.T_varchar), scan.ProjectList[1].Typ.Id)
				if tc.name == "multi CN shuffle" {
					require.Nil(t, build.LocalDomain)
					require.Empty(t, scan.LocalDomainProbes)
				}
			}
		})
	}
}
