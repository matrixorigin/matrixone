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
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// setPlanTestCNs makes the planner see a cluster of n CNs.
func setPlanTestCNs(t *testing.T, n int) {
	t.Helper()
	rt := moruntime.ServiceRuntime(newPlanTestProcess(t).GetService())
	old, had := rt.GetGlobalVariables(moruntime.ClusterService)
	cns := make([]metadata.CNService, n)
	for i := range cns {
		cns[i].ServiceID = fmt.Sprintf("cn-%d", i)
	}
	cluster := clusterservice.NewMOCluster("", nil, 0,
		clusterservice.WithDisableRefresh(), clusterservice.WithServices(cns, nil))
	rt.SetGlobalVariables(moruntime.ClusterService, cluster)
	t.Cleanup(func() {
		if had {
			rt.SetGlobalVariables(moruntime.ClusterService, old)
		} else {
			rt.SetGlobalVariables(moruntime.ClusterService, nil)
		}
		cluster.Close()
	})
}

func scalarTotalShape(q *planpb.Query) (windows []*planpb.Node, partsuppScans int) {
	for _, n := range q.Nodes {
		switch {
		case n.NodeType == planpb.Node_WINDOW:
			windows = append(windows, n)
		case n.NodeType == planpb.Node_TABLE_SCAN && n.TableDef.Name == "partsupp":
			partsuppScans++
		}
	}
	return windows, partsuppScans
}

// TPC-H Q11 reads partsupp, supplier and nation once, and computes the total
// from the groups.
func TestWindowScalarTotalQ11(t *testing.T) {
	sql, err := os.ReadFile("tpch/q11.sql")
	require.NoError(t, err)
	before := optimizeTPCHWithStats(t, string(sql), nil)
	windows, scans := scalarTotalShape(before)
	require.Empty(t, windows, "unknown cluster")
	require.Equal(t, 2, scans)

	setPlanTestCNs(t, 1)
	after := optimizeTPCHWithStats(t, string(sql), nil)
	windows, scans = scalarTotalShape(after)
	require.Len(t, windows, 1)
	require.Equal(t, 1, scans)
	w := windows[0].WinSpecList[0].GetW()
	require.Equal(t, "sum", w.Name)
	require.Empty(t, w.PartitionBy)
	require.Empty(t, w.OrderBy)
	require.Equal(t, planpb.Node_AGG, after.Nodes[windows[0].Children[0]].NodeType)
	rootBefore, rootAfter := before.Nodes[before.Steps[0]], after.Nodes[after.Steps[0]]
	require.Len(t, rootAfter.ProjectList, len(rootBefore.ProjectList))
	for i := range rootBefore.ProjectList {
		require.Equal(t, rootBefore.ProjectList[i].Typ, rootAfter.ProjectList[i].Typ)
	}
	require.Equal(t, before.Headings, after.Headings)
}

// The total is the aggregate of the groups only if both sides aggregate the same
// rows, every group takes part, and the aggregate can be computed per group.
func TestWindowScalarTotalAdmission(t *testing.T) {
	setPlanTestCNs(t, 1)
	const from = `from partsupp, supplier, nation
		where ps_suppkey = s_suppkey and s_nationkey = n_nationkey and n_name = 'JAPAN'`
	query := func(value, having, total, totalFrom string) string {
		return fmt.Sprintf(`select ps_partkey, %s as v %s group by ps_partkey having %s > (select %s %s)`,
			value, from, having, total, totalFrom)
	}
	same := func(agg string) string { return query(agg, agg, agg, from) }
	for _, tc := range []struct {
		name, sql string
		window    string
	}{
		{"sum", same("sum(ps_availqty)"), "sum"},
		{"count", same("count(ps_comment)"), "sum"},
		{"count star", same("count(*)"), "sum"},
		{"min", same("min(ps_supplycost)"), "min"},
		{"max", same("max(ps_supplycost)"), "max"},
		{"expression over the total", query("sum(ps_availqty)", "sum(ps_availqty)", "sum(ps_availqty) / 7 + 1", from), "sum"},
		{"aggregate of another output", query("count(*), sum(ps_availqty)", "count(*)", "sum(ps_availqty)", from), "sum"},

		{"average", same("avg(ps_availqty)"), ""},
		{"distinct", same("count(distinct ps_availqty)"), ""},
		{"float sum", same("sum(cast(ps_supplycost as double))"), ""},
		// Evaluated per group instead of once, or left out once, these could be
		// noticed: by a sequence, another random value, or the number of warnings.
		{"sequence in the projection of the total", query("sum(ps_availqty)", "sum(ps_availqty)",
			"sum(ps_availqty) + cast(nextval('s') as bigint)", from), ""},
		{"random projection of the total", query("sum(ps_availqty)", "sum(ps_availqty)", "sum(ps_availqty) * rand()", from), ""},
		{"division by the total", query("sum(ps_availqty)", "sum(ps_availqty)", "100 / sum(ps_availqty)", from), ""},
		{"division that may warn", same("sum(ps_availqty div ps_suppkey)"), ""},
		{"modulo that may warn", same("sum(ps_availqty % ps_suppkey)"), ""},
		{"division by zero", same("sum(ps_availqty div 0)"), ""},
		{"division by a constant", same("sum(ps_availqty div 2)"), "sum"},
		{"filter that may warn", strings.ReplaceAll(same("sum(ps_availqty)"), "n_name = 'JAPAN'",
			"n_name = 'JAPAN' and ps_availqty div ps_suppkey = 1"), ""},
		{"string to number cast", same("sum(cast(ps_comment as bigint))"), ""},
		{"volatile argument", same("sum(ps_availqty * cast(rand() * 10 as int))"), ""},
		{"aggregate that the groups lack", query("sum(ps_availqty)", "sum(ps_availqty)", "max(ps_availqty)", from), ""},
		{"other argument", query("sum(ps_availqty)", "sum(ps_availqty)", "sum(ps_availqty + 1)", from), ""},
		{"two totals", query("sum(ps_availqty)", "sum(ps_availqty)", "sum(ps_availqty) / count(*)", from), ""},
		{"other constant", query("sum(ps_availqty)", "sum(ps_availqty)", "sum(ps_availqty)",
			strings.Replace(from, "JAPAN", "CHINA", 1)), ""},
		{"more filters in the total", query("sum(ps_availqty)", "sum(ps_availqty)", "sum(ps_availqty)",
			from+" and ps_availqty > 5"), ""},
		{"other tables in the total", query("sum(ps_availqty)", "sum(ps_availqty)", "sum(ps_availqty)", "from partsupp"), ""},
		{"outer join", strings.ReplaceAll(same("sum(ps_availqty)"), from,
			"from partsupp left join supplier on ps_suppkey = s_suppkey"), ""},
		{"grouped total", query("sum(ps_availqty)", "sum(ps_availqty)",
			"sum(ps_availqty)", from+" group by ps_suppkey limit 1"), ""},
		{"groups filtered before the total", `select v from (select ps_partkey, sum(ps_availqty) as v ` + from +
			` group by ps_partkey having sum(ps_availqty) > 10) t where v > (select sum(ps_availqty) ` + from + `)`, ""},
		{"limited groups", `select v from (select ps_partkey, sum(ps_availqty) as v ` + from +
			` group by ps_partkey order by v limit 10) t where v > (select sum(ps_availqty) ` + from + `)`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			windows, scans := scalarTotalShape(optimizeTPCHWithStats(t, tc.sql, nil))
			if tc.window == "" {
				require.Empty(t, windows)
				return
			}
			require.Len(t, windows, 1)
			require.Equal(t, 1, scans)
			require.Equal(t, tc.window, windows[0].WinSpecList[0].GetW().Name)
		})
	}
}

// ROLLUP plans one branch per grouping level. Only the branch of the plain groups
// may take its total from them: a subtotal row would count them again.
func TestWindowScalarTotalRollup(t *testing.T) {
	setPlanTestCNs(t, 1)
	const from = `from partsupp, supplier, nation
		where ps_suppkey = s_suppkey and s_nationkey = n_nationkey and n_name = 'JAPAN'`
	query := optimizeTPCHWithStats(t, `select ps_partkey, sum(ps_availqty) as v `+from+` group by ps_partkey with rollup
		having sum(ps_availqty) > (select sum(ps_availqty) * 0.1 `+from+`)`, nil)
	windows, scans := scalarTotalShape(query)
	require.Len(t, windows, 1)
	require.Equal(t, 3, scans, "the total branch still reads its input twice")
	groups := query.Nodes[windows[0].Children[0]]
	require.Equal(t, planpb.Node_AGG, groups.NodeType)
	require.NotEmpty(t, groups.GroupBy)
	require.False(t, hasInactiveGroupingColumn(groups.GroupingFlag))
}

// A window that cannot run in parallel, or that has to hold many groups, costs
// more than reading the input again.
func TestWindowScalarTotalCost(t *testing.T) {
	const q = `select %[1]s, sum(ps_availqty) as v from partsupp, supplier
		where ps_suppkey = s_suppkey group by %[1]s
		having sum(ps_availqty) > (select sum(ps_availqty) * 0.0001 from partsupp, supplier where ps_suppkey = s_suppkey)`
	for _, tc := range []struct {
		name, key string
		cns       int
		windows   int
	}{
		{"few groups", "s_nationkey", 1, 1},
		{"few groups on several CNs", "s_nationkey", 2, 1},
		{"1M groups", "ps_suppkey", 1, 1},
		{"1M groups on several CNs", "ps_suppkey", 2, 0},
		{"20M groups", "ps_partkey", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setPlanTestCNs(t, tc.cns)
			windows, _ := scalarTotalShape(optimizeTPCHWithStats(t, fmt.Sprintf(q, tc.key), nil))
			require.Len(t, windows, tc.windows)
		})
	}
}

// The total keeps the type that the subquery had, and no group pays for a DECIMAL
// cast through text. TPC-H Q11 lost more time to it than the rewrite saves.
func TestWindowScalarTotalType(t *testing.T) {
	setPlanTestCNs(t, 1)
	const from = "from partsupp, supplier where ps_suppkey = s_suppkey"
	for _, tc := range []struct {
		agg      string
		cast     bool
		overload int32
	}{
		{agg: "sum(ps_supplycost * ps_availqty)"},
		{agg: "max(ps_supplycost)"},
		{agg: "sum(ps_supplycost)", cast: true, overload: function.ExactDecimalCastOverload}, // a DECIMAL64
		{agg: "sum(ps_availqty)", cast: true, overload: function.ExactDecimalCastOverload},
		{agg: "count(*)", cast: true},
	} {
		t.Run(tc.agg, func(t *testing.T) {
			sql := fmt.Sprintf("select s_nationkey, %[1]s as v, (select %[1]s %[2]s) as total %[2]s group by s_nationkey", tc.agg, from)
			query := optimizeTPCHWithStats(t, sql, nil)
			windows, _ := scalarTotalShape(query)
			require.Len(t, windows, 1)
			root := query.Nodes[query.Steps[0]]
			require.Len(t, root.ProjectList, 3)

			alone := optimizeTPCHWithStats(t, fmt.Sprintf("select %s %s", tc.agg, from), nil)
			want := alone.Nodes[alone.Steps[0]].ProjectList[0].Typ
			got := root.ProjectList[2].Typ
			require.Equal(t, []int32{want.Id, want.Width, want.Scale}, []int32{got.Id, got.Width, got.Scale})

			casts := 0
			for _, n := range query.Nodes {
				for _, expr := range n.ProjectList {
					if fn := expr.GetF(); fn != nil && fn.Func.ObjName == "cast" {
						_, overload := function.DecodeOverloadID(fn.Func.Obj)
						require.Equal(t, tc.overload, overload)
						casts++
					}
				}
			}
			require.Equal(t, tc.cast, casts == 1, "%d casts", casts)
		})
	}
}

// Q11's filter compares each group with the total and casts neither.
func TestWindowScalarTotalQ11FilterDoesNotCastTheTotal(t *testing.T) {
	setPlanTestCNs(t, 1)
	sql, err := os.ReadFile("tpch/q11.sql")
	require.NoError(t, err)
	filters := 0
	for _, n := range optimizeTPCHWithStats(t, string(sql), nil).Nodes {
		for _, filter := range n.FilterList {
			if filter.GetF().GetFunc().GetObjName() != ">" {
				continue
			}
			filters++
			require.NoError(t, planpb.VisitExprTree(filter, func(expr *planpb.Expr) error {
				if fn := expr.GetF(); fn != nil && fn.Func.ObjName == "cast" {
					require.Nil(t, fn.Args[0].GetCol(), "a cast of %v", fn.Args[0])
				}
				return nil
			}))
		}
	}
	require.Equal(t, 1, filters)
}
