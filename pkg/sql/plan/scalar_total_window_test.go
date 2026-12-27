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
	"math"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// setPlanTestCNs makes the planner see a cluster of n CNs.
func setPlanTestCNs(t *testing.T, n int) {
	t.Helper()
	rt := moruntime.ServiceRuntime(testutil.NewPlanProcess(t).GetService())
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
		{"function that warns when it clips", same("max(sec_to_time(cast(ps_availqty as bigint)))"), ""},
		{"its argument alone", same("max(cast(ps_availqty as bigint))"), "max"},
		{"arithmetic", same("sum(-(ps_availqty + 1) * 2 - ps_suppkey)"), "sum"},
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

// A row that an outer join does not match has NULL for every output of the total.
// An expression over the total is NULL there by itself, so it may move above the
// join. A constant is not, so it has to stay below.
func TestWindowScalarTotalBelowOuterJoin(t *testing.T) {
	setPlanTestCNs(t, 1)
	const from = `from partsupp, supplier where ps_suppkey = s_suppkey`
	const groups = `(select s_nationkey as k, sum(ps_availqty) as v ` + from + ` group by s_nationkey) g`
	total := func(outputs string) string { return fmt.Sprintf("(select %s %s) s", outputs, from) }
	const sum = "sum(ps_availqty)"
	left := func(outputs string) string {
		return "from region left join (" + groups + " cross join " + total(outputs) + ") on r_regionkey = g.k"
	}
	for _, tc := range []struct {
		name, sql string
		windows   int
	}{
		{"total", "select r_regionkey, g.v, s.total " + left(sum+" as total"), 1},
		{"expression over the total", "select r_regionkey, g.v, s.total " + left(sum+" / 7 + 1 as total"), 1},
		{"unmatched rows", "select r_regionkey " + left(sum+" + 1 as total") + " where s.total is null", 1},
		{"constant", "select r_regionkey, s.total, s.flag " + left(sum+" as total, 1 as flag"), 0},
		{"constant expression", "select r_regionkey, s.total, s.flag " + left(sum+" as total, 1 + 1 as flag"), 0},
		{"unmatched rows by the constant", "select r_regionkey, s.total " + left(sum+" as total, 1 as flag") + " where s.flag is null", 0},
		{"right join", "select r_regionkey, s.total, s.flag from (" + groups + " cross join " + total(sum+" as total, 1 as flag") +
			") right join region on r_regionkey = g.k", 0},
		{"derived table", "select r_regionkey, t.total, t.b, t.flag from region left join (select g.k, s.total, s.total as b, s.flag from " +
			groups + ", " + total(sum+" + 1 as total, 1 as flag") + ") t on r_regionkey = t.k", 0},
		{"constant without an outer join", "select g.k, s.total, s.flag from " + groups + ", " + total(sum+" as total, 1 as flag"), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := optimizeTPCHWithStats(t, tc.sql, nil)
			windows, scans := scalarTotalShape(query)
			require.Len(t, windows, tc.windows)
			require.Equal(t, 2-tc.windows, scans)
			if strings.Contains(tc.sql, "from region left join") || tc.name == "right join" {
				for _, expr := range query.Nodes[query.Steps[0]].ProjectList {
					require.Nil(t, expr.GetLit(), "a constant above the outer join")
				}
			}
			for _, n := range query.Nodes {
				for _, filter := range n.FilterList {
					require.Nil(t, filter.GetLit(), "IS NULL folded")
				}
			}
		})
	}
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
	// Partsupp's measures are also preaggregated before the supplier lookup.
	// Restoring the merged SUM of a DECIMAL64 adds one exact cast per group.
	// COUNT's restore is coalesce(cast(sum DECIMAL128 as BIGINT), 0), a
	// numeric cast to an integer.
	for _, tc := range []struct {
		agg       string
		casts     int
		overload  int32
		coalesced int
	}{
		{agg: "sum(ps_supplycost * ps_availqty)"},
		{agg: "max(ps_supplycost)"},
		{agg: "sum(ps_supplycost)", casts: 2, overload: function.ExactDecimalCastOverload}, // a DECIMAL64
		{agg: "sum(ps_availqty)", casts: 1, overload: function.ExactDecimalCastOverload},
		{agg: "count(*)", casts: 1, coalesced: 1},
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

			casts, coalesced := 0, 0
			for _, n := range query.Nodes {
				for _, expr := range n.ProjectList {
					fn := expr.GetF()
					if fn != nil && fn.Func.ObjName == "cast" {
						_, overload := function.DecodeOverloadID(fn.Func.Obj)
						require.Equal(t, tc.overload, overload)
						casts++
					}
					if fn == nil || fn.Func.ObjName != "coalesce" {
						continue
					}
					require.Equal(t, int32(types.T_int64), expr.Typ.Id)
					require.True(t, expr.Typ.NotNullable)
					for _, arg := range fn.Args {
						walkPlanExpr(arg, func(e *planpb.Expr) {
							if f := e.GetF(); f != nil && f.Func.ObjName == "cast" {
								require.Equal(t, int32(types.T_int64), e.Typ.Id, "no DECIMAL cast in the restore")
								require.Equal(t, int32(types.T_decimal128), f.Args[0].Typ.Id)
								coalesced++
							}
						})
					}
				}
			}
			require.Equal(t, tc.casts, casts)
			require.Equal(t, tc.coalesced, coalesced)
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

// totalWarningSink counts the warnings of an evaluation.
type totalWarningSink struct{ warnings int }

func (s *totalWarningSink) AppendWarningDiagnostic(uint16, string) { s.warnings++ }

func (s *totalWarningSink) AppendWarningBatch(total uint64, _ []uint16, _ []string) {
	s.warnings += int(total)
}

// An expression that the rewrite may evaluate more or less often returns a value
// or an error for any input, and never warns. SEC_TO_TIME is the control: for a
// value that it clips it warns, for others it does not, and it is not admitted.
func TestScalarTotalQuietExprsNeverWarn(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
	proc.GetSessionInfo().SqlMode = "ERROR_FOR_DIVISION_BY_ZERO"
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false, proc), false, false)

	integer, decimal := types.T_int64.ToType(), types.New(types.T_decimal64, 15, 2)
	a, d := GetColExpr(makePlan2Type(&integer), 0, 0), GetColExpr(makePlan2Type(&decimal), 0, 1)
	call := func(name string, args ...*planpb.Expr) *planpb.Expr {
		for i := range args {
			args[i] = DeepCopyExpr(args[i])
		}
		expr, err := BindFuncExprImplByPlanExpr(proc.Ctx, name, args)
		require.NoError(t, err)
		return expr
	}
	constant := makePlan2Int64ConstExprWithType
	// evaluate returns the result's text, or "error", and the warnings.
	evaluate := func(expr *planpb.Expr, av int64, dv types.Decimal64, null bool) (string, int) {
		sink := &totalWarningSink{}
		proc.WarningSink = sink
		defer func() { proc.WarningSink = nil }()
		bat := batch.NewWithSize(2)
		bat.Vecs[0], bat.Vecs[1] = vector.NewVec(integer, proc.Mp()), vector.NewVec(decimal, proc.Mp())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], av, null, proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], dv, null, proc.Mp()))
		bat.SetRowCount(1)
		defer bat.Clean(proc.Mp())
		executor, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()
		vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		if err != nil {
			return "error", sink.warnings
		}
		return vec.RowToString(0), sink.warnings
	}

	quiet := map[string]*planpb.Expr{
		"a": a, "-a": call("unary_minus", a), "a+1": call("+", a, constant(1)), "a-d": call("-", a, d),
		"a*a": call("*", a, a), "d*d": call("*", d, d), "a/7": call("/", a, constant(7)),
		"a div -1": call("div", a, constant(-1)), "a%3": call("%", a, constant(3)), "d/7+1": call("+", call("/", d, constant(7)), constant(1)),
	}
	loud := map[string]*planpb.Expr{
		"a/a": call("/", a, a), "a div 0": call("div", a, constant(0)), "a%d": call("%", a, d), "sec_to_time(a)": call("sec_to_time", a),
		"sec_to_time(a)+0": call("+", call("sec_to_time", a), constant(0)),
	}
	values := []int64{0, 1, -1, 3600, math.MaxInt64, math.MinInt64}
	for name, expr := range quiet {
		require.True(t, builder.scalarTotalQuietExpr(expr), name)
		for _, v := range values {
			for _, dv := range []types.Decimal64{0, 1, types.Decimal64(999999999999999)} {
				for _, null := range []bool{false, true} {
					first, warnings := evaluate(expr, v, dv, null)
					require.Zero(t, warnings, "%s for a=%d", name, v)
					again, _ := evaluate(expr, v, dv, null)
					require.Equal(t, first, again, name)
					if null {
						require.Equal(t, "null", first, "%s over NULL", name)
					}
				}
			}
		}
	}
	for name, expr := range loud {
		require.False(t, builder.scalarTotalQuietExpr(expr), name)
	}

	valid, warnings := evaluate(loud["sec_to_time(a)"], 838*3600+59*60+59, 0, false)
	require.Equal(t, "838:59:59", valid)
	require.Zero(t, warnings)
	clipped, warnings := evaluate(loud["sec_to_time(a)"], 839*3600, 0, false)
	require.Equal(t, valid, clipped, "the same value, but")
	require.Equal(t, 1, warnings, "one warning for each evaluation")
	_, warnings = evaluate(loud["a div 0"], 1, 0, false)
	require.Equal(t, 1, warnings)
}
