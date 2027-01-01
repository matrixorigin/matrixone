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
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// lateGroupFetchTPCHPlan plans sql with TPC-H statistics of scale factor sf.
// A non-empty hints string is applied as the statement's optimizer_hints.
func lateGroupFetchTPCHPlan(t *testing.T, sql string, sf float64, hints string) *planpb.Query {
	return lateGroupFetchTPCHPlanVars(t, sql, sf, hints, nil)
}

// lateGroupFetchTPCHPlanVars also resolves the session variables in vars.
func lateGroupFetchTPCHPlanVars(t *testing.T, sql string, sf float64, hints string, vars map[string]any) *planpb.Query {
	t.Helper()
	ctx := lateGroupFetchTPCHContext(t, sf, hints, vars)
	stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	return query
}

func lateGroupFetchTPCHContext(t *testing.T, sf float64, hints string, vars map[string]any) *fixedStatsCompilerContext {
	t.Helper()
	rows := map[string]float64{"nation": 25, "region": 5, "part": 200000 * sf, "supplier": 10000 * sf,
		"partsupp": 800000 * sf, "customer": 150000 * sf, "orders": 1500000 * sf, "lineitem": 6000379 * sf}
	cardinality := map[string]float64{
		"orderkey": 1500000 * sf, "custkey": 150000 * sf, "partkey": 200000 * sf, "suppkey": 10000 * sf, "nationkey": 25, "regionkey": 5,
		"l_returnflag": 3, "l_linestatus": 2, "l_shipmode": 7, "l_shipinstruct": 4,
		"o_orderstatus": 3, "o_orderpriority": 5, "c_mktsegment": 5, "n_name": 25, "r_name": 5,
		"p_brand": 25, "p_container": 40, "p_size": 50, "p_type": 150,
		"l_shipdate": 2526, "l_commitdate": 2466, "l_receiptdate": 2554, "o_orderdate": 2406,
		"l_quantity": 50, "l_discount": 11, "l_tax": 9, "ps_availqty": 9999, "l_linenumber": 7,
	}
	date := func(y int32, m, d uint8) float64 { return float64(types.DateFromCalendar(y, m, d)) }
	ranges := map[string][2]float64{
		"o_orderdate":   {date(1992, 1, 1), date(1998, 8, 2)},
		"l_shipdate":    {date(1992, 1, 2), date(1998, 12, 1)},
		"l_commitdate":  {date(1992, 1, 31), date(1998, 10, 31)},
		"l_receiptdate": {date(1992, 1, 3), date(1998, 12, 31)},
		"l_quantity":    {1, 50}, "l_extendedprice": {901, 104949.5}, "l_discount": {0, 0.1}, "l_tax": {0, 0.08},
		"l_linenumber": {1, 7}, "ps_availqty": {1, 9999}, "ps_supplycost": {1, 1000},
		"p_retailprice": {901, 2098.99}, "p_size": {1, 50}, "c_acctbal": {-999.99, 9999.99},
		"s_acctbal": {-999.99, 9999.99}, "o_totalprice": {857.71, 555285.16},
	}
	mock := newTestCompiler(t, false)
	if hints != "" {
		mock.SetContext(context.WithValue(mock.GetContext(), defines.OptimizerHints{}, hints))
	}
	if len(vars) > 0 {
		mock.ResolveVariableFunc = func(name string, isSystem, isGlobal bool) (any, error) {
			if value, ok := vars[name]; ok {
				return value, nil
			}
			resolve := mock.ResolveVariableFunc
			mock.ResolveVariableFunc = nil
			defer func() { mock.ResolveVariableFunc = resolve }()
			return mock.ResolveVariable(name, isSystem, isGlobal)
		}
	}
	cache := NewStatsCache()
	for name, count := range rows {
		table := mock.tables[name]
		require.NotNil(t, table)
		stats := NewStatsInfo()
		stats.TableName, stats.TableCnt = name, count
		stats.AccurateObjectNumber = 1
		stats.BlockNumber = int64(count/8192) + 1
		for _, col := range table.Cols {
			n, isKey := count, false
			if c, ok := cardinality[col.Name]; ok {
				n = c
			} else if i := strings.IndexByte(col.Name, '_'); i >= 0 {
				if c, ok := cardinality[col.Name[i+1:]]; ok {
					n, isKey = c, true
				}
			}
			stats.NdvMap[col.Name] = min(n, count)
			if isKey {
				stats.MinValMap[col.Name], stats.MaxValMap[col.Name] = 1, cardinality[col.Name[strings.IndexByte(col.Name, '_')+1:]]
			} else if r, ok := ranges[col.Name]; ok {
				stats.MinValMap[col.Name], stats.MaxValMap[col.Name] = r[0], r[1]
			}
			stats.DataTypeMap[col.Name] = uint64(col.Typ.Id)
			stats.SizeMap[col.Name] = uint64(count) * 8
		}
		cache.Set(table.TblId, stats)
	}
	return &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{MockCompilerContext: mock, statsCache: cache}}
}

// lateGroupFetchPlanText writes a plan twice: its shape alone, then with the estimated rows.
func lateGroupFetchPlanText(q *planpb.Query) string {
	var shape, rows strings.Builder
	var walk func(id int32, depth int)
	walk = func(id int32, depth int) {
		n := q.Nodes[id]
		line := strings.Repeat("  ", depth) + n.NodeType.String()
		switch n.NodeType {
		case planpb.Node_JOIN:
			line += " " + n.JoinType.String()
			if n.IsRightJoin {
				line += " right-sided"
			}
			if n.Stats.HashmapStats != nil {
				if n.Stats.HashmapStats.Shuffle {
					line += " shuffle:" + n.Stats.HashmapStats.ShuffleType.String()
				}
				if n.Stats.HashmapStats.HashOnPK {
					line += " hashOnPK"
				}
			}
			line += fmt.Sprintf(" on=%d rfbuild=%d", len(n.OnList), len(n.RuntimeFilterBuildList))
		case planpb.Node_AGG:
			if n.Stats.HashmapStats != nil && n.Stats.HashmapStats.Shuffle {
				line += " shuffle:" + n.Stats.HashmapStats.ShuffleType.String() + "/" + n.Stats.HashmapStats.ShuffleMethod.String()
			}
			line += fmt.Sprintf(" groups=%d hashkeys=%d aggs=%d", len(n.GroupBy), len(n.GroupByHashKey), len(n.AggList))
		case planpb.Node_TABLE_SCAN:
			line += fmt.Sprintf(" %s filters=%d rfprobe=%d", n.TableDef.Name, len(n.FilterList), len(n.RuntimeFilterProbeList))
		case planpb.Node_FILTER:
			line += fmt.Sprintf(" filters=%d", len(n.FilterList))
		}
		shape.WriteString(line + "\n")
		extra := ""
		if n.Stats.HashmapStats != nil && (n.NodeType == planpb.Node_JOIN || n.NodeType == planpb.Node_AGG) {
			extra = fmt.Sprintf(" hashmap=%.0f", n.Stats.HashmapStats.HashmapSize)
		}
		rows.WriteString(fmt.Sprintf("%s rows=%.0f%s\n", line, n.Stats.Outcnt, extra))
		for _, child := range n.Children {
			walk(child, depth+1)
		}
	}
	for i, root := range q.Steps {
		shape.WriteString(fmt.Sprintf("step %d\n", i))
		rows.WriteString(fmt.Sprintf("step %d\n", i))
		walk(root, 1)
	}
	return "== shape\n" + shape.String() + "== rows\n" + rows.String()
}

const lateGroupFetchOff = "lateGroupFetch=1"

// lateGroupFetchBelowTop returns the plan text of an applied rewrite without
// the three nodes the rule adds (upper SORT, fetch JOIN, fetch TABLE_SCAN),
// indented as main's plan, and with the group counts left out.
func lateGroupFetchBelowTop(t *testing.T, q *planpb.Query) string {
	root := q.Nodes[q.Steps[0]]
	require.Equal(t, planpb.Node_PROJECT, root.NodeType)
	upper := q.Nodes[root.Children[0]]
	require.Equal(t, planpb.Node_SORT, upper.NodeType)
	require.Nil(t, upper.Limit)
	join := q.Nodes[upper.Children[0]]
	require.Equal(t, planpb.Node_JOIN, join.NodeType)
	require.Equal(t, planpb.Node_INNER, join.JoinType)
	require.Len(t, join.RuntimeFilterBuildList, 1, "the fetch join sends an exact filter")
	fetch := q.Nodes[join.Children[0]]
	require.Equal(t, planpb.Node_TABLE_SCAN, fetch.NodeType)
	require.Len(t, fetch.RuntimeFilterProbeList, 1)
	require.Empty(t, fetch.FilterList)
	lower := q.Nodes[join.Children[1]]
	require.Equal(t, planpb.Node_SORT, lower.NodeType)
	require.NotNil(t, lower.Limit, "main's Sort keeps its LIMIT")
	saved := root.Children[0]
	root.Children[0] = join.Children[1]
	defer func() { root.Children[0] = saved }()
	return lateGroupFetchShape(q)
}

func lateGroupFetchShape(q *planpb.Query) string {
	text := lateGroupFetchPlanText(q)
	text = text[:strings.Index(text, "== rows")]
	lines := strings.Split(text, "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		if i := strings.Index(line, " groups="); i >= 0 {
			line = line[:i]
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}

func lateGroupFetchApplied(q *planpb.Query) bool {
	root := q.Nodes[q.Steps[0]]
	if root.NodeType != planpb.Node_PROJECT || len(root.Children) != 1 {
		return false
	}
	upper := q.Nodes[root.Children[0]]
	return upper.NodeType == planpb.Node_SORT && upper.Limit == nil &&
		q.Nodes[upper.Children[0]].NodeType == planpb.Node_JOIN
}

func lateGroupFetchTPCHQuery(t *testing.T, n int) string {
	sql, err := os.ReadFile(filepath.Join("tpch", fmt.Sprintf("q%d.sql", n)))
	require.NoError(t, err)
	return string(sql)
}

// TPC-H Q10 reads the customer columns after the top 20 at SF10 and SF100,
// and keeps main's plan below the top 20: join sides, distribution and
// runtime filters. At SF1 the customer table is below the size limit.
func TestLateGroupFetchQ10(t *testing.T) {
	q10 := lateGroupFetchTPCHQuery(t, 10)
	for _, sf := range []float64{10, 100} {
		main := lateGroupFetchTPCHPlan(t, q10, sf, lateGroupFetchOff)
		late := lateGroupFetchTPCHPlan(t, q10, sf, "")
		require.True(t, lateGroupFetchApplied(late), "sf %g", sf)
		require.Equal(t, lateGroupFetchShape(main), lateGroupFetchBelowTop(t, late), "sf %g", sf)
		var agg *planpb.Node
		for _, n := range late.Nodes {
			if n.NodeType == planpb.Node_AGG {
				agg = n
			}
		}
		require.NotNil(t, agg)
		require.Len(t, agg.GroupBy, 2, "c_custkey and n_name stay in the group")
		require.True(t, agg.Stats.HashmapStats.Shuffle)
	}
	require.False(t, lateGroupFetchApplied(lateGroupFetchTPCHPlan(t, q10, 1, "")))
}

// Both late rules share a hint. Q10 defers the customer columns after
// top N. At SF100 Q5 and Q9 also defer a label until after grouping.
func TestLateGroupFetchTPCHPlansUnchanged(t *testing.T) {
	for _, sf := range []float64{1, 10, 100} {
		for n := 1; n <= 22; n++ {
			sql := lateGroupFetchTPCHQuery(t, n)
			main := lateGroupFetchPlanText(lateGroupFetchTPCHPlan(t, sql, sf, lateGroupFetchOff))
			late := lateGroupFetchPlanText(lateGroupFetchTPCHPlan(t, sql, sf, ""))
			if n == 10 && sf > 1 || (n == 5 || n == 9) && sf == 100 {
				require.NotEqual(t, main, late)
				continue
			}
			require.Equal(t, main, late, "q%d at sf %g", n, sf)
		}
	}
}

// Shapes where deferring would change a result or a plan main chose stay
// unchanged; the others apply and keep main's plan below the top N.
func TestLateGroupFetchShapes(t *testing.T) {
	for _, c := range []struct {
		name    string
		applies bool
		sql     string
	}{
		{"off_agg_wide", false, `select c_custkey, c_name, max(c_name) as m, sum(o_totalprice) as t, c_address from customer, orders where c_custkey = o_custkey group by c_custkey, c_name, c_address order by t desc limit 20`},
		{"off_composite", false, `select ps_partkey, ps_comment, sum(l_quantity) as q from partsupp, lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey group by ps_partkey, ps_comment order by q desc limit 20`},
		{"off_count_star_only_key", false, `select c_custkey, sum(o_totalprice) as t from customer, orders where c_custkey = o_custkey group by c_custkey order by t desc limit 20`},
		{"off_derived", false, `select * from (select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc limit 20) t where revenue > 0`},
		{"off_distinct_wide", false, `select c_custkey, c_name, c_address, count(distinct c_address) as m, sum(o_totalprice) as t from customer, orders where c_custkey = o_custkey group by c_custkey, c_name, c_address order by t desc limit 20`},
		{"off_filter_d", false, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey and c_mktsegment = "BUILDING" group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc limit 20`},
		{"off_for_update", false, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc limit 20 for update`},
		{"off_having_wide", false, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment having c_name like "Customer#0001%" order by revenue desc limit 20`},
		{"off_join_on_wide", false, `select c_custkey, c_name, c_address, sum(o_totalprice) as t from customer, orders where c_custkey = o_custkey and o_comment = c_name group by c_custkey, c_name, c_address order by t desc limit 20`},
		{"off_left_null", false, `select c_custkey, c_name, c_address, c_comment, count(o_orderkey) as cnt from orders left join customer on c_custkey = o_custkey group by c_custkey, c_name, c_address, c_comment order by cnt desc limit 20`},
		{"off_limit_big", false, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc limit 2000000`},
		{"off_narrow", false, `select c_custkey, c_acctbal, sum(o_totalprice) as t from customer, orders where c_custkey = o_custkey group by c_custkey, c_acctbal order by t desc limit 20`},
		{"off_no_limit", false, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc`},
		{"off_order_wide", false, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc, c_name limit 20`},
		{"off_rollup", false, `select c_custkey, c_name, c_address, sum(o_totalprice) as t from customer, orders where c_custkey = o_custkey group by c_custkey, c_name, c_address with rollup order by t desc limit 20`},
		{"off_sort_expression", false, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by sum(l_extendedprice * (1 - l_discount)) + 1 desc limit 20`},
		{"off_window", false, `select c_custkey, c_name, c_address, sum(o_totalprice) as t, rank() over (order by sum(o_totalprice)) r from customer, orders where c_custkey = o_custkey group by c_custkey, c_name, c_address order by t desc limit 20`},
		{"on_agg_other", true, `select c_custkey, c_name, max(c_comment) as m, sum(o_totalprice) as t, c_address from customer, orders where c_custkey = o_custkey group by c_custkey, c_name, c_address order by t desc limit 20`},
		{"on_distinct_other", true, `select c_custkey, c_name, c_address, count(distinct c_comment) as m, sum(o_totalprice) as t from customer, orders where c_custkey = o_custkey group by c_custkey, c_name, c_address order by t desc limit 20`},
		{"on_having_agg", true, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment having sum(l_extendedprice) > 1000 order by revenue desc limit 20`},
		{"on_join_other", true, `select c_custkey, c_name, c_address, sum(o_totalprice) as t from customer, orders where c_custkey = o_custkey and o_comment = c_comment group by c_custkey, c_name, c_address order by t desc limit 20`},
		{"on_offset", true, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc limit 20 offset 5`},
		{"on_order_key", true, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc, c_custkey limit 20`},
		{"on_q10", true, `select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone, c_comment from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment order by revenue desc limit 20`},
		{"on_self_join", true, `select c1.c_custkey, c1.c_name, c1.c_address, c2.c_name as n2, sum(o_totalprice) as t from customer c1, customer c2, orders where c1.c_custkey = o_custkey and c2.c_custkey = o_custkey group by c1.c_custkey, c1.c_name, c1.c_address, c2.c_name order by t desc limit 20`},
		{"on_upper_twice", true, `select c_custkey, upper(c_name), c_name, sum(l_extendedprice) as revenue, concat(c_address, c_phone) from customer, orders, lineitem, nation where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date "1993-03-01" and o_orderdate < date "1993-06-01" and l_returnflag = "R" and c_nationkey = n_nationkey group by c_custkey, c_name, c_address, c_phone order by revenue desc limit 20`},
	} {
		t.Run(c.name, func(t *testing.T) {
			main := lateGroupFetchTPCHPlan(t, c.sql, 10, lateGroupFetchOff)
			late := lateGroupFetchTPCHPlan(t, c.sql, 10, "")
			if !c.applies {
				require.Equal(t, lateGroupFetchPlanText(main), lateGroupFetchPlanText(late))
				return
			}
			require.True(t, lateGroupFetchApplied(late))
			require.Equal(t, lateGroupFetchShape(main), lateGroupFetchBelowTop(t, late))
		})
	}
}

func lateGroupFetchColNames(exprs []*planpb.Expr) []string {
	var names []string
	for _, e := range exprs {
		walkLocalCTEExpr(e, func(expr *planpb.Expr) {
			if col := expr.GetCol(); col != nil {
				names = append(names, col.Name)
			}
		})
	}
	return names
}

func lateGroupFetchMainSort(q *planpb.Query) *planpb.Node {
	for _, n := range q.Nodes {
		if n.NodeType == planpb.Node_SORT && n.Limit != nil {
			return n
		}
	}
	return nil
}

// The deferred columns stand for group outputs: the client sees the same
// result metadata as on main (no source table or key flags), and EXPLAIN names
// every column as main does, also when a deferred column precedes the key in
// the group list and when the table has an alias.
func TestLateGroupFetchKeepsResultColumns(t *testing.T) {
	for _, sql := range []string{
		lateGroupFetchTPCHQuery(t, 10),
		"select c_custkey, c_comment as x from customer join orders on c_custkey = o_custkey group by c_comment, c_custkey order by c_custkey limit 1",
		"select c.c_custkey, c.c_name, sum(o.o_totalprice) t, c.c_address, n.n_name from customer c, orders o, nation n where c.c_custkey = o.o_custkey and c.c_nationkey = n.n_nationkey group by c.c_name, n.n_name, c.c_custkey, c.c_address order by t desc, c.c_custkey limit 20",
	} {
		main := lateGroupFetchTPCHPlan(t, sql, 10, lateGroupFetchOff)
		late := lateGroupFetchTPCHPlan(t, sql, 10, "")
		require.True(t, lateGroupFetchApplied(late), sql)
		require.Equal(t,
			GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Query{Query: main}}),
			GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Query{Query: late}}), sql)
		require.Equal(t,
			lateGroupFetchColNames(main.Nodes[main.Steps[0]].ProjectList),
			lateGroupFetchColNames(late.Nodes[late.Steps[0]].ProjectList), sql)
		mainSort, lateSort := lateGroupFetchMainSort(main), lateGroupFetchMainSort(late)
		for i := range mainSort.OrderBy {
			require.Equal(t,
				lateGroupFetchColNames([]*planpb.Expr{mainSort.OrderBy[i].Expr}),
				lateGroupFetchColNames([]*planpb.Expr{lateSort.OrderBy[i].Expr}), sql)
		}
	}
}

// Without the exact filter of LIMIT keys the second scan would read the whole
// table: the rule leaves main's plan as it is.
func TestLateGroupFetchNeedsTheExactFilter(t *testing.T) {
	q10 := lateGroupFetchTPCHQuery(t, 10)
	main := lateGroupFetchTPCHPlan(t, q10, 10, "runtimeFilter=1,"+lateGroupFetchOff)
	late := lateGroupFetchTPCHPlan(t, q10, 10, "runtimeFilter=1")
	require.False(t, lateGroupFetchApplied(late))
	require.Equal(t, lateGroupFetchPlanText(main), lateGroupFetchPlanText(late))
}

func TestLateGroupFetchAliasRollback(t *testing.T) {
	const sql = "SELECT c.c_custkey, c.c_comment AS x FROM customer c JOIN orders o ON c.c_custkey = o.o_custkey " +
		"GROUP BY c.c_comment, c.c_custkey ORDER BY c.c_custkey LIMIT 1"
	require.True(t, lateGroupFetchApplied(lateGroupFetchTPCHPlan(t, sql, 10, "")))

	planWithHints := func(hints string) (*planpb.Query, *QueryBuilder) {
		ctx := lateGroupFetchTPCHContext(t, 10, hints, nil)
		stmt := mustParseStmt(t, ctx.GetContext(), sql)
		defer stmt.Free()
		var builder *QueryBuilder
		p, err := bindAndOptimizeSelectQueryWithValidatorAndCapture(planpb.Query_SELECT, ctx, stmt.(*tree.Select), false, false,
			nil, func(bindCtx *BindContext) { builder = bindCtx.builder }, false, "", zeroScalarExecutable, nil, true, nil)
		require.NoError(t, err)
		require.NotNil(t, builder)
		return p.GetQuery(), builder
	}
	main, mainBuilder := planWithHints("runtimeFilter=1," + lateGroupFetchOff)
	late, lateBuilder := planWithHints("runtimeFilter=1")
	require.False(t, lateGroupFetchApplied(late))
	require.Equal(t, lateGroupFetchPlanText(main), lateGroupFetchPlanText(late))
	// The enabled rule allocated a scan tag before discovering the exact
	// runtime filter was disabled. Its alias must disappear along with the scan.
	fetchTag := lateBuilder.nextBindTag
	require.Equal(t, mainBuilder.nextBindTag+1, fetchTag)
	require.Contains(t, slices.Collect(maps.Values(mainBuilder.scanTableAliasByTag)), "c")
	require.Equal(t, mainBuilder.scanTableAliasByTag, lateBuilder.scanTableAliasByTag)
	require.NotContains(t, lateBuilder.scanTableAliasByTag, fetchTag)
	require.NotContains(t, lateBuilder.tag2NodeID, fetchTag)
	require.NotContains(t, lateBuilder.tag2Table, fetchTag)
}

// The sort above the fetch keeps the session's sort spill threshold.
func TestLateGroupFetchSortSpillMem(t *testing.T) {
	late := lateGroupFetchTPCHPlanVars(t, lateGroupFetchTPCHQuery(t, 10), 10, "", map[string]any{"sort_spill_mem": int64(1 << 20)})
	require.True(t, lateGroupFetchApplied(late))
	root := late.Nodes[late.Steps[0]]
	upper := late.Nodes[root.Children[0]]
	require.Equal(t, int64(1<<20), lateGroupFetchMainSort(late).SpillMem)
	require.Equal(t, int64(1<<20), upper.SpillMem)
}
