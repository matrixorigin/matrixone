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
	"sort"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/stretchr/testify/require"
)

// planAggregatesAndFinalizers returns the aggregate names of every AGG node,
// sorted, and the number of _avg_from_sum calls anywhere in the plan.
func planAggregatesAndFinalizers(query *planpb.Query) ([]string, int) {
	var aggs []string
	finalizers := 0
	var count func(*planpb.Expr)
	count = func(expr *planpb.Expr) {
		if f := expr.GetF(); f != nil {
			if f.Func.ObjName == "_avg_from_sum" {
				finalizers++
			}
			for _, arg := range f.Args {
				count(arg)
			}
		}
	}
	for nodeID := range cteReachablePlanNodes(query) {
		node := query.Nodes[nodeID]
		if node.NodeType == planpb.Node_AGG {
			for _, agg := range node.AggList {
				aggs = append(aggs, agg.GetF().Func.ObjName)
			}
		}
		for _, list := range [][]*planpb.Expr{node.ProjectList, node.FilterList} {
			for _, expr := range list {
				count(expr)
			}
		}
		for _, order := range node.OrderBy {
			count(order.Expr)
		}
	}
	sort.Strings(aggs)
	return aggs, finalizers
}

func TestSplitAvgAggregatesPlan(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sql        string
		aggs       []string
		finalizers int
	}{
		{"tpch q1", `select l_returnflag, l_linestatus,
			sum(l_quantity), sum(l_extendedprice),
			sum(l_extendedprice * (1 - l_discount)),
			avg(l_quantity), avg(l_extendedprice), avg(l_discount), count(*)
			from lineitem where l_shipdate <= date '1998-09-02'
			group by l_returnflag, l_linestatus order by l_returnflag, l_linestatus`,
			// avg(l_discount) gets a sum(l_discount); count(*) serves all three.
			[]string{"starcount", "sum", "sum", "sum", "sum"}, 3},
		{"scalar aggregate", `select sum(l_quantity), avg(l_quantity), count(*) from lineitem`,
			[]string{"starcount", "sum"}, 1},
		// AVG(BIGINT) divides exactly, but the split would add or reuse a
		// SUM(BIGINT), which the Sirius export declines.
		{"bigint column", `select sum(l_orderkey), avg(l_orderkey), count(*) from lineitem`,
			[]string{"avg", "starcount", "sum"}, 0},
		// Each consumer of the slot would finalize AVG again.
		{"avg in having and order by", `select l_returnflag, sum(l_quantity), count(*) from lineitem
			group by l_returnflag having avg(l_quantity) > 1 order by avg(l_quantity)`,
			[]string{"avg", "starcount", "sum"}, 0},
		{"avg in select and having", `select l_returnflag, avg(l_quantity), count(*) from lineitem
			group by l_returnflag having avg(l_quantity) > 1`,
			[]string{"avg", "starcount"}, 0},
		{"avg in having", `select l_returnflag, sum(l_quantity), count(*) from lineitem
			group by l_returnflag having avg(l_quantity) > 1`,
			[]string{"starcount", "sum"}, 1},
		{"avg in order by", `select l_returnflag, sum(l_quantity), count(*) from lineitem
			group by l_returnflag order by avg(l_quantity)`,
			[]string{"starcount", "sum"}, 1},
		// The sort reads the slot itself, not the projected column.
		{"avg in select and order by", `select l_returnflag, avg(l_quantity), count(*) from lineitem
			group by l_returnflag order by avg(l_quantity)`,
			[]string{"avg", "starcount"}, 0},
		{"nullable column with its count", `select sum(sal), avg(sal), count(sal) from constraint_test.emp`,
			[]string{"count", "sum"}, 1},
		{"sum added beside a reused count", `select avg(l_quantity), count(*) from lineitem`,
			[]string{"starcount", "sum"}, 1},
		{"different column", `select sum(l_tax), avg(l_quantity), count(*) from lineitem`,
			[]string{"starcount", "sum", "sum"}, 1},
		// AVG(INT32) keeps a native int64 sum, not one exact division of SUM's
		// result by the count: it stays whole, even beside its SUM.
		{"int32 with its sum", `select sum(l_partkey), avg(l_partkey), count(*) from lineitem`,
			[]string{"avg", "starcount", "sum"}, 0},
		{"int32 without its sum", `select avg(l_partkey), count(*) from lineitem`,
			[]string{"avg", "starcount"}, 0},
		// Adding a count would turn one executor into two.
		{"missing count", `select sum(l_quantity), avg(l_quantity) from lineitem`,
			[]string{"avg", "sum"}, 0},
		{"standalone avg", `select l_returnflag, avg(l_quantity) from lineitem group by l_returnflag`,
			[]string{"avg"}, 0},
		// count(*) also counts the rows where a nullable column is NULL.
		{"nullable column with count star", `select sum(sal), avg(sal), count(*) from constraint_test.emp`,
			[]string{"avg", "starcount", "sum"}, 0},
		// A left join can make a NOT NULL column NULL in the aggregate input.
		{"outer join input", `select sum(l_quantity), avg(l_quantity), count(*)
			from orders left join lineitem on o_orderkey = l_orderkey`,
			[]string{"avg", "starcount", "sum"}, 0},
		{"distinct avg", `select sum(l_quantity), avg(distinct l_quantity), count(*) from lineitem`,
			[]string{"avg", "starcount", "sum"}, 0},
		// Sharing an expression's sum would evaluate the expression twice.
		{"expression argument", `select sum(l_quantity + 1), avg(l_quantity + 1), count(*) from lineitem`,
			[]string{"avg", "starcount", "sum"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			aggs, finalizers := planAggregatesAndFinalizers(p.GetQuery())
			require.Equal(t, tc.aggs, aggs)
			require.Equal(t, tc.finalizers, finalizers)
		})
	}
}

// TestSplitAvgAggregatesNamesSums checks that EXPLAIN can name the SUM a
// finalizer reads, both a written one and one the rewrite added.
func TestSplitAvgAggregatesNamesSums(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		`select sum(l_quantity), avg(l_quantity), avg(l_discount), count(*) from lineitem`)
	require.NoError(t, err)
	var names []string
	query := p.GetQuery()
	for nodeID := range cteReachablePlanNodes(query) {
		for _, expr := range query.Nodes[nodeID].ProjectList {
			if f := expr.GetF(); f != nil && f.Func.ObjName == "_avg_from_sum" {
				names = append(names, f.Args[0].GetCol().GetName())
			}
		}
	}
	sort.Strings(names)
	require.Equal(t, []string{"sum(lineitem.l_discount)", "sum(lineitem.l_quantity)"}, names)
}

// TestAvgSplitsAsDivision: the planner splits only an AVG that the Sirius
// export can send as a decimal division. AVG over DECIMAL(38,30) has result
// scale 34, above the division's 30, so it stays whole; DECIMAL(38,26) has
// scale 30 and splits.
func TestAvgSplitsAsDivision(t *testing.T) {
	for _, tc := range []struct {
		arg      types.Type
		avgScale int32
		splits   bool
	}{
		{types.New(types.T_decimal128, 38, 30), 34, false},
		{types.New(types.T_decimal128, 38, 26), 30, true},
		{types.New(types.T_decimal64, 15, 2), 6, true},
		// SUM widens to Decimal256 where AVG's result stays Decimal128.
		{types.New(types.T_decimal64, 18, 0), 4, false},
		// AVG(BIGINT) divides exactly, but its SUM(BIGINT) is declined.
		{types.T_int64.ToType(), 4, false},
	} {
		require.Equal(t, tc.avgScale, aggexec.AvgReturnType([]types.Type{tc.arg}).Scale, tc.arg.String())
		require.Equal(t, tc.splits, AvgSplitsAsDivision(tc.arg), tc.arg.String())
	}
}
