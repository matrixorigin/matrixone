// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// aggOverScan plans a query of the TPC-H tables and returns its first
// aggregation that reads a table scan. lineitem has the key (l_orderkey,
// l_linenumber), orders has one key column.
func aggOverScan(t *testing.T, sql string) (agg, scan *plan.Node) {
	ctx := plan2.NewMockOptimizer(testutil.NewPlanProcess(t)).CurrentContext()
	statements, err := mysql.Parse(context.Background(), sql, 1)
	require.NoError(t, err)
	defer statements[0].Free()
	built, err := plan2.BuildPlan(ctx, statements[0], false, nil)
	require.NoError(t, err)
	nodes := built.GetQuery().Nodes
	for _, node := range nodes {
		if node.NodeType == plan.Node_AGG && nodes[node.Children[0]].NodeType == plan.Node_TABLE_SCAN {
			scan = nodes[node.Children[0]]
			if len(scan.TableDef.Pkey.Names) > 1 {
				// The mock catalog has its own name for the packed key.
				scan.TableDef.Pkey.PkeyColName = catalog.CPrimaryKeyColName
			}
			// As before every compilation.
			rule.NewConstantFold(false).Apply(node, nil, ctx.GetProcess())
			return node, scan
		}
	}
	t.Fatal("no aggregation over a table scan")
	return nil, nil
}

func TestGroupHavingOfScanShapes(t *testing.T) {
	type condition struct {
		op       table_scan.RunAggregateOp
		column   string
		scale    int32
		cmp      table_scan.RunCompareOp
		constant int64
	}
	for _, tc := range []struct {
		sql  string
		cond *condition // nil: the scan cannot apply it
	}{
		{"select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > 300", &condition{table_scan.RunSum, "l_quantity", 2, table_scan.RunGreater, 300}},
		{"select l_orderkey from lineitem group by l_orderkey having 300 < sum(l_quantity)", &condition{table_scan.RunSum, "l_quantity", 2, table_scan.RunGreater, 300}},
		{"select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) >= -5", &condition{table_scan.RunSum, "l_quantity", 2, table_scan.RunGreaterEqual, -5}},
		{"select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > 100 + 200 and sum(l_quantity) / 2 > 3", &condition{table_scan.RunSum, "l_quantity", 2, table_scan.RunGreater, 300}},
		{"select l_orderkey from lineitem group by l_orderkey having sum(l_partkey) = 180", &condition{table_scan.RunSum, "l_partkey", 0, table_scan.RunEqual, 180}},
		{"select l_orderkey from lineitem group by l_orderkey having count(*) < 3", &condition{table_scan.RunCount, "", 0, table_scan.RunLess, 3}},
		{"select l_orderkey from lineitem group by l_orderkey having count(l_partkey) in (3)", &condition{table_scan.RunCount, "", 0, table_scan.RunEqual, 3}},
		{"select l_orderkey from lineitem group by l_orderkey having starcount(l_partkey) > 1", &condition{table_scan.RunCount, "", 0, table_scan.RunGreater, 1}},
		{"select l_orderkey from lineitem group by l_orderkey having max(l_partkey) > 2", &condition{table_scan.RunMax, "l_partkey", 0, table_scan.RunGreater, 2}},
		{"select l_orderkey from lineitem group by l_orderkey having min(l_partkey) >= 99999999999", &condition{table_scan.RunMin, "l_partkey", 0, table_scan.RunGreaterEqual, 99999999999}},
		{"select l_orderkey from lineitem group by l_orderkey having max(l_quantity) < 5", &condition{table_scan.RunMax, "l_quantity", 2, table_scan.RunLess, 5}},
		{"select l_orderkey from lineitem group by l_orderkey having max(l_quantity) > 1e3", &condition{table_scan.RunMax, "l_quantity", 2, table_scan.RunGreater, 1000}},
		{"select l_orderkey, max(l_shipdate) from lineitem where l_partkey > 5 group by l_orderkey having count(*) < 3", &condition{table_scan.RunCount, "", 0, table_scan.RunLess, 3}},
		{sql: "select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > 300.555"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having sum(l_partkey) > 2.5"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > null"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having not count(*) = 2"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having count(*) <> 2"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) - min(l_quantity) > 3 or count(l_partkey) = 2"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) / 2 > 3 and sum(l_quantity) > 300"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having cast(max(l_partkey) as decimal(20,0)) > 2"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having cast(sum(l_quantity) as signed) > 2"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > max(l_partkey)"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having l_orderkey > 5 and rand() > 2"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having count(distinct l_partkey) > 3"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having sum(l_quantity * l_discount) > 3"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having max(l_comment) > 'a'"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having bit_xor(l_partkey) > 3"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having max(l_shipdate) > '1995-01-01'"},
		{sql: "select l_orderkey from lineitem group by l_orderkey having starcount(l_partkey + 9223372036854775806) > 1"},
		{sql: "select l_orderkey, starcount(l_partkey + 9223372036854775806) from lineitem group by l_orderkey having sum(l_quantity) > 300"},
		{sql: "select l_orderkey, max(l_comment) from lineitem group by l_orderkey having count(*) > 3"},
		{sql: "select l_orderkey, sum(l_quantity) from lineitem group by l_orderkey"},
		{sql: "select l_partkey from lineitem group by l_partkey having sum(l_quantity) > 300"},
		{sql: "select l_linenumber from lineitem group by l_linenumber having sum(l_quantity) > 300"},
		{sql: "select l_orderkey from lineitem group by l_orderkey, l_linenumber having sum(l_quantity) > 300"},
		{sql: "select l_orderkey from lineitem group by l_orderkey with rollup having sum(l_quantity) > 300"},
		{sql: "select l_orderkey + 0 from lineitem group by l_orderkey + 0 having sum(l_quantity) > 300"},
		{sql: "select o_orderkey from orders group by o_orderkey having sum(o_totalprice) > 300"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			agg, scan := aggOverScan(t, tc.sql)
			spec := groupHavingOfScan(agg, scan)
			if tc.cond == nil {
				require.Nil(t, spec)
				return
			}
			require.NotNil(t, spec)
			require.Equal(t, "l_orderkey", scan.TableDef.Cols[spec.Key].Name)
			column := slices.IndexFunc(scan.TableDef.Cols, func(col *plan.ColDef) bool { return col.Name == tc.cond.column })
			want, ok := table_scan.NewRunCondition(tc.cond.op, column, tc.cond.scale, tc.cond.cmp, types.Decimal128{B0_63: uint64(tc.cond.constant), B64_127: uint64(tc.cond.constant >> 63)}, 0)
			require.True(t, ok)
			require.Equal(t, want, spec.Cond)
		})
	}
}

// A scan that computes anything itself must not lose an error of it.
func TestGroupHavingNeedsPlainScanColumns(t *testing.T) {
	agg, scan := aggOverScan(t, "select l_orderkey from lineitem group by l_orderkey having count(*) < 3")
	require.NotNil(t, groupHavingOfScan(agg, scan))
	scan.ProjectList = append(scan.ProjectList, agg.AggList[0])
	require.Nil(t, groupHavingOfScan(agg, scan))
}

func TestExactConstant(t *testing.T) {
	minus5 := types.Decimal128{B0_63: math.MaxUint64 - 4, B64_127: math.MaxUint64}
	for _, tc := range []struct {
		typ   types.Type
		lit   *plan.Literal
		want  types.Decimal128
		scale int32
		ok    bool
	}{
		{types.T_int8.ToType(), &plan.Literal{Value: &plan.Literal_I8Val{I8Val: -5}}, minus5, 0, true},
		{types.T_int16.ToType(), &plan.Literal{Value: &plan.Literal_I16Val{I16Val: -5}}, minus5, 0, true},
		{types.T_int32.ToType(), &plan.Literal{Value: &plan.Literal_I32Val{I32Val: -5}}, minus5, 0, true},
		{types.T_int64.ToType(), &plan.Literal{Value: &plan.Literal_I64Val{I64Val: -5}}, minus5, 0, true},
		{types.T_uint8.ToType(), &plan.Literal{Value: &plan.Literal_U8Val{U8Val: 5}}, types.Decimal128{B0_63: 5}, 0, true},
		{types.T_uint16.ToType(), &plan.Literal{Value: &plan.Literal_U16Val{U16Val: 5}}, types.Decimal128{B0_63: 5}, 0, true},
		{types.T_uint32.ToType(), &plan.Literal{Value: &plan.Literal_U32Val{U32Val: 5}}, types.Decimal128{B0_63: 5}, 0, true},
		{types.T_uint64.ToType(), &plan.Literal{Value: &plan.Literal_U64Val{U64Val: math.MaxUint64}}, types.Decimal128{B0_63: math.MaxUint64}, 0, true},
		{types.New(types.T_decimal64, 15, 2), &plan.Literal{Value: &plan.Literal_Decimal64Val{Decimal64Val: &plan.Decimal64{A: -5}}}, minus5, 2, true},
		{types.New(types.T_decimal128, 38, 2), &plan.Literal{Value: &plan.Literal_Decimal128Val{Decimal128Val: &plan.Decimal128{A: -5, B: -1}}}, minus5, 2, true},
		{types.T_int64.ToType(), &plan.Literal{Isnull: true}, types.Decimal128{}, 0, false},
		{types.T_float64.ToType(), &plan.Literal{Value: &plan.Literal_Dval{Dval: 5}}, types.Decimal128{}, 0, false},
		{types.T_date.ToType(), &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 5}}, types.Decimal128{B0_63: 5}, 0, false},
	} {
		value, scale, ok := exactConstant(&plan.Expr{Typ: plan2.MakePlan2Type(&tc.typ), Expr: &plan.Expr_Lit{Lit: tc.lit}})
		require.Equal(t, tc.ok, ok, "%s", tc.typ)
		require.Equal(t, tc.want, value, "%s", tc.typ)
		require.Equal(t, tc.scale, scale, "%s", tc.typ)
	}
}

// A filter above the scan removes rows after the scan has counted them, so the
// scan must not decide about groups.
func TestApplyHavingInScanNeedsTheScanAsRoot(t *testing.T) {
	agg, scan := aggOverScan(t, "select l_orderkey from lineitem group by l_orderkey having count(*) < 3")
	c := NewMockCompile(t)
	source := table_scan.NewArgument()
	defer source.Release()
	s := newScope(Remote)
	s.DataSource = &Source{node: scan}
	s.setRootOperator(source)
	restrict := filter.NewArgument()
	defer restrict.Release()
	above := newScope(Remote)
	above.DataSource = &Source{node: scan}
	other := table_scan.NewArgument()
	defer other.Release()
	above.setRootOperator(other)
	above.setRootOperator(restrict)

	c.applyHavingInScan(agg, scan, s, nil)
	c.applyHavingInScan(agg, scan, above, nil)
	require.NotNil(t, source.GroupHaving)
	require.True(t, s.DataSource.markKeyRuns)
	require.Nil(t, other.GroupHaving)
	require.False(t, above.DataSource.markKeyRuns)

	// A local shuffle needs the keys of the dropped groups to find their buckets.
	require.False(t, source.GroupHaving.SendKeys)
	local := shuffle.NewArgument()
	defer local.Release()
	c.applyHavingInScan(agg, scan, s, local)
	require.True(t, source.GroupHaving.SendKeys)

	copied := dupOperator(source, 0, 1).(*table_scan.TableScan)
	defer copied.Release()
	require.Same(t, source.GroupHaving, copied.GroupHaving)
}
