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
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func rangeExistsTestContext(t *testing.T, outerRows, innerRows float64, oid types.T) *groupingSetStatsCompilerContext {
	t.Helper()
	mock := NewMockCompilerContext(true, newPlanTestProcess(t))
	ctx := &groupingSetStatsCompilerContext{MockCompilerContext: mock, statsCache: NewStatsCache()}
	for i, name := range []string{"range_outer", "range_inner"} {
		id := uint64(341240 + i)
		key := plan.Type{Id: int32(oid)}
		cols := []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}, Primary: true},
			{Name: "k", Typ: key},
			{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid), NotNullable: true}, Hidden: true},
		}
		mock.objects[name] = &plan.ObjectRef{Obj: int64(id), ObjName: name, DbName: "tpch", SchemaName: "tpch"}
		mock.tables[name] = &plan.TableDef{TblId: id, Name: name, DbName: "tpch", Cols: cols,
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}, PkeyColId: 0},
			Name2ColIndex: map[string]int32{"id": 0, "k": 1, catalog.Row_ID: 2}}
		rows := []float64{outerRows, innerRows}[i]
		if rows > 0 {
			stats := NewStatsInfo()
			stats.TableName, stats.TableCnt = name, rows
			stats.NdvMap["id"] = rows
			ctx.statsCache.Set(id, stats)
		}
	}
	return ctx
}

const rangeExistsQuery = "SELECT COUNT(*), SUM(q.k) FROM range_outer q WHERE EXISTS (SELECT 1 FROM range_inner t WHERE "

func rangeExistsTestPlan(t *testing.T, ctx CompilerContext, sql string) []*plan.Node {
	t.Helper()
	stmt, err := mysql.ParseOne(context.Background(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	return reachableFlattenSubqueryNodes(p.GetQuery())
}

func assertRangeExistsPlan(t *testing.T, nodes []*plan.Node, extremum int32, op int32, innerSlot int) {
	t.Helper()
	byID := make(map[int32]*plan.Node)
	scans := make(map[string]int)
	var extrema []*plan.Node
	var joins []*plan.Node
	var filters []*plan.Node
	for _, node := range nodes {
		byID[node.NodeId] = node
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			scans[node.ObjRef.ObjName]++
		case plan.Node_JOIN:
			joins = append(joins, node)
		case plan.Node_FILTER:
			filters = append(filters, node)
		case plan.Node_AGG:
			for _, expr := range node.AggList {
				if IsBuiltinFunction(expr.GetF(), function.MIN, function.MAX) {
					extrema = append(extrema, node)
				}
			}
		}
	}
	require.Equal(t, map[string]int{"range_outer": 1, "range_inner": 1}, scans)
	require.Len(t, extrema, 1)
	agg := extrema[0]
	require.Empty(t, agg.GroupBy)
	require.Len(t, agg.AggList, 1)
	require.True(t, IsBuiltinFunction(agg.AggList[0].GetF(), extremum))
	require.False(t, agg.AggList[0].Typ.NotNullable)
	require.EqualValues(t, 1, agg.Stats.Outcnt)
	require.Len(t, agg.Children, 1)
	require.Equal(t, "range_inner", byID[agg.Children[0]].GetObjRef().GetObjName())

	require.Len(t, joins, 1)
	join := joins[0]
	require.Equal(t, plan.Node_LEFT, join.JoinType)
	require.Empty(t, join.OnList)
	require.Len(t, join.Children, 2)
	require.Equal(t, "range_outer", byID[join.Children[0]].GetObjRef().GetObjName())
	require.Equal(t, agg.NodeId, join.Children[1])

	require.Len(t, filters, 1)
	filter := filters[0]
	require.Equal(t, []int32{join.NodeId}, filter.Children)
	require.Len(t, filter.FilterList, 1)
	cmp := filter.FilterList[0]
	require.False(t, cmp.Typ.NotNullable)
	require.True(t, IsBuiltinFunction(cmp.GetF(), op))
	require.Len(t, cmp.GetF().Args, 2)
	require.NotNil(t, cmp.GetF().Args[innerSlot].GetCol())
	require.False(t, cmp.GetF().Args[innerSlot].Typ.NotNullable)
}

func TestRangeExistsExtremumPlan(t *testing.T) {
	for _, tc := range []struct {
		name, predicate string
		extremum, op    int32
		innerSlot       int
	}{
		{"greater", "t.k > q.k", function.MAX, function.GREAT_THAN, 0},
		{"greater_equal", "t.k >= q.k", function.MAX, function.GREAT_EQUAL, 0},
		{"less", "t.k < q.k", function.MIN, function.LESS_THAN, 0},
		{"less_equal", "t.k <= q.k", function.MIN, function.LESS_EQUAL, 0},
		{"swapped_greater", "q.k > t.k", function.MIN, function.GREAT_THAN, 1},
		{"swapped_greater_equal", "q.k >= t.k", function.MIN, function.GREAT_EQUAL, 1},
		{"swapped_less", "q.k < t.k", function.MAX, function.LESS_THAN, 1},
		{"swapped_less_equal", "q.k <= t.k", function.MAX, function.LESS_EQUAL, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := rangeExistsTestContext(t, 8192, 8192, types.T_int64)
			nodes := rangeExistsTestPlan(t, ctx, rangeExistsQuery+tc.predicate+")")
			assertRangeExistsPlan(t, nodes, tc.extremum, tc.op, tc.innerSlot)
		})
	}
	t.Run("unsigned_stream", func(t *testing.T) {
		ctx := rangeExistsTestContext(t, 512, 512, types.T_uint64)
		nodes := rangeExistsTestPlan(t, ctx, "select q.k, 1 from range_outer q where exists (select t.k from range_inner t where t.k > q.k)")
		assertRangeExistsPlan(t, nodes, function.MAX, function.GREAT_THAN, 0)
	})
	t.Run("nonnullable_key", func(t *testing.T) {
		ctx := rangeExistsTestContext(t, 8192, 8192, types.T_int64)
		nodes := rangeExistsTestPlan(t, ctx, rangeExistsQuery+"t.id > q.id)")
		assertRangeExistsPlan(t, nodes, function.MAX, function.GREAT_THAN, 0)
	})
	t.Run("just_above_threshold", func(t *testing.T) {
		ctx := rangeExistsTestContext(t, 461, 476, types.T_int64)
		nodes := rangeExistsTestPlan(t, ctx, rangeExistsQuery+"t.k > q.k)")
		assertRangeExistsPlan(t, nodes, function.MAX, function.GREAT_THAN, 0)
	})
}

func TestRangeExistsExtremumReject(t *testing.T) {
	const direct = rangeExistsQuery + "t.k > q.k)"
	const exists = "exists (select 1 from range_inner t where t.k > q.k)"
	for _, tc := range []struct {
		name, query          string
		oid                  types.T
		outerRows, innerRows float64
		checkSemi            bool
	}{
		{name: "outer_filter", query: direct + " AND q.id > 1"},
		{name: "inner_filter", query: rangeExistsQuery + "t.k > q.k AND t.id > 1)"},
		{name: "outer_or", query: direct + " OR q.id > 1"},
		{name: "inner_or", query: rangeExistsQuery + "t.k > q.k OR t.id > 1)"},
		{name: "not_exists", query: "select q.k from range_outer q where not " + exists},
		{name: "projected", query: "select " + exists + " from range_outer q"},
		{name: "outer_limit", query: direct + " LIMIT 1"},
		{name: "outer_order", query: "select q.k from range_outer q where " + exists + " order by q.k"},
		{name: "distinct_count", query: "select count(distinct q.k) from range_outer q where " + exists},
		{name: "varchar_count", query: "select count(q.payload) from range_outer q where " + exists, checkSemi: true},
		{name: "sum_expression", query: "select sum(q.k + 1) from range_outer q where " + exists},
		{name: "outer_expression", query: "select q.k + 1 from range_outer q where " + exists},
		{name: "different_integer_types", query: rangeExistsQuery + "t.id > q.k)", oid: types.T_uint64},
		{name: "float", query: direct, oid: types.T_float64},
		{name: "equality", query: rangeExistsQuery + "t.k = q.k)"},
		{name: "in", query: "select q.k from range_outer q where q.k in (select t.k from range_inner t)"},
		{name: "any", query: "select q.k from range_outer q where q.k < any (select t.k from range_inner t)"},
		{name: "computed_inner_key", query: rangeExistsQuery + "t.k + 1 > q.k)"},
		{name: "inner_cast", query: rangeExistsQuery + "cast(t.k as unsigned) > q.k)"},
		{name: "having", query: direct + " HAVING count(*) > 1"},
		{name: "small_outer", outerRows: 5, innerRows: 8192, checkSemi: true},
		{name: "unknown_inner", outerRows: 8192, checkSemi: true},
		{name: "capacity_bound", outerRows: 8192, innerRows: math.MaxUint32, checkSemi: true},
		{name: "below_threshold", outerRows: 459, innerRows: 476, checkSemi: true},
		{name: "at_threshold", outerRows: 460, innerRows: 476, checkSemi: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.query == "" {
				tc.query = direct
			} else {
				tc.outerRows, tc.innerRows = 8192, 8192
			}
			if tc.oid == 0 {
				tc.oid = types.T_int64
			}
			ctx := rangeExistsTestContext(t, tc.outerRows, tc.innerRows, tc.oid)
			if tc.name == "varchar_count" {
				outer := ctx.tables["range_outer"]
				outer.Name2ColIndex["payload"] = int32(len(outer.Cols))
				outer.Cols = append(outer.Cols, &plan.ColDef{
					Name: "payload", Typ: plan.Type{Id: int32(types.T_varchar), Width: 65535},
				})
			}
			semi := 0
			for _, node := range rangeExistsTestPlan(t, ctx, tc.query) {
				for _, agg := range node.AggList {
					require.False(t, IsBuiltinFunction(agg.GetF(), function.MIN, function.MAX))
				}
				if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_SEMI {
					semi++
				}
			}
			if tc.checkSemi {
				require.Equal(t, 1, semi)
			}
		})
	}
}

func TestRangeExistsExtremumGuard(t *testing.T) {
	const sql = "select q.k from range_outer q where exists (select 1 from range_inner t where t.k > q.k)"
	for _, mode := range []string{"hint", "session_cap", "marker_output", "stale_join", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx := rangeExistsTestContext(t, 8192, 8192, types.T_int64)
			builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, true)
			builder.zeroScalarPolicy = zeroScalarExecutable
			t.Cleanup(builder.finishPlanningInput)
			if mode == "hint" {
				ctx.SetContext(context.WithValue(ctx.GetContext(), defines.OptimizerHints{}, "subqueryPredicatePlanning=1"))
				builder.parseOptimizeHints()
			}
			stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			root, err := builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
			require.NoError(t, err)
			builder.qry.Steps = []int32{root}
			if mode == "hint" {
				require.Nil(t, builder.captureRangeExists(root))
				return
			}
			candidate := builder.captureRangeExists(root)
			require.NotNil(t, candidate)
			switch mode {
			case "session_cap":
				builder.sessionSelectLimitMayStopEarly = true
				require.Nil(t, builder.captureRangeExists(root))
			case "marker_output":
				semi := builder.qry.Nodes[candidate.semi]
				project := builder.qry.Nodes[root]
				project.ProjectList[0] = &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_bool)},
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: semi.BindingTags[0]}},
				}
				require.Nil(t, builder.captureRangeExists(root))
			case "stale_join":
				before := builder.qry.String()
				require.NoError(t, builder.rewriteRangeExists(root, candidate))
				require.Equal(t, before, builder.qry.String())
			case "cancel":
				canceled, cancel := context.WithCancel(ctx.GetContext())
				cancel()
				ctx.SetContext(canceled)
				require.ErrorIs(t, builder.rewriteRangeExists(root, candidate), context.Canceled)
			}
		})
	}
}

func TestRangeExistsExtremumTransition(t *testing.T) {
	ctx := rangeExistsTestContext(t, 8192, 8192, types.T_int64)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, true)
	builder.zeroScalarPolicy = zeroScalarExecutable
	t.Cleanup(builder.finishPlanningInput)
	stmt, err := mysql.ParseOne(ctx.GetContext(), rangeExistsQuery+"t.k > q.k)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	root, err := builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
	require.NoError(t, err)
	builder.qry.Steps = []int32{root}
	for _, node := range builder.qry.Nodes {
		if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_MARK {
			for _, arg := range node.OnList[0].GetF().Args {
				arg.GetCol().DbName = "tpch"
			}
			inner := builder.qry.Nodes[node.Children[1]]
			for _, expr := range inner.ProjectList {
				if col := expr.GetCol(); col != nil {
					col.DbName, col.TblName = "tpch", "range_inner"
				}
			}
		}
	}
	candidate := builder.captureRangeExists(root)
	require.NotNil(t, candidate, "WHERE still directly owns a range MARK")
	builder.skipStats = false
	budget := uint64(maxCompositePointBytes)
	root, _, err = builder.optimizeFilters(root, &budget)
	require.NoError(t, err)
	semi := builder.qry.Nodes[candidate.semi]
	require.Equal(t, plan.Node_SEMI, semi.JoinType)
	require.Equal(t, []int32{candidate.semi}, builder.qry.Nodes[candidate.parent].Children)
	for _, id := range []int32{candidate.outer, candidate.inner} {
		rows, known := builder.rangeExistsRows(id)
		require.True(t, known)
		require.EqualValues(t, 8192, rows)
	}
	require.NoError(t, builder.rewriteRangeExists(root, candidate))
	require.NotEqual(t, []int32{candidate.semi}, builder.qry.Nodes[candidate.parent].Children)
}
