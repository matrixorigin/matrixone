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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestDirectInsertSetOperationSources(t *testing.T) {
	tests := []struct {
		name     string
		operator string
		nodeType planpb.Node_NodeType
	}{
		{name: "union all", operator: "union all", nodeType: planpb.Node_UNION_ALL},
		{name: "union distinct", operator: "union", nodeType: planpb.Node_UNION},
		{name: "intersect", operator: "intersect", nodeType: planpb.Node_INTERSECT},
		{name: "intersect all", operator: "intersect all", nodeType: planpb.Node_INTERSECT_ALL},
		{name: "except", operator: "except", nodeType: planpb.Node_MINUS},
		{name: "minus", operator: "minus", nodeType: planpb.Node_MINUS},
		{name: "except all", operator: "except all", nodeType: planpb.Node_MINUS_ALL},
		{name: "minus all", operator: "minus all", nodeType: planpb.Node_MINUS_ALL},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			stmt, err := parsers.ParseOne(
				context.Background(),
				dialect.MYSQL,
				"insert into nation select * from nation "+test.operator+" select * from nation2",
				1,
			)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)

			insertStmt, ok := stmt.(*tree.Insert)
			require.True(t, ok)
			require.IsType(t, &tree.UnionClause{}, insertStmt.Rows.Select)

			logicPlan, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			require.True(t, insertPlanHasNodeType(logicPlan, test.nodeType))
		})
	}
}

func TestParenthesizedInsertSetOperationSourceRemainsSupported(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"insert into nation (select * from nation union all select * from nation2)",
		1,
	)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)

	insertStmt, ok := stmt.(*tree.Insert)
	require.True(t, ok)
	require.IsType(t, &tree.ParenSelect{}, insertStmt.Rows.Select)

	logicPlan, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	require.True(t, insertPlanHasNodeType(logicPlan, planpb.Node_UNION_ALL))
}

func TestLegacyDirectInsertSetOperationSource(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"insert into nation select * from nation union all select * from nation2",
		1,
	)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)

	logicPlan, err := buildInsert(stmt.(*tree.Insert), mock.CurrentContext(), false, false)
	require.NoError(t, err)
	require.True(t, insertPlanHasNodeType(logicPlan, planpb.Node_UNION_ALL))
}

func TestParenthesizedInsertSourcePreservesOuterLock(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
			"insert into nation (select * from nation union all select * from nation2)", 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		insert := stmt.(*tree.Insert)
		// Exercise the binding boundary directly: the SQL grammar does not
		// accept a trailing FOR UPDATE on a parenthesized UNION.
		insert.Rows.SelectLockInfo = &tree.SelectLockInfo{LockType: tree.SelectLockForUpdate}
		if legacy {
			_, err = buildInsert(insert, mock.CurrentContext(), false, false)
		} else {
			_, err = BuildPlan(mock.CurrentContext(), insert, false, nil)
		}
		require.ErrorContains(t, err, "not support select union for update", "legacy=%t", legacy)
	}
}

func TestParenthesizedInsertCTEPaginationKeepsRewrite(t *testing.T) {
	const insert = `/*+ {"rewrites":{"tpch.dept":"select 7 as rewritten_value"}} */
		insert into constraint_test.emp (sal) `
	const source = `(with w as (select rewritten_value from tpch.dept)
		(select rewritten_value from w limit 2) limit 1)`
	for _, query := range []string{source, "(" + source + ")"} {
		mock := NewMockOptimizer(true, newPlanTestProcess(t))
		p, err := runOneStmtWithRewriteHints(mock, t, insert+query)
		require.NoError(t, err, query)
		require.True(t, p.GetQuery().GetHasTableRewrite(), query)
	}
}

func TestDirectInsertSetOperationReportsBranchWidthError(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(
		context.Background(),
		dialect.MYSQL,
		"insert into nation select * from nation union all select n_nationkey from nation2",
		1,
	)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)

	_, err = BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.ErrorContains(t, err, "SELECT statements have different number of columns")
}

func insertPlanHasNodeType(logicPlan *Plan, nodeType planpb.Node_NodeType) bool {
	if logicPlan == nil || logicPlan.GetQuery() == nil {
		return false
	}
	for _, node := range logicPlan.GetQuery().Nodes {
		if node.NodeType == nodeType {
			return true
		}
	}
	return false
}

// A set materializes byte strings before assignment. In particular, neither
// UTF-8 rune length nor CHAR padding may change the visible binary payload.
func TestSetOperationMaterializesBinaryCharacterResults(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		wantWidth   int32
	}{
		{"UTF-8 bytes", "select 0xc3a9 union all select 0x00", 2},
		{"trailing space", "select 0x31 union select 0x3120", 2},
		{"NULL", "select null union all select 0xc3a9", 2},
		{"bit literals", "select b'00110001' union all select b'00110010'", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, tc.query)
			require.NoError(t, err)
			set := lastSetOperationNode(p.GetQuery())
			require.NotNil(t, set)
			require.Len(t, set.ProjectList, 1)
			got := set.ProjectList[0].Typ
			require.Equal(t, int32(types.T_varbinary), got.Id)
			require.Equal(t, uint32(types.CharsetBinary), got.Charset)
			require.Equal(t, tc.wantWidth, got.Width)
			require.False(t, got.PadSpace)
		})
	}
}

func TestParenthesizedPaginationOrderSubqueryKeepsPhysicalScan(t *testing.T) {
	const inner = "(with sort_direction as (select 1 as dir) select i from (select 1 as i, 10 as k, 0 as column_0 union all select 2, 20, 0) src)"
	const pick = "insert into constraint_test.emp (empno) " + inner + " order by i * (with pick as ("
	const finish = ") select column_0 from pick) limit 1"
	const values = "values row(-1), row(1)"
	const byDirection = " order by column_0 * (select max(dir) from sort_direction) desc limit 1"
	const byColumn = " order by column_0 limit 1"
	const localWith = "with sort_direction as (select -1 as dir) "
	const local = localWith + "(" + values + ")"
	const carryOrder = " order by column_0 * (select max(dir) from sort_direction) * k desc limit 1"
	const carryPick = inner + " order by i * (with pick as ("
	for _, tc := range []struct {
		name, sql string
		wantScans int
	}{
		{"values_order", "insert into constraint_test.emp (empno) " + inner +
			" order by i * (with pick as (values row(-1), row(1) order by column_0 * " +
			"(select max(dir) from sort_direction) desc limit 1) select column_0 from pick) limit 1", 1},
		{"values_order_carry", inner + " order by i * (with pick as (values row(-1), row(1) order by column_0 * " +
			"(select max(dir) from sort_direction) * k desc limit 1) select column_0 from pick) limit 1", 1},
		{"parenthesized_values_order_carry", inner + " order by i * (with pick as ((values row(-1), row(1)) order by column_0 * " +
			"(select max(dir) from sort_direction) * k desc limit 1) select column_0 from pick) limit 1", 1},
		{"nested_values_order_carry", inner + " order by i * (with pick as (((values row(-1), row(1))) order by column_0 * " +
			"(select max(dir) from sort_direction) * k desc limit 1) select column_0 from pick) limit 1", 1},
		{"values_order_outside_cte", carryPick + "(" + local + ")" + carryOrder + finish, 1},
		{"order_outside_terminal_cte", pick + "(" + localWith + "select -1 as column_0)" + byDirection + finish, 1},
		{"values_order_with_local_cte", carryPick + local + carryOrder + finish, 0},
		{"two_pages", pick + "(" + values + byDirection + ")" + byColumn + finish, 1},
		{"three_pages", pick + "((" + values + byDirection + ")" + byColumn + ")" + byColumn + finish, 1},
		{"middle_page", pick + "((" + values + byColumn + ")" + byDirection + ")" + byColumn + finish, 1},
		{"inner_with_shields_inner", pick + "(" + local + byDirection + ")" + byColumn + finish, 0},
		{"inner_with_leaves_outer", pick + "(" + local + byColumn + ")" + byDirection + finish, 1},
		{"derived_alias_carry", "with src as (select * from (select 10 as old_key, 1 as i union all select 20, 2) as d(k, i)) " +
			"insert into constraint_test.emp (empno) (with sort_direction as (select 1 as dir) select i from src) " +
			"order by k * (select max(dir) from sort_direction) limit 1", 1},
		{"first_with_wrapper", "with other_direction as (select 0 as dir) " + inner +
			" order by i * (select max(dir) from sort_direction) limit 1", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			mock.ctxt.tables["sort_direction"] = &planpb.TableDef{
				Name: "sort_direction",
				Cols: []*planpb.ColDef{{Name: "dir", Typ: planpb.Type{Id: int32(types.T_int32)}}},
			}
			mock.ctxt.objects["sort_direction"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "sort_direction"}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)

			p, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			scans := 0
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == planpb.Node_TABLE_SCAN && node.GetObjRef().GetObjName() == "sort_direction" {
					scans++
				}
			}
			require.Equal(t, tc.wantScans, scans)
		})
	}
}

func TestPaginationCTEStarHeadings(t *testing.T) {
	const hidden = "(select 0 as __mo_filepath) as h"
	const tail = " cross join (select 1 as i, 10 as k union all select 2, 20) as src)" +
		" order by k * (select max(dir) from sort_direction) limit 1"
	const page = "(with sort_direction as (select -1 as dir) select j.*, src.i from j" + tail
	const shadow = "(with sort_direction as (select -1 as dir), q as (select 9 as v), r as (select * from q) " +
		"select j.*, src.i from (with q as (select 0 as __mo_filepath) select * from r) as j" + tail
	for _, tc := range []struct {
		name, sql string
		want      []string
	}{
		{"shadow", shadow, []string{"v", "i"}},
		{"bare", "with j as (select *, 0 as __mo_filepath from " + hidden + ") " + page, []string{"i"}},
		{"qualified", "with j as (select h.*, 0 as __mo_filepath from " + hidden + ") " + page, []string{"i"}},
		{"empty", "with j as (select * from " + hidden + ") " + page, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.tables["sort_direction"] = &planpb.TableDef{
				Name: "sort_direction",
				Cols: []*planpb.ColDef{{Name: "dir", Typ: planpb.Type{Id: int32(types.T_int32)}}},
			}
			mock.ctxt.objects["sort_direction"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "sort_direction"}
			p, err := runOneStmt(mock, t, tc.sql)
			if tc.want == nil {
				require.ErrorContains(t, err, "No tables used")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, p.GetQuery().Headings)
		})
	}
}

func TestPageScalarValuesFreeNames(t *testing.T) {
	rowColumn := tree.NewUnresolvedColName("column_0")
	localColumn := tree.NewUnresolvedColName("column_0")
	qualifiedColumn := tree.NewUnresolvedColName("column_0")
	qualifiedColumn.NumParts = 2
	qualifiedColumn.CStrParts[1] = tree.NewCStr("src", 1)
	sortKey := tree.NewUnresolvedColName("k")
	limitKey := tree.NewUnresolvedColName("lim")
	rows := []tree.Exprs{{rowColumn}}
	orders := tree.OrderBy{{Expr: localColumn}, {Expr: qualifiedColumn}, {Expr: sortKey}}
	for _, tc := range []struct {
		name            string
		stmt            tree.SelectStatement
		free, uncertain []*tree.UnresolvedName
	}{
		{"statement", &tree.ValuesStatement{Rows: rows, OrderBy: orders}, []*tree.UnresolvedName{rowColumn, qualifiedColumn, sortKey}, nil},
		{"clause", &tree.Select{Select: &tree.ValuesClause{Rows: rows}, OrderBy: orders}, []*tree.UnresolvedName{rowColumn, qualifiedColumn, sortKey}, nil},
		{"wrapped_statement", &tree.Select{
			Select: &tree.ValuesStatement{Rows: rows}, OrderBy: orders, Limit: &tree.Limit{Count: limitKey},
		}, []*tree.UnresolvedName{rowColumn, qualifiedColumn, sortKey, limitKey}, nil},
		{"statement_two_pages", &tree.Select{
			Select:  &tree.ValuesStatement{Rows: rows, OrderBy: orders, Limit: &tree.Limit{Count: limitKey}},
			OrderBy: tree.OrderBy{{Expr: localColumn}, {Expr: sortKey}}, Limit: &tree.Limit{Offset: qualifiedColumn},
		}, []*tree.UnresolvedName{rowColumn, qualifiedColumn, sortKey, limitKey, sortKey, qualifiedColumn}, nil},
		{"uneven_width", &tree.ValuesStatement{Rows: []tree.Exprs{{rowColumn}, {}}, OrderBy: orders},
			[]*tree.UnresolvedName{rowColumn}, []*tree.UnresolvedName{localColumn, qualifiedColumn, sortKey}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var free, uncertain []*tree.UnresolvedName
			visitPageScalarFreeNames(tc.stmt, nil, nil, make(map[string]struct{}),
				func(ref *tree.UnresolvedName) { free = append(free, ref) },
				func(ref *tree.UnresolvedName) { uncertain = append(uncertain, ref) })
			require.Equal(t, tc.free, free)
			require.Equal(t, tc.uncertain, uncertain)
			require.Same(t, rowColumn, free[0])
		})
	}
}

func TestPageScalarWrappedFreeNames(t *testing.T) {
	for _, tc := range []struct {
		name, sql       string
		free, uncertain []string
	}{
		{"values", "(values row(row_key)) order by column_0, k limit lim offset off_key",
			[]string{"row_key", "k", "lim", "off_key"}, nil},
		{"nested_values", "((values row(row_key))) order by column_0, k limit lim",
			[]string{"row_key", "k", "lim"}, nil},
		{"values_outside_with", "(with q as (select cte_key as v) (values row(row_key))) order by column_0, k, (select v from q)",
			[]string{"row_key", "k", "v"}, nil},
		{"values_with", "with q as (select cte_key as v) (values row(row_key)) order by column_0, k, (select v from q)",
			[]string{"row_key", "k", "cte_key"}, nil},
		{"values_two_pages", "(values row(1) order by column_0, k limit inner_lim) order by column_0, k limit outer_lim",
			[]string{"k", "inner_lim", "k", "outer_lim"}, nil},
		{"values_scoped_pages", "(with q as (select cte_key as v) (values row(1)) order by column_0, (select v from q) limit 1) " +
			"order by column_0, (select v from q) limit 1", []string{"cte_key", "v"}, nil},
		{"select_two_pages", "(select 1 as a order by a, k limit 1) order by a, k limit outer_lim",
			[]string{"k"}, []string{"a", "k", "outer_lim"}},
		{"select_two_wrappers", "((select 1 as a from owned) order by k limit inner_lim) order by k limit outer_lim",
			nil, []string{"k", "inner_lim", "k", "outer_lim"}},
		{"select_owned_inner", "(select 1 as a from owned order by k limit 1) order by k limit 1",
			nil, []string{"k"}},
		{"union_two_pages", "(select 1 as a union all select 2 order by k limit inner_lim) order by k limit outer_lim",
			nil, []string{"k", "inner_lim", "k", "outer_lim"}},
		{"wrapped_select", "(select 1 as a from owned) order by a * k limit lim",
			nil, []string{"a", "k", "lim"}},
		{"wrapped_union", "(select 1 as a from owned union all select 2 as a) order by a * k limit lim",
			nil, []string{"a", "k", "lim"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			reserved := make(map[string]struct{})
			var free, uncertain []string
			ctes := 0
			visitPageScalarFreeNames(stmt.(tree.SelectStatement), nil, func(te tree.TableExpr, withs []*tree.With) []string {
				table := te.(*tree.AliasedTableExpr).Expr.(*tree.TableName)
				if table.ObjectName == "owned" {
					return []string{"k"}
				}
				require.Equal(t, tree.Identifier("q"), table.ObjectName)
				if tc.name == "values_outside_with" || tc.name == "values_scoped_pages" && ctes == 1 {
					require.Empty(t, withs)
					ctes++
					return []string{"other"}
				}
				require.Len(t, withs, 1)
				require.Equal(t, tree.Identifier("q"), withs[0].CTEs[0].Name.Alias)
				ctes++
				return []string{"v"}
			}, reserved, func(ref *tree.UnresolvedName) {
				free = append(free, ref.ColName())
			}, func(ref *tree.UnresolvedName) {
				uncertain = append(uncertain, ref.ColName())
			})
			require.Equal(t, tc.free, free)
			require.Equal(t, tc.uncertain, uncertain)
			if strings.Contains(tc.sql, "column_0") {
				require.Contains(t, reserved, "column_0")
			}
			if tc.name == "values_with" || tc.name == "values_outside_with" {
				require.Equal(t, 1, ctes)
			} else if tc.name == "values_scoped_pages" {
				require.Equal(t, 2, ctes)
			}
		})
	}
}
