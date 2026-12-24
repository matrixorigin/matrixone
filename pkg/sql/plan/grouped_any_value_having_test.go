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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestGroupedAnyValueHaving(t *testing.T) {
	const grouped = "select c from bvt_test1.t1 group by c having "
	const target = grouped + "any_value(c) > 0"
	for _, tc := range []struct {
		name, sql string
		rewritten bool
	}{
		{"direct", target, true},
		{"ordered", target + " order by c", true},
		{"qualified alias", "select t.c as d from bvt_test1.t1 t group by t.c having any_value(t.c) > -1 order by d", true},
		{"outer aggregate", "select count(*), coalesce(sum(c),0) from (" + target + ") q", true},
		{"wrapper", grouped + "any_value(c+1) > 0", false},
		{"non-key", grouped + "any_value(b) > 0", false},
		{"non-bigint", "select n_name from nation group by n_name having any_value(n_name) > 0", false},
		{"volatile", grouped + "any_value(c) > rand()", false},
		{"fallible", grouped + "any_value(c) > 1 div c", false},
		{"cast", grouped + "any_value(c) > cast(0 as signed)", false},
		{"decimal", grouped + "any_value(c) > 0.0", false},
		{"compound", grouped + "any_value(c) > 0 and any_value(c) < 100", false},
		{"limit", target + " limit 2", false},
		{"extra order reference", target + " order by any_value(c)", false},
		{"extra select", "select c, any_value(c) a from bvt_test1.t1 group by c having any_value(c) > 0", false},
		{"two keys", "select c from bvt_test1.t1 group by b,c having any_value(c) > 0", false},
		{"rollup", "select c from bvt_test1.t1 group by c with rollup having any_value(c) > 0", false},
		{"cte", "with q as (" + target + ") select c from q", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true, newPlanTestProcess(t))
			logical, err := runOneStmt(opt, t, tc.sql)
			require.NoError(t, err)
			var groupedKeys int
			var anyValue, postFilter, scanFilter bool
			visitGroupedCountPlan(logical.GetQuery(), func(node *plan.Node) {
				if node.NodeType == plan.Node_AGG {
					groupedKeys += len(node.GroupBy)
					for _, expr := range node.AggList {
						anyValue = anyValue || IsBuiltinFunction(expr.GetF(), function.ANY_VALUE)
					}
					postFilter = postFilter || len(node.FilterList) != 0
				}
				if node.NodeType == plan.Node_FILTER {
					postFilter = true
				}
				if node.NodeType == plan.Node_TABLE_SCAN {
					for _, expr := range node.FilterList {
						scanFilter = scanFilter || IsBuiltinFunction(expr.GetF(), function.GREAT_THAN)
					}
				}
			})
			require.Equal(t, !tc.rewritten, anyValue)
			require.Equal(t, !tc.rewritten, postFilter)
			require.Equal(t, tc.rewritten, scanFilter)
			if tc.rewritten {
				require.Equal(t, 1, groupedKeys)
				if tc.name != "outer aggregate" {
					columns := GetResultColumnsFromPlan(logical)
					require.Len(t, columns, 1)
					require.Equal(t, int32(types.T_int64), columns[0].Typ.Id)
				}
			}
		})
	}
}

func TestGroupedAnyValueHavingPreservesSingletonGroup(t *testing.T) {
	for _, tc := range []struct {
		name, key string
	}{
		{"primary key", "a"},
		{"not null unique index", "c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(true, newPlanTestProcess(t))
			table := opt.ctxt.tablesByQualifiedName[mockQualifiedTableName("bvt_test1", "t1")]
			require.NotNil(t, table)
			pos, found := tableColumnPosition(table, tc.key)
			require.True(t, found)
			if tc.key == "c" {
				table.TableType = catalog.SystemOrdinaryRel
				table.Cols[pos].Typ.NotNullable = true
				table.Cols[pos].Default.NullAbility = false
				table.Indexes = append(table.Indexes, &plan.IndexDef{
					IndexName: "unique_c", IndexTableName: "__mo_index_unique_c",
					Parts: []string{"c"}, Unique: true, TableExist: true,
				})
			}
			hasProof := false
			for _, proof := range sqlEqualityCompatibleScanUniqueKeys(table) {
				hasProof = hasProof || len(proof.columnPositions) == 1 && proof.columnPositions[0] == pos
			}
			require.True(t, hasProof)
			prefix := "select " + tc.key + " from bvt_test1.t1 group by " + tc.key + " having any_value("
			queryPlan, err := runOneStmt(opt, t, prefix+tc.key+") > 0")
			require.NoError(t, err)
			agg := firstReachableNode(queryPlan.GetQuery(), plan.Node_AGG)
			require.NotNil(t, agg)
			require.Len(t, agg.GroupBy, 1)
			require.Len(t, agg.AggList, 1)
			require.True(t, IsBuiltinFunction(agg.AggList[0].GetF(), function.ANY_VALUE))

			// For signed BIGINT keys, >= 1 accepts exactly the same rows as
			// > 0 and keeps the existing grouped ANY_VALUE plan.
			control, err := runOneStmt(opt, t, prefix+tc.key+") >= 1")
			require.NoError(t, err)
			controlAgg := firstReachableNode(control.GetQuery(), plan.Node_AGG)
			require.NotNil(t, controlAgg)
			require.Len(t, controlAgg.GroupBy, 1)
			require.Len(t, controlAgg.AggList, 1)
			require.True(t, IsBuiltinFunction(controlAgg.AggList[0].GetF(), function.ANY_VALUE))
			asserted := GetResultColumnsFromPlan(queryPlan)[0]
			expected := GetResultColumnsFromPlan(control)[0]
			require.Equal(t, expected.OriginTblName, asserted.OriginTblName)
			require.Equal(t, expected.OriginName, asserted.OriginName)
			require.Equal(t, expected.Primary, asserted.Primary)
			require.Equal(t, expected.Unique, asserted.Unique)
		})
	}
}

func TestGroupedAnyValueHavingRejectsDistinctAST(t *testing.T) {
	stmts, err := mysql.Parse(t.Context(), "select c from bvt_test1.t1 group by c having any_value(c) > 0", 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	clause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	call := clause.Having.Expr.(*tree.ComparisonExpr).Left.(*tree.FuncExpr)

	bound := BindContext{groups: []*Expr{{}}, aggregates: []*Expr{{}}}
	bound.recordGroupedAnyValueHaving(clause.GroupBy, clause.Having)
	require.True(t, bound.groupedAnyValueHaving)

	// The SQL parser rejects DISTINCT in ANY_VALUE. Exercise the independent
	// rule guard directly with the same AST marked DISTINCT.
	call.Type = tree.FUNC_TYPE_DISTINCT
	bound.groupedAnyValueHaving = false
	bound.recordGroupedAnyValueHaving(clause.GroupBy, clause.Having)
	require.False(t, bound.groupedAnyValueHaving)
}
