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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestSemanticKeyIdentifierBoundaries(t *testing.T) {
	for _, pair := range [][2]string{
		{"a.`b.c`", "`a.b`.c"},
		{"sum(a.`b.c`)", "sum(`a.b`.c)"},
		{"sum(a.`b.c`) over ()", "sum(`a.b`.c) over ()"},
		{"`id + 1`", "id + 1"},
		{"`1`", "1"},
		{"`null`", "null"},
		{"`true`", "true"},
		{"`false`", "false"},
		{"a.`b``.c`", "`a.b```.c"},
	} {
		stmt := mustParseStmt(t, t.Context(), "select "+pair[0]+", "+pair[1])
		exprs := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs
		left, right := windowExprAstKey(exprs[0].Expr), windowExprAstKey(exprs[1].Expr)
		require.NotEqual(t, left, right, pair[0])
		require.Equal(t, semanticAstDisplayName(left), semanticAstDisplayName(right))
		stmt.Free()
	}
}

func TestSemanticKeyRollupCountGuard(t *testing.T) {
	stmt := mustParseStmt(t, t.Context(), "select count(*)")
	defer stmt.Free()
	parsed := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	guard := groupingSetBranchHaving(nil, true).Expr.(*tree.ComparisonExpr)
	require.Equal(t, semanticAstKey(parsed), semanticAstKey(guard.Left))
}

func TestSampleRejectsEquivalentGroupingColumn(t *testing.T) {
	for _, groups := range []string{"n.N_REGIONKEY, n.n_regionkey", "n.N_REGIONKEY"} {
		_, err := runOneStmt(newTestOptimizer(t), t,
			"select n.n_name, sample(n.n_regionkey, 1 rows) from nation n group by n.n_name, "+groups)
		require.ErrorContains(t, err, "cannot sample the group by column")
	}
	mustPlanSQL(t, "select n.n_name, sample(n.n_regionkey, 1 rows) from nation n group by n.n_name")
}

func TestCorrelatedGroupedColumnCase(t *testing.T) {
	for _, sql := range []string{
		"select (select n_name) from nation o group by o.N_NAME",
		"select (select o.n_name) from nation o group by o.N_NAME",
		"select (select n_name) from nation o group by N_NAME",
		"select (select (select o.n_name) group by o.N_NAME) from nation o",
	} {
		mustPlanSQL(t, sql)
	}
}

func TestGroupingSetRewrittenColumnIdentity(t *testing.T) {
	builder, ctx := genBuilderAndCtx(t)
	binding := ctx.bindingByTable["bind_select"]
	delete(ctx.bindingByTable, binding.table)
	binding.table = builder.compCtx.DefaultDatabase() + ".rewritten"
	ctx.bindingByTable[binding.table] = binding
	ctx.remapOption = &tree.RewriteOption{}
	id := tree.NewUnresolvedColName("a")
	qualified := tree.NewUnresolvedName(tree.NewCStr("rewritten", 1), tree.NewCStr("a", 1))
	clause := &tree.GroupByClause{
		Apart:            true,
		GroupByExprsList: []tree.Exprs{{id, tree.NewUnresolvedColName("b")}, {qualified}},
		GroupingSet:      tree.Exprs{qualified},
	}
	_, err := builder.bindGroupBy(ctx, clause, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []bool{true, false}, ctx.groupingFlag)
}
