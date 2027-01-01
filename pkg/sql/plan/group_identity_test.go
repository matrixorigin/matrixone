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

func TestCorrelatedRollupColumnIdentity(t *testing.T) {
	builder, outer := genBuilderAndCtx(t)
	outer.binder = NewWhereBinder(builder, outer)
	ctx := NewBindContext(builder, outer)
	id := tree.NewUnresolvedColName("a")
	qualified := tree.NewUnresolvedName(tree.NewCStr("bind_select", 1), tree.NewCStr("a", 1))
	clause := &tree.GroupByClause{
		Apart:            true,
		GroupByExprsList: []tree.Exprs{{qualified, id}, {qualified}},
		GroupingSet:      tree.Exprs{qualified},
	}
	_, err := builder.bindGroupBy(ctx, clause, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []bool{true}, ctx.groupingFlag)
	pos, ok := lookupGroupByAst(ctx, id, semanticAstKey(id))
	require.True(t, ok)
	require.Zero(t, pos)
	// A scalar one level down must read this group's result, including a
	// rolled-up NULL, even though the source belongs to the outer query.
	ctx.groupTag = 23
	ctx.binder = NewProjectionBinder(builder, ctx, nil)
	child := NewBindContext(builder, ctx)
	withDB := func(db string) *tree.UnresolvedName {
		return tree.NewUnresolvedName(tree.NewCStr(db, 1), tree.NewCStr("bind_select", 1), tree.NewCStr("a", 1))
	}
	for _, ref := range []*tree.UnresolvedName{id, qualified, withDB("select_test")} {
		bound, err := NewWhereBinder(builder, child).BindColRef(ref, 0, false)
		require.NoError(t, err)
		require.NotNil(t, bound.GetCorr())
		require.Equal(t, ctx.groupTag, bound.GetCorr().RelPos)
		require.Equal(t, int32(1), bound.GetCorr().Depth)
	}
	// Even an exact spelling cannot override a failed explicit database lookup.
	wrongDB := withDB("wrong_db")
	ctx.groupByAst[semanticAstKey(wrongDB)] = pos
	_, err = NewWhereBinder(builder, child).BindColRef(wrongDB, 0, false)
	require.Error(t, err)

	// The merged value of a FULL JOIN USING is distinct from its first arm.
	outer.outerUsingCols["a"] = []string{"bind_select", "other"}
	_, ok = lookupGroupByAst(ctx, id, semanticAstKey(id))
	require.False(t, ok)
	delete(outer.outerUsingCols, "a")
	// An ambiguous local column must not fall through to the parent.
	ctx.bindingByCol["a"] = nil
	_, ok = lookupGroupByAst(ctx, id, semanticAstKey(id))
	require.False(t, ok)
}

func TestNestedCorrelatedGroupKey(t *testing.T) {
	mustPlanSQL(t, "select (select (select n_regionkey) group by a.n_regionkey) from nation a")
	mustPlanSQL(t, "select (select count(*) from (select (select a.n_regionkey) as k "+
		"group by a.n_regionkey with rollup) x) from nation a")
}
