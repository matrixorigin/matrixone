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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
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

func TestCorrelatedRollupProjectionAlias(t *testing.T) {
	const groupTag, projectTag int32 = 23, 24
	builder, outer := genBuilderAndCtx(t)
	outer.bindingByCol["a"].types[0].NotNullable = true
	outer.binder = NewWhereBinder(builder, outer)
	for _, tc := range []struct {
		projection string
		aliasIdx   int32
		refIdx     int
		wantTag    int32
	}{
		{"a as a", 0, 0, groupTag},      // Self reference.
		{"a, 7 as a", 1, 0, groupTag},   // A later alias is not visible yet.
		{"7 as a, a", 0, 1, projectTag}, // A completed alias still hides the outer column.
	} {
		t.Run(tc.projection, func(t *testing.T) {
			ctx := NewBindContext(builder, outer)
			ctx.groupTag, ctx.projectTag = groupTag, projectTag
			stmt := mustParseStmt(t, t.Context(), "select "+tc.projection+" group by bind_select.a with rollup")
			defer stmt.Free()
			clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
			ctx.aliasMap["a"] = &aliasItem{idx: tc.aliasIdx, astExpr: clause.Exprs[tc.aliasIdx].Expr}
			ctx.aliasFrequency["a"] = 1
			// Bind the grand total, which supplies NULL for the inactive key.
			clause.GroupBy.Apart, clause.GroupBy.Rollup = true, false
			_, err := builder.bindGroupBy(ctx, clause.GroupBy, clause.Exprs, nil, nil)
			require.NoError(t, err)
			require.Equal(t, []bool{false}, ctx.groupingFlag)
			require.NoError(t, bindProjectionList(ctx, NewProjectionBinder(builder, ctx, nil), clause.Exprs))
			ref := ctx.projects[tc.refIdx]
			require.NotNil(t, ref.GetCol())
			require.Equal(t, tc.wantTag, ref.GetCol().RelPos)
			require.Zero(t, ref.GetCol().ColPos)
			if tc.wantTag == ctx.groupTag {
				require.False(t, ref.Typ.NotNullable)
			}
		})
	}
}

func TestNestedCorrelatedGroupKey(t *testing.T) {
	mustPlanSQL(t, "select (select n_regionkey), count(*) from nation a group by (select a.n_regionkey)")
	mustPlanSQL(t, "select (select (select n_regionkey) group by a.n_regionkey) from nation a")
	mustPlanSQL(t, "select (select count(*) from (select (select a.n_regionkey) as k "+
		"group by a.n_regionkey with rollup) x) from nation a")
}

func TestGroupingSetEnumSetColumnIdentity(t *testing.T) {
	mysql := newMySQLSpecialOrderMock(t)
	native, _ := nativeModeOptimizer(t)
	for _, sql := range []string{
		"select t.e, grouping(t.e), count(*) from enum_order_t t group by grouping sets ((t.e, t.id), (t.E))",
		"select t.s, grouping(t.s), count(*) from enum_order_t t group by grouping sets ((t.s, t.id), (t.S))",
	} {
		// Only id is rolled up in the second set. The hidden storage key,
		// when present, must stay active alongside the displayed value.
		q := mustPlan(t, mysql, sql).GetQuery()
		require.Contains(t, collectGroupingFlags(q, q.Steps...), []bool{true, true, false}, sql)
		q = mustPlan(t, native, sql).GetQuery()
		require.Contains(t, collectGroupingFlags(q, q.Steps...), []bool{true, false}, sql)
	}
}

func procedureGroupingContext(t *testing.T, typ types.T) (*QueryBuilder, *BindContext) {
	t.Helper()
	builder, ctx := genBuilderAndCtxWithColumnType(t, typ, "x")
	scopes := []map[string]any{{"x": int64(7)}}
	sysCtx := context.WithValue(t.Context(), defines.VarScopeKey{}, &scopes)
	builder.compCtx.SetContext(context.WithValue(sysCtx, defines.InSp{}, true))
	ctx.binder = NewWhereBinder(builder, ctx)
	return builder, ctx
}

func TestGroupingSetProcedureLocal(t *testing.T) {
	builder, ctx := procedureGroupingContext(t, types.T_enum)
	ctx.bindingByCol["x"].types[0].Enumvalues = "red,blue"
	stmt := mustParseStmt(t, builder.GetContext(), "select x, bind_select.x group by grouping sets ((x, bind_select.x), (x))")
	defer stmt.Free()
	clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
	clause.GroupBy.Apart, clause.GroupBy.GroupingSet = true, clause.GroupBy.GroupByExprsList[1]
	_, err := builder.bindGroupBy(ctx, clause.GroupBy, clause.Exprs, nil, nil)
	require.NoError(t, err)
	require.NoError(t, bindProjectionList(ctx, NewProjectionBinder(builder, ctx, nil), clause.Exprs))
	require.Equal(t, StoredProcedureVariablePrefix+"x", ctx.projects[0].GetV().GetName())
	require.Equal(t, []bool{true, false, false}, ctx.groupingFlag)
	require.Equal(t, int32(1), ctx.projects[1].GetCol().GetColPos())
}

func TestCorrelatedGroupByProcedureLocal(t *testing.T) {
	builder, outer := procedureGroupingContext(t, types.T_int64)
	ctx := NewBindContext(builder, outer)
	ctx.groupTag = 23
	stmt := mustParseStmt(t, builder.GetContext(), "select x, bind_select.x group by bind_select.x")
	defer stmt.Free()
	clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
	_, err := builder.bindGroupBy(ctx, clause.GroupBy, clause.Exprs, nil, nil)
	require.NoError(t, err)
	require.NoError(t, bindProjectionList(ctx, NewProjectionBinder(builder, ctx, nil), clause.Exprs))
	require.Equal(t, StoredProcedureVariablePrefix+"x", ctx.projects[0].GetV().GetName())
	require.Equal(t, ctx.groupTag, ctx.projects[1].GetCol().GetRelPos())
}

func TestCorrelatedRollupEnumSetColumnIdentity(t *testing.T) {
	for _, typ := range []types.T{types.T_enum, types.T_uint64} {
		t.Run(typ.String(), func(t *testing.T) {
			builder, outer := genBuilderAndCtxWithColumnType(t, typ, "k")
			key := outer.bindingByCol["k"].types[0]
			key.Enumvalues, key.NotNullable = "red,blue", true
			outer.binder = NewWhereBinder(builder, outer)
			stmt := mustParseStmt(t, t.Context(), "select k, bind_select.k group by bind_select.k, k with rollup")
			defer stmt.Free()
			clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
			expandRollupGroupByForTest(clause.GroupBy)
			projected := make([]bool, 0, len(clause.GroupBy.GroupByExprsList))
			for _, set := range clause.GroupBy.GroupByExprsList {
				ctx := NewBindContext(builder, outer)
				branch := *clause.GroupBy
				branch.Apart, branch.Rollup, branch.GroupingSet = true, false, set
				_, err := builder.bindGroupBy(ctx, &branch, clause.Exprs, nil, nil)
				require.NoError(t, err)
				require.NoError(t, bindProjectionList(ctx, NewProjectionBinder(builder, ctx, nil), clause.Exprs))
				col := ctx.projects[0].GetCol()
				require.NotNil(t, col)
				require.Equal(t, col, ctx.projects[1].GetCol())
				active := ctx.groupingFlag[col.ColPos]
				require.Equal(t, []bool{active, active}, ctx.groupingFlag)
				projected = append(projected, active)
			}
			// Detail and subtotal both project the key. Only the grand total is NULL.
			require.Equal(t, []bool{true, true, false}, projected)
		})
	}
}

func TestCorrelatedGroupByEnumSetCapture(t *testing.T) {
	mock := newTestOptimizer(t)
	table := registerMockV1IndexDDL(t, mock, 99201, "create table set_rollup (id int primary key, s set('a','b'))")
	declared := table.Cols[table.Name2ColIndex["s"]].Typ
	for _, keys := range []string{"a.s, a.s", "a.s, s"} {
		// The display call and hidden bitmap read one captured SET column.
		q := mustPlan(t, mock, "select (select count(c) from (select s as c group by "+
			keys+" with rollup) d) from set_rollup a").GetQuery()
		require.NoError(t, q.ValidateCorrelation())
		require.Len(t, q.GetCorrelation().GetPrograms(), 1)
		inputs := q.Correlation.Programs[0].InputTypes
		require.Len(t, inputs, 1)
		require.Equal(t, declared.Id, inputs[0].Id)
		require.Equal(t, declared.Enumvalues, inputs[0].Enumvalues)
	}
}
