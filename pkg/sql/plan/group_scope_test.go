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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// Bind through HAVING so a successful plan alone cannot hide a wrong scope.
func bindGroupScope(t *testing.T, builder *QueryBuilder, parent *BindContext, sql string) (*BindContext, []*Expr, error) {
	t.Helper()
	stmt := mustParseStmt(t, t.Context(), sql)
	t.Cleanup(stmt.Free)
	ctx := NewBindContext(builder, parent)
	ctx.groupTag = builder.genNewBindTag()
	ctx.aggregateTag = builder.genNewBindTag()
	ctx.projectTag = builder.genNewBindTag()
	clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
	_, _, _, _, _, _, predicates, err := builder.bindSelectClause(ctx, clause, nil, nil, nil, nil, 0, false, false, false)
	return ctx, predicates, err
}

func TestCorrelatedGroupBySelectScope(t *testing.T) {
	builder := newSelectBuilder(t)
	outer, _, err := bindGroupScope(t, builder, nil, "select a from select_test.bind_select o")
	require.NoError(t, err)
	middle, _, err := bindGroupScope(t, builder, outer, "select a from select_test.bind_select m")
	require.NoError(t, err)
	for _, tc := range []struct {
		sql           string
		depth, column int32
	}{
		{"select o.a as x group by a", 2, 0},
		{"select o.a group by (A)", 2, 0},
		{"select o.a as x, o.b as a group by a", 2, 1},
		{"select o.a + 1 as x group by a", 1, 0},
		{"select o.a as x group by m.a", 1, 0},
		{"select m.a, a group by a", 1, 0},
	} {
		ctx, _, err := bindGroupScope(t, builder, middle, tc.sql)
		require.NoError(t, err, tc.sql)
		require.Len(t, ctx.groups, 1)
		corr := ctx.groups[0].GetCorr()
		require.NotNil(t, corr)
		require.Equal(t, tc.depth, corr.Depth, tc.sql)
		require.Equal(t, tc.column, corr.ColPos, tc.sql)
	}
	for _, sql := range []string{
		"select o.a, a group by a",
		"select a, o.a group by a",
	} {
		_, _, err := bindGroupScope(t, builder, middle, sql)
		require.ErrorContains(t, err, "ambiguous", sql)
	}
	local, _, err := bindGroupScope(t, builder, middle, "select o.a as x from select_test.bind_select l group by a")
	require.NoError(t, err)
	require.Equal(t, local.bindingByTable["l"].tag, local.groups[0].GetCol().RelPos)
}

func TestCorrelatedHavingGroupScope(t *testing.T) {
	builder := newSelectBuilder(t)
	outer, _, err := bindGroupScope(t, builder, nil, "select a from select_test.bind_select o")
	require.NoError(t, err)
	for _, predicate := range []string{
		"is null", "is unknown", "is not unknown", "is true", "is not true", "is false", "is not false",
	} {
		t.Run(predicate, func(t *testing.T) {
			ctx, predicates, err := bindGroupScope(t, builder, outer,
				"select o.a as b, o.b as bb group by o.a, o.b having b "+predicate)
			require.NoError(t, err)
			require.Len(t, predicates, 1)
			// Truth predicates can cast the numeric group key to BOOL.
			col := unwrapColOrCastCol(predicates[0].GetF().Args[0])
			require.NotNil(t, col)
			require.Equal(t, ctx.groupTag, col.RelPos)
			require.Equal(t, int32(1), col.ColPos)
		})
	}
	ctx, predicates, err := bindGroupScope(t, builder, outer,
		"select o.a from select_test.bind_select l group by o.a having a is null")
	require.NoError(t, err)
	require.Len(t, predicates, 1)
	col := predicates[0].GetF().Args[0].GetCol()
	require.NotNil(t, col)
	require.Equal(t, ctx.groupTag, col.RelPos)
	require.Zero(t, col.ColPos)
	_, _, err = bindGroupScope(t, builder, outer, "select o.a from select_test.bind_select l group by o.a, l.a having a is null")
	require.ErrorContains(t, err, "ambiguous")
	_, _, err = bindGroupScope(t, builder, outer, "select o.a from select_test.bind_select l group by o.a, l.a having a is unknown")
	require.ErrorContains(t, err, "ambiguous")
	_, _, err = bindGroupScope(t, builder, outer, "select o.a from select_test.bind_select l group by o.a having l.a is null")
	require.ErrorContains(t, err, "must appear in the GROUP BY clause")

	// A truth test inside an aggregate still reads the local input.
	ctx, _, err = bindGroupScope(t, builder, outer,
		"select count(a is true) from select_test.bind_select l group by o.a having count(a is true) > 0")
	require.NoError(t, err)
	require.Len(t, ctx.aggregates, 1)
	input := unwrapColOrCastCol(ctx.aggregates[0].GetF().Args[0].GetF().Args[0])
	require.NotNil(t, input)
	require.Equal(t, ctx.bindingByTable["l"].tag, input.RelPos)

	// Window inputs retain source scope even when both columns are grouped.
	ctx, _, err = bindGroupScope(t, builder, outer,
		"select o.a from select_test.bind_select l group by o.a, l.a having row_number() over (order by a is true) > 0")
	require.NoError(t, err)
	require.Len(t, ctx.windows, 1)
	order := ctx.windows[0].GetW().OrderBy[0].Expr
	col = unwrapColOrCastCol(order.GetF().Args[0])
	require.NotNil(t, col)
	require.Equal(t, ctx.groupTag, col.RelPos)
	require.Equal(t, int32(1), col.ColPos)
}

func TestCorrelatedHavingProjectedColumn(t *testing.T) {
	builder := newSelectBuilder(t)
	outer, _, err := bindGroupScope(t, builder, nil, "select a from select_test.bind_select o")
	require.NoError(t, err)
	for _, sql := range []string{
		"select o.a group by o.b having a is null",
		"select o.a from select_test.bind_select l group by o.b having a is not unknown",
		"select o.a as x group by o.b having x is null",
	} {
		ctx, predicates, err := bindGroupScope(t, builder, outer, sql)
		require.NoError(t, err, sql)
		require.Empty(t, ctx.aggregates)
		corr := predicates[0].GetF().Args[0].GetCorr()
		require.NotNil(t, corr)
		require.Equal(t, outer.bindingByTable["o"].tag, corr.RelPos)
		require.Zero(t, corr.ColPos)
	}
	for _, sql := range []string{
		"select o.a group by o.b having sum(o.a) > 0",
		"select o.a group by o.b having sum(o.a) is unknown",
		"select sum(o.a) as x group by o.b having x > 0",
	} {
		_, _, err := bindGroupScope(t, builder, outer, sql)
		require.ErrorContains(t, err, "correlated columns in aggregate function", sql)
	}
}

func TestCorrelatedHavingProcedureLocal(t *testing.T) {
	builder, outer := procedureGroupingContext(t, types.T_int64)
	ctx, predicates, err := bindGroupScope(t, builder, outer,
		"select bind_select.x group by bind_select.x having x is not null and bind_select.x is null")
	require.NoError(t, err)
	require.Len(t, predicates, 2)
	require.Equal(t, StoredProcedureVariablePrefix+"x", predicates[0].GetF().Args[0].GetV().GetName())
	require.Equal(t, ctx.groupTag, predicates[1].GetF().Args[0].GetCol().GetRelPos())
}
