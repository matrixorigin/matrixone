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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type routineR3NamesContext struct {
	*MockCompilerContext
}

func (c *routineR3NamesContext) ResolveUdf(name string, args []*Expr) (*function.Udf, error) {
	return c.ResolveUdfInDatabase(c.DefaultDatabase(), name, args)
}

func (c *routineR3NamesContext) ResolveUdfInDatabase(db, name string, args []*Expr) (*function.Udf, error) {
	if name == "isnull" && len(args) == 1 {
		// The expanded body deliberately has the same plan shape as ISNULL.
		return &function.Udf{Db: db, Body: "$1 is null", Language: "sql"}, nil
	}
	return nil, nil
}

func TestMySQLRoutineR3AutoIsNull(t *testing.T) {
	for _, tc := range []struct {
		predicate string
		rewrite   bool
	}{
		{"isnull(seq)", true},
		{"`isnull`(seq)", false},
		{"tpch.isnull(seq)", false},
		{"(tpch.`isnull`(seq))", false},
		{"`isnull`(seq) and val=3", false},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			cc := &routineR3NamesContext{newSqlAutoIsNullTestContext(t, int64(1), nil)}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select seq from auto_t where "+tc.predicate, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(cc, stmt, false)
			require.NoError(t, err)
			require.NotNil(t, p.GetQuery())
			require.Equal(t, tc.rewrite, sqlAutoIsNullQueryHasFunction(p.GetQuery(), "last_insert_id"))
			require.Equal(t, !tc.rewrite, sqlAutoIsNullQueryHasFunction(p.GetQuery(), "isnull"))
		})
	}
}

func TestMySQLRoutineR3BuiltinNames(t *testing.T) {
	for _, tc := range []struct {
		call    string
		builtin bool
	}{
		{"name_const('bogus', 7)", true},
		{"`name_const`('bogus', 7)", false},
		{"db.name_const('bogus', 7)", false},
		{"grouping(a)", true},
		{"`grouping`(a)", false},
		{"db.grouping(a)", false},
		{"group_concat(a)", true},
		{"`group_concat`(a)", false},
		{"db.group_concat(a)", false},
	} {
		t.Run(tc.call, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select "+tc.call, 1)
			require.NoError(t, err)
			defer stmt.Free()
			fn := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.FuncExpr)
			switch fn.FuncName.Compare() {
			case "name_const":
				heading, ok := nameConstHeading(fn)
				require.Equal(t, tc.builtin, ok)
				if ok {
					require.Equal(t, "bogus", heading)
				}
			case "grouping":
				require.Equal(t, tc.builtin, containsGroupingFunction(fn))
				protected := protectGroupingFunctionArguments(fn)
				require.Equal(t, tc.builtin, len(protected) > 0)
				restoreProtectedGroupingFunctionArguments(protected)
			case "group_concat":
				_, ok := groupConcatCall(fn)
				require.Equal(t, tc.builtin, ok)
			default:
				t.Fatalf("unexpected call %s", tc.call)
			}
			if fn.FuncName.Compare() != "name_const" {
				state := newRollupWindowRewriteState(nil)
				state.ctx = t.Context()
				expr, ok := rewriteRollupWindowExpr(fn, state)
				require.True(t, ok)
				_, materialized := expr.(*tree.UnresolvedName)
				require.Equal(t, tc.builtin, materialized)
			}
		})
	}
}

func TestMySQLRoutineR3ParentBoundary(t *testing.T) {
	b := &distinctOrderBinder{}
	outer := &BindContext{binder: b, bindingByCol: map[string]*Binding{"id": {tag: 17, colIdByName: map[string]int32{"id": 1}}}, boundCtes: map[string]*CTERef{"t": {}}}
	boundary := &BindContext{parent: outer, sqlUdfArgs: map[string]*Expr{}}
	b.ctx = &BindContext{parent: boundary}
	name := tree.NewUnresolvedColName("id")
	t.Run("order", func(t *testing.T) {
		_, ok := b.sourceColumnIdentity(name)
		require.False(t, ok)
	})
	t.Run("cte", func(t *testing.T) {
		require.False(t, b.ctx.cteInBinding("t"))
	})
	boundary.sqlUdfArgs = nil
	id, ok := b.sourceColumnIdentity(name)
	require.True(t, ok)
	require.Equal(t, [2]int32{17, 1}, id)
	require.True(t, b.ctx.cteInBinding("t"))
}

func TestMySQLRoutineR3CharsetBinding(t *testing.T) {
	for _, oid := range []types.T{types.T_binary, types.T_varbinary, types.T_blob, types.T_varchar, types.T_int64} {
		t.Run(oid.String(), func(t *testing.T) {
			resolved, err := function.GetFunctionByName(t.Context(), "charset", []types.Type{oid.ToType()})
			require.NoError(t, err)
			_, cast := resolved.ShouldDoImplicitTypeCast()
			require.Equal(t, oid == types.T_int64, cast)
		})
	}
}
