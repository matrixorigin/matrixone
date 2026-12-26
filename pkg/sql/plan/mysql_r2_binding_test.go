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

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type routineR2Outer struct {
	Binder
	calls int
}

func (o *routineR2Outer) BindColRef(*tree.UnresolvedName, int32, bool) (*Expr, error) {
	o.calls++
	return &Expr{}, nil
}

func TestMySQLRoutineR2BinderBoundary(t *testing.T) {
	outer := &routineR2Outer{}
	parent := &BindContext{binder: outer}
	boundary := &BindContext{parent: parent, sqlUdfArgs: map[string]*Expr{}}
	b := &baseBinder{sysCtx: t.Context(), ctx: &BindContext{parent: boundary}}
	name := tree.NewUnresolvedColName("id")
	_, err := b.baseBindColRef(name, 0, false)
	require.Zero(t, outer.calls, "never search the caller behind a binderless UDF scope")
	require.Error(t, err)
	boundary.sqlUdfArgs = nil
	_, err = b.baseBindColRef(name, 0, false)
	require.NoError(t, err)
	require.Equal(t, 1, outer.calls)
}

func TestMySQLRoutineR2Limits(t *testing.T) {
	builder := &QueryBuilder{sqlUdfPath: make([]string, 64)}
	b := &baseBinder{sysCtx: t.Context(), builder: builder, ctx: &BindContext{sqlUdfArgs: map[string]*Expr{"x": {}}}}
	_, err := bindFuncExprImplUdf(b, "deep", &function.Udf{Db: "db", Language: "sql", Body: "1"}, nil, nil, 0)
	require.ErrorContains(t, err, "nesting limit")
	builder.sqlUdfCopiedNodes = 1 << 16
	_, err = b.bindSQLUdfArgument(tree.NewUnresolvedColName("x"))
	require.ErrorContains(t, err, "expansion limit")
	require.Zero(t, builder.udfExpansionDepth)
}

func TestMySQLRoutineR2CastTypes(t *testing.T) {
	for _, typ := range []string{"char", "binary"} {
		t.Run(typ, func(t *testing.T) {
			sql := "create function f(x " + typ + ") returns " + typ + " begin declare y " + typ + " default x; return y; end"
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			text, err := CompileSQLRoutine(t.Context(), stmt.(*tree.CreateFunction), "NO_BACKSLASH_ESCAPES")
			require.NoError(t, err)
			require.Contains(t, text, "cast(cast(cast($1 as "+typ+"(1)) as "+typ+"(1)) as "+typ+"(1))")
		})
	}
}
