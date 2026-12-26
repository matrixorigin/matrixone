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
)

func TestMySQLRoutineR4SlidingCount(t *testing.T) {
	for _, tc := range []struct {
		call string
		want types.T
	}{
		{"CoUnT(x)", types.T_int64},
		{"`count`(x)", types.T_int32},
		{"db.count(x)", types.T_int32},
	} {
		t.Run(tc.call, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select "+tc.call, 1)
			require.NoError(t, err)
			defer stmt.Free()
			expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			ctx := &BindContext{sliding: true, times: []*Expr{{Typ: Type{Id: int32(types.T_int32)}}}}
			projected, err := makeTimeWindowProjectionExpr(t.Context(), ctx, expr, 0)
			require.NoError(t, err)
			require.Equal(t, tc.want, types.T(projected.Typ.Id))
		})
	}
}

func TestMySQLRoutineR4InRange(t *testing.T) {
	for _, flag := range []string{"0", "cast(0 as tinyint unsigned)"} {
		t.Run(flag, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
				"create function f(x varchar(32)) returns int begin declare j json; set j=x; return in_range(length(j),2,1,"+flag+"); end", 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = CompileSQLRoutine(t.Context(), stmt.(*tree.CreateFunction), "")
			require.ErrorContains(t, err, "unused assignment")
		})
	}
}
