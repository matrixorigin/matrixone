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

package frontend

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineR5FrontendBuiltins(t *testing.T) {
	for _, form := range []string{"%s", "`%s`", "rdb.%s"} {
		builtin := form == "%s"
		sleep := fmt.Sprintf(form, "sleep")
		for _, arg := range []string{"5", "?"} {
			sql := "select " + sleep + "(" + arg + ")"
			t.Run(sql, func(t *testing.T) {
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				require.Equal(t, builtin, isStandaloneSleep(stmt))
			})
		}
		concat := fmt.Sprintf(form, "concat")
		t.Run(concat, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "set session group_concat_max_len="+concat+"(10)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			assignments, err := migrationSetAssignmentsForReplay(stmt.(*tree.SetVar), false)
			if builtin {
				require.NoError(t, err)
				require.Len(t, assignments, 1)
			} else {
				require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
				require.Nil(t, assignments)
			}
		})
		abs := fmt.Sprintf(form, "abs")
		t.Run(abs, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "select "+abs+"(v)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			t.Run("row_local", func(t *testing.T) { require.Equal(t, builtin, rowLocalExpr(expr, true)) })
			t.Run("rewrite_merge", func(t *testing.T) { require.Equal(t, builtin, rewriteExprIsMergeSafe(expr)) })
		})
	}
}
