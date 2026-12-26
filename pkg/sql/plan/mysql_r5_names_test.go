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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineR5PlanBuiltins(t *testing.T) {
	for _, form := range []string{"%s", "`%s`", "rdb.%s"} {
		builtin := form == "%s"
		nullif := fmt.Sprintf(form, "nullif")
		t.Run(nullif, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "load data infile 'data.csv' into table t fields terminated by ',' set c="+nullif+"(c,1)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			param := stmt.(*tree.Load).Param
			original := param.Tail.Assignments[0].Expr
			err = InitNullMap(param, NewMockCompilerContext(true))
			if builtin {
				require.NoError(t, err)
				require.Equal(t, []string{"1"}, param.NullMap["c"])
				require.Nil(t, param.Tail.Assignments[0].Expr)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
				require.Empty(t, param.NullMap)
				require.Same(t, original, param.Tail.Assignments[0].Expr)
			}
		})
		for _, name := range []string{"concat", "mo_ctl"} {
			call := fmt.Sprintf(form, name)
			t.Run("limit0_"+call, func(t *testing.T) {
				stmt, err := mysql.ParseOne(t.Context(), "select "+call+"(v) from t limit 0", 1)
				require.NoError(t, err)
				defer stmt.Free()
				sel := stmt.(*tree.Select)
				require.Equal(t, builtin && name == "concat", zeroLimitScalarSourceSafe(sel, &BindContext{}))
				require.Equal(t, builtin && name == "mo_ctl", zeroLimitScalarHasControlFunction(sel))
			})
		}
		lower := fmt.Sprintf(form, "lower")
		t.Run(lower, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "create table t (s varchar(20), key (("+lower+"(s))))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			table := stmt.(*tree.CreateTable)
			rewritten, hidden := lowerIndexColumns(table)
			require.Equal(t, builtin, rewritten != table)
			require.Equal(t, builtin, len(hidden) > 0)
		})
	}
}

func TestMySQLRoutineR5LoadAssignments(t *testing.T) {
	for _, set := range []string{"c = nullif(c,1), d = rdb.nullif(d,2)", "c = 1, d = `nullif`(d,2)", "c = 1 + rdb.nullif(c,1)"} {
		t.Run(set, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "load data infile 'data.csv' into table t set "+set, 1)
			require.NoError(t, err)
			defer stmt.Free()
			param := stmt.(*tree.Load).Param
			err = InitNullMap(param, NewMockCompilerContext(true))
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.Empty(t, param.NullMap)
			for _, a := range param.Tail.Assignments {
				require.NotNil(t, a.Expr)
			}
		})
	}
}
