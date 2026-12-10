// Copyright 2021 Matrix Origin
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

package mysql

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestUnpivotTableFactor(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		mode string
	}{
		{"table", "select u.* from t unpivot (v for k in (a, b)) u", ""},
		{"derived and comments", "select u.* from (select a, b from t) p UnPiVoT /* comment */ (v FOR k IN (a, b)) AS u", ""},
		{"executable comment", "select u.* from t /*!80000 UnPiVoT */ (v for k in (a, b)) as u", ""},
		{"quoted", "select u.* from `schema name`.`t``q` unpivot (`v` for `k` in (`a`, `b`)) as `u`", ""},
		{"ansi quotes", "select u.* from t unpivot (\"v\" for \"k\" in (\"a\", \"b\")) as \"u\"", "ANSI_QUOTES"},
		{"parenthesized join", "select u.* from (x left join (y join z on y.id=z.id) on x.id=y.id) unpivot (v for k in (a, b)) u", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOneWithSQLMode(t.Context(), tc.sql, 1, tc.mode)
			require.NoError(t, err)
			defer stmt.Free()
			formatted := tree.String(stmt, dialect.MYSQL)
			roundTrip, err := ParseOneWithSQLMode(t.Context(), formatted, 1, tc.mode)
			require.NoError(t, err, formatted)
			defer roundTrip.Free()
			for _, parsed := range []tree.Statement{stmt, roundTrip} {
				selectClause := parsed.(*tree.Select).Select.(*tree.SelectClause)
				from := selectClause.From.Tables[0].(*tree.JoinTableExpr)
				unpivot := from.Left.(*tree.UnpivotTableExpr)
				require.Equal(t, tree.Identifier("v"), unpivot.Value)
				require.Equal(t, tree.Identifier("k"), unpivot.Name)
				require.Equal(t, tree.IdentifierList{"a", "b"}, unpivot.Columns)
				require.Equal(t, tree.Identifier("u"), unpivot.Alias)
				if tc.name == "parenthesized join" {
					join := unpivot.Source.(*tree.JoinTableExpr)
					require.Equal(t, tree.JOIN_TYPE_LEFT, join.JoinType)
					require.IsType(t, (*tree.JoinTableExpr)(nil), join.Right)
				}
			}
		})
	}

	for _, sql := range []string{
		"select unpivot (1)",
		"select unpivot.a from (select 1, 2) unpivot (a, b)",
		"select unpivot.a from (select 1, 2) `unpivot` (a, b)",
		"select a from t.unpivot",
		"select a from t.`unpivot`",
		"select * from t unpivot (1value for 2name in (a)) u",
	} {
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		stmt.Free()
	}

	for _, sql := range []string{
		"select * from t unpivot (v for k in ()) u",
		"select * from t unpivot (v for k in (a+1)) u",
		"select * from t unpivot (v for k in (t.a)) u",
		"select * from t unpivot (v for k in (a as x)) u",
		"select * from t unpivot (v for k in (a))",
		"select * from (select a into @sink from t) s unpivot (v for k in (a)) u",
	} {
		_, err := ParseOne(t.Context(), sql, 1)
		require.Error(t, err, sql)
	}
}
