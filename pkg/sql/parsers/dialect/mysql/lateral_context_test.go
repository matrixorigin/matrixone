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

package mysql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func tableExprHasLateral(expr tree.TableExpr) bool {
	switch t := expr.(type) {
	case *tree.AliasedTableExpr:
		return t.Lateral || tableExprHasLateral(t.Expr)
	case *tree.JoinTableExpr:
		return tableExprHasLateral(t.Left) || tableExprHasLateral(t.Right)
	case *tree.ApplyTableExpr:
		return tableExprHasLateral(t.Left) || tableExprHasLateral(t.Right)
	case *tree.ParenTableExpr:
		return tableExprHasLateral(t.Expr)
	default:
		return false
	}
}

func TestLateralContextExpressions(t *testing.T) {
	for _, sql := range []string{
		"select 1, lateral((select 7))",
		"select ifnull(lateral((select 7)), 0)",
		"select (lateral((select 7)))",
		"create view vl_sub as select 0 as pad, lateral((select 7)) as v",
		"select (select 1 from p), lateral((select 7))",
		"select * from p join q on (lateral((select 7)) = p.k)",
		"select * from p join q on ifnull(1, lateral((select 7))) = p.k",
		"select * from my_tvf(1, lateral((select 7)))",
		"select * from p where (lateral((select 7)) = p.k)",
		"select * from p, lateral (select 1, lateral((select 7))) x",
		"update u set u.k = (lateral((select 7)))",
		"select high_priority lateral((select 7))",
		"insert ignore into lateral (select 1)",
		"select * from p lateral",
		"select k lateral from p",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err, sql)
			defer stmt.Free()
			s := tree.String(stmt, dialect.MYSQL)
			again, err := ParseOne(t.Context(), s, 1)
			require.NoError(t, err, s)
			defer again.Free()
			require.Equal(t, s, tree.String(again, dialect.MYSQL))
		})
	}

	t.Run("multi_statement_reset", func(t *testing.T) {
		stmts, err := Parse(t.Context(), "select * from p; select 1, lateral((select 7))", 1)
		require.NoError(t, err)
		require.Len(t, stmts, 2)
		for _, stmt := range stmts {
			stmt.Free()
		}
	})

	t.Run("reused_parser_reset", func(t *testing.T) {
		var p MySQLParser
		s1, err := p.Parse(t.Context(), "select * from p", 1)
		require.NoError(t, err)
		for _, stmt := range s1 {
			stmt.Free()
		}
		s2, err := p.Parse(t.Context(), "select 1, lateral((select 7))", 1)
		require.NoError(t, err)
		for _, stmt := range s2 {
			stmt.Free()
		}
	})
}

func TestLateralContextUpdateAndTables(t *testing.T) {
	for _, sql := range []string{
		"update lateral (select 7 as k) x join u on true set u.k = x.k",
		"update low_priority lateral (select 7 as k) x join u on true set u.k = x.k",
		"update ignore lateral (select 7 as k) x join u on true set u.k = x.k",
		"update low_priority ignore lateral (select 7 as k) x join u on true set u.k = x.k",
		"update low_priority (lateral (select 7 as k) x) join u on true set u.k = x.k",
		"update (lateral (select 7 as k) x) join u on true set u.k = x.k",
		"update low_priority u, lateral (select u.k) x set u.k = x.k",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err, sql)
			defer stmt.Free()
			upd, ok := stmt.(*tree.Update)
			require.True(t, ok, "expected *tree.Update, got %T", stmt)
			hasLat := false
			for _, tbl := range upd.Tables {
				if tableExprHasLateral(tbl) {
					hasLat = true
					break
				}
			}
			require.True(t, hasLat, "expected Lateral derived table in %s", sql)
			s := tree.String(stmt, dialect.MYSQL)
			again, err := ParseOne(t.Context(), s, 1)
			require.NoError(t, err, s)
			defer again.Free()
			require.Equal(t, s, tree.String(again, dialect.MYSQL))
		})
	}

	for _, sql := range []string{
		"select * from p, lateral ((select p.k)) x",
		"select * from (lateral (select 1) x)",
		"select * from ((lateral (select 1) x))",
		"select * from p join q on p.k = q.k, lateral (select p.k) x",
		"select * from {oj lateral (select 1) x}",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err, sql)
			defer stmt.Free()
			sel, ok := stmt.(*tree.Select)
			require.True(t, ok)
			sc, ok := sel.Select.(*tree.SelectClause)
			require.True(t, ok)
			hasLat := false
			for _, tbl := range sc.From.Tables {
				if tableExprHasLateral(tbl) {
					hasLat = true
					break
				}
			}
			require.True(t, hasLat, "expected Lateral derived table in %s", sql)
			s := tree.String(stmt, dialect.MYSQL)
			again, err := ParseOne(t.Context(), s, 1)
			require.NoError(t, err, s)
			defer again.Free()
			require.Equal(t, s, tree.String(again, dialect.MYSQL))
		})
	}
}
