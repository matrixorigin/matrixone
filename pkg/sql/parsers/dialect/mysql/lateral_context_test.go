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
		"select * from p, lateral(1)",
		"select substring('abcdef' from lateral((select 2)))",
		"select substr('abcdef' from lateral((select 2)))",
		"select mid('abcdef' from lateral((select 2)))",
		"select trim(leading 'a' from lateral((select 'abc')))",
		"select substring('abcdef' from (lateral((select 2))))",
		"create view vl_sub_from as select substring('abcdef' from lateral((select 2))) as s",
		"select straight_join 0, lateral((select 7))",
		"select straight_join lateral((select 7))",
		"delete from t returning 1, lateral((select 7))",
		"update u set u.k = 1 returning 1, lateral((select 7))",
		"merge into t using s on t.k = s.k when matched then update set t.k = s.k returning 1, lateral((select 7))",
		"insert into t select * from p on duplicate key update k = 1, m = (lateral((select 7)))",
		"select * from p order by 1, lateral((select 7))",
		"select * from p group by 1, lateral((select 7))",
		"select 1 into @a from p",
		"select substring(returning from lateral((select 2))) from p",
		"create view vl_sub_ret as select substring(returning from lateral((select 2))) as s from p",
		"select trim(leading returning from lateral((select 'abc'))) from p",
		"insert into t values (1, 'abcdef') on duplicate key update v = substring(values(v) from lateral((select 2)))",
		"insert into t values (1, 'abcdef') on duplicate key update v = trim(values(v) from lateral((select 'abcdef')))",
		"delete from returning returning 1, lateral((select 7))",
		"delete p from p join q on p.k = returning returning 1, lateral((select 7))",
		"delete p from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))",
		"delete p from p join q on p.k = q.k returning right('abc', 1), lateral((select 7))",
		"delete p from p join q on p.k = returning returning left('abc', 1), lateral((select 7))",
		"delete p from p join q on p.v = q.v collate binary returning left('abc', 1), lateral((select 7))",
		"delete p from p join q on p.v = q.v collate binary returning 1, lateral((select 7))",
		"delete p from p join q on p.v = q.v::binary returning 1, lateral((select 7))",
		"delete p from p join q on p.v = q.v::binary returning left('abc', 1), lateral((select 7))",
		"insert into r select p.k from p join q on p.v::binary = q.v::binary returning 1, lateral(values(k))",
		"insert into r select p.k from p join q on p.v::binary = q.v::binary returning left('abc', 1), lateral(values(k))",
		"insert into r select p.k from p join q on p.v::binary = q.v::binary returning right('abc', 1), lateral(values(k))",
		"insert into r select p.k from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))",
		"insert r(k) select p.k from p join q on p.k = q.k returning 1, lateral(values(k))",
		"replace into r select p.k from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))",
		"update t set k = 1 from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))",
		"update t set k = 1 returning 1, lateral((select 7))",
		"merge into t using s on t.k = s.k when matched then delete returning 1, lateral((select 7))",
		"merge into t using s on t.k = s.k when matched then delete returning left('abc', 1), lateral((select 7))",
		"merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7))",
		"with c as (select 1 as k) merge into t using s on t.k = s.k when matched then delete returning left('abc', 1), lateral((select 7))",
		"with c as (select 1 as k) merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning left('abc', 1), lateral((select 7))",
		"with c as (select x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x) delete p from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))",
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

	t.Run("extract_from_lateral_udf", func(t *testing.T) {
		const sql = "select extract(year from lateral((select '2026-01-01')))"
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		sc := stmt.(*tree.Select).Select.(*tree.SelectClause)
		ext, ok := sc.Exprs[0].Expr.(*tree.FuncExpr)
		require.True(t, ok)
		require.Len(t, ext.Exprs, 2)
		call, ok := ext.Exprs[1].(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "lateral", call.FuncName.Compare())
	})

	t.Run("select_from_merge_into_outfile", func(t *testing.T) {
		const sql = "select * from merge into outfile '/tmp/lateral_merge_outfile'"
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		sel, ok := stmt.(*tree.Select)
		require.True(t, ok)
		require.NotNil(t, sel.Ep)
		require.True(t, sel.Ep.Outfile)
	})

	t.Run("multi_statement_reset", func(t *testing.T) {
		stmts, err := Parse(t.Context(), "select * from p; select 1, lateral((select 7))", 1)
		require.NoError(t, err)
		require.Len(t, stmts, 2)
		for _, stmt := range stmts {
			stmt.Free()
		}
	})

	t.Run("multi_statement_dml_to_select_reset", func(t *testing.T) {
		stmts, err := Parse(t.Context(), "delete p from p join q on p.k = q.k returning left('abc', 1), lateral((select 7)); select x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x", 1)
		require.NoError(t, err)
		require.Len(t, stmts, 2)
		defer func() {
			for _, stmt := range stmts {
				stmt.Free()
			}
		}()
		sc := stmts[1].(*tree.Select).Select.(*tree.SelectClause)
		hasLat := false
		for _, tbl := range sc.From.Tables {
			if tableExprHasLateral(tbl) {
				hasLat = true
				break
			}
		}
		require.True(t, hasLat)
	})

	t.Run("reused_parser_reset", func(t *testing.T) {
		var p MySQLParser
		s1, err := p.Parse(t.Context(), "delete p from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))", 1)
		require.NoError(t, err)
		for _, stmt := range s1 {
			stmt.Free()
		}
		s2, err := p.Parse(t.Context(), "select x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x", 1)
		require.NoError(t, err)
		defer func() {
			for _, stmt := range s2 {
				stmt.Free()
			}
		}()
		sc := s2[0].(*tree.Select).Select.(*tree.SelectClause)
		hasLat := false
		for _, tbl := range sc.From.Tables {
			if tableExprHasLateral(tbl) {
				hasLat = true
				break
			}
		}
		require.True(t, hasLat)
		s3, err := p.Parse(t.Context(), "select 1, lateral((select 7))", 1)
		require.NoError(t, err)
		for _, stmt := range s3 {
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
		"update returning join lateral (select returning.k) x on true set returning.k = x.k",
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
		"select * from p use index for order by (ix), lateral (select p.k) x",
		"select * from p force index for group by (ix), lateral (select p.k) x",
		"select * from p use index for join (ix), lateral (select p.k) x",
		"select * from p use index for order by (ix) join lateral (select p.k) x on true",
		"select * from p join q on p.k = q.k straight_join lateral (select p.k) x on true",
		"select * from p as returning join lateral (select returning.k) x on true",
		"select * from p as returning, lateral (select 1) x",
		"select * from returning join lateral (select returning.k) x on true",
		"select * from returning, lateral (select returning.k) x",
		"select * from db.returning join lateral (select returning.k) x on true",
		"select * from p join q on p.returning = q.k, lateral (select p.k) x",
		"select * from p join q on p.returning = q.k join lateral (select p.k) x on true",
		"select * from p join q on returning = q.k, lateral (select p.k) x",
		"select * from p join q on q.k = returning, lateral (select p.k) x",
		"select * from p join q on q.k = returning straight_join lateral (select p.k) x on true",
		"select * from p join q on q.k = returning, (lateral (select p.k) x)",
		"select * from p join q on p.k between returning and 2, lateral (select p.k) x",
		"select x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x",
		"select x.z from p join q on case p.returning when 1 then true else false end, lateral (select 7 as z) x",
		"select x.z from p join q on q.k between returning + 0 and 2 join lateral (select p.k as z) x on true",
		"select x.z from p join q on q.k between p.returning + 0 and 2 join lateral (select p.k as z) x on true",
		"select x.z from p join q on q.k = returning left join lateral (select 7 as z) x on true",
		"select replace(p.s, 'a', 'b'), x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x",
		"select insert(p.s, 1, 1, 'b'), x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x",
		"select merge into @v from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x",
		"select merge into @v from p {timestamp = 1 + returning}, lateral (select 7 as z) x",
		"select (1) merge into @v from p {timestamp = 1 + returning}, lateral (select 7 as z) x",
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

	t.Run("substring_from_subquery_with_lateral", func(t *testing.T) {
		const sql = "select substring('abcdef' from (select 2 from p, lateral (select p.k) x limit 1))"
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		sc := stmt.(*tree.Select).Select.(*tree.SelectClause)
		fn := sc.Exprs[0].Expr.(*tree.FuncExpr)
		sub := fn.Exprs[1].(*tree.Subquery).Select.(*tree.ParenSelect).Select.Select.(*tree.SelectClause)
		hasLat := false
		for _, tbl := range sub.From.Tables {
			if tableExprHasLateral(tbl) {
				hasLat = true
				break
			}
		}
		require.True(t, hasLat, "expected Lateral derived table inside SUBSTRING subquery")
		s := tree.String(stmt, dialect.MYSQL)
		again, err := ParseOne(t.Context(), s, 1)
		require.NoError(t, err, s)
		defer again.Free()
		require.Equal(t, s, tree.String(again, dialect.MYSQL))
	})

	t.Run("delete_using_returning_table_lateral", func(t *testing.T) {
		const sql = "delete from q using returning, lateral (select returning.k) x"
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		del, ok := stmt.(*tree.Delete)
		require.True(t, ok)
		hasLat := false
		for _, tbl := range del.TableRefs {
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

	t.Run("insert_select_join_on_values_fn_lateral", func(t *testing.T) {
		const sql = "insert into t select * from p join q on p.k = values(q.k), lateral (select p.k) x"
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		ins, ok := stmt.(*tree.Insert)
		require.True(t, ok)
		sc := ins.Rows.Select.(*tree.SelectClause)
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

	t.Run("create_or_replace_view_case_returning_lateral", func(t *testing.T) {
		for _, sql := range []string{
			"create view v_ret as select x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x",
			"create or replace view v_ret as select x.z from p join q on q.k between returning + 0 and 2 join lateral (select p.k as z) x on true",
		} {
			t.Run(sql, func(t *testing.T) {
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				cv, ok := stmt.(*tree.CreateView)
				require.True(t, ok)
				sc := cv.AsSource.Select.(*tree.SelectClause)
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
	})

	t.Run("dml_on_returning_operands_lateral", func(t *testing.T) {
		for _, sql := range []string{
			"delete p from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x",
			"delete p from p join q on q.k between returning + 0 and 2 join lateral (select p.k as z) x on true",
			"delete p from p join q on q.k = returning left join lateral (select 7 as z) x on true",
			"delete p from p join q on binary returning, lateral (select 7 as z) x",
			"delete p from p join q on p.d = {d returning}, lateral (select 7 as z) x",
		} {
			t.Run(sql, func(t *testing.T) {
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				del, ok := stmt.(*tree.Delete)
				require.True(t, ok)
				hasLat := false
				for _, tbl := range del.TableRefs {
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
			"insert into r select x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x",
			"insert into r select x.z from p join q on q.k between returning + 0 and 2 join lateral (select p.k as z) x on true",
		} {
			t.Run(sql, func(t *testing.T) {
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				ins, ok := stmt.(*tree.Insert)
				require.True(t, ok)
				sc := ins.Rows.Select.(*tree.SelectClause)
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
	})

	t.Run("with_cte_lateral_then_delete_returning_left_fn", func(t *testing.T) {
		const sql = "with c as (select x.z from p join q on case returning when 1 then true else false end, lateral (select 7 as z) x) delete p from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))"
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		del, ok := stmt.(*tree.Delete)
		require.True(t, ok)
		require.NotNil(t, del.With)
		require.Len(t, del.With.CTEs, 1)
		sc := del.With.CTEs[0].Stmt.(*tree.Select).Select.(*tree.SelectClause)
		hasLat := false
		for _, tbl := range sc.From.Tables {
			if tableExprHasLateral(tbl) {
				hasLat = true
				break
			}
		}
		require.True(t, hasLat, "expected Lateral derived table in CTE body")
		require.Len(t, del.Returning, 2)
		fn, ok := del.Returning[1].Expr.(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "lateral", fn.FuncName.Compare())
	})

	t.Run("on_like_returning_escape_lateral", func(t *testing.T) {
		for _, sql := range []string{
			"select x.z from p join q on q.s like returning escape '!', lateral (select 7 as z) x",
			"select x.z from p join q on q.s like p.returning escape '!', lateral (select 7 as z) x",
			"create or replace view v_ret as select x.z from p join q on q.s like returning escape '!', lateral (select 7 as z) x",
			"delete p from p join q on q.s like returning escape '!', lateral (select 7 as z) x",
			"insert into r select x.z from p join q on q.s like returning escape '!', lateral (select 7 as z) x",
		} {
			t.Run(sql, func(t *testing.T) {
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				var tables tree.TableExprs
				switch st := stmt.(type) {
				case *tree.Select:
					tables = st.Select.(*tree.SelectClause).From.Tables
				case *tree.CreateView:
					tables = st.AsSource.Select.(*tree.SelectClause).From.Tables
				case *tree.Delete:
					tables = st.TableRefs
				case *tree.Insert:
					tables = st.Rows.Select.(*tree.SelectClause).From.Tables
				default:
					t.Fatalf("unexpected statement type %T", stmt)
				}
				hasLat := false
				for _, tbl := range tables {
					if tableExprHasLateral(tbl) {
						hasLat = true
						break
					}
				}
				require.True(t, hasLat, "expected Lateral derived table in %s", sql)
			})
		}
	})

	t.Run("typecast_binary_returning_ast_func", func(t *testing.T) {
		const delSQL = "delete p from p join q on p.v = q.v::binary returning 1, lateral((select 7))"
		delStmt, err := ParseOne(t.Context(), delSQL, 1)
		require.NoError(t, err, delSQL)
		defer delStmt.Free()
		del, ok := delStmt.(*tree.Delete)
		require.True(t, ok)
		require.Len(t, del.Returning, 2)
		fn, ok := del.Returning[1].Expr.(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "lateral", fn.FuncName.Compare())

		const insSQL = "insert into r select p.k from p join q on p.v::binary = q.v::binary returning 1, lateral(values(k))"
		insStmt, err := ParseOne(t.Context(), insSQL, 1)
		require.NoError(t, err, insSQL)
		defer insStmt.Free()
		ins, ok := insStmt.(*tree.Insert)
		require.True(t, ok)
		require.Len(t, ins.Returning, 2)
		insFn, ok := ins.Returning[1].Expr.(*tree.FuncExpr)
		require.True(t, ok)
		require.Equal(t, "lateral", insFn.FuncName.Compare())
	})

	t.Run("compound_stmt_merge_insert_cols_returning_udf", func(t *testing.T) {
		var checkMergeReturningFunc func(t *testing.T, stmts []tree.Statement) int
		checkMergeReturningFunc = func(t *testing.T, stmts []tree.Statement) int {
			t.Helper()
			found := 0
			for _, st := range stmts {
				switch node := st.(type) {
				case *tree.Merge:
					require.Len(t, node.Returning, 2)
					fn, ok := node.Returning[1].Expr.(*tree.FuncExpr)
					require.True(t, ok, "expected FuncExpr in MERGE RETURNING[1], got %T", node.Returning[1].Expr)
					require.Equal(t, "lateral", fn.FuncName.Compare())
					found++
				case *tree.IfStmt:
					found += checkMergeReturningFunc(t, node.Body)
					for _, elif := range node.Elifs {
						found += checkMergeReturningFunc(t, elif.Body)
					}
					found += checkMergeReturningFunc(t, node.Else)
				case *tree.WhileStmt:
					found += checkMergeReturningFunc(t, node.Body)
				case *tree.LoopStmt:
					found += checkMergeReturningFunc(t, node.Body)
				case *tree.RepeatStmt:
					found += checkMergeReturningFunc(t, node.Body)
				case *tree.CaseStmt:
					for _, w := range node.Whens {
						found += checkMergeReturningFunc(t, w.Body)
					}
					found += checkMergeReturningFunc(t, node.Else)
				case *tree.CompoundStmt:
					found += checkMergeReturningFunc(t, node.Stmts)
				}
			}
			return found
		}

		for _, tc := range []struct {
			name      string
			sql       string
			wantMerge int
		}{
			{
				name:      "spbegin",
				sql:       "begin merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end",
				wantMerge: 1,
			},
			{
				name:      "if_then_and_trailing_select",
				sql:       "begin if 0 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end if; select 7; end",
				wantMerge: 1,
			},
			{
				name:      "elseif_and_else_left_and_values",
				sql:       "begin if 0 then select 1; elseif 0 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning left('abc', 1), lateral((select 7)); else merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral(values(k)); end if; end",
				wantMerge: 2,
			},
			{
				name:      "while_do",
				sql:       "begin while 0 do merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral(values(k)); end while; end",
				wantMerge: 1,
			},
			{
				name:      "loop_and_labeled_loop",
				sql:       "begin loop merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end loop; lbl: loop merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning left('abc', 1), lateral((select 7)); end loop lbl; end",
				wantMerge: 2,
			},
			{
				name:      "repeat",
				sql:       "begin repeat merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); until 1 end repeat; end",
				wantMerge: 1,
			},
			{
				name:      "case_when_and_else",
				sql:       "begin case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); else merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning left('abc', 1), lateral((select 7)); end case; end",
				wantMerge: 2,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stmt, err := ParseOne(t.Context(), tc.sql, 1)
				require.NoError(t, err, tc.sql)
				defer stmt.Free()
				cs, ok := stmt.(*tree.CompoundStmt)
				require.True(t, ok, "expected *tree.CompoundStmt, got %T", stmt)
				require.Equal(t, tc.wantMerge, checkMergeReturningFunc(t, cs.Stmts))
				s := tree.String(stmt, dialect.MYSQL)
				again, err := ParseOne(t.Context(), s, 1)
				require.NoError(t, err, s)
				defer again.Free()
				require.Equal(t, s, tree.String(again, dialect.MYSQL))
			})
		}

		t.Run("compound_merge_then_select_into_var_lateral", func(t *testing.T) {
			const sql = "begin merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); select (1) merge into @v from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end"
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err, sql)
			defer stmt.Free()
			cs, ok := stmt.(*tree.CompoundStmt)
			require.True(t, ok)
			require.GreaterOrEqual(t, len(cs.Stmts), 2)
			require.Equal(t, 1, checkMergeReturningFunc(t, cs.Stmts[:1]))
			sc := cs.Stmts[1].(*tree.Select).Select.(*tree.SelectClause)
			hasLat := false
			for _, tbl := range sc.From.Tables {
				if tableExprHasLateral(tbl) {
					hasLat = true
					break
				}
			}
			require.True(t, hasLat, "expected Lateral derived table after MERGE in compound block")
		})
	})
}
