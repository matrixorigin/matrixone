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
	"fmt"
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
		"do lateral((select 7))",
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
		"insert into r select case when p.k = 1 then 1 else 2 end from p join q on p.k = q.k returning 1, lateral(values(k))",
		"insert into r select repeat('a', 3), p.do from p join q on p.do = q.k returning 1, lateral(values(k))",
		"delete p from p join q on case returning when 1 then true else false end, lateral (select 7) x returning 1, lateral((select 7))",
		"delete p from p join q on p.k = (select x.z from p {timestamp = 1 + returning}, lateral (select 7 as z) x) returning 1, lateral((select 7))",
		"replace into r select p.k from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))",
		"update t set k = 1 from p join q on p.k = q.k returning left('abc', 1), lateral((select 7))",
		"update t set k = 1 returning 1, lateral((select 7))",
		"merge into t using s on t.k = s.k when matched then delete returning 1, lateral((select 7))",
		"merge into t using s on t.k = s.k when matched then delete returning left('abc', 1), lateral((select 7))",
		"merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7))",
		"with c as (select 1 as k) merge into t using s on t.k = s.k when matched then delete returning left('abc', 1), lateral((select 7))",
		"with c as (select 1 as k) merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning left('abc', 1), lateral((select 7))",
		"with c(a) as (select 1) merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7))",
		"with c as (merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7))) select 1",
		"with c as (insert into t select p.k from p join q on p.k = q.k returning 1, lateral((select 7))) select 1",
		"with c as (replace into t select p.k from p join q on p.k = q.k returning 1, lateral((select 7))) select 1",
		"with c as (delete p from p join q on p.k = q.k returning 1, lateral((select 7))) select 1",
		"with c as (update t set k = 1 from p join q on p.k = q.k returning 1, lateral((select 7))) select 1",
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
	t.Run("func_from_table_names", testFuncFromTableNames)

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

		t.Run("semicolon_free_branch_resets_before_select_lateral", func(t *testing.T) {
			checkElseLateral := func(t *testing.T, stmts []tree.Statement) int {
				t.Helper()
				count := 0
				for _, st := range stmts {
					sel, ok := st.(*tree.Select)
					if !ok {
						continue
					}
					sc, ok := sel.Select.(*tree.SelectClause)
					if !ok || sc.From == nil {
						continue
					}
					for _, tbl := range sc.From.Tables {
						if tableExprHasLateral(tbl) {
							count++
							break
						}
					}
				}
				return count
			}

			for _, tc := range []struct {
				name string
				sql  string
			}{
				{
					name: "data_branch_pick_merge_into_no_semi",
					sql:  "begin if 1 then select 7; elseif 0 then data branch pick merge into dst keys (1) else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end",
				},
				{
					name: "load_data_stageoption_merge_into_no_semi",
					sql:  "begin if 1 then select 7; elseif 0 then load data url stageoption merge into table t else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end",
				},
				{
					name: "data_branch_merge_db_merge_into_no_semi",
					sql:  "begin if 1 then select 7; elseif 0 then data branch merge db.merge into dst else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end",
				},
				{
					name: "real_merge_insert_cols_no_semi",
					sql:  "begin if 1 then select 7; elseif 0 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end",
				},
				{
					name: "real_delete_join_no_semi",
					sql:  "begin if 1 then select 7; elseif 0 then delete p from p join q on p.k = q.k else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end",
				},
				{
					name: "nested_if_end_if_no_semi_else",
					sql:  "begin if 1 then if 0 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) end if else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end",
				},
				{
					name: "repeat_merge_no_semi_else",
					sql:  "begin if 1 then repeat merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) until 1 end repeat else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), tc.sql, 1)
					require.NoError(t, err, tc.sql)
					defer stmt.Free()
					cs, ok := stmt.(*tree.CompoundStmt)
					require.True(t, ok)
					ifStmt, ok := cs.Stmts[0].(*tree.IfStmt)
					require.True(t, ok)
					require.Equal(t, 1, checkElseLateral(t, ifStmt.Else))
				})
			}

			t.Run("case_stmt_delete_then_when_and_else_no_semi", func(t *testing.T) {
				const sql = "begin case 1 when 1 then delete p from p join q on p.k = q.k when 2 then select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x end case; end"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				cs := stmt.(*tree.CompoundStmt)
				caseStmt, ok := cs.Stmts[0].(*tree.CaseStmt)
				require.True(t, ok)
				require.Len(t, caseStmt.Whens, 2)
				require.Equal(t, 1, checkElseLateral(t, caseStmt.Whens[1].Body))
				require.Equal(t, 1, checkElseLateral(t, caseStmt.Else))
			})

			t.Run("case_stmt_merge_then_else_no_semi", func(t *testing.T) {
				const sql = "begin case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x end case; end"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				cs := stmt.(*tree.CompoundStmt)
				caseStmt, ok := cs.Stmts[0].(*tree.CaseStmt)
				require.True(t, ok)
				require.Len(t, caseStmt.Whens, 1)
				require.Equal(t, 1, checkElseLateral(t, caseStmt.Else))
			})

			t.Run("repeat_merge_no_semi_until_subquery_lateral", func(t *testing.T) {
				const sql = "begin repeat merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) until (select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x) end repeat; end"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				cs := stmt.(*tree.CompoundStmt)
				rep, ok := cs.Stmts[0].(*tree.RepeatStmt)
				require.True(t, ok)
				sub, ok := rep.Cond.(*tree.Subquery)
				require.True(t, ok)
				ps, ok := sub.Select.(*tree.ParenSelect)
				require.True(t, ok)
				sc := ps.Select.Select.(*tree.SelectClause)
				hasLat := false
				for _, tbl := range sc.From.Tables {
					if tableExprHasLateral(tbl) {
						hasLat = true
						break
					}
				}
				require.True(t, hasLat)
			})
		})

		t.Run("cte_nested_dml_returning_and_outer_lateral", func(t *testing.T) {
			t.Run("procedure_if_with_cte_merge_returning", func(t *testing.T) {
				const sql = "begin if 0 then with c as (merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7))) select 1; end if; select 7; end"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				cs := stmt.(*tree.CompoundStmt)
				ifStmt := cs.Stmts[0].(*tree.IfStmt)
				sel := ifStmt.Body[0].(*tree.Select)
				require.NotNil(t, sel.With)
				require.Equal(t, 1, checkMergeReturningFunc(t, []tree.Statement{sel.With.CTEs[0].Stmt}))
			})

			t.Run("nested_cte_merge_returning_then_outer_lateral", func(t *testing.T) {
				const sql = "with a as (with b as (merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7))) select 1) select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				sel := stmt.(*tree.Select)
				innerSel := sel.With.CTEs[0].Stmt.(*tree.Select)
				require.Equal(t, 1, checkMergeReturningFunc(t, []tree.Statement{innerSel.With.CTEs[0].Stmt}))
				sc := sel.Select.(*tree.SelectClause)
				hasLat := false
				for _, tbl := range sc.From.Tables {
					if tableExprHasLateral(tbl) {
						hasLat = true
						break
					}
				}
				require.True(t, hasLat)
			})

			t.Run("dml_on_subquery_lateral_and_returning_udf", func(t *testing.T) {
				const sql = "delete p from p join q on p.k = (select x.z from p {timestamp = 1 + returning}, lateral (select 7 as z) x) returning 1, lateral((select 7))"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				del := stmt.(*tree.Delete)
				require.Len(t, del.Returning, 2)
				fn, ok := del.Returning[1].Expr.(*tree.FuncExpr)
				require.True(t, ok)
				require.Equal(t, "lateral", fn.FuncName.Compare())
			})
		})

		t.Run("while_cond_do_ident_merge_returning", func(t *testing.T) {
			for _, tc := range []struct {
				name string
				sql  string
			}{
				{
					name: "while_do_eq_1",
					sql:  "begin declare do int default 0; while do = 1 do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end",
				},
				{
					name: "while_do_bare",
					sql:  "begin declare do int default 0; while do do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end",
				},
				{
					name: "while_0_eq_do",
					sql:  "begin declare do int default 0; while 0 = do do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end",
				},
				{
					name: "while_qualified_p_do",
					sql:  "begin while p.do do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end",
				},
				{
					name: "while_not_do",
					sql:  "begin declare do int default 0; while not do do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end",
				},
				{
					name: "while_do_typecast_binary",
					sql:  "begin declare do int default 0; while do::binary do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end",
				},
				{
					name: "while_paren_do_control",
					sql:  "begin declare do int default 0; while (do) = 1 do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end",
				},
				{
					name: "labeled_while_do_eq_1",
					sql:  "begin declare do int default 0; lbl: while do = 1 do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while lbl; select 7; end",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), tc.sql, 1)
					require.NoError(t, err, tc.sql)
					defer stmt.Free()
					cs, ok := stmt.(*tree.CompoundStmt)
					require.True(t, ok)
					require.Equal(t, 1, checkMergeReturningFunc(t, cs.Stmts))
				})
			}
		})

		t.Run("merge_returning_then_outer_case_when_no_semi", func(t *testing.T) {
			checkLateralSelect := func(t *testing.T, stmts []tree.Statement) int {
				t.Helper()
				count := 0
				for _, st := range stmts {
					sel, ok := st.(*tree.Select)
					if !ok {
						continue
					}
					sc, ok := sel.Select.(*tree.SelectClause)
					if !ok || sc.From == nil {
						continue
					}
					for _, tbl := range sc.From.Tables {
						if tableExprHasLateral(tbl) {
							count++
							break
						}
					}
				}
				return count
			}

			for _, tc := range []struct {
				name string
				sql  string
			}{
				{
					name: "insert_cols_returning_1_then_when",
					sql:  "begin case 1 when 1 then select 7; when 2 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1 when 3 then select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x end case; end",
				},
				{
					name: "update_set_returning_1_then_when",
					sql:  "begin case 1 when 1 then select 7; when 2 then merge into t using s on t.k = s.k when matched then update set t.k = s.k returning 1 when 3 then select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x end case; end",
				},
				{
					name: "returning_case_expr_then_when",
					sql:  "begin case 1 when 1 then select 7; when 2 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning case when 1 then 1 else 2 end when 3 then select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x end case; end",
				},
				{
					name: "merge_returning_idents_in_target_source_and_set_then_when",
					sql:  "begin case 1 when 1 then select 7; when 2 then merge into returning using s as returning on returning.k = s.k when matched and returning.k = 1 then update set returning = 1, returning = 2 when not matched then insert (k) values (s.k) returning 1, lateral((select 7)) when 3 then select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x end case; end",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), tc.sql, 1)
					require.NoError(t, err, tc.sql)
					defer stmt.Free()
					cs := stmt.(*tree.CompoundStmt)
					caseStmt, ok := cs.Stmts[0].(*tree.CaseStmt)
					require.True(t, ok)
					require.Len(t, caseStmt.Whens, 3)
					require.Equal(t, 1, checkLateralSelect(t, caseStmt.Whens[2].Body))
				})
			}

			t.Run("merge_returning_idents_preserves_returning_udf", func(t *testing.T) {
				const sql = "begin if 0 then merge into returning using s as returning on returning.k = s.k when matched and returning.k = 1 then update set returning = 1, returning = 2 when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end if; select 7; end"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				cs := stmt.(*tree.CompoundStmt)
				require.Equal(t, 1, checkMergeReturningFunc(t, cs.Stmts))
			})
		})

		t.Run("brace_snapshot_isolated_in_dml_and_cte", func(t *testing.T) {
			assertLateralSubquery := func(t *testing.T, tables tree.TableExprs) {
				t.Helper()
				var find func(tree.TableExpr) *tree.AliasedTableExpr
				find = func(expr tree.TableExpr) *tree.AliasedTableExpr {
					switch n := expr.(type) {
					case *tree.AliasedTableExpr:
						if n.Lateral {
							return n
						}
						return find(n.Expr)
					case *tree.JoinTableExpr:
						if a := find(n.Left); a != nil {
							return a
						}
						return find(n.Right)
					case *tree.ParenTableExpr:
						return find(n.Expr)
					}
					return nil
				}
				var found *tree.AliasedTableExpr
				for _, tbl := range tables {
					if a := find(tbl); a != nil {
						found = a
						break
					}
				}
				require.NotNil(t, found, "expected AliasedTableExpr with Lateral=true")
				innerExpr := found.Expr
				for p, ok := innerExpr.(*tree.ParenTableExpr); ok; p, ok = innerExpr.(*tree.ParenTableExpr) {
					innerExpr = p.Expr
				}
				_, isSel := innerExpr.(*tree.Select)
				require.True(t, isSel, "expected *tree.Select inside Lateral, got %T", innerExpr)
			}

			for _, tc := range []struct {
				name string
				sql  string
			}{
				{
					name: "cte_insert_snapshot_single_paren",
					sql:  "begin if 0 then with c as (insert into r select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x returning 1) select 1; end if; select 7; end",
				},
				{
					name: "cte_insert_snapshot_double_paren",
					sql:  "begin if 0 then with c as (insert into r select 1 from p {timestamp = 1 + returning}, lateral ((select 7 as z)) x returning 1) select 1; end if; select 7; end",
				},
				{
					name: "cte_replace_snapshot_single_paren",
					sql:  "begin if 0 then with c as (replace into r select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x returning 1) select 1; end if; select 7; end",
				},
				{
					name: "cte_delete_snapshot_single_paren",
					sql:  "begin if 0 then with c as (delete p from p {timestamp = 1 + returning}, lateral (select 7 as z) x returning 1) select 1; end if; select 7; end",
				},
				{
					name: "cte_update_from_snapshot_single_paren",
					sql:  "begin if 0 then with c as (update t set k = 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x returning 1) select 1; end if; select 7; end",
				},
				{
					name: "cte_update_target_snapshot_single_paren",
					sql:  "begin if 0 then with c as (update p {timestamp = 1 + returning}, lateral (select 7 as z) x set p.k = x.z) select 1; end if; select 7; end",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), tc.sql, 1)
					require.NoError(t, err, tc.sql)
					defer stmt.Free()
					cs := stmt.(*tree.CompoundStmt)
					ifStmt := cs.Stmts[0].(*tree.IfStmt)
					sel := ifStmt.Body[0].(*tree.Select)
					inner := sel.With.CTEs[0].Stmt
					switch s := inner.(type) {
					case *tree.Insert:
						assertLateralSubquery(t, s.Rows.Select.(*tree.SelectClause).From.Tables)
						require.Len(t, s.Returning, 1)
					case *tree.Replace:
						assertLateralSubquery(t, s.Rows.Select.(*tree.SelectClause).From.Tables)
						require.Len(t, s.Returning, 1)
					case *tree.Delete:
						assertLateralSubquery(t, s.TableRefs)
						require.Len(t, s.Returning, 1)
					case *tree.Update:
						if s.From != nil && len(s.From.Tables) > 0 {
							assertLateralSubquery(t, s.From.Tables)
						} else {
							assertLateralSubquery(t, s.Tables)
						}
					default:
						t.Fatalf("unexpected CTE inner stmt %T", inner)
					}
				})
			}

			t.Run("top_level_insert_snapshot_lateral_and_returning_udf", func(t *testing.T) {
				const sql = "insert into r select 1 from p {timestamp = 1 + returning}, lateral ((select 7 as z)) x returning 1, lateral((select 7))"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				ins := stmt.(*tree.Insert)
				assertLateralSubquery(t, ins.Rows.Select.(*tree.SelectClause).From.Tables)
				require.Len(t, ins.Returning, 2)
				fn, ok := ins.Returning[1].Expr.(*tree.FuncExpr)
				require.True(t, ok)
				require.Equal(t, "lateral", fn.FuncName.Compare())
			})
		})

		t.Run("inner_semicolon_preserves_outer_dml_frame", func(t *testing.T) {
			for _, tc := range []struct {
				name string
				sql  string
			}{
				{
					name: "insert_with_cte_block_semi",
					sql:  "begin if 0 then insert into r with c as (begin select 1; end) select p.k from p join q on p.k = q.k returning 1, lateral((select 7)); end if; select 7; end",
				},
				{
					name: "replace_with_cte_block_semi",
					sql:  "begin if 0 then replace into r with c as (begin select 1; end) select p.k from p join q on p.k = q.k returning 1, lateral((select 7)); end if; select 7; end",
				},
				{
					name: "delete_nested_subquery_cte_block_semi",
					sql:  "begin if 0 then delete p from p join q on p.k = (with c as (begin select 1; end) select q.k from q) returning 1, lateral((select 7)); end if; select 7; end",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), tc.sql, 1)
					require.NoError(t, err, tc.sql)
					defer stmt.Free()
					cs := stmt.(*tree.CompoundStmt)
					ifStmt := cs.Stmts[0].(*tree.IfStmt)
					var ret tree.SelectExprs
					switch s := ifStmt.Body[0].(type) {
					case *tree.Insert:
						ret = s.Returning
					case *tree.Replace:
						ret = s.Returning
					case *tree.Delete:
						ret = s.Returning
					default:
						t.Fatalf("unexpected stmt %T", ifStmt.Body[0])
					}
					require.Len(t, ret, 2)
					fn, ok := ret[1].Expr.(*tree.FuncExpr)
					require.True(t, ok)
					require.Equal(t, "lateral", fn.FuncName.Compare())
				})
			}
		})

		t.Run("typecast_set_preserves_join_on_and_oj_lateral", func(t *testing.T) {
			for _, tc := range []struct {
				name string
				sql  string
			}{
				{
					name: "oj_using_single_paren",
					sql:  "select 1 from p join q on null::set('a') is null, {oj r join s using(k)}, lateral (select 7) x",
				},
				{
					name: "oj_using_double_paren",
					sql:  "select 1 from p join q on null::set('a') is null, {oj r join s using(k)}, lateral ((select 7)) x",
				},
				{
					name: "oj_left_join_using_single_paren",
					sql:  "select 1 from p join q on null::set('a') is null, {oj r left join s using(k)}, lateral (select 7) x",
				},
				{
					name: "oj_left_join_using_double_paren",
					sql:  "select 1 from p join q on null::set('a') is null, {oj r left join s using(k)}, lateral ((select 7)) x",
				},
				{
					name: "self_contained_oj_single_paren",
					sql:  "select x.z from (select 1 as u) p join (select 2 as v) q on null::set('a') is null, {oj (select 1 as k) r left join (select 1 as k) s using(k)}, lateral (select p.u as z) x",
				},
				{
					name: "self_contained_oj_double_paren",
					sql:  "select x.z from (select 1 as u) p join (select 2 as v) q on null::set('a') is null, {oj (select 1 as k) r left join (select 1 as k) s using(k)}, lateral ((select p.u as z)) x",
				},
				{
					name: "direct_comma_lateral_single_paren",
					sql:  "select 1 from p join q on null::set('a') is null, lateral (select 7) x",
				},
				{
					name: "direct_comma_lateral_double_paren",
					sql:  "select 1 from p join q on null::set('a') is null, lateral ((select 7)) x",
				},
				{
					name: "direct_join_lateral_single_paren",
					sql:  "select 1 from p join q on null::set('a') is null join lateral (select 7) x on true",
				},
				{
					name: "direct_join_lateral_double_paren",
					sql:  "select 1 from p join q on null::set('a') is null join lateral ((select 7)) x on true",
				},
				{
					name: "inside_oj_lateral",
					sql:  "select 1 from p join q on null::set('a') is null, {oj lateral (select 7) x}",
				},
				{
					name: "sibling_typecast_binary_oj_lateral",
					sql:  "select 1 from p join q on null::binary is null, {oj r join s using(k)}, lateral ((select 7)) x",
				},
				{
					name: "sibling_typecast_enum_oj_lateral",
					sql:  "select 1 from p join q on null::enum('a') is null, {oj r join s using(k)}, lateral ((select 7)) x",
				},
				{
					name: "sibling_typecast_json_oj_lateral",
					sql:  "select 1 from p join q on null::json is null, {oj r join s using(k)}, lateral ((select 7)) x",
				},
				{
					name: "sibling_qualified_returning_do_oj_lateral",
					sql:  "select 1 from p join q on p.returning = q.do, {oj r join s using(k)}, lateral ((select 7)) x",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), tc.sql, 1)
					require.NoError(t, err, tc.sql)
					defer stmt.Free()
					sel, ok := stmt.(*tree.Select)
					require.True(t, ok)
					assertLateralDerivedSelect(t, sel.Select.(*tree.SelectClause).From.Tables)
				})
			}

			t.Run("insert_select_typecast_set_oj_lateral_and_returning_udf", func(t *testing.T) {
				const sql = "insert into dst select 1 from p join q on null::set('a') is null, {oj r left join s using(k)}, lateral ((select 7)) x returning 1, lateral((select 7))"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				ins := stmt.(*tree.Insert)
				assertLateralDerivedSelect(t, ins.Rows.Select.(*tree.SelectClause).From.Tables)
				require.Len(t, ins.Returning, 2)
				fn, ok := ins.Returning[1].Expr.(*tree.FuncExpr)
				require.True(t, ok)
				require.Equal(t, "lateral", fn.FuncName.Compare())
			})

			t.Run("procedure_if_0_typecast_set_oj_lateral", func(t *testing.T) {
				const sql = "begin if 0 then select 1 from p join q on null::set('a') is null, {oj r join s using(k)}, lateral (select 7) x; end if; select 7; end"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				cs := stmt.(*tree.CompoundStmt)
				ifStmt := cs.Stmts[0].(*tree.IfStmt)
				sel := ifStmt.Body[0].(*tree.Select)
				assertLateralDerivedSelect(t, sel.Select.(*tree.SelectClause).From.Tables)
			})

			t.Run("while_typecast_set_do_merge_returning", func(t *testing.T) {
				const sql = "begin while null::set('a') is null do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end"
				stmt, err := ParseOne(t.Context(), sql, 1)
				require.NoError(t, err, sql)
				defer stmt.Free()
				cs := stmt.(*tree.CompoundStmt)
				require.Equal(t, 1, checkMergeReturningFunc(t, cs.Stmts))
			})

			t.Run("dml_assignment_set_controls_preserve_legacy_lateral_udf", func(t *testing.T) {
				t.Run("update_set", func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), "update p set k = 1, v = lateral((select 7))", 1)
					require.NoError(t, err)
					defer stmt.Free()
					upd := stmt.(*tree.Update)
					fn, ok := upd.Exprs[1].Expr.(*tree.FuncExpr)
					require.True(t, ok)
					require.Equal(t, "lateral", fn.FuncName.Compare())
				})

				t.Run("update_join_typecast_set_then_assign_set", func(t *testing.T) {
					const sql = "update p join q on null::set('a') is null, lateral ((select 7 as z)) x set p.k = x.z, p.v = lateral((select 7))"
					stmt, err := ParseOne(t.Context(), sql, 1)
					require.NoError(t, err)
					defer stmt.Free()
					upd := stmt.(*tree.Update)
					assertLateralDerivedSelect(t, upd.Tables)
					fn, ok := upd.Exprs[1].Expr.(*tree.FuncExpr)
					require.True(t, ok)
					require.Equal(t, "lateral", fn.FuncName.Compare())
				})

				t.Run("update_set_from", func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), "update p set k = 1, v = lateral((select 7)) from q", 1)
					require.NoError(t, err)
					defer stmt.Free()
					upd := stmt.(*tree.Update)
					fn, ok := upd.Exprs[1].Expr.(*tree.FuncExpr)
					require.True(t, ok)
					require.Equal(t, "lateral", fn.FuncName.Compare())
				})

				t.Run("insert_odku", func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), "insert into p values (1, 2) on duplicate key update k = 1, v = lateral((select 7))", 1)
					require.NoError(t, err)
					defer stmt.Free()
					ins := stmt.(*tree.Insert)
					fn, ok := ins.OnDuplicateUpdate[1].Expr.(*tree.FuncExpr)
					require.True(t, ok)
					require.Equal(t, "lateral", fn.FuncName.Compare())
				})

				t.Run("insert_set", func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), "insert into p set k = 1, v = lateral((select 7))", 1)
					require.NoError(t, err)
					defer stmt.Free()
					ins := stmt.(*tree.Insert)
					vc := ins.Rows.Select.(*tree.ValuesClause)
					fn, ok := vc.Rows[0][1].(*tree.FuncExpr)
					require.True(t, ok)
					require.Equal(t, "lateral", fn.FuncName.Compare())
				})

				t.Run("replace_set", func(t *testing.T) {
					stmt, err := ParseOne(t.Context(), "replace into p set k = 1, v = lateral((select 7))", 1)
					require.NoError(t, err)
					defer stmt.Free()
					rep := stmt.(*tree.Replace)
					vc := rep.Rows.Select.(*tree.ValuesClause)
					fn, ok := vc.Rows[0][1].(*tree.FuncExpr)
					require.True(t, ok)
					require.Equal(t, "lateral", fn.FuncName.Compare())
				})
			})
		})

		t.Run("merge_phase_state_transitions", func(t *testing.T) {
			lexReturningPhases := func(sql string) []lateralMergePhase {
				l := NewLexer(dialect.MYSQL, sql, 1)
				var lval yySymType
				var phases []lateralMergePhase
				for {
					tok := l.Lex(&lval)
					if tok == 0 {
						break
					}
					if tok == RETURNING {
						phases = append(phases, l.lateralFrame.mergePhase)
					}
				}
				return phases
			}

			got := lexReturningPhases(
				"merge into returning using s as returning on returning.k = s.k " +
					"when matched and returning.k = 1 then update set returning = 1, returning = 2 " +
					"when not matched then insert (k) values (s.k) returning 1",
			)
			require.Equal(t, []lateralMergePhase{
				lateralMergeBeforeAction, // target table name
				lateralMergeBeforeAction, // source alias after AS
				lateralMergeBeforeAction, // ON predicate ident
				lateralMergeBeforeAction, // WHEN ... AND predicate ident
				lateralMergeAction,       // first UPDATE SET lhs col
				lateralMergeAction,       // comma UPDATE SET lhs col
				lateralMergeNone,         // real DML RETURNING clause
			}, got)

			require.Equal(t, []lateralMergePhase{lateralMergeNone}, lexReturningPhases(
				"merge into t using s on t.k = s.k when matched then update set t.k = s.k returning 1",
			))
			require.Equal(t, []lateralMergePhase{lateralMergeNone}, lexReturningPhases(
				"merge into t using s on t.k = s.k when matched then delete returning 1",
			))
		})
	})
}

// Check the actual alias in the FROM list. With double parentheses, the
// same input can also parse as a call to a table function named lateral.
func assertLateralDerivedSelect(t *testing.T, tables tree.TableExprs) {
	t.Helper()
	var findAlias func(tree.TableExpr) *tree.AliasedTableExpr
	findAlias = func(expr tree.TableExpr) *tree.AliasedTableExpr {
		switch n := expr.(type) {
		case *tree.AliasedTableExpr:
			if n.As.Alias == "x" {
				return n
			}
			return findAlias(n.Expr)
		case *tree.JoinTableExpr:
			if a := findAlias(n.Left); a != nil {
				return a
			}
			return findAlias(n.Right)
		case *tree.ParenTableExpr:
			return findAlias(n.Expr)
		}
		return nil
	}
	var aliased *tree.AliasedTableExpr
	for _, tbl := range tables {
		if a := findAlias(tbl); a != nil {
			aliased = a
			break
		}
	}
	require.NotNil(t, aliased, "expected table alias x")
	inner := aliased.Expr
	for p, ok := inner.(*tree.ParenTableExpr); ok; p, ok = inner.(*tree.ParenTableExpr) {
		inner = p.Expr
	}
	require.IsType(t, &tree.Select{}, inner, "expected derived SELECT at x")
	require.True(t, aliased.Lateral, "expected Lateral=true at x")
}

// A non-reserved function name can also be the target of a parenthesized query.
func testFuncFromTableNames(t *testing.T) {
	// Check the first token itself: a later SELECT in a CTE or UNION could
	// otherwise mask failure to recognize the initial query term.
	for _, term := range []string{"select 1", "with c as (select 1) select * from c", "table p", "values row(1)"} {
		t.Run("query_start/"+term, func(t *testing.T) {
			l := NewLexer(dialect.MYSQL, "insert into trim ("+term+")", 1)
			var v yySymType
			for _, tok := range []int{INSERT, INTO, TRIM, '('} {
				require.Equal(t, tok, l.Lex(&v))
			}
			l.Lex(&v)
			require.Equal(t, lateralClauseExpr, l.lateralFrame.clause)
		})
	}

	assertDerivedSelect := func(t *testing.T, query tree.SelectStatement) {
		t.Helper()
		// The LATERAL is in the main query's rightmost SELECT, which may
		// follow a WITH clause or a parenthesized/set-operation query term.
		for {
			switch q := query.(type) {
			case *tree.Select:
				query = q.Select
			case *tree.ParenSelect:
				query = q.Select
			case *tree.UnionClause:
				query = q.Right
			case *tree.SelectClause:
				require.NotNil(t, q.From)
				assertLateralDerivedSelect(t, q.From.Tables)
				return
			default:
				t.Fatalf("unexpected query type %T", q)
			}
		}
	}

	statements := []struct {
		name   string
		prefix string
	}{
		{"insert_into", "insert into"},
		{"insert", "insert"},
		{"insert_ignore", "insert ignore into"},
		{"insert_overwrite", "insert overwrite into"},
		{"replace_into", "replace into"},
		{"replace", "replace"},
		{"replace_low_priority", "replace low_priority into"},
		{"create_table", "create table"},
		{"create_temporary_table", "create temporary table if not exists"},
	}
	queries := []struct {
		name string
		sql  string
	}{
		{"comma", "select 1 from p, lateral %sselect 7%s x"},
		{"correlated", "select x.z from (select 7 as u) p, lateral %sselect p.u as z%s x"},
		{"typecast_set_oj", "select 1 from p join q on null::set('a') is null, {oj r join s using(k)}, lateral %sselect 7%s x"},
		{"with_join", "with c as (select 1 as k) select 1 from c join lateral %sselect 7%s x on true"},
		{"union", "(select 1) union all select 1 from p, lateral %sselect 7%s x"},
		{"first_table", "select 1 from lateral %sselect 7%s x"},
		{"inside_oj", "select 1 from {oj lateral %sselect 7%s x}"},
		{"table_union", "table p union all select 1 from p, lateral %sselect 7%s x"},
		{"values_union", "values row(1) union all select 1 from p, lateral %sselect 7%s x"},
	}
	parens := []struct {
		name  string
		left  string
		right string
	}{
		{"single", "(", ")"},
		{"double", "((", "))"},
	}
	for _, keyword := range []string{"trim", "substring", "substr", "mid", "extract"} {
		for _, target := range []string{keyword, "db." + keyword} {
			for _, statement := range statements {
				for _, query := range queries {
					for _, p := range parens {
						name := statement.name + "/" + target + "/" + query.name + "/" + p.name
						t.Run(name, func(t *testing.T) {
							sql := statement.prefix + " " + target + " (" + fmt.Sprintf(query.sql, p.left, p.right) + ")"
							stmt, err := ParseOne(t.Context(), sql, 1)
							require.NoError(t, err, sql)
							defer stmt.Free()
							switch s := stmt.(type) {
							case *tree.Insert:
								assertDerivedSelect(t, s.Rows)
							case *tree.Replace:
								assertDerivedSelect(t, s.Rows)
							case *tree.CreateTable:
								require.True(t, s.IsAsSelect)
								assertDerivedSelect(t, s.AsSource)
							default:
								t.Fatalf("unexpected statement %T", stmt)
							}
						})
					}
				}
			}
		}
	}

	for _, prefix := range []string{"insert into", "replace into"} {
		t.Run(prefix+"_returning_udf", func(t *testing.T) {
			sql := prefix + " db.trim (select 1 from p join q on null::set('a') is null, {oj r join s using(k)}, lateral ((select 7)) x) returning 1, lateral((select 7))"
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err, sql)
			defer stmt.Free()
			var returning tree.SelectExprs
			switch s := stmt.(type) {
			case *tree.Insert:
				assertDerivedSelect(t, s.Rows)
				returning = s.Returning
			case *tree.Replace:
				assertDerivedSelect(t, s.Rows)
				returning = s.Returning
			default:
				t.Fatalf("unexpected statement %T", stmt)
			}
			require.Len(t, returning, 2)
			fn, ok := returning[1].Expr.(*tree.FuncExpr)
			require.True(t, ok)
			require.Equal(t, "lateral", fn.FuncName.Compare())
		})
	}

	for _, p := range parens {
		t.Run("procedure_if_0/"+p.name, func(t *testing.T) {
			sql := "begin if 0 then insert into db.trim (select 1 from p, lateral " + p.left + "select 7" + p.right + " x); end if; select 7; end"
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err, sql)
			defer stmt.Free()
			cs := stmt.(*tree.CompoundStmt)
			ifStmt := cs.Stmts[0].(*tree.IfStmt)
			insert := ifStmt.Body[0].(*tree.Insert)
			assertDerivedSelect(t, insert.Rows)
		})
	}

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"quoted_target", "insert into db.`trim` (select 1 from p, lateral (select 7) x)"},
		{"ordinary_target", "insert into db.dst (select 1 from p, lateral (select 7) x)"},
		{"target_columns", "insert into db.trim(k) (select 1 from p, lateral (select 7) x)"},
		{"unparenthesized_query", "insert into db.trim select 1 from p, lateral (select 7) x"},
		{"nested_query", "insert into db.trim ((select 1 from p, lateral (select 7) x))"},
		{"ctas", "create table db.trim as (select 1 from p, lateral (select 7) x)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err, tc.sql)
			defer stmt.Free()
			switch s := stmt.(type) {
			case *tree.Insert:
				assertDerivedSelect(t, s.Rows)
			case *tree.CreateTable:
				require.True(t, s.IsAsSelect)
				assertDerivedSelect(t, s.AsSource)
			default:
				t.Fatalf("unexpected statement %T", stmt)
			}
		})
	}

	// A real function's FROM introduces an expression. The inner scalar
	// subquery opens its own frame and must not change that classification.
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"trim", "select trim(a from lateral((select 7)))"},
		{"substring", "select substring(a from lateral((select 7)))"},
		{"substr", "select substr(a from lateral((select 7)))"},
		{"mid", "select mid(a from lateral((select 7)))"},
		{"extract", "select extract(day from lateral((select 7)))"},
		{"trim_subquery", "select trim((select 1) from lateral((select 7)))"},
		{"trim_values", "select trim(values(v) from lateral((select 7)))"},
		{"substring_values", "select substring(values(v) from lateral((select 7)))"},
	} {
		t.Run(tc.name+"_from_udf", func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err, tc.sql)
			defer stmt.Free()
			sc := stmt.(*tree.Select).Select.(*tree.SelectClause)
			outer, ok := sc.Exprs[0].Expr.(*tree.FuncExpr)
			require.True(t, ok)
			require.NotEmpty(t, outer.Exprs)
			inner, ok := outer.Exprs[len(outer.Exprs)-1].(*tree.FuncExpr)
			require.True(t, ok)
			require.Equal(t, "lateral", inner.FuncName.Compare())
		})
	}
}
