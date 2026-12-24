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

package embed

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestNamedWindowClauses(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		const dbName = "named_window_embed_test"
		_, err = db.ExecContext(ctx, "drop database if exists "+dbName)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "create database "+dbName)
		require.NoError(t, err)
		defer func() {
			_, _ = db.ExecContext(ctx, "drop database if exists "+dbName)
		}()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "use "+dbName)
		require.NoError(t, err)

		_, err = conn.ExecContext(ctx, "create table events (id int primary key, grp int, ord int, v int)")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "insert into events values (1, 1, 1, 10), (2, 1, 2, 20), (3, 1, 2, 30), (4, 2, 1, 7), (5, 2, 2, 8)")
		require.NoError(t, err)

		queryIntRows := func(query string, args ...any) [][]sql.NullInt64 {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query, args...)
			require.NoError(t, err, "query: %s", query)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			var out [][]sql.NullInt64
			for rows.Next() {
				row := make([]sql.NullInt64, len(cols))
				ptrs := make([]any, len(cols))
				for i := range row {
					ptrs[i] = &row[i]
				}
				require.NoError(t, rows.Scan(ptrs...))
				out = append(out, row)
			}
			require.NoError(t, rows.Err())
			return out
		}

		ints := func(vals ...int64) []sql.NullInt64 {
			row := make([]sql.NullInt64, len(vals))
			for i, v := range vals {
				row[i] = sql.NullInt64{Int64: v, Valid: true}
			}
			return row
		}

		requireMySQLError := func(query string, wantCode uint16, wantSubstr string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.Error(t, err, "expected error for: %s", query)
			var myErr *mysql.MySQLError
			require.True(t, errors.As(err, &myErr), "expected *mysql.MySQLError, got %T: %v", err, err)
			require.Equal(t, wantCode, myErr.Number, "unexpected MySQL error code for %s: %v", query, err)
			require.Equal(t, [5]byte{'H', 'Y', '0', '0', '0'}, myErr.SQLState, "unexpected SQLSTATE for %s: %v", query, err)
			if wantSubstr != "" {
				require.Contains(t, myErr.Message, wantSubstr)
			}
		}

		t.Run("reuse_and_chained_inheritance", func(t *testing.T) {
			// Forward reference: ordered_win references base_win declared later.
			got := queryIntRows(`
				select id,
				       row_number() over ordered_win as rn,
				       sum(v) over ordered_win as running_sum,
				       lag(v, 1, -1) over ordered_win as prev_v,
				       lead(v, 1, -1) over ordered_win as next_v
				from events
				window ordered_win as (base_win order by ord, id),
				       base_win as (partition by grp)
				order by id`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 1, 10, -1, 20),
				ints(2, 2, 30, 10, 30),
				ints(3, 3, 60, 20, -1),
				ints(4, 1, 7, -1, 8),
				ints(5, 2, 15, 7, -1),
			}, got)

			// Default RANGE frame peer handling on tied ord values.
			gotPeers := queryIntRows(`
				select id,
				       rank() over peer_win as rnk,
				       dense_rank() over peer_win as drnk,
				       sum(v) over peer_win as peer_sum
				from events
				window base_win as (partition by grp),
				       peer_win as (base_win order by ord)
				order by id`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 1, 1, 10),
				ints(2, 2, 2, 60),
				ints(3, 2, 2, 60),
				ints(4, 1, 1, 7),
				ints(5, 2, 2, 15),
			}, gotPeers)

			// 3-level inheritance chain with explicit frame on leaf window.
			gotChain := queryIntRows(`
				select id,
				       sum(v) over w3 as win_sum,
				       first_value(v) over w3 as fv,
				       last_value(v) over w3 as lv
				from events
				window w1 as (partition by grp),
				       w2 as (w1 order by ord, id),
				       w3 as (w2 rows between 1 preceding and current row)
				order by id`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 10, 10, 10),
				ints(2, 30, 10, 20),
				ints(3, 50, 20, 30),
				ints(4, 7, 7, 7),
				ints(5, 15, 7, 8),
			}, gotChain)
		})

		t.Run("inline_overrides_and_clauses", func(t *testing.T) {
			// Inline frame overrides on top of named window.
			gotFrames := queryIntRows(`
				select id,
				       sum(v) over (w rows between 1 preceding and current row) as s_prev,
				       sum(v) over (w rows between current row and 1 following) as s_next
				from events
				window w as (partition by grp order by ord, id)
				order by id`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 10, 30),
				ints(2, 30, 50),
				ints(3, 50, 30),
				ints(4, 7, 15),
				ints(5, 15, 8),
			}, gotFrames)

			// Inline ORDER BY refinement on un-ordered base window.
			gotOrder := queryIntRows(`
				select id, row_number() over (p order by id desc) as rn_desc
				from events
				window p as (partition by grp)
				order by id`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 3),
				ints(2, 2),
				ints(3, 1),
				ints(4, 2),
				ints(5, 1),
			}, gotOrder)

			// SELECT DISTINCT + named window.
			gotDistinct := queryIntRows(`
				select distinct grp, sum(v) over w as grp_total
				from events
				window w as (partition by grp)
				order by grp`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 60),
				ints(2, 15),
			}, gotDistinct)

			// GROUP BY + HAVING + ORDER BY window reference.
			gotGroup := queryIntRows(`
				select grp, sum(v) as gsum, rank() over w as rnk
				from events
				group by grp
				having sum(v) > 0
				window w as (order by sum(v) desc)
				order by rank() over w, grp`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 60, 1),
				ints(2, 15, 2),
			}, gotGroup)

			// GROUP BY ... WITH ROLLUP + named window.
			gotRollup := queryIntRows(`
				select grp, sum(v) as gsum, sum(sum(v)) over w as total_all
				from events
				group by grp with rollup
				window w as ()
				order by grp is null, grp`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 60, 150),
				ints(2, 15, 150),
				{{Valid: false}, {Int64: 75, Valid: true}, {Int64: 150, Valid: true}},
			}, gotRollup)

			// SELECT ... INTO @var ... WINDOW w AS (...).
			_, err := conn.ExecContext(ctx, `
				select max(v) over w into @named_win_max
				from events
				window w as ()
				limit 1`)
			require.NoError(t, err)
			var maxVal int64
			require.NoError(t, conn.QueryRowContext(ctx, "select @named_win_max").Scan(&maxVal))
			require.Equal(t, int64(30), maxVal)

			// RANGE remains non-reserved outside frame specification.
			var rVal int64
			require.NoError(t, conn.QueryRowContext(ctx, "select 1 as range").Scan(&rVal))
			require.Equal(t, int64(1), rVal)
		})

		t.Run("error_diagnostics", func(t *testing.T) {
			requireMySQLError("select row_number() over missing_w from events", 3579, "Window name 'missing_w' is not defined.")
			requireMySQLError("select 1 from events window w as (), w as ()", 3591, "Window 'w' is defined twice.")
			requireMySQLError("select 1 from events window W as (), w as ()", 3591, "Window 'w' is defined twice.")
			requireMySQLError("select 1 from events window w1 as (w2), w2 as (w1)", 3580, "circularity")
			requireMySQLError("select 1 from events window w1 as (w1)", 3580, "circularity")
			requireMySQLError("select 1 from events window w1 as (), w2 as (w1 partition by grp)", 3581, "cannot define partitioning")
			requireMySQLError("select sum(v) over (w1 partition by grp) from events window w1 as ()", 3581, "cannot define partitioning")
			requireMySQLError("select 1 from events window w1 as (order by id rows unbounded preceding), w2 as (w1)", 3582, "has a frame definition")
			requireMySQLError("select sum(v) over (w1) from events window w1 as (order by id rows unbounded preceding)", 3582, "has a frame definition")
			requireMySQLError(
				"select row_number() over child_w from events window base_w as (order by ord), child_w as (base_w order by id)",
				3583,
				"Window 'child_w' cannot inherit 'base_w' since both contain an ORDER BY clause.",
			)
			requireMySQLError(
				"select row_number() over (base_w order by id) from events window base_w as (order by ord)",
				3583,
				"Window '<unnamed window>' cannot inherit 'base_w' since both contain an ORDER BY clause.",
			)

			// 127 windows allowed; 128 rejected (MySQL 4086).
			makeWindowList := func(n int) string {
				var b strings.Builder
				for i := range n {
					if i > 0 {
						b.WriteString(", ")
					}
					b.WriteString("w")
					b.WriteString(strconv.Itoa(i))
					b.WriteString(" as ()")
				}
				return b.String()
			}
			var cnt int64
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from events window "+makeWindowList(127)).Scan(&cnt))
			require.Equal(t, int64(5), cnt)
			got127 := queryIntRows("select id, row_number() over w0 from events window " + makeWindowList(127) + " order by id")
			require.Len(t, got127, 5)
			requireMySQLError("select count(*) from events window "+makeWindowList(128), 4086, "Too many windows in SELECT: 128. Maximum allowed is 127.")
			requireMySQLError("select row_number() over (w0) from events window "+makeWindowList(127), 4086, "Too many windows in SELECT: 128. Maximum allowed is 127.")
		})

		t.Run("views_show_create_and_replay", func(t *testing.T) {
			const createViewSQL = `create view v_named_win as
				select id,
				       row_number() over ordered_win as rn,
				       sum(v) over (ordered_win rows between 1 preceding and current row) as roll_sum
				from events
				window base_win as (partition by grp),
				       ordered_win as (base_win order by ord, id)`
			_, err := conn.ExecContext(ctx, createViewSQL)
			require.NoError(t, err)

			wantRows := [][]sql.NullInt64{
				ints(1, 1, 10),
				ints(2, 2, 30),
				ints(3, 3, 50),
				ints(4, 1, 7),
				ints(5, 2, 15),
			}
			require.Equal(t, wantRows, queryIntRows("select id, rn, roll_sum from v_named_win order by id"))

			var viewName, showDDL, charset, collation string
			require.NoError(t, conn.QueryRowContext(ctx, "show create view v_named_win").Scan(&viewName, &showDDL, &charset, &collation))
			require.Equal(t, "v_named_win", viewName)
			lowerDDL := strings.ToLower(showDDL)
			require.Contains(t, lowerDDL, "window")
			require.Contains(t, lowerDDL, "base_win")
			require.Contains(t, lowerDDL, "ordered_win")

			// Replay the exact SHOW CREATE VIEW output and confirm identical results.
			_, err = conn.ExecContext(ctx, "drop view v_named_win")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, showDDL)
			require.NoError(t, err)
			require.Equal(t, wantRows, queryIntRows("select id, rn, roll_sum from v_named_win order by id"))
		})

		t.Run("cte_and_subquery_scopes", func(t *testing.T) {
			// CTE and outer query share the same window name with independent definitions.
			gotCTE := queryIntRows(`
				with cte as (
					select id, grp, v, sum(v) over w as inner_sum
					from events
					window w as (partition by grp)
				)
				select id, inner_sum, sum(v) over w as outer_sum
				from cte
				window w as ()
				order by id`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 60, 75),
				ints(2, 60, 75),
				ints(3, 60, 75),
				ints(4, 15, 75),
				ints(5, 15, 75),
			}, gotCTE)

			// Derived table and scalar subquery each own an independent window scope.
			gotSub := queryIntRows(`
				select d.id,
				       d.sub_sum,
				       (select max(s) from (select sum(v) over w as s from events window w as (partition by grp)) t) as max_grp_sum,
				       sum(d.v) over w as outer_sum
				from (
					select id, grp, v, sum(v) over w as sub_sum
					from events
					window w as (partition by grp)
				) d
				window w as ()
				order by d.id`)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 60, 60, 75),
				ints(2, 60, 60, 75),
				ints(3, 60, 60, 75),
				ints(4, 15, 60, 75),
				ints(5, 15, 60, 75),
			}, gotSub)

			// Outer named window is NOT visible in inner query block.
			requireMySQLError(
				"select (select row_number() over outer_w from events e2 limit 1) from events e1 window outer_w as (order by id)",
				3579,
				"Window name 'outer_w' is not defined.",
			)
		})

		t.Run("prepared_statements", func(t *testing.T) {
			// SQL PREPARE / EXECUTE with used named window parameter.
			_, err := conn.ExecContext(ctx,
				"prepare ps_used from 'select id, sum(v) over w as s from events window w as (partition by grp order by ord, id rows ? preceding) order by id'")
			require.NoError(t, err)
			defer func() {
				_, _ = conn.ExecContext(ctx, "deallocate prepare ps_used")
			}()

			_, err = conn.ExecContext(ctx, "set @p = 0")
			require.NoError(t, err)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 10),
				ints(2, 20),
				ints(3, 30),
				ints(4, 7),
				ints(5, 8),
			}, queryIntRows("execute ps_used using @p"))

			_, err = conn.ExecContext(ctx, "set @p = 1")
			require.NoError(t, err)
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 10),
				ints(2, 30),
				ints(3, 50),
				ints(4, 7),
				ints(5, 15),
			}, queryIntRows("execute ps_used using @p"))

			// SQL PREPARE / EXECUTE with unused named window parameter retains arity.
			_, err = conn.ExecContext(ctx,
				"prepare ps_unused from 'select count(*) from events window unused_w as (order by ord rows ? preceding)'")
			require.NoError(t, err)
			defer func() {
				_, _ = conn.ExecContext(ctx, "deallocate prepare ps_unused")
			}()
			require.Equal(t, [][]sql.NullInt64{ints(5)}, queryIntRows("execute ps_unused using @p"))

			// Binary protocol COM_STMT_PREPARE / COM_STMT_EXECUTE.
			stmtUsed, err := conn.PrepareContext(ctx,
				"select id, sum(v) over w as s from events window w as (partition by grp order by ord, id rows ? preceding) order by id")
			require.NoError(t, err)
			defer stmtUsed.Close()

			execStmtIntRows := func(stmt *sql.Stmt, args ...any) [][]sql.NullInt64 {
				t.Helper()
				rows, err := stmt.QueryContext(ctx, args...)
				require.NoError(t, err)
				defer rows.Close()
				cols, err := rows.Columns()
				require.NoError(t, err)
				var out [][]sql.NullInt64
				for rows.Next() {
					row := make([]sql.NullInt64, len(cols))
					ptrs := make([]any, len(cols))
					for i := range row {
						ptrs[i] = &row[i]
					}
					require.NoError(t, rows.Scan(ptrs...))
					out = append(out, row)
				}
				require.NoError(t, rows.Err())
				return out
			}
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 10),
				ints(2, 20),
				ints(3, 30),
				ints(4, 7),
				ints(5, 8),
			}, execStmtIntRows(stmtUsed, 0))
			require.Equal(t, [][]sql.NullInt64{
				ints(1, 10),
				ints(2, 30),
				ints(3, 50),
				ints(4, 7),
				ints(5, 15),
			}, execStmtIntRows(stmtUsed, 1))

			stmtUnused, err := conn.PrepareContext(ctx,
				"select count(*) from events window unused_w as (order by ord rows ? preceding)")
			require.NoError(t, err)
			defer stmtUnused.Close()
			require.Equal(t, [][]sql.NullInt64{ints(5)}, execStmtIntRows(stmtUnused, 1))
		})

		t.Run("r2_regressions", func(t *testing.T) {
			// F2: legacy unquoted `window` table/column/alias identifiers and view replay.
			_, err := conn.ExecContext(ctx, "create table window (window int)")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "insert into window values (10), (20)")
			require.NoError(t, err)
			require.Equal(t, [][]sql.NullInt64{ints(10), ints(20)}, queryIntRows("select window from window order by window"))
			require.Equal(t, [][]sql.NullInt64{ints(1)}, queryIntRows("select 1 as window"))
			require.Equal(t, [][]sql.NullInt64{ints(1)}, queryIntRows("select 1 window"))
			require.Equal(t, [][]sql.NullInt64{
				ints(10, 1),
				ints(20, 2),
			}, queryIntRows("select window, row_number() over window from window window window window as (order by window) order by window"))

			_, err = conn.ExecContext(ctx, "create view v_legacy_window as select 1 as window")
			require.NoError(t, err)
			require.Equal(t, [][]sql.NullInt64{ints(1)}, queryIntRows("select window from v_legacy_window"))
			var lvName, lvDDL, lvCS, lvCol string
			require.NoError(t, conn.QueryRowContext(ctx, "show create view v_legacy_window").Scan(&lvName, &lvDDL, &lvCS, &lvCol))
			_, err = conn.ExecContext(ctx, "drop view v_legacy_window")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, lvDDL)
			require.NoError(t, err)
			require.Equal(t, [][]sql.NullInt64{ints(1)}, queryIntRows("select window from v_legacy_window"))

			// F3: PREPARE invalidation tracks view dependencies inside unused WINDOW clauses.
			_, err = conn.ExecContext(ctx, "create view v_src_r2 as select 1 as a")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "prepare ps_view_unused from 'select 1 window unused_w as (order by (select a from v_src_r2 limit 1))'")
			require.NoError(t, err)
			defer func() {
				_, _ = conn.ExecContext(ctx, "deallocate prepare ps_view_unused")
			}()
			require.Equal(t, [][]sql.NullInt64{ints(1)}, queryIntRows("execute ps_view_unused"))
			_, err = conn.ExecContext(ctx, "alter view v_src_r2 as select 2 as a")
			require.NoError(t, err)
			require.Equal(t, [][]sql.NullInt64{ints(1)}, queryIntRows("execute ps_view_unused"))
			_, err = conn.ExecContext(ctx, "drop view v_src_r2")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "execute ps_view_unused")
			require.Error(t, err, "expected prepared statement to invalidate after dropping view referenced in unused WINDOW")

			// F4: ROLLUP with 128 bare named-window reuses succeeds; 128 parenthesized rejects with 4086.
			makeRollup := func(n int, paren bool) string {
				var b strings.Builder
				b.WriteString("select grp")
				for i := range n {
					b.WriteString(", sum(count(*)) over ")
					if paren {
						b.WriteString("(w)")
					} else {
						b.WriteString("w")
					}
					b.WriteString(" as c")
					b.WriteString(strconv.Itoa(i))
				}
				b.WriteString(" from events group by grp with rollup window w as () order by grp is null, grp")
				return b.String()
			}
			rollupRows := queryIntRows(makeRollup(128, false))
			require.Len(t, rollupRows, 3)
			require.Equal(t, int64(10), rollupRows[0][1].Int64)
			require.Equal(t, int64(10), rollupRows[0][128].Int64)
			requireMySQLError(makeRollup(128, true), 4086, "Too many windows in SELECT")

			// F6: Implicit result column headings preserve named-window spelling.
			queryCols := func(q string) []string {
				t.Helper()
				rows, err := conn.QueryContext(ctx, q)
				require.NoError(t, err)
				defer rows.Close()
				cols, err := rows.Columns()
				require.NoError(t, err)
				for rows.Next() {
				}
				require.NoError(t, rows.Err())
				return cols
			}
			require.Equal(t, []string{"row_number() over w"}, queryCols("select row_number() over w from events window w as (order by id)"))
			require.Equal(t, [][]sql.NullInt64{
				ints(1), ints(2), ints(3), ints(4), ints(5),
			}, queryIntRows("select d.`row_number() over w` from (select row_number() over w from events window w as (order by id)) d order by 1"))
			require.Equal(t, []string{"grp", "sum(sum(v)) over w"}, queryCols("select grp, sum(sum(v)) over w from events group by grp with rollup window w as ()"))
			_, err = conn.ExecContext(ctx, "create view v_heading_r2 as select row_number() over w from events window w as (order by id)")
			require.NoError(t, err)
			require.Equal(t, []string{"row_number() over w"}, queryCols("select * from v_heading_r2"))

			// F7: CREATE/ALTER VIEW reject temporary tables in direct and nested unused WINDOW clauses.
			_, err = conn.ExecContext(ctx, "create temporary table tmp_win_r2 (v int)")
			require.NoError(t, err)
			requireMySQLError(
				"create view v_tmp_direct as select 1 window unused_w as (order by (select v from tmp_win_r2 limit 1))",
				1352,
				"View's SELECT refers to a temporary table",
			)
			requireMySQLError(
				"create view v_tmp_nested as select 1 window w1 as (order by (select 1 window w2 as (order by (select v from tmp_win_r2 limit 1))))",
				1352,
				"View's SELECT refers to a temporary table",
			)
			requireMySQLError(
				"alter view v_heading_r2 as select 1 window unused_w as (order by (select v from tmp_win_r2 limit 1))",
				1352,
				"View's SELECT refers to a temporary table",
			)
			_, err = conn.ExecContext(ctx, "create view v_persist_r2 as select 1 window unused_w as (order by (select v from events limit 1))")
			require.NoError(t, err)
		})

		t.Run("bvt_same_instance_repeat_zero_residue", func(t *testing.T) {
			makeWindowList := func(n int) string {
				var b strings.Builder
				for i := range n {
					if i > 0 {
						b.WriteString(", ")
					}
					b.WriteString("w")
					b.WriteString(strconv.Itoa(i))
					b.WriteString(" as ()")
				}
				return b.String()
			}
			for pass := range 2 {
				_, err := conn.ExecContext(ctx, "drop database if exists mysql_compat_named_window")
				require.NoError(t, err, "pass %d", pass)
				_, err = conn.ExecContext(ctx, "create database mysql_compat_named_window")
				require.NoError(t, err, "pass %d", pass)
				_, err = conn.ExecContext(ctx, "use mysql_compat_named_window")
				require.NoError(t, err, "pass %d", pass)
				_, err = conn.ExecContext(ctx, "create table named_window_events (id int primary key, grp int, ord int, v int)")
				require.NoError(t, err, "pass %d", pass)
				_, err = conn.ExecContext(ctx, "insert into named_window_events values (1, 1, 1, 10), (2, 1, 2, 20), (3, 2, 1, 7), (4, 2, 2, 8)")
				require.NoError(t, err, "pass %d", pass)

				require.Equal(t, [][]sql.NullInt64{
					ints(1, 1, 1),
					ints(2, 2, 2),
					ints(3, 1, 1),
					ints(4, 2, 2),
				}, queryIntRows("select id, row_number() over ordered_win as rn, rank() over ordered_win as rnk from named_window_events window base_win as (partition by grp), ordered_win as (base_win order by ord) order by id"))

				_, err = conn.ExecContext(ctx, "prepare unused_named_window from 'select count(*) from named_window_events window unused_win as (order by ord rows ? preceding)'")
				require.NoError(t, err, "pass %d", pass)
				_, err = conn.ExecContext(ctx, "set @preceding = 1")
				require.NoError(t, err, "pass %d", pass)
				require.Equal(t, [][]sql.NullInt64{ints(4)}, queryIntRows("execute unused_named_window using @preceding"))
				_, err = conn.ExecContext(ctx, "deallocate prepare unused_named_window")
				require.NoError(t, err, "pass %d", pass)

				requireMySQLError("select row_number() over missing_win from named_window_events", 3579, "Window name 'missing_win' is not defined.")
				requireMySQLError("select row_number() over child_win from named_window_events window base_win as (order by ord), child_win as (base_win order by id)", 3583, "Window 'child_win' cannot inherit 'base_win' since both contain an ORDER BY clause.")

				require.Equal(t, [][]sql.NullInt64{ints(4)}, queryIntRows("select count(*) from named_window_events window "+makeWindowList(127)))
				requireMySQLError("select count(*) from named_window_events window "+makeWindowList(128), 4086, "Too many windows in SELECT: 128. Maximum allowed is 127.")

				_, err = conn.ExecContext(ctx, "drop database mysql_compat_named_window")
				require.NoError(t, err, "pass %d", pass)
				var residue []string
				func() {
					rows, err := conn.QueryContext(ctx, "show databases like 'mysql_compat_named_window'")
					require.NoError(t, err, "pass %d", pass)
					defer rows.Close()
					for rows.Next() {
						var name string
						require.NoError(t, rows.Scan(&name))
						residue = append(residue, name)
					}
					require.NoError(t, rows.Err())
				}()
				require.Empty(t, residue, "pass %d left database residue", pass)
			}
			_, err = conn.ExecContext(ctx, "use "+dbName)
			require.NoError(t, err)
		})

		t.Run("r4_sibling_window_error_preservation", func(t *testing.T) {
			requireSubMySQLError := func(t *testing.T, query string, wantCode uint16, wantSubstr string) {
				t.Helper()
				_, err := conn.ExecContext(ctx, query)
				require.Error(t, err, "expected error for: %s", query)
				var myErr *mysql.MySQLError
				require.True(t, errors.As(err, &myErr), "expected *mysql.MySQLError, got %T: %v", err, err)
				require.Equal(t, wantCode, myErr.Number, "unexpected MySQL error code for %s: %v", query, err)
				require.Equal(t, [5]byte{'H', 'Y', '0', '0', '0'}, myErr.SQLState, "unexpected SQLSTATE for %s: %v", query, err)
				if wantSubstr != "" {
					require.Contains(t, myErr.Message, wantSubstr)
				}
			}

			t.Run("missing_first_sibling", func(t *testing.T) {
				requireSubMySQLError(
					t,
					"select sum(v) over missing + sum(v) over w from events window w as ()",
					3579,
					"Window name 'missing' is not defined.",
				)
			})

			t.Run("valid_first_sibling", func(t *testing.T) {
				requireSubMySQLError(
					t,
					"select sum(v) over w + sum(v) over missing from events window w as ()",
					3579,
					"Window name 'missing' is not defined.",
				)
			})

			t.Run("valid_pair_control", func(t *testing.T) {
				got := queryIntRows(`
					select id, sum(v) over w + sum(v) over w as doubled
					from events
					window w as (partition by grp)
					order by id`)
				require.Equal(t, [][]sql.NullInt64{
					ints(1, 120),
					ints(2, 120),
					ints(3, 120),
					ints(4, 30),
					ints(5, 30),
				}, got)
			})

			t.Run("sibling_error_shapes", func(t *testing.T) {
				requireSubMySQLError(
					t,
					"select id from events window w as () order by sum(v) over missing + sum(v) over w",
					3579,
					"Window name 'missing' is not defined.",
				)
				requireSubMySQLError(
					t,
					"select case when sum(v) over missing > 0 then sum(v) over w else 0 end from events window w as ()",
					3579,
					"Window name 'missing' is not defined.",
				)
				requireSubMySQLError(
					t,
					"select coalesce(sum(v) over missing, sum(v) over w) from events window w as ()",
					3579,
					"Window name 'missing' is not defined.",
				)
				requireSubMySQLError(
					t,
					"select sum(v) over missing_a + sum(v) over missing_b from events window w as ()",
					3579,
					"Window name 'missing_a' is not defined.",
				)
				requireSubMySQLError(
					t,
					"select sum(v) over (w partition by grp) + sum(v) over w from events window w as ()",
					3581,
					"cannot define partitioning",
				)
				requireSubMySQLError(
					t,
					"select sum(v) over missing + sum(v) over w1 from events window w1 as (w2), w2 as (w1)",
					3580,
					"circularity",
				)
			})
		})
	})
}
