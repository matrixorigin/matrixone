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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func requireMySQLErr(t *testing.T, err error, wantNumber uint16, wantState string) {
	t.Helper()
	require.Error(t, err)
	var me *mysql.MySQLError
	require.True(t, errors.As(err, &me), "expected *mysql.MySQLError, got %T: %v", err, err)
	require.Equal(t, wantNumber, me.Number, "unexpected MySQL error number: %v", err)
	if wantState != "" {
		require.Equal(t, wantState, string(me.SQLState[:]), "unexpected SQLSTATE: %v", err)
	}
}

func TestUpdatableViewsAndCheckOption(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		exec := func(tb testing.TB, q string, args ...any) {
			tb.Helper()
			_, err := db.ExecContext(ctx, q, args...)
			require.NoError(tb, err, q)
		}
		execErr := func(q string, args ...any) error {
			_, err := db.ExecContext(ctx, q, args...)
			return err
		}
		queryInt := func(tb testing.TB, q string, args ...any) int {
			tb.Helper()
			var v int
			require.NoError(tb, db.QueryRowContext(ctx, q, args...).Scan(&v), q)
			return v
		}
		queryStr := func(tb testing.TB, q string, args ...any) string {
			tb.Helper()
			var v string
			require.NoError(tb, db.QueryRowContext(ctx, q, args...).Scan(&v), q)
			return v
		}

		exec(t, "drop database if exists uv_db1")
		exec(t, "drop database if exists uv_db2")
		exec(t, "create database uv_db1")
		exec(t, "create database uv_db2")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			_, _ = db.ExecContext(cleanup, "drop database if exists uv_db1")
			_, _ = db.ExecContext(cleanup, "drop database if exists uv_db2")
		}()
		exec(t, "use uv_db1")

		t.Run("simple_dml_insert_update_delete_replace_odku", func(t *testing.T) {
			exec(t, "create table t_base (id int primary key auto_increment, val int default 10, tag varchar(20) default 'init', secret int default 99)")
			exec(t, "create view v_star as select * from t_base")
			exec(t, "create view v_col (vid, vval, vtag) as select id, val, tag from t_base where val >= 0")

			// INSERT VALUES / SET / SELECT / auto_increment / default
			exec(t, "insert into v_col (vval, vtag) values (20, 'a'), (30, 'b')")
			exec(t, "insert into v_col set vval = 40, vtag = 'c'")
			exec(t, "insert into v_star (val, tag) select vval + 1, concat(vtag, '2') from v_col where vval = 20")
			require.Equal(t, 4, queryInt(t, "select count(*) from t_base"))
			require.Equal(t, 99, queryInt(t, "select secret from t_base where tag = 'a'"))

			// UPDATE: self-referencing, aliased, ORDER BY LIMIT, merged view WHERE
			exec(t, "insert into t_base (val, tag) values (-5, 'hidden')")
			exec(t, "update v_col set vval = vval + 5 where vtag = 'a'")
			require.Equal(t, 25, queryInt(t, "select val from t_base where tag = 'a'"))
			// Row with val = -5 is outside v_col WHERE (val >= 0), so UPDATE through v_col must not touch it.
			exec(t, "update v_col as a set a.vtag = 'nope' where a.vtag = 'hidden'")
			require.Equal(t, "hidden", queryStr(t, "select tag from t_base where val = -5"))
			exec(t, "update v_col set vtag = 'top' order by vval desc limit 1")
			require.Equal(t, 1, queryInt(t, "select count(*) from t_base where tag = 'top'"))

			// ODKU (VALUES() and AS row_alias)
			idA := queryInt(t, "select id from t_base where tag = 'a'")
			exec(t, fmt.Sprintf("insert into v_col (vid, vval, vtag) values (%d, 100, 'dup') on duplicate key update vval = values(vval) + 1, vtag = 'odku1'", idA))
			require.Equal(t, 101, queryInt(t, "select val from t_base where id = ?", idA))
			require.Equal(t, "odku1", queryStr(t, "select tag from t_base where id = ?", idA))
			exec(t, fmt.Sprintf("insert into v_col (vid, vval, vtag) values (%d, 200, 'dup2') as nr on duplicate key update vval = nr.vval + 2, vtag = 'odku2'", idA))
			require.Equal(t, 202, queryInt(t, "select val from t_base where id = ?", idA))

			// REPLACE VALUES & SET
			exec(t, fmt.Sprintf("replace into v_col (vid, vval, vtag) values (%d, 300, 'rep1')", idA))
			require.Equal(t, 300, queryInt(t, "select val from t_base where id = ?", idA))
			exec(t, fmt.Sprintf("replace into v_col set vid = %d, vval = 305, vtag = 'rep2'", idA))
			require.Equal(t, 305, queryInt(t, "select val from t_base where id = ?", idA))

			// DELETE: respects merged view WHERE, ORDER BY LIMIT, DELETE v FROM v
			exec(t, "delete from v_col where vtag = 'hidden'")
			require.Equal(t, 1, queryInt(t, "select count(*) from t_base where tag = 'hidden'"))
			exec(t, "delete from v_col order by vval desc limit 1")
			require.Equal(t, 0, queryInt(t, "select count(*) from t_base where id = ?", idA))
			exec(t, "delete v_col from v_col where vtag = 'b'")
			require.Equal(t, 0, queryInt(t, "select count(*) from t_base where tag = 'b'"))

			// Multi-table UPDATE & DELETE involving updatable view (row 'c' was renamed to 'top' with val=40 above)
			exec(t, "create table t_aux (id int primary key, delta int)")
			exec(t, "insert into t_aux select id, 7 from t_base where val >= 0")
			exec(t, "update v_col as v join t_aux as a on v.vid = a.id set v.vval = v.vval + a.delta")
			require.Equal(t, 47, queryInt(t, "select val from t_base where tag = 'top'"))
			exec(t, "delete v from v_col as v join t_aux as a on v.vid = a.id where v.vtag = 'top'")
			require.Equal(t, 0, queryInt(t, "select count(*) from t_base where tag = 'top'"))

			// Omitted NOT NULL column without default must fail with 1471 / HY000 (F9)
			exec(t, "create table t_strict (id int primary key, req int not null, opt int default 1)")
			exec(t, "create view v_strict as select id, opt from t_strict")
			requireMySQLErr(t, execErr("insert into v_strict (id, opt) values (1, 2)"), 1471, "HY000")
			requireMySQLErr(t, execErr("replace into v_strict (id, opt) values (1, 2)"), 1471, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from t_strict"))

			// Hidden base column cannot be referenced through v_col
			require.Error(t, execErr("update v_col set vval = 1 where secret = 99"))
			require.Error(t, execErr("delete from v_col where secret = 99"))

			// Fake-PK (no explicit primary key) updatable view DML (matches BVT autocommit_1 sequence)
			exec(t, "create table t_nopk (a int, b int)")
			exec(t, "insert into t_nopk values (100000, 3000)")
			exec(t, "create view v_nopk as select * from t_nopk")
			exec(t, "insert into v_nopk values (200, 300)")
			exec(t, "insert into v_nopk values (10, 10)")
			exec(t, "update v_nopk set a = 100000 where b = 3000")
			rows, err := db.QueryContext(ctx, "select a, b from v_nopk")
			require.NoError(t, err)
			defer rows.Close()
			var gotOrder [][2]int
			for rows.Next() {
				var a, b int
				require.NoError(t, rows.Scan(&a, &b))
				gotOrder = append(gotOrder, [2]int{a, b})
			}
			require.NoError(t, rows.Err())
			t.Logf("v_nopk order after update: %v", gotOrder)
			require.Len(t, gotOrder, 3)
			exec(t, "delete from v_nopk where a = 10")
			require.Equal(t, 2, queryInt(t, "select count(*) from v_nopk"))
		})

		t.Run("with_check_option_local_cascaded_null_and_alter_view", func(t *testing.T) {
			exec(t, "create table t_chk (id int primary key, a int, b int default 5, g int as (a * 2) stored)")
			exec(t, "create view v1_none as select id, a, b from t_chk where a > 0")
			exec(t, "create view v2_local as select id, a, b from v1_none where a < 10 with local check option")
			exec(t, "create view v2_cascaded as select id, a, b from v1_none where a < 10 with check option")
			exec(t, "create view v1_local as select id, a, b from t_chk where a > 0 with local check option")
			exec(t, "create view v2_over_local as select id, a, b from v1_local where a < 10")
			exec(t, "create view v3_local_over_casc as select id, a, b from v2_cascaded where a != 5 with local check option")
			exec(t, "create view v_gen_chk as select id, a, b from t_chk where g >= 10 with check option")
			exec(t, "create view v_def_chk as select id, a from t_chk where b = 5 with check option")

			// LOCAL on v2_local checks ONLY a < 10 (ignores v1_none's a > 0)
			exec(t, "insert into v2_local (id, a) values (1, -5)")
			requireMySQLErr(t, execErr("insert into v2_local (id, a) values (2, 20)"), 1369, "HY000")
			// SQL NULL (UNKNOWN) must FAIL WITH CHECK OPTION (1369)
			requireMySQLErr(t, execErr("insert into v2_local (id, a) values (3, null)"), 1369, "HY000")

			// CASCADED (default WITH CHECK OPTION) checks BOTH a < 10 AND v1_none's a > 0
			requireMySQLErr(t, execErr("insert into v2_cascaded (id, a) values (4, -5)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into v2_cascaded (id, a) values (5, 20)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into v2_cascaded (id, a) values (6, null)"), 1369, "HY000")
			exec(t, "insert into v2_cascaded (id, a) values (7, 5)")

			// v2_over_local has NONE on outer, LOCAL on v1_local -> checks ONLY a > 0
			exec(t, "insert into v2_over_local (id, a) values (8, 50)")
			requireMySQLErr(t, execErr("insert into v2_over_local (id, a) values (9, -1)"), 1369, "HY000")

			// 3-level: v3 (LOCAL, a != 5) -> v2 (CASCADED, a < 10) -> v1 (NONE, a > 0): checks ALL 3!
			requireMySQLErr(t, execErr("insert into v3_local_over_casc (id, a) values (10, 5)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into v3_local_over_casc (id, a) values (11, -1)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into v3_local_over_casc (id, a) values (12, 15)"), 1369, "HY000")
			exec(t, "insert into v3_local_over_casc (id, a) values (13, 6)")

			// Post-generated and post-default check evaluation
			exec(t, "insert into v_gen_chk (id, a) values (20, 5)")
			requireMySQLErr(t, execErr("insert into v_gen_chk (id, a) values (21, 4)"), 1369, "HY000")
			exec(t, "insert into v_def_chk (id, a) values (22, 1)")

			// UPDATE & ODKU & REPLACE check option enforcement
			requireMySQLErr(t, execErr("update v2_cascaded set a = 99 where id = 7"), 1369, "HY000")
			requireMySQLErr(t, execErr("update v2_cascaded set a = null where id = 7"), 1369, "HY000")
			requireMySQLErr(t, execErr("update v2_cascaded as x1 join v2_cascaded as x2 on x1.id = x2.id set x1.b = 6, x2.a = 99 where x1.id = 7"), 1369, "HY000")
			require.Equal(t, 5, queryInt(t, "select a from t_chk where id = 7"))
			requireMySQLErr(t, execErr("insert into v2_cascaded (id, a) values (7, 8) on duplicate key update a = 50"), 1369, "HY000")
			exec(t, "insert into v2_cascaded (id, a) values (7, 8) on duplicate key update a = 9")
			require.Equal(t, 9, queryInt(t, "select a from t_chk where id = 7"))
			requireMySQLErr(t, execErr("replace into v2_cascaded (id, a) values (7, -2)"), 1369, "HY000")
			exec(t, "replace into v2_cascaded (id, a) values (7, 4)")
			require.Equal(t, 4, queryInt(t, "select a from t_chk where id = 7"))

			// ALTER VIEW adding/changing/removing CHECK OPTION
			exec(t, "alter view v1_none as select id, a, b from t_chk where a > 0 with local check option")
			requireMySQLErr(t, execErr("insert into v1_none (id, a) values (30, -3)"), 1369, "HY000")
			exec(t, "alter view v1_none as select id, a, b from t_chk where a > 0")
			exec(t, "insert into v1_none (id, a) values (30, -3)")

			// Fallback parsing of pre-existing stored view whose ViewData JSON lacks check_option field
			legacyDDL := "create view v_legacy_chk as select id, a from t_chk where a > 0 with local check option"
			legacyRaw, err := json.Marshal(sqlplan.ViewData{Stmt: legacyDDL, DefaultDatabase: "uv_db1", SecurityType: "DEFINER"})
			require.NoError(t, err)
			require.NotContains(t, string(legacyRaw), "check_option")
			legacyCols := []*plan.ColDef{
				{Name: "id", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: false}},
				{Name: "a", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: true}},
			}
			createStoredTestView(t, ctx, cn, "uv_db1", "v_legacy_chk", legacyDDL, legacyRaw, legacyCols)
			requireMySQLErr(t, execErr("insert into v_legacy_chk (id, a) values (40, -1)"), 1369, "HY000")
			exec(t, "insert into v_legacy_chk (id, a) values (40, 2)")
		})

		t.Run("multi_row_atomicity_inside_explicit_transaction", func(t *testing.T) {
			exec(t, "create table t_atom (id int primary key, v int)")
			exec(t, "create view v_atom as select id, v from t_atom where v > 0 with check option")

			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()

			_, err = tx.ExecContext(ctx, "insert into v_atom values (1, 10)")
			require.NoError(t, err)
			// Row 1 passes (2, 20), row 2 fails (3, -1) -> entire INSERT must roll back, keeping (1, 10)!
			_, err = tx.ExecContext(ctx, "insert into v_atom values (2, 20), (3, -1)")
			requireMySQLErr(t, err, 1369, "HY000")

			_, err = tx.ExecContext(ctx, "insert into v_atom values (4, 40)")
			require.NoError(t, err)
			// Multi-row UPDATE where row 2 fails check option -> neither row updated!
			_, err = tx.ExecContext(ctx, "update v_atom set v = case when id = 1 then 15 else -5 end")
			requireMySQLErr(t, err, 1369, "HY000")

			// Multi-row REPLACE where row 2 fails check option -> neither row replaced!
			_, err = tx.ExecContext(ctx, "replace into v_atom values (1, 11), (4, -9)")
			requireMySQLErr(t, err, 1369, "HY000")

			require.NoError(t, tx.Commit())
			require.Equal(t, 2, queryInt(t, "select count(*) from t_atom"))
			require.Equal(t, 10, queryInt(t, "select v from t_atom where id = 1"))
			require.Equal(t, 40, queryInt(t, "select v from t_atom where id = 4"))
		})

		t.Run("non_updatable_1288_and_non_insertable_1471_and_computed_dup_cols", func(t *testing.T) {
			exec(t, "create table t_nu (id int primary key, a int, b int)")
			exec(t, "insert into t_nu values (1, 10, 20), (2, 30, 40)")
			exec(t, "create table t_nu2 (id int primary key, c int)")
			exec(t, "insert into t_nu2 values (1, 100)")

			nonUpdatable := []struct {
				name, ddl, col string
			}{
				{"v_dist", "create view v_dist as select distinct a from t_nu", "a"},
				{"v_grp", "create view v_grp as select a from t_nu group by a", "a"},
				{"v_hav", "create view v_hav as select a from t_nu group by a having count(*) >= 1", "a"},
				{"v_uni", "create view v_uni as select id from t_nu union select id from t_nu2", "id"},
				{"v_lim", "create view v_lim as select id from t_nu limit 1", "id"},
				{"v_win", "create view v_win as select id, row_number() over (order by id) as rn from t_nu", "id"},
				{"v_agg", "create view v_agg as select count(*) as cnt from t_nu", "cnt"},
				{"v_drv", "create view v_drv as select id from (select id from t_nu) d", "id"},
				{"v_cte", "create view v_cte as with w as (select id from t_nu) select id from w", "id"},
				{"v_tmp", "create algorithm = temptable view v_tmp as select id, a from t_nu", "a"},
				{"v_jn", "create view v_jn as select t_nu.id, t_nu2.c from t_nu join t_nu2 on t_nu.id = t_nu2.id", "c"},
				{"v_nof", "create view v_nof as select 1 as a", "a"},
				{"v_subsel", "create view v_subsel as select id, (select max(c) from t_nu2) as mc from t_nu", "id"},
				{"v_subself", "create view v_subself as select id, a from t_nu where a in (select a from t_nu)", "a"},
			}
			for _, tc := range nonUpdatable {
				exec(t, tc.ddl)
				requireMySQLErr(t, execErr("insert into "+tc.name+" ("+tc.col+") values (9)"), 1471, "HY000")
				requireMySQLErr(t, execErr("replace into "+tc.name+" ("+tc.col+") values (9)"), 1471, "HY000")
				requireMySQLErr(t, execErr("update "+tc.name+" set "+tc.col+" = 9"), 1288, "HY000")
				requireMySQLErr(t, execErr("delete from "+tc.name), 1288, "HY000")
			}

			// Computed column: allow UPDATE on direct col & DELETE, reject UPDATE on computed col (1288) & INSERT (1471)
			exec(t, "create view v_comp as select id, a + 1 as a1 from t_nu")
			exec(t, "update v_comp set id = 10 where a1 = 11")
			require.Equal(t, 1, queryInt(t, "select count(*) from t_nu where id = 10"))
			requireMySQLErr(t, execErr("update v_comp set a1 = 99 where id = 10"), 1288, "HY000")
			requireMySQLErr(t, execErr("insert into v_comp (id, a1) values (3, 5)"), 1471, "HY000")
			exec(t, "delete from v_comp where a1 = 11")
			require.Equal(t, 0, queryInt(t, "select count(*) from t_nu where id = 10"))

			// Duplicate base column refs
			exec(t, "create view v_dup as select id, a as x, a as y from t_nu")
			requireMySQLErr(t, execErr("insert into v_dup (id, x, y) values (3, 1, 2)"), 1471, "HY000")
			requireMySQLErr(t, execErr("update v_dup set x = 5, y = 6 where id = 2"), 1288, "HY000")
			exec(t, "update v_dup set x = 55 where id = 2")
			require.Equal(t, 55, queryInt(t, "select a from t_nu where id = 2"))

			// WHERE subquery referencing a DIFFERENT table is updatable & supports CHECK OPTION (INSERT/UPDATE/ODKU)
			exec(t, "create view v_subother as select id, a from t_nu where id in (select id from t_nu2) with check option")
			exec(t, "insert into v_subother (id, a) values (1, 77)")
			requireMySQLErr(t, execErr("insert into v_subother (id, a) values (99, 77)"), 1369, "HY000")
			exec(t, "insert into v_subother (id, a) values (1, 88) on duplicate key update a = 89")
			require.Equal(t, 89, queryInt(t, "select a from t_nu where id = 1"))
			requireMySQLErr(t, execErr("insert into v_subother (id, a) values (1, 88) on duplicate key update id = 99"), 1369, "HY000")
			requireMySQLErr(t, execErr("update v_subother set id = 99 where id = 1"), 1369, "HY000")
			exec(t, "update v_subother set a = 91 where id = 1")
			require.Equal(t, 91, queryInt(t, "select a from t_nu where id = 1"))
		})

		t.Run("cross_db_views_and_prepare_execute_redefinition", func(t *testing.T) {
			exec(t, "create table uv_db2.t_x (id int primary key, v int)")
			exec(t, "create view uv_db1.v_x1 as select id, v from uv_db2.t_x where v > 0 with check option")
			exec(t, "create view uv_db1.v_x2 as select id as k, v as val from uv_db1.v_x1 where v < 100 with cascaded check option")

			exec(t, "insert into uv_db1.v_x2 (k, val) values (1, 50)")
			requireMySQLErr(t, execErr("insert into uv_db1.v_x2 (k, val) values (2, -5)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into uv_db1.v_x2 (k, val) values (3, 200)"), 1369, "HY000")
			exec(t, "update uv_db1.v_x2 set uv_db1.v_x2.val = 60 where uv_db1.v_x2.k = 1")
			require.Equal(t, 60, queryInt(t, "select v from uv_db2.t_x where id = 1"))

			// Text PREPARE/EXECUTE + ALTER VIEW invalidation
			exec(t, "prepare p_ins from 'insert into uv_db1.v_x1 (id, v) values (?, ?)'")
			exec(t, "set @id = 10, @v = 25")
			exec(t, "execute p_ins using @id, @v")
			require.Equal(t, 25, queryInt(t, "select v from uv_db2.t_x where id = 10"))

			// Tighten view check option via ALTER VIEW -> prepared statement must rebind and enforce new predicate!
			exec(t, "alter view uv_db1.v_x1 as select id, v from uv_db2.t_x where v > 100 with check option")
			exec(t, "set @id = 11, @v = 25")
			requireMySQLErr(t, execErr("execute p_ins using @id, @v"), 1369, "HY000")
			exec(t, "set @id = 12, @v = 150")
			exec(t, "execute p_ins using @id, @v")
			require.Equal(t, 150, queryInt(t, "select v from uv_db2.t_x where id = 12"))
			exec(t, "deallocate prepare p_ins")

			// Binary protocol PREPARE/EXECUTE + CREATE OR REPLACE VIEW + DROP VIEW
			stmt, err := db.PrepareContext(ctx, "update uv_db1.v_x1 set v = ? where id = ?")
			require.NoError(t, err)
			defer stmt.Close()
			_, err = stmt.ExecContext(ctx, 180, 12)
			require.NoError(t, err)
			_, err = stmt.ExecContext(ctx, 50, 12)
			requireMySQLErr(t, err, 1369, "HY000")
			exec(t, "create or replace view uv_db1.v_x1 as select id, v from uv_db2.t_x where v > 0")
			_, err = stmt.ExecContext(ctx, -10, 12)
			require.NoError(t, err)
			require.Equal(t, -10, queryInt(t, "select v from uv_db2.t_x where id = 12"))
			exec(t, "drop view uv_db1.v_x2")
			exec(t, "drop view uv_db1.v_x1")
			_, err = stmt.ExecContext(ctx, 1, 12)
			require.Error(t, err)
		})

		t.Run("rbac_privileges_and_information_schema_views", func(t *testing.T) {
			exec(t, "create table uv_db2.t_priv (id int primary key, v int)")
			exec(t, "insert into uv_db2.t_priv values (1, 10)")
			exec(t, "create view uv_db1.v_priv as select id, v from uv_db2.t_priv where v > 0 with local check option")
			exec(t, "create view uv_db1.v_priv_casc as select id, v from uv_db2.t_priv where v > 0 with check option")
			exec(t, "create view uv_db1.v_priv_none as select id, v from uv_db2.t_priv where v > 0")

			// information_schema.VIEWS parity across CREATE VIEW & ALTER VIEW
			var opt, upd string
			require.NoError(t, db.QueryRowContext(ctx,
				"select check_option, is_updatable from information_schema.views where table_schema='uv_db1' and table_name='v_priv'").Scan(&opt, &upd))
			require.Equal(t, "LOCAL", opt)
			require.Equal(t, "YES", upd)
			require.NoError(t, db.QueryRowContext(ctx,
				"select check_option, is_updatable from information_schema.views where table_schema='uv_db1' and table_name='v_priv_casc'").Scan(&opt, &upd))
			require.Equal(t, "CASCADED", opt)
			require.Equal(t, "YES", upd)
			require.NoError(t, db.QueryRowContext(ctx,
				"select check_option, is_updatable from information_schema.views where table_schema='uv_db1' and table_name='v_priv_none'").Scan(&opt, &upd))
			require.Equal(t, "NONE", opt)
			require.Equal(t, "YES", upd)
			exec(t, "alter view uv_db1.v_priv_none as select id, v from uv_db2.t_priv where v > 0 with cascaded check option")
			require.NoError(t, db.QueryRowContext(ctx,
				"select check_option from information_schema.views where table_schema='uv_db1' and table_name='v_priv_none'").Scan(&opt))
			require.Equal(t, "CASCADED", opt)

			// Privilege checks: user with SELECT only on view cannot INSERT/UPDATE/DELETE
			exec(t, "create role uv_ro_role")
			exec(t, "create role uv_rw_role")
			exec(t, "create user uv_ro identified by 'Pass123!' default role uv_ro_role")
			exec(t, "create user uv_rw identified by 'Pass123!' default role uv_rw_role")
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				_, _ = db.ExecContext(cleanup, "drop user if exists uv_ro")
				_, _ = db.ExecContext(cleanup, "drop user if exists uv_rw")
				_, _ = db.ExecContext(cleanup, "drop role if exists uv_ro_role")
				_, _ = db.ExecContext(cleanup, "drop role if exists uv_rw_role")
			}()

			exec(t, "grant select on view uv_db1.v_priv to uv_ro_role")
			exec(t, "grant select, insert, update, delete on view uv_db1.v_priv to uv_rw_role")

			roDB, err := sql.Open("mysql", fmt.Sprintf("uv_ro:Pass123!@tcp(127.0.0.1:%d)/uv_db1", port))
			require.NoError(t, err)
			defer roDB.Close()
			var cnt int
			require.NoError(t, roDB.QueryRowContext(ctx, "select count(*) from uv_db1.v_priv").Scan(&cnt))
			require.Equal(t, 1, cnt)
			_, err = roDB.ExecContext(ctx, "insert into uv_db1.v_priv values (2, 20)")
			require.Error(t, err)
			_, err = roDB.ExecContext(ctx, "update uv_db1.v_priv set v = 20 where id = 1")
			require.Error(t, err)
			_, err = roDB.ExecContext(ctx, "delete from uv_db1.v_priv where id = 1")
			require.Error(t, err)

			// User with view DML grants (DEFINER view) can DML through uv_db1.v_priv without direct uv_db2.t_priv grant,
			// but CANNOT read uv_db2.t_priv directly inside INSERT ... SELECT!
			rwDB, err := sql.Open("mysql", fmt.Sprintf("uv_rw:Pass123!@tcp(127.0.0.1:%d)/uv_db1", port))
			require.NoError(t, err)
			defer rwDB.Close()
			_, err = rwDB.ExecContext(ctx, "insert into uv_db1.v_priv values (2, 20)")
			require.NoError(t, err)
			_, err = rwDB.ExecContext(ctx, "update uv_db1.v_priv set v = 25 where id = 2")
			require.NoError(t, err)
			_, err = rwDB.ExecContext(ctx, "delete from uv_db1.v_priv where id = 2")
			require.NoError(t, err)
			_, err = rwDB.ExecContext(ctx, "insert into uv_db1.v_priv select id + 10, v from uv_db2.t_priv")
			require.Error(t, err)
		})

		queryIntPairs := func(t testing.TB, q string) [][2]int {
			t.Helper()
			rows, err := db.QueryContext(ctx, q)
			require.NoError(t, err, q)
			defer rows.Close()
			var out [][2]int
			for rows.Next() {
				var a, b int
				require.NoError(t, rows.Scan(&a, &b), q)
				out = append(out, [2]int{a, b})
			}
			require.NoError(t, rows.Err(), q)
			return out
		}

		t.Run("r2_f1_f10_real_wire_regressions", func(t *testing.T) {
			exec(t, "drop database if exists uv_r2_d1")
			exec(t, "drop database if exists uv_r2_d2")
			exec(t, "create database uv_r2_d1")
			exec(t, "create database uv_r2_d2")
			exec(t, "use uv_r2_d1")

			// F1: Correlated view predicate preserves outer column identity across UPDATE/INSERT
			// even when subquery table shares column name `id` or outer UPDATE uses same alias `a`.
			exec(t, "create table f1_t (id int primary key, x int)")
			exec(t, "create table f1_allowed (id int primary key)")
			exec(t, "insert into f1_t values (1, 10), (2, 20)")
			exec(t, "insert into f1_allowed values (1)")
			exec(t, "create view f1_v as select f1_t.id, f1_t.x from f1_t where exists (select 1 from f1_allowed a where a.id = f1_t.id) with check option")
			require.Equal(t, 1, queryInt(t, "select id from f1_v order by id"))
			exec(t, "update f1_v set x = x + 1")
			require.Equal(t, [][2]int{{1, 11}, {2, 20}}, queryIntPairs(t, "select id, x from f1_t order by id"))
			exec(t, "update f1_v as a set a.x = a.x + 1")
			require.Equal(t, [][2]int{{1, 12}, {2, 20}}, queryIntPairs(t, "select id, x from f1_t order by id"))
			requireMySQLErr(t, execErr("insert into f1_v values (3, 30)"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 12}, {2, 20}}, queryIntPairs(t, "select id, x from f1_t order by id"))
			// Nested correlated view over aliased column
			exec(t, "create view f1_v1 as select id as vid, x from f1_t")
			exec(t, "create view f1_v2 as select vid, x from f1_v1 where exists (select 1 from f1_allowed a where a.id = f1_v1.vid) with check option")
			exec(t, "update f1_v2 set x = x + 1")
			require.Equal(t, [][2]int{{1, 13}, {2, 20}}, queryIntPairs(t, "select id, x from f1_t order by id"))
			requireMySQLErr(t, execErr("insert into f1_v2 values (3, 30)"), 1369, "HY000")

			// F2-A: Explicit DELETE target schema mismatch must be rejected before view rewrite.
			exec(t, "create table uv_r2_d1.f2_t (id int primary key)")
			exec(t, "create table uv_r2_d2.f2_t (id int primary key)")
			exec(t, "insert into uv_r2_d1.f2_t values (1)")
			exec(t, "insert into uv_r2_d2.f2_t values (2)")
			exec(t, "create view uv_r2_d1.f2_v as select id from uv_r2_d1.f2_t")
			exec(t, "create view uv_r2_d2.f2_v as select id from uv_r2_d2.f2_t")
			require.Error(t, execErr("delete uv_r2_d1.f2_v from uv_r2_d2.f2_v"))
			require.Equal(t, 1, queryInt(t, "select count(*) from uv_r2_d1.f2_t"))
			require.Equal(t, 1, queryInt(t, "select count(*) from uv_r2_d2.f2_t"))
			exec(t, "delete uv_r2_d2.f2_v from uv_r2_d2.f2_v")
			require.Equal(t, 1, queryInt(t, "select count(*) from uv_r2_d1.f2_t"))
			require.Equal(t, 0, queryInt(t, "select count(*) from uv_r2_d2.f2_t"))

			// F2-B: Repeated UPDATE over distinct views must enforce each role's own CHECK OPTION
			// (both scalar and subquery).
			exec(t, "create table f2b_t (id int primary key, x int, y int)")
			exec(t, "insert into f2b_t values (1, 10, 0)")
			exec(t, "create view f2b_plain as select id, x, y from f2b_t")
			exec(t, "create view f2b_pos as select id, x, y from f2b_t where x > 0 with check option")
			requireMySQLErr(t, execErr("update f2b_plain p join f2b_pos q on p.id = q.id set p.y = 1, q.x = -1"), 1369, "HY000")
			require.Equal(t, 10, queryInt(t, "select x from f2b_t where id = 1"))
			require.Equal(t, 0, queryInt(t, "select y from f2b_t where id = 1"))
			// Reverse role order: q satisfies x > 0 while p has no check option -> succeeds.
			exec(t, "update f2b_pos q join f2b_plain p on q.id = p.id set q.x = 20, p.x = -1")
			require.Equal(t, -1, queryInt(t, "select x from f2b_t where id = 1"))
			// Repeated UPDATE with subquery CHECK OPTION on second role.
			exec(t, "update f2b_t set x = 10, y = 0 where id = 1")
			exec(t, "create table f2b_ok (x int primary key)")
			exec(t, "insert into f2b_ok values (10), (20)")
			exec(t, "create view f2b_subq as select id, x, y from f2b_t where x in (select x from f2b_ok) with check option")
			requireMySQLErr(t, execErr("update f2b_plain p join f2b_subq q on p.id = q.id set p.y = 1, q.x = 99"), 1369, "HY000")
			require.Equal(t, 10, queryInt(t, "select x from f2b_t where id = 1"))
			require.Equal(t, 0, queryInt(t, "select y from f2b_t where id = 1"))
			exec(t, "update f2b_plain p join f2b_subq q on p.id = q.id set p.y = 5, q.x = 20")
			require.Equal(t, 20, queryInt(t, "select x from f2b_t where id = 1"))
			require.Equal(t, 5, queryInt(t, "select y from f2b_t where id = 1"))

			// F2-C: Independent occurrence authorization (direct table + view, two distinct views,
			// and DEFINER view with WHERE subquery).
			exec(t, "create table f2c_t (id int primary key, x int, y int)")
			exec(t, "insert into f2c_t values (1, 10, 20)")
			exec(t, "create view f2c_v1 as select id, x, y from f2c_t")
			exec(t, "create view f2c_v2 as select id, x, y from f2c_t")
			exec(t, "create view f2c_vsub as select f2c_t.id, f2c_t.x from f2c_t where exists (select 1 from f1_allowed a where a.id = f2c_t.id)")
			exec(t, "create role uv_f2c_role")
			exec(t, "create user uv_f2c identified by 'Pass123!' default role uv_f2c_role")
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				_, _ = db.ExecContext(cleanup, "drop user if exists uv_f2c")
				_, _ = db.ExecContext(cleanup, "drop role if exists uv_f2c_role")
			}()
			exec(t, "grant select, update on view uv_r2_d1.f2c_v1 to uv_f2c_role")
			exec(t, "grant select, update on view uv_r2_d1.f2c_vsub to uv_f2c_role")
			f2cDB, err := sql.Open("mysql", fmt.Sprintf("uv_f2c:Pass123!@tcp(127.0.0.1:%d)/uv_r2_d1", port))
			require.NoError(t, err)
			defer f2cDB.Close()
			// Direct-table occurrence must NOT inherit f2c_v1's DEFINER chain.
			_, err = f2cDB.ExecContext(ctx, "update f2c_t dt join f2c_v1 vv on dt.id = vv.id set dt.y = 99, vv.x = 11")
			require.Error(t, err)
			// Second distinct view f2c_v2 without grant must be denied.
			_, err = f2cDB.ExecContext(ctx, "update f2c_v1 a join f2c_v2 b on a.id = b.id set a.x = 11, b.y = 99")
			require.Error(t, err)
			require.Equal(t, 10, queryInt(t, "select x from f2c_t where id = 1"))
			require.Equal(t, 20, queryInt(t, "select y from f2c_t where id = 1"))
			// DEFINER view with WHERE subquery over f1_allowed works without direct f1_allowed grant.
			_, err = f2cDB.ExecContext(ctx, "update f2c_vsub set x = 15")
			require.NoError(t, err)
			require.Equal(t, 15, queryInt(t, "select x from f2c_t where id = 1"))
			// Granting f2c_v2 permits two-view repeated UPDATE without any direct f2c_t grant.
			exec(t, "grant select, update on view uv_r2_d1.f2c_v2 to uv_f2c_role")
			_, err = f2cDB.ExecContext(ctx, "update f2c_v1 a join f2c_v2 b on a.id = b.id set a.x = 16, b.y = 25")
			require.NoError(t, err)
			require.Equal(t, 16, queryInt(t, "select x from f2c_t where id = 1"))
			require.Equal(t, 25, queryInt(t, "select y from f2c_t where id = 1"))

			// F3: DML RETURNING on views fails closed across INSERT/UPDATE/DELETE without mutating rows.
			exec(t, "create table f3_t (id int primary key, x int, omitted int)")
			exec(t, "insert into f3_t values (1, 10, 99)")
			exec(t, "create view f3_v as select id, x from f3_t")
			require.Error(t, execErr("insert into f3_v values (2, 20) returning *"))
			require.Error(t, execErr("update f3_v set x = 11 where id = 1 returning *"))
			require.Error(t, execErr("update f3_v set x = 11 where id = 1 returning omitted"))
			require.Error(t, execErr("delete from f3_v where id = 1 returning *"))
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from f3_t order by id"))

			// F4: Outer join null-extension preservation + USING alias + NATURAL logical columns.
			exec(t, "create table f4_t (id int primary key, x int)")
			exec(t, "create table f4_b (id int primary key, y int)")
			exec(t, "insert into f4_t values (1, -1), (2, 5)")
			exec(t, "insert into f4_b values (1, 0), (2, 0), (3, 0)")
			exec(t, "create view f4_v as select id, x from f4_t where x > 0")
			exec(t, "update f4_b left join f4_v on f4_b.id = f4_v.id set f4_b.y = 1, f4_v.x = 6")
			require.Equal(t, [][2]int{{1, 1}, {2, 1}, {3, 1}}, queryIntPairs(t, "select id, y from f4_b order by id"))
			require.Equal(t, [][2]int{{1, -1}, {2, 6}}, queryIntPairs(t, "select id, x from f4_t order by id"))
			exec(t, "delete f4_b, f4_v from f4_b left join f4_v on f4_b.id = f4_v.id")
			require.Equal(t, 0, queryInt(t, "select count(*) from f4_b"))
			require.Equal(t, [][2]int{{1, -1}}, queryIntPairs(t, "select id, x from f4_t order by id"))
			// USING with aliased view column & omitted base column rejection + NATURAL logical keys.
			exec(t, "create table f4_t2 (id int primary key, x int, secret int)")
			exec(t, "create table f4_u (vid int primary key, secret int)")
			exec(t, "insert into f4_t2 values (1, 10, 100), (2, 20, 200)")
			exec(t, "insert into f4_u values (1, 999)")
			exec(t, "create view f4_va as select id as vid, x from f4_t2")
			exec(t, "update f4_va join f4_u using (vid) set f4_va.x = 77")
			require.Equal(t, [][2]int{{1, 77}, {2, 20}}, queryIntPairs(t, "select id, x from f4_t2 order by id"))
			require.Error(t, execErr("update f4_va join f4_u using (secret) set f4_va.x = 88"))
			exec(t, "update f4_va natural join f4_u set f4_va.x = 99")
			require.Equal(t, [][2]int{{1, 99}, {2, 20}}, queryIntPairs(t, "select id, x from f4_t2 order by id"))
			// Legacy multi-target LEFT JOIN UPDATE with subquery CHECK OPTION (post-createQuery remap).
			exec(t, "create table f4_subt (id int primary key, x int)")
			exec(t, "create table f4_subb (id int primary key, y int)")
			exec(t, "create table f4_allowed (x int primary key)")
			exec(t, "insert into f4_allowed values (10), (20)")
			exec(t, "insert into f4_subt values (1, 10), (2, 10)")
			exec(t, "insert into f4_subb values (1, 0), (2, 0), (3, 0)")
			exec(t, "create view f4_vsub as select id, x from f4_subt where x in (select x from f4_allowed) with check option")
			requireMySQLErr(t, execErr("update f4_subb left join f4_vsub on f4_subb.id = f4_vsub.id set f4_subb.y = 1, f4_vsub.x = 99"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 0}, {2, 0}, {3, 0}}, queryIntPairs(t, "select id, y from f4_subb order by id"))
			exec(t, "update f4_subb left join f4_vsub on f4_subb.id = f4_vsub.id set f4_subb.y = 2, f4_vsub.x = 20")
			require.Equal(t, [][2]int{{1, 2}, {2, 2}, {3, 2}}, queryIntPairs(t, "select id, y from f4_subb order by id"))
			require.Equal(t, [][2]int{{1, 20}, {2, 20}}, queryIntPairs(t, "select id, x from f4_subt order by id"))

			// F5: Subquery CHECK OPTION in ODKU checked per logical action before consolidation.
			exec(t, "create table f5_t (id int primary key, x int)")
			exec(t, "create table f5_allowed (x int primary key)")
			exec(t, "insert into f5_allowed values (2)")
			exec(t, "create view f5_v as select id, x from f5_t where x in (select x from f5_allowed) with check option")
			// Invalid first INSERT superseded by valid duplicate must fail 1369 and leave table empty.
			requireMySQLErr(t, execErr("insert into f5_v values (1, 1), (1, 2) on duplicate key update x = values(x)"), 1369, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from f5_t"))
			// Valid insert, then invalid intermediate duplicate update superseded by valid update -> 1369.
			exec(t, "insert into f5_v values (1, 2)")
			requireMySQLErr(t, execErr("insert into f5_v values (1, 1), (1, 2) on duplicate key update x = values(x)"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 2}}, queryIntPairs(t, "select id, x from f5_t order by id"))
			// Unchanged row violating view check must still fail 1369.
			exec(t, "insert into f5_t values (2, 99)")
			requireMySQLErr(t, execErr("insert into f5_v values (2, 99) on duplicate key update x = 99"), 1369, "HY000")
			// Offered row invalid even though duplicate UPDATE result would be valid ->
			// MySQL 8.0 checks WITH CHECK OPTION on incoming row BEFORE conflict resolution -> 1369.
			requireMySQLErr(t, execErr("insert into f5_v values (1, 1) on duplicate key update x = 2"), 1369, "HY000")
			require.Equal(t, 2, queryInt(t, "select x from f5_t where id = 1"))
			// FK-enabled table with subquery CHECK OPTION in ODKU.
			exec(t, "create table f5_p (pid int primary key)")
			exec(t, "insert into f5_p values (10)")
			exec(t, "create table f5_c (id int primary key, pid int, x int, foreign key (pid) references f5_p(pid))")
			exec(t, "create view f5_vc as select id, pid, x from f5_c where x in (select x from f5_allowed) with check option")
			requireMySQLErr(t, execErr("insert into f5_vc values (1, 10, 1), (1, 10, 2) on duplicate key update x = values(x)"), 1369, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from f5_c"))
			exec(t, "insert into f5_vc values (1, 10, 2) on duplicate key update x = values(x)")
			require.Equal(t, 1, queryInt(t, "select count(*) from f5_c"))

			// F6: Persisted v4.2.9 legacy view semantic modes (fresh_epoch_semantics absent)
			// preserved across SELECT, UPDATE, and CHECK OPTION, and refreshed by ALTER VIEW.
			exec(t, "set time_zone = '+00:00'")
			exec(t, "create table f6_t (id int primary key, ts timestamp(3), x int)")
			exec(t, "insert into f6_t values (1, '2024-02-29 00:00:00.500', 0)")
			// Persist a pre-upgrade v4.2.9 view directly into catalog metadata without fresh_epoch_semantics.
			f6DDL := "create view f6_v as select id, ts, x from f6_t where unix_timestamp(ts) = unix_timestamp('2024-02-29 00:00:00') with check option"
			f6Raw, err := json.Marshal(sqlplan.ViewData{Stmt: f6DDL, DefaultDatabase: "uv_r2_d1", SecurityType: "DEFINER"})
			require.NoError(t, err)
			require.NotContains(t, string(f6Raw), "fresh_epoch_semantics")
			f6Cols := []*plan.ColDef{
				{Name: "id", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: false}},
				{Name: "ts", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_timestamp), Width: 3, Scale: 3}, Default: &plan.Default{NullAbility: true}},
				{Name: "x", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: true}},
			}
			createStoredTestView(t, ctx, cn, "uv_r2_d1", "f6_v", f6DDL, f6Raw, f6Cols)
			require.Equal(t, 1, queryInt(t, "select count(*) from f6_v"))
			exec(t, "update f6_v set x = 1")
			require.Equal(t, 1, queryInt(t, "select x from f6_t where id = 1"))
			exec(t, "insert into f6_v values (2, '2024-02-29 00:00:00.500', 5)")
			require.Equal(t, 2, queryInt(t, "select count(*) from f6_t"))
			// ALTER VIEW rebinds to fresh fractional epoch semantics.
			exec(t, "alter view f6_v as select id, ts, x from f6_t where unix_timestamp(ts) = unix_timestamp('2024-02-29 00:00:00') with check option")
			require.Equal(t, 0, queryInt(t, "select count(*) from f6_v"))
			exec(t, "update f6_v set x = 99")
			require.Equal(t, 1, queryInt(t, "select x from f6_t where id = 1"))
			requireMySQLErr(t, execErr("insert into f6_v values (3, '2024-02-29 00:00:00.500', 0)"), 1369, "HY000")

			// F7: WITH CHECK OPTION rejected at DDL time (1368/HY000) with atomic preservation on ALTER VIEW.
			exec(t, "create table f7_t (a int primary key, b int)")
			exec(t, "insert into f7_t values (1, 10)")
			requireMySQLErr(t, execErr("create view f7_bad_dist as select distinct a from f7_t with check option"), 1368, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from information_schema.views where table_schema='uv_r2_d1' and table_name='f7_bad_dist'"))
			requireMySQLErr(t, execErr("create algorithm=temptable view f7_bad_tmp as select a from f7_t with check option"), 1368, "HY000")
			requireMySQLErr(t, execErr("create view f7_bad_expr as select a + 1 as k from f7_t with check option"), 1368, "HY000")
			exec(t, "create view f7_w as select a, b from f7_t")
			requireMySQLErr(t, execErr("alter view f7_w as select distinct a from f7_t with local check option"), 1368, "HY000")
			// Original f7_w remains intact and updatable.
			exec(t, "update f7_w set b = 20 where a = 1")
			require.Equal(t, 20, queryInt(t, "select b from f7_t where a = 1"))

			// F8: ALGORITHM on ALTER VIEW and CREATE OR REPLACE VIEW enforced on DML.
			exec(t, "create view f8_v as select a, b from f7_t")
			exec(t, "alter algorithm = temptable view f8_v as select a, b from f7_t")
			requireMySQLErr(t, execErr("update f8_v set b = 30 where a = 1"), 1288, "HY000")
			requireMySQLErr(t, execErr("insert into f8_v values (2, 30)"), 1471, "HY000")
			exec(t, "create or replace algorithm = merge view f8_v as select a, b from f7_t")
			exec(t, "update f8_v set b = 30 where a = 1")
			require.Equal(t, 30, queryInt(t, "select b from f7_t where a = 1"))

			// F9: Omitted mandatory base column returns 1471/HY000; exposed mandatory column allows insert.
			exec(t, "create table f9_t (id int primary key, req int not null, opt int default 1, g int as (id + 1) stored)")
			exec(t, "create view f9_v_omit as select id, opt from f9_t")
			requireMySQLErr(t, execErr("insert into f9_v_omit values (1, 2)"), 1471, "HY000")
			requireMySQLErr(t, execErr("replace into f9_v_omit values (1, 2)"), 1471, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from f9_t"))
			exec(t, "create view f9_v_full as select id, req, opt from f9_t")
			exec(t, "insert into f9_v_full values (1, 10, 2)")
			require.Equal(t, 1, queryInt(t, "select count(*) from f9_t"))
			// Caller omitting an EXPOSED required column fails with base-table missing-default error (NOT 1471).
			err = execErr("insert into f9_v_full (id, opt) values (2, 3)")
			require.Error(t, err)
			var me9 *mysql.MySQLError
			if errors.As(err, &me9) {
				require.NotEqual(t, uint16(1471), me9.Number)
			}

			// F10: Ordinary SQL cannot invoke the internal view_check_failed assert discriminator.
			for _, badSQL := range []string{
				"select assert(false, 'not_a_view', 'view_check_failed')",
				"select assert(false, concat('db', char(0), 'v'), 'view_check_failed')",
				"select assert(false, concat('db', char(0), 'v'), concat('view_check_', 'failed'))",
			} {
				err = execErr(badSQL)
				require.Error(t, err, badSQL)
				var me10 *mysql.MySQLError
				if errors.As(err, &me10) {
					require.NotEqual(t, uint16(1369), me10.Number, badSQL)
				}
			}
			// Public 2-arg assert remains functional.
			require.Equal(t, 1, queryInt(t, "select assert(true, 'ok')"))
		})

		t.Run("r3_f1_f4_f6_f10_real_wire_regressions", func(t *testing.T) {
			exec(t, "drop database if exists uv_r3_d1")
			exec(t, "create database uv_r3_d1")
			exec(t, "use uv_r3_d1")

			// R2-F1a: Derived SELECT * and local alias named __mo_view_base_row__ must preserve
			// outer base-row correlation across SELECT, UPDATE, and WITH CHECK OPTION.
			exec(t, "create table r2_scope_t (id int primary key, x int)")
			exec(t, "create table r2_scope_allowed (id int primary key)")
			exec(t, "insert into r2_scope_t values (1, 10), (2, 20)")
			exec(t, "insert into r2_scope_allowed values (1)")
			exec(t, "create view r2_scope_v as select t.id, t.x from r2_scope_t as t where exists (select 1 from (select * from r2_scope_allowed) as d where id = t.id) with check option")
			exec(t, "create view r2_scope_v_explicit as select t.id, t.x from r2_scope_t as t where exists (select 1 from (select id from r2_scope_allowed) as d where id = t.id) with check option")
			exec(t, "create view r2_scope_v_alias as select t.id, t.x from r2_scope_t as t where exists (select 1 from (select * from r2_scope_allowed) as __mo_view_base_row__ where __mo_view_base_row__.id = t.id) with check option")
			exec(t, "create view r2_scope_v_cte as select t.id, t.x from r2_scope_t as t where exists (with c as (select * from r2_scope_allowed) select 1 from c where id = t.id) with check option")
			exec(t, "create view r2_scope_v_cols as select t.id, t.x from r2_scope_t as t where exists (select 1 from (select * from r2_scope_allowed) as d(k) where k = t.id and id > 0) with check option")
			exec(t, "create view r2_scope_v_having as select t.id, t.x from r2_scope_t as t where exists (select 1 from r2_scope_allowed where id = t.id group by id having count(*) > 0) with check option")
			exec(t, "create view r2_scope_v_join_dup as select t.id, t.x from r2_scope_t as t where exists (select 1 from r2_scope_allowed a join r2_scope_allowed b on a.id = b.id where a.id = t.id) with check option")

			for _, vname := range []string{
				"r2_scope_v",
				"r2_scope_v_explicit",
				"r2_scope_v_alias",
				"r2_scope_v_cte",
				"r2_scope_v_cols",
				"r2_scope_v_having",
				"r2_scope_v_join_dup",
			} {
				require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from "+vname+" order by id"), vname)
				exec(t, "start transaction")
				exec(t, "update "+vname+" set x = x + 1")
				require.Equal(t, [][2]int{{1, 11}, {2, 20}}, queryIntPairs(t, "select id, x from r2_scope_t order by id"), vname)
				requireMySQLErr(t, execErr("insert into "+vname+" values (3, 30)"), 1369, "HY000")
				exec(t, "rollback")
				require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryIntPairs(t, "select id, x from r2_scope_t order by id"), vname)
			}

			// R2-F4a: Coalesced USING/NATURAL column must stay scope-local and preserve enclosing join ambiguity.
			exec(t, "create table r2_join_t (id int primary key, x int)")
			exec(t, "create table r2_join_u (id int primary key)")
			exec(t, "create table r2_join_w (id int primary key)")
			exec(t, "create table r2_join_w2 (id int primary key)")
			exec(t, "insert into r2_join_t values (1, 10)")
			exec(t, "insert into r2_join_u values (1)")
			exec(t, "insert into r2_join_w values (1)")
			exec(t, "insert into r2_join_w2 values (1)")
			exec(t, "create view r2_join_v as select id, x from r2_join_t")

			// Baseline SELECT oracle rejects ambiguous id.
			require.Error(t, execErr("select id from r2_join_v join r2_join_u using (id) join r2_join_w on r2_join_w.id = r2_join_u.id"))
			// Ambiguous UPDATE and DELETE must reject and leave base row (1, 10) untouched.
			exec(t, "start transaction")
			require.Error(t, execErr("update r2_join_v join r2_join_u using (id) join r2_join_w on r2_join_w.id = r2_join_u.id set r2_join_v.x = 11 where id = 1"))
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r2_join_t order by id"))
			require.Error(t, execErr("delete r2_join_v from r2_join_v join r2_join_u using (id) join r2_join_w on r2_join_w.id = r2_join_u.id where id = 1"))
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r2_join_t order by id"))
			require.Error(t, execErr("update (r2_join_v join r2_join_u using (id)) join (r2_join_w join r2_join_w2 using (id)) on r2_join_v.id = r2_join_w.id set r2_join_v.x = 11 where id = 1"))
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r2_join_t order by id"))
			// Qualified positive controls succeed cleanly.
			exec(t, "update r2_join_v join r2_join_u using (id) join r2_join_w on r2_join_w.id = r2_join_u.id set r2_join_v.x = 11 where r2_join_v.id = 1")
			require.Equal(t, [][2]int{{1, 11}}, queryIntPairs(t, "select id, x from r2_join_t order by id"))
			exec(t, "delete r2_join_v from r2_join_v join r2_join_u using (id) join r2_join_w on r2_join_w.id = r2_join_u.id where r2_join_v.id = 1")
			require.Equal(t, 0, queryInt(t, "select count(*) from r2_join_t"))
			exec(t, "rollback")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r2_join_t order by id"))

			// R2-F6a: Transitive legacy-mode provenance across two stored v4.2.9 view layers.
			exec(t, "set time_zone = '+00:00'")
			exec(t, "create table r2_mode_t (id int primary key, ts timestamp(3), x int)")
			exec(t, "insert into r2_mode_t values (1, '2024-02-29 00:00:00.500', 0)")
			modeInnerDDL := "create view r2_mode_i as select id, x, ts, unix_timestamp(ts) as u from r2_mode_t"
			modeInnerRaw, err := json.Marshal(sqlplan.ViewData{Stmt: modeInnerDDL, DefaultDatabase: "uv_r3_d1", SecurityType: "DEFINER"})
			require.NoError(t, err)
			createStoredTestView(t, ctx, cn, "uv_r3_d1", "r2_mode_i", modeInnerDDL, modeInnerRaw, []*plan.ColDef{
				{Name: "id", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: false}},
				{Name: "x", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: true}},
				{Name: "ts", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_timestamp), Width: 3, Scale: 3}, Default: &plan.Default{NullAbility: true}},
				{Name: "u", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{NullAbility: true}},
			})
			modeOuterDDL := "create view r2_mode_o as select id, x, u + 1 as w from r2_mode_i"
			modeOuterRaw, err := json.Marshal(sqlplan.ViewData{Stmt: modeOuterDDL, DefaultDatabase: "uv_r3_d1", SecurityType: "DEFINER"})
			require.NoError(t, err)
			createStoredTestView(t, ctx, cn, "uv_r3_d1", "r2_mode_o", modeOuterDDL, modeOuterRaw, []*plan.ColDef{
				{Name: "id", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: false}},
				{Name: "x", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: true}},
				{Name: "w", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{NullAbility: true}},
			})
			require.Equal(t, 1709164801, queryInt(t, "select w from r2_mode_o where id = 1"))
			// Fresh DML referencing wrapped legacy epoch column w MUST fail closed (never silently rebind to DECIMAL128).
			exec(t, "start transaction")
			require.Error(t, execErr("update r2_mode_o set x = 1 where w = 1709164801"))
			require.Equal(t, [][2]int{{1, 0}}, queryIntPairs(t, "select id, x from r2_mode_t order by id"))
			// Updating via non-derived base column id still succeeds cleanly.
			exec(t, "update r2_mode_o set x = 1 where id = 1")
			require.Equal(t, [][2]int{{1, 1}}, queryIntPairs(t, "select id, x from r2_mode_t order by id"))
			exec(t, "rollback")
			// Rebinding only the outer view to fresh while inner remains legacy must still fail closed on w.
			exec(t, "alter view r2_mode_o as select id, x, u + 1 as w from r2_mode_i")
			require.Error(t, execErr("update r2_mode_o set x = 1 where w = 1709164801"))
			require.Equal(t, [][2]int{{1, 0}}, queryIntPairs(t, "select id, x from r2_mode_t order by id"))
			// Rebinding both views to fresh enables fresh fractional epoch DML cleanly.
			exec(t, "alter view r2_mode_i as select id, x, ts, unix_timestamp(ts) as u from r2_mode_t")
			exec(t, "alter view r2_mode_o as select id, x, u + 1 as w from r2_mode_i")
			exec(t, "update r2_mode_o set x = 2 where w = 1709164801.500")
			require.Equal(t, [][2]int{{1, 2}}, queryIntPairs(t, "select id, x from r2_mode_t order by id"))

			// R2-F10a: Existing valid public 3-arg ASSERT forms (literal, CONCAT, PREPARE parameter)
			// remain supported while view_check_failed is blocked at compile and execution boundaries.
			require.Equal(t, 1, queryInt(t, "select assert(true, 'ok', 'bad_null')"))
			require.Equal(t, 1, queryInt(t, "select assert(true, 'ok', concat('bad_', 'null'))"))
			requireMySQLErr(t, execErr("select assert(false, 'col1', concat('bad_', 'null'))"), 1048, "23000")
			requireMySQLErr(t, execErr("select assert(null = 1, 'col1', 'bad_null')"), 1048, "23000")

			exec(t, "prepare r2_assert_stmt from 'select assert(true, ''ok'', ?)'")
			exec(t, "set @r2_assert_type = 'bad_null'")
			require.Equal(t, 1, queryInt(t, "execute r2_assert_stmt using @r2_assert_type"))
			exec(t, "set @r2_assert_type = 'view_check_failed'")
			err = execErr("execute r2_assert_stmt using @r2_assert_type")
			require.Error(t, err)
			var me10p *mysql.MySQLError
			if errors.As(err, &me10p) {
				require.NotEqual(t, uint16(1369), me10p.Number)
			}
			exec(t, "deallocate prepare r2_assert_stmt")

			exec(t, "prepare r2_assert_fail from 'select assert(false, concat(''db1'', char(0), ''v1''), ?)'")
			exec(t, "set @r2_assert_type = 'view_check_failed'")
			err = execErr("execute r2_assert_fail using @r2_assert_type")
			require.Error(t, err)
			if errors.As(err, &me10p) {
				require.NotEqual(t, uint16(1369), me10p.Number)
			}
			exec(t, "set @r2_assert_type = 'bad_null'")
			requireMySQLErr(t, execErr("execute r2_assert_fail using @r2_assert_type"), 1048, "23000")
			exec(t, "deallocate prepare r2_assert_fail")

			// Binary protocol PREPARE/EXECUTE + TEXT column source
			binStmt, err := db.PrepareContext(ctx, "select assert(true, 'ok', ?)")
			require.NoError(t, err)
			defer binStmt.Close()
			var binVal int
			require.NoError(t, binStmt.QueryRowContext(ctx, "bad_null").Scan(&binVal))
			require.Equal(t, 1, binVal)
			err = binStmt.QueryRowContext(ctx, "view_check_failed").Scan(&binVal)
			require.Error(t, err)
			if errors.As(err, &me10p) {
				require.NotEqual(t, uint16(1369), me10p.Number)
			}

			exec(t, "create table r2_assert_tbl (id int primary key, et text)")
			exec(t, "insert into r2_assert_tbl values (1, 'bad_null'), (2, 'view_check_failed')")
			require.Equal(t, 1, queryInt(t, "select assert(true, 'ok', et) from r2_assert_tbl where id = 1"))
			err = execErr("select assert(false, concat('db1', char(0), 'v1'), et) from r2_assert_tbl where id = 2")
			require.Error(t, err)
			if errors.As(err, &me10p) {
				require.NotEqual(t, uint16(1369), me10p.Number)
			}

			for _, badSQL := range []string{
				"select assert(true, 'ok', 'view_check_failed')",
				"select assert(true, 'ok', concat('view_', 'check_failed'))",
			} {
				err = execErr(badSQL)
				require.Error(t, err, badSQL)
				if errors.As(err, &me10p) {
					require.NotEqual(t, uint16(1369), me10p.Number, badSQL)
				}
			}
		})

		t.Run("r4_f1b_f4b_f10b_real_wire_regressions", func(t *testing.T) {
			// R3-F1b: Caller subqueries must never resolve omitted physical base columns,
			// while local/exposed correlation and cross-db qualified outer correlation work.
			exec(t, "create table r4_scope_b (id int primary key, x int, omitted int)")
			exec(t, "create table r4_scope_src (k int primary key)")
			exec(t, "insert into r4_scope_b values (1, 10, 1), (2, 20, 0)")
			exec(t, "insert into r4_scope_src values (1)")
			exec(t, "create view r4_scope_visible as select id, x from r4_scope_b")

			exec(t, "start transaction")
			for _, badSQL := range []string{
				"update r4_scope_visible set x = x + 1 where exists (select 1 from r4_scope_src where omitted = 1)",
				"delete from r4_scope_visible where exists (select 1 from r4_scope_src where omitted = 1)",
				"update r4_scope_visible set x = (select omitted from r4_scope_src where k = 1)",
				"insert into r4_scope_visible (id, x) values (1, 10) on duplicate key update x = (select omitted from r4_scope_src where k = 1)",
			} {
				require.Error(t, execErr(badSQL), badSQL)
				require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryIntPairs(t, "select id, x from r4_scope_b order by id"), badSQL)
			}
			// Positive controls: local k and exposed outer id still work cleanly.
			exec(t, "update r4_scope_visible set x = x + 1 where exists (select 1 from r4_scope_src where k = id)")
			require.Equal(t, [][2]int{{1, 11}, {2, 20}}, queryIntPairs(t, "select id, x from r4_scope_b order by id"))
			exec(t, "rollback")

			// R3-F1b cross-db stored predicate: uv_db2.r4_x_t must not shadow uv_db1.r4_x_t.id.
			exec(t, "create table uv_db1.r4_x_t (id int primary key, x int)")
			exec(t, "create table uv_db2.r4_x_t (id int primary key)")
			exec(t, "insert into uv_db1.r4_x_t values (1, 10), (2, 20)")
			exec(t, "insert into uv_db2.r4_x_t values (1)")
			exec(t, "create view uv_db1.r4_x_v as select id, x from uv_db1.r4_x_t where exists (select 1 from uv_db2.r4_x_t where uv_db1.r4_x_t.id = r4_x_t.id) with check option")
			exec(t, "start transaction")
			exec(t, "update uv_db1.r4_x_v set x = x + 5")
			require.Equal(t, [][2]int{{1, 15}, {2, 20}}, queryIntPairs(t, "select id, x from uv_db1.r4_x_t order by id"))
			requireMySQLErr(t, execErr("insert into uv_db1.r4_x_v values (3, 30)"), 1369, "HY000")
			exec(t, "rollback")

			// R3-F4b: Local joinScope authoritative for nested ON and derived/CTE hidden-base collisions.
			exec(t, "create table r4_on_b (id int primary key, x int)")
			exec(t, "create table r4_on_u (k int primary key)")
			exec(t, "create table r4_on_w (id int primary key)")
			exec(t, "insert into r4_on_b values (1, 10)")
			exec(t, "insert into r4_on_u values (1)")
			exec(t, "insert into r4_on_w values (1)")
			exec(t, "create view r4_on_v as select id, x from r4_on_b")
			exec(t, "create view r4_on_x as select x from r4_on_b")

			exec(t, "start transaction")
			exec(t, "update (r4_on_v join r4_on_u on id = r4_on_u.k) join r4_on_w on r4_on_w.id = r4_on_v.id set r4_on_v.x = 11")
			require.Equal(t, [][2]int{{1, 11}}, queryIntPairs(t, "select id, x from r4_on_b order by id"))
			require.Error(t, execErr("update (r4_on_v join r4_on_u on id = r4_on_u.k) join r4_on_w on r4_on_w.id = r4_on_v.id set r4_on_v.x = 12 where id = 1"))
			require.Equal(t, [][2]int{{1, 11}}, queryIntPairs(t, "select id, x from r4_on_b order by id"))
			exec(t, "rollback")

			exec(t, "start transaction")
			exec(t, "update r4_on_x join (select k as id from r4_on_u) as d on r4_on_x.x = 10 set r4_on_x.x = 12 where id = 1")
			require.Equal(t, [][2]int{{1, 12}}, queryIntPairs(t, "select id, x from r4_on_b order by id"))
			exec(t, "with c as (select k as id from r4_on_u) update r4_on_x join c on r4_on_x.x = 12 set r4_on_x.x = 13 where id = 1")
			require.Equal(t, [][2]int{{1, 13}}, queryIntPairs(t, "select id, x from r4_on_b order by id"))
			require.Error(t, execErr("update r4_on_x join r4_on_u on r4_on_x.x = r4_on_u.k set id = 99"))
			require.Equal(t, [][2]int{{1, 13}}, queryIntPairs(t, "select id, x from r4_on_b order by id"))
			exec(t, "delete r4_on_x from r4_on_x join (select k as id from r4_on_u) as d on r4_on_x.x = 13 where id = 1")
			require.Equal(t, 0, queryInt(t, "select count(*) from r4_on_b"))
			exec(t, "rollback")

			// R3-F10b: Public 3-arg ASSERT must never mutate non-reserved discriminators,
			// must never synthesize view_check_failed or bad_null, and must evaluate once.
			exec(t, "create table r4_assert_dyn (id int primary key, et text)")
			exec(t, "insert into r4_assert_dyn values (1, 'bad_view_check_failednull'), (2, 'view_check_view_check_failedfailed'), (3, 'bad_null'), (4, 'view_check_failed')")

			assertGenericInternalErr := func(err error, msg string) {
				t.Helper()
				require.Error(t, err, msg)
				var me *mysql.MySQLError
				if errors.As(err, &me) {
					require.NotEqual(t, uint16(1048), me.Number, msg)
					require.NotEqual(t, uint16(1369), me.Number, msg)
				}
			}
			// Exact reviewer counterexample #1: 'bad_view_check_failednull' must NOT become 'bad_null' (1048).
			assertGenericInternalErr(execErr("select assert(false, 'col1', 'bad_view_check_failednull')"), "literal bad_view_check_failednull")
			assertGenericInternalErr(execErr("select assert(false, 'col1', et) from r4_assert_dyn where id = 1"), "column bad_view_check_failednull")
			// Exact reviewer counterexample #2: 'view_check_view_check_failedfailed' must NOT synthesize 1369.
			assertGenericInternalErr(execErr("select assert(false, concat('db1', char(0), 'v1'), et) from r4_assert_dyn where id = 2"), "column concatenative view_check_failed")
			// Spoofing internal prefix must NOT bypass isolation or trigger bad_null/1369.
			assertGenericInternalErr(execErr("select assert(false, 'col1', concat(char(0), 'mo_public_assert:bad_null'))"), "prefix spoof bad_null")
			assertGenericInternalErr(execErr("select assert(false, concat('db1', char(0), 'v1'), concat(char(0), 'mo_public_assert:view_check_failed'))"), "prefix spoof view_check_failed")
			// Multi-row scan where row 2 carries 'view_check_failed' must still be rejected.
			err := execErr("select assert(true, 'ok', et) from r4_assert_dyn where id in (3, 4) order by id")
			require.Error(t, err)
			var me10b *mysql.MySQLError
			if errors.As(err, &me10b) {
				require.NotEqual(t, uint16(1369), me10b.Number)
			}

			// Text & binary PREPARE with concatenative inputs stay unmutated and never trigger 1048/1369.
			exec(t, "prepare r4_assert_p from 'select assert(false, concat(''db1'', char(0), ''v1''), ?)'")
			exec(t, "set @r4_et = 'bad_view_check_failednull'")
			assertGenericInternalErr(execErr("execute r4_assert_p using @r4_et"), "text prepare bad_view_check_failednull")
			exec(t, "set @r4_et = 'view_check_view_check_failedfailed'")
			assertGenericInternalErr(execErr("execute r4_assert_p using @r4_et"), "text prepare view_check_view_check_failedfailed")
			exec(t, "set @r4_et = 'bad_null'")
			requireMySQLErr(t, execErr("execute r4_assert_p using @r4_et"), 1048, "23000")
			exec(t, "deallocate prepare r4_assert_p")

			binP, err := db.PrepareContext(ctx, "select assert(false, concat('db1', char(0), 'v1'), ?)")
			require.NoError(t, err)
			defer binP.Close()
			var dummy int
			assertGenericInternalErr(binP.QueryRowContext(ctx, "bad_view_check_failednull").Scan(&dummy), "binary prepare bad_view_check_failednull")
			assertGenericInternalErr(binP.QueryRowContext(ctx, "view_check_view_check_failedfailed").Scan(&dummy), "binary prepare view_check_view_check_failedfailed")

			// Single-evaluation proof using a stateful sequence draw.
			exec(t, "create sequence r4_assert_seq start 1")
			require.Equal(t, 1, queryInt(t, "select assert(true, 'ok', case when nextval('r4_assert_seq') = 1 then 'bad_null' else 'bad_null' end)"))
			require.Equal(t, 1, queryInt(t, "select currval('r4_assert_seq')"))
		})

		t.Run("r5_f1c_logical_namespace_real_wire_regressions", func(t *testing.T) {
			exec(t, "create table r5_alias_b (id int primary key, x int, omitted int)")
			exec(t, "create table r5_alias_src (k int primary key)")
			exec(t, "insert into r5_alias_b values (1, 10, 1), (2, 20, 0)")
			exec(t, "insert into r5_alias_src values (1)")
			exec(t, "create view r5_alias_v as select id as exposed_key, x from r5_alias_b")
			exec(t, "create view r5_alias_collist (exposed_key, x) as select id, x from r5_alias_b")
			exec(t, "create view r5_visible as select id, x from r5_alias_b")

			// R4-F1c-A: Renamed physical column name must be rejected in caller subqueries (UPDATE/DELETE/ODKU).
			exec(t, "start transaction")
			for _, badSQL := range []string{
				"update r5_alias_v set x = x + 1 where exists (select 1 from r5_alias_src where id = 1)",
				"delete from r5_alias_v where exists (select 1 from r5_alias_src where id = 1)",
				"update r5_alias_collist set x = x + 1 where exists (select 1 from r5_alias_src where id = 1)",
				"delete from r5_alias_collist where exists (select 1 from r5_alias_src where id = 1)",
				"insert into r5_alias_v (exposed_key, x) values (1, 99) on duplicate key update x = (select id from r5_alias_src where k = 1)",
			} {
				require.Error(t, execErr(badSQL), badSQL)
				require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"), badSQL)
			}
			// Positive control with exposed alias succeeds.
			exec(t, "update r5_alias_v set x = x + 1 where exists (select 1 from r5_alias_src where exposed_key = 1)")
			require.Equal(t, [][2]int{{1, 11}, {2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"))
			exec(t, "rollback")

			// R4-F1c-B: Explicit alias with database qualifier must be rejected in caller subqueries.
			exec(t, "start transaction")
			for _, badSQL := range []string{
				"update r5_visible as a set x = x + 1 where exists (select 1 from r5_alias_src where uv_db1.a.omitted = 1)",
				"delete a from r5_visible as a where exists (select 1 from r5_alias_src where uv_db1.a.omitted = 1)",
				"update r5_alias_v as a set x = x + 1 where exists (select 1 from r5_alias_src where uv_db1.a.id = 1)",
			} {
				require.Error(t, execErr(badSQL), badSQL)
				require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"), badSQL)
			}
			// Positive control with unqualified explicit alias succeeds.
			exec(t, "update r5_visible as a set x = x + 1 where exists (select 1 from r5_alias_src where a.id = 1)")
			require.Equal(t, [][2]int{{1, 11}, {2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"))
			exec(t, "rollback")

			// R4-F1c-C: ODKU physical target qualifiers (direct and inside subquery) must be rejected.
			exec(t, "start transaction")
			for _, badSQL := range []string{
				"insert into r5_visible (id, x) values (1, 99) on duplicate key update x = r5_alias_b.omitted",
				"insert into r5_visible (id, x) values (1, 99) on duplicate key update x = uv_db1.r5_alias_b.omitted",
				"insert into r5_alias_v (exposed_key, x) values (1, 99) on duplicate key update x = r5_alias_b.id",
				"insert into r5_visible (id, x) values (1, 99) on duplicate key update x = (select r5_alias_b.omitted from r5_alias_src where k = 1)",
			} {
				require.Error(t, execErr(badSQL), badSQL)
				require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"), badSQL)
			}
			// Positive controls: logical view qualifier & locally shadowed subquery table work cleanly.
			exec(t, "insert into r5_visible (id, x) values (1, 99) on duplicate key update x = r5_visible.x + 5")
			require.Equal(t, [][2]int{{1, 15}, {2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"))
			exec(t, "insert into r5_alias_v (exposed_key, x) values (2, 99) on duplicate key update x = r5_alias_v.exposed_key + 30")
			require.Equal(t, [][2]int{{1, 15}, {2, 32}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"))
			exec(t, "rollback")

			// R4-F1c-F4: Derived and CTE columns matching a renamed physical base column name must not collide.
			exec(t, "start transaction")
			exec(t, "update r5_alias_v join (select k as id from r5_alias_src) as d on r5_alias_v.exposed_key = d.id set r5_alias_v.x = 12 where id = 1")
			require.Equal(t, [][2]int{{1, 12}, {2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"))
			exec(t, "with c as (select k as id from r5_alias_src) update r5_alias_v join c on r5_alias_v.exposed_key = c.id set r5_alias_v.x = 13 where id = 1")
			require.Equal(t, [][2]int{{1, 13}, {2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"))
			exec(t, "delete r5_alias_v from r5_alias_v join (select k as id from r5_alias_src) as d on r5_alias_v.exposed_key = d.id where id = 1")
			require.Equal(t, [][2]int{{2, 20}}, queryIntPairs(t, "select id, x from r5_alias_b order by id"))
			exec(t, "rollback")
		})

		t.Run("r6_f1d_odku_subquery_correlation_identity_real_wire", func(t *testing.T) {
			exec(t, "create table r6_scope_base (id int primary key, x int)")
			exec(t, "create table r6_scope_local (k int primary key, id int)")
			exec(t, "create table r6_scope_local_x (k int primary key, x int)")
			exec(t, "insert into r6_scope_base values (1, 10), (2, 20)")
			exec(t, "insert into r6_scope_local values (1, 41)")
			exec(t, "insert into r6_scope_local_x values (1, 77)")
			exec(t, "create view r6_scope_v as select id as exposed_key, x from r6_scope_base")

			// R5-F1d: Qualified and unqualified outer logical view references in ODKU subqueries
			// must fail closed with original rows intact, never silently capturing local columns (41 / 77 / 2).
			exec(t, "start transaction")
			for _, badSQL := range []string{
				"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_v.exposed_key from r6_scope_local where k = 1)",
				"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select uv_db1.r6_scope_v.exposed_key from r6_scope_local where k = 1)",
				"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select exposed_key from r6_scope_local where k = 1)",
				"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_v.x from r6_scope_local_x where k = 1)",
				"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_v.exposed_key from r6_scope_base where id = 2)",
				"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select sub_v from (select r6_scope_v.exposed_key as sub_v from r6_scope_local where k = 1) as r6_scope_v)",
				"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select exposed_key from (select exposed_key from r6_scope_local where k = 1) as d(exposed_key))",
			} {
				require.Error(t, execErr(badSQL), badSQL)
				require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"), badSQL)
			}
			exec(t, "rollback")

			// Positive ODKU controls: genuinely local qualified/unqualified columns, inner self-view read,
			// and outer logical ref combined with local scalar subquery produce exact distinct values.
			exec(t, "start transaction")
			exec(t, "insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_local.id from r6_scope_local where k = 1)")
			require.Equal(t, [][2]int{{1, 41}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "rollback")

			exec(t, "start transaction")
			exec(t, "insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select id from r6_scope_local where k = 1)")
			require.Equal(t, [][2]int{{1, 41}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "rollback")

			exec(t, "start transaction")
			exec(t, "insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_v.exposed_key from r6_scope_v where exposed_key = 2)")
			require.Equal(t, [][2]int{{1, 2}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "rollback")

			exec(t, "start transaction")
			exec(t, "insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = r6_scope_v.exposed_key + (select r6_scope_local.id from r6_scope_local where k = 1)")
			require.Equal(t, [][2]int{{1, 42}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "rollback")

			// Sibling UPDATE and DELETE controls: outer correlation resolves to outer row (1, not 41 or 2),
			// local qualified reference resolves to 41, and alias-shadowed collision fails closed.
			exec(t, "start transaction")
			exec(t, "update r6_scope_v set x = (select r6_scope_v.exposed_key from r6_scope_local where k = 1) where exposed_key = 1")
			require.Equal(t, [][2]int{{1, 1}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "update r6_scope_v set x = (select exposed_key from r6_scope_local where k = 1) where exposed_key = 1")
			require.Equal(t, [][2]int{{1, 1}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "update r6_scope_v set x = (select r6_scope_v.exposed_key from r6_scope_base where id = 2) where exposed_key = 1")
			require.Equal(t, [][2]int{{1, 1}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "update r6_scope_v set x = (select r6_scope_local.id from r6_scope_local where k = 1) where exposed_key = 1")
			require.Equal(t, [][2]int{{1, 41}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			require.Error(t, execErr("update r6_scope_v set x = (select exposed_key from r6_scope_local as r6_scope_v where r6_scope_v.k = 1) where exposed_key = 1"))
			require.Equal(t, [][2]int{{1, 41}, {2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "delete from r6_scope_v where exists (select 1 from r6_scope_local where r6_scope_local.k = r6_scope_v.exposed_key and r6_scope_local.id = 41)")
			require.Equal(t, [][2]int{{2, 20}}, queryIntPairs(t, "select id, x from r6_scope_base order by id"))
			exec(t, "rollback")
		})

		t.Run("r8_cr1_odku_check_option_and_cr2_ignore_warnings_real_wire", func(t *testing.T) {
			exec(t, "use uv_db1")
			type warnRow struct {
				level   string
				code    int
				message string
			}
			readWarnings := func(t *testing.T) []warnRow {
				t.Helper()
				rows, err := db.QueryContext(ctx, "show warnings")
				require.NoError(t, err)
				defer rows.Close()
				var out []warnRow
				for rows.Next() {
					var w warnRow
					require.NoError(t, rows.Scan(&w.level, &w.code, &w.message))
					out = append(out, w)
				}
				require.NoError(t, rows.Err())
				return out
			}
			assertWarnings := func(t *testing.T, wantCount int, wantView string, msg string) {
				t.Helper()
				warns := readWarnings(t)
				wc := queryInt(t, "select @@warning_count")
				require.Equal(t, wantCount, wc, "%s: @@warning_count mismatch (warnings=%v)", msg, warns)
				require.Len(t, warns, wantCount, "%s: SHOW WARNINGS len mismatch (warnings=%v)", msg, warns)
				wantMsg := fmt.Sprintf("CHECK OPTION failed 'uv_db1.%s'", wantView)
				for _, w := range warns {
					require.Equal(t, "Warning", w.level, msg)
					require.Equal(t, 1369, w.code, msg)
					require.Equal(t, wantMsg, w.message, msg)
				}
			}

			// ---- CR-1: ODKU WITH CHECK OPTION (incoming + updated image, MySQL 8.0 contract) ----
			exec(t, "create table r8_cr1_t (id int primary key, x int)")
			exec(t, "create view r8_cr1_v as select id, x from r8_cr1_t where x > 0 with check option")

			// 1. Exact reviewer repro: fresh insert via ODKU outside view -> 1369, table empty.
			requireMySQLErr(t, execErr("insert into r8_cr1_v values (1, -1) on duplicate key update x = values(x)"), 1369, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from r8_cr1_t"))
			requireMySQLErr(t, execErr("insert into r8_cr1_v values (1, null) on duplicate key update x = 5"), 1369, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from r8_cr1_t"))

			// Seed valid row (1, 10).
			exec(t, "insert into r8_cr1_v values (1, 10) on duplicate key update x = values(x)")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r8_cr1_t order by id"))

			// 2. Invalid incoming row targeting existing duplicate key where ODKU would make it valid -> 1369, unchanged.
			requireMySQLErr(t, execErr("insert into r8_cr1_v values (1, -1) on duplicate key update x = 5"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r8_cr1_t order by id"))

			// 3. Valid incoming row hitting duplicate key where ODKU makes updated image invalid -> 1369, unchanged.
			requireMySQLErr(t, execErr("insert into r8_cr1_v values (1, 20) on duplicate key update x = -5"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r8_cr1_t order by id"))

			// 4. Valid incoming row hitting duplicate key where ODKU makes updated image valid -> succeeds.
			exec(t, "insert into r8_cr1_v values (1, 20) on duplicate key update x = 30")
			require.Equal(t, [][2]int{{1, 30}}, queryIntPairs(t, "select id, x from r8_cr1_t order by id"))

			// Multi-row ODKU atomicity: row 2 invalid fresh insert aborts whole statement,
			// and same-statement duplicate whose ODKU violates CHECK OPTION also aborts atomically.
			requireMySQLErr(t, execErr("insert into r8_cr1_v values (2, 25), (3, -1) on duplicate key update x = values(x)"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 30}}, queryIntPairs(t, "select id, x from r8_cr1_t order by id"))
			requireMySQLErr(t, execErr("insert into r8_cr1_v values (2, 25), (2, 35) on duplicate key update x = -5"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 30}}, queryIntPairs(t, "select id, x from r8_cr1_t order by id"))

			// Fake-PK table with UNIQUE key ODKU through WITH CHECK OPTION view.
			exec(t, "create table r8_cr1_uk_t (k int unique, x int)")
			exec(t, "create view r8_cr1_uk_v as select k, x from r8_cr1_uk_t where x > 0 with check option")
			requireMySQLErr(t, execErr("insert into r8_cr1_uk_v values (1, -1) on duplicate key update x = 5"), 1369, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from r8_cr1_uk_t"))
			exec(t, "insert into r8_cr1_uk_v values (1, 10) on duplicate key update x = values(x)")
			requireMySQLErr(t, execErr("insert into r8_cr1_uk_v values (1, -1) on duplicate key update x = 5"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r8_cr1_uk_v values (1, 20) on duplicate key update x = -5"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select k, x from r8_cr1_uk_t order by k"))

			// Chained LOCAL vs CASCADED views on ODKU.
			exec(t, "create view r8_cr1_v1 as select id, x from r8_cr1_t where x > 0")
			exec(t, "create view r8_cr1_v2_casc as select id, x from r8_cr1_v1 where x < 100 with cascaded check option")
			exec(t, "create view r8_cr1_v2_loc as select id, x from r8_cr1_v1 where x < 100 with local check option")
			requireMySQLErr(t, execErr("insert into r8_cr1_v2_casc values (10, -1) on duplicate key update x = values(x)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r8_cr1_v2_casc values (10, 200) on duplicate key update x = values(x)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r8_cr1_v2_casc values (1, -1) on duplicate key update x = 50"), 1369, "HY000")
			exec(t, "insert into r8_cr1_v2_casc values (10, 50) on duplicate key update x = values(x)")
			// LOCAL checks only x < 100 (underlying r8_cr1_v1 has no CHECK OPTION).
			exec(t, "insert into r8_cr1_v2_loc values (11, -5) on duplicate key update x = values(x)")
			requireMySQLErr(t, execErr("insert into r8_cr1_v2_loc values (12, 200) on duplicate key update x = values(x)"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 30}, {10, 50}, {11, -5}}, queryIntPairs(t, "select id, x from r8_cr1_t order by id"))

			// Subquery WITH CHECK OPTION on ODKU + REPLACE INTO.
			exec(t, "create table r8_cr1_sub_t (id int primary key, x int)")
			exec(t, "create table r8_cr1_allowed (x int primary key)")
			exec(t, "insert into r8_cr1_allowed values (10), (20)")
			exec(t, "create view r8_cr1_sub_v as select id, x from r8_cr1_sub_t where x in (select x from r8_cr1_allowed) with check option")
			requireMySQLErr(t, execErr("insert into r8_cr1_sub_v values (1, -1) on duplicate key update x = 10"), 1369, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from r8_cr1_sub_t"))
			exec(t, "insert into r8_cr1_sub_v values (1, 10) on duplicate key update x = values(x)")
			requireMySQLErr(t, execErr("insert into r8_cr1_sub_v values (1, -1) on duplicate key update x = 20"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r8_cr1_sub_v values (1, 20) on duplicate key update x = -5"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r8_cr1_sub_t order by id"))
			exec(t, "insert into r8_cr1_sub_v values (1, 20) on duplicate key update x = 20")
			require.Equal(t, [][2]int{{1, 20}}, queryIntPairs(t, "select id, x from r8_cr1_sub_t order by id"))
			requireMySQLErr(t, execErr("replace into r8_cr1_sub_v values (1, -1)"), 1369, "HY000")
			exec(t, "replace into r8_cr1_sub_v values (1, 10)")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r8_cr1_sub_t order by id"))

			// ---- CR-2: INSERT IGNORE & UPDATE IGNORE skip rejected rows with warning 1369 ----
			exec(t, "create table r8_cr2_t (id int primary key, x int)")
			exec(t, "create view r8_cr2_v as select id, x from r8_cr2_t where x > 0 with check option")

			// 1. Exact reviewer repro: INSERT IGNORE VALUES with valid, 0, and NULL.
			exec(t, "insert ignore into r8_cr2_v values (1, 1), (2, 0), (3, null)")
			assertWarnings(t, 2, "r8_cr2_v", "INSERT IGNORE VALUES")
			require.Equal(t, [][2]int{{1, 1}}, queryIntPairs(t, "select id, x from r8_cr2_t order by id"))

			// 2. INSERT IGNORE SELECT.
			exec(t, "create table r8_cr2_src (id int primary key, x int)")
			exec(t, "insert into r8_cr2_src values (10, 5), (11, -3), (12, null), (13, 8)")
			exec(t, "insert ignore into r8_cr2_v select id, x from r8_cr2_src")
			assertWarnings(t, 2, "r8_cr2_v", "INSERT IGNORE SELECT")
			require.Equal(t, [][2]int{{1, 1}, {10, 5}, {13, 8}}, queryIntPairs(t, "select id, x from r8_cr2_t order by id"))

			// 3. INSERT IGNORE with composite unique key (verifies lock-key materialization before view CHECK filter).
			exec(t, "create table r8_cr2_uk (id int primary key, k1 int, k2 int, x int, unique key uk_k (k1, k2))")
			exec(t, "create view r8_cr2_uk_v as select id, k1, k2, x from r8_cr2_uk where x > 0 with check option")
			exec(t, "insert ignore into r8_cr2_uk_v values (1, 1, 1, 10), (2, 2, 2, -5), (3, 1, 1, 20), (4, 3, 3, null)")
			assertWarnings(t, 2, "r8_cr2_uk_v", "INSERT IGNORE composite unique key")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r8_cr2_uk order by id"))

			// 4. Chained CASCADED view INSERT IGNORE: row failing BOTH v1 & v2 emits ONLY 1 warning per row.
			exec(t, "create table r8_cr2_ct (id int primary key, x int)")
			exec(t, "create view r8_cr2_cv1 as select id, x from r8_cr2_ct where x > 0")
			exec(t, "create view r8_cr2_cv2 as select id, x from r8_cr2_cv1 where x > 5 with cascaded check option")
			exec(t, "insert ignore into r8_cr2_cv2 values (1, 10), (2, -1), (3, 3), (4, null)")
			assertWarnings(t, 3, "r8_cr2_cv2", "INSERT IGNORE chained CASCADED no double warning")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r8_cr2_ct order by id"))

			// 5. Subquery WITH CHECK OPTION INSERT IGNORE.
			exec(t, "create table r8_cr2_st (id int primary key, x int)")
			exec(t, "create view r8_cr2_sv as select id, x from r8_cr2_st where x in (select x from r8_cr1_allowed) with check option")
			exec(t, "insert ignore into r8_cr2_sv values (1, 10), (2, 99), (3, null), (4, 20)")
			assertWarnings(t, 2, "r8_cr2_sv", "INSERT IGNORE subquery CHECK OPTION")
			require.Equal(t, [][2]int{{1, 10}, {4, 20}}, queryIntPairs(t, "select id, x from r8_cr2_st order by id"))

			// 6. Constant-false WITH CHECK OPTION INSERT IGNORE emits 1 warning per row (no constant-fold collapse).
			exec(t, "create table r8_cr2_cf_t (id int primary key, x int)")
			exec(t, "create view r8_cr2_cf_v as select id, x from r8_cr2_cf_t where 1 = 0 with check option")
			exec(t, "insert ignore into r8_cr2_cf_v values (1, 10), (2, 20)")
			assertWarnings(t, 2, "r8_cr2_cf_v", "INSERT IGNORE constant-false no fold collapse")
			require.Equal(t, 0, queryInt(t, "select count(*) from r8_cr2_cf_t"))

			// 7. UPDATE IGNORE single-table (scalar CHECK OPTION, modern route).
			exec(t, "update ignore r8_cr2_v set x = case id when 1 then 15 when 10 then -5 else null end")
			assertWarnings(t, 2, "r8_cr2_v", "UPDATE IGNORE single-table scalar")
			require.Equal(t, [][2]int{{1, 15}, {10, 5}, {13, 8}}, queryIntPairs(t, "select id, x from r8_cr2_t order by id"))

			// 8. UPDATE IGNORE single-table (subquery CHECK OPTION).
			exec(t, "update ignore r8_cr2_sv set x = case id when 1 then 20 else 99 end")
			assertWarnings(t, 1, "r8_cr2_sv", "UPDATE IGNORE single-table subquery")
			require.Equal(t, [][2]int{{1, 20}, {4, 20}}, queryIntPairs(t, "select id, x from r8_cr2_st order by id"))

			// 9. UPDATE IGNORE multi-table LEFT JOIN (both unaliased and aliased view target):
			// non-view target updated, rejected view row skipped with 1369, unmatched NULL-extended row emits 0 spurious warnings.
			exec(t, "create table r8_cr2_mt (id int primary key, y int)")
			exec(t, "insert into r8_cr2_mt values (1, 0), (10, 0), (99, 0)")
			exec(t, "update ignore r8_cr2_mt left join r8_cr2_v on r8_cr2_mt.id = r8_cr2_v.id set r8_cr2_mt.y = 7, r8_cr2_v.x = case r8_cr2_mt.id when 1 then 25 else -1 end")
			assertWarnings(t, 1, "r8_cr2_v", "UPDATE IGNORE multi-table LEFT JOIN")
			require.Equal(t, [][2]int{{1, 7}, {10, 7}, {99, 7}}, queryIntPairs(t, "select id, y from r8_cr2_mt order by id"))
			require.Equal(t, [][2]int{{1, 25}, {10, 5}, {13, 8}}, queryIntPairs(t, "select id, x from r8_cr2_t order by id"))

			exec(t, "update ignore r8_cr2_mt left join r8_cr2_v as va on r8_cr2_mt.id = va.id set r8_cr2_mt.y = 9, va.x = case r8_cr2_mt.id when 1 then 26 else -4 end")
			assertWarnings(t, 1, "r8_cr2_v", "UPDATE IGNORE aliased multi-table LEFT JOIN")
			require.Equal(t, [][2]int{{1, 9}, {10, 9}, {99, 9}}, queryIntPairs(t, "select id, y from r8_cr2_mt order by id"))
			require.Equal(t, [][2]int{{1, 26}, {10, 5}, {13, 8}}, queryIntPairs(t, "select id, x from r8_cr2_t order by id"))

			// Table CHECK + view WITH CHECK OPTION combined under INSERT IGNORE and UPDATE IGNORE:
			// row violating table CHECK is dropped before view CHECK (no spurious 1369), row violating only view CHECK emits 1369.
			exec(t, "create table r8_cr2_chk_t (id int primary key, x int, constraint r8_chk_gt_neg10 check (x > -10))")
			exec(t, "create view r8_cr2_chk_v as select id, x from r8_cr2_chk_t where x > 0 with check option")
			exec(t, "insert ignore into r8_cr2_chk_v values (1, 10), (2, -20), (3, -5)")
			assertWarnings(t, 1, "r8_cr2_chk_v", "INSERT IGNORE table CHECK + view CHECK")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r8_cr2_chk_t order by id"))
			exec(t, "insert into r8_cr2_chk_v values (4, 40)")
			exec(t, "update ignore r8_cr2_chk_v set x = case id when 1 then -20 else -5 end")
			assertWarnings(t, 1, "r8_cr2_chk_v", "UPDATE IGNORE table CHECK + view CHECK")
			require.Equal(t, [][2]int{{1, 10}, {4, 40}}, queryIntPairs(t, "select id, x from r8_cr2_chk_t order by id"))
			exec(t, "update ignore r8_cr2_chk_v set id = id + 100, x = case id when 1 then -20 else -5 end")
			assertWarnings(t, 1, "r8_cr2_chk_v", "UPDATE IGNORE key-admitted table CHECK + view CHECK")
			require.Equal(t, [][2]int{{1, 10}, {4, 40}}, queryIntPairs(t, "select id, x from r8_cr2_chk_t order by id"))

			// 10. UPDATE IGNORE repeated-target (scalar & subquery CHECK OPTION) + key-changing UPDATE IGNORE.
			exec(t, "update ignore r8_cr2_v as a join r8_cr2_v as b on a.id = b.id set a.x = case a.id when 1 then 35 else -2 end, b.x = case b.id when 1 then 40 else -3 end")
			// Row 1 passes both roles -> updated to 40; rows 10 and 13 fail both roles (2 roles x 2 rows = 4 warnings), old values kept.
			assertWarnings(t, 4, "r8_cr2_v", "UPDATE IGNORE repeated-target scalar")
			require.Equal(t, [][2]int{{1, 40}, {10, 5}, {13, 8}}, queryIntPairs(t, "select id, x from r8_cr2_t order by id"))

			exec(t, "update ignore r8_cr2_sv as a join r8_cr2_sv as b on a.id = b.id set a.x = case a.id when 1 then 10 else 99 end, b.x = case b.id when 1 then 10 else 99 end")
			assertWarnings(t, 2, "r8_cr2_sv", "UPDATE IGNORE repeated-target subquery")
			require.Equal(t, [][2]int{{1, 10}, {4, 20}}, queryIntPairs(t, "select id, x from r8_cr2_st order by id"))

			// Key-admitted UPDATE IGNORE changing PK and x on chained CASCADED view (no double warning).
			exec(t, "insert into r8_cr2_ct values (20, 20)")
			exec(t, "update ignore r8_cr2_cv2 set id = id + 100, x = case id when 1 then 50 else -10 end")
			assertWarnings(t, 1, "r8_cr2_cv2", "UPDATE IGNORE key-admitted chained CASCADED")
			require.Equal(t, [][2]int{{20, 20}, {101, 50}}, queryIntPairs(t, "select id, x from r8_cr2_ct order by id"))

			// 11. PREPARE / EXECUTE with INSERT IGNORE and UPDATE IGNORE.
			exec(t, "prepare r8_ins_ign from 'insert ignore into r8_cr2_v values (?, ?), (?, ?)'")
			exec(t, "set @r8_k1 = 30, @r8_v1 = 30, @r8_k2 = 31, @r8_v2 = -1")
			exec(t, "execute r8_ins_ign using @r8_k1, @r8_v1, @r8_k2, @r8_v2")
			assertWarnings(t, 1, "r8_cr2_v", "PREPARE/EXECUTE INSERT IGNORE")
			exec(t, "deallocate prepare r8_ins_ign")

			exec(t, "prepare r8_upd_ign from 'update ignore r8_cr2_v set x = ? where id = ?'")
			exec(t, "set @r8_bad = -9, @r8_id = 30")
			exec(t, "execute r8_upd_ign using @r8_bad, @r8_id")
			assertWarnings(t, 1, "r8_cr2_v", "PREPARE/EXECUTE UPDATE IGNORE")
			require.Equal(t, 30, queryInt(t, "select x from r8_cr2_t where id = 30"))
			exec(t, "deallocate prepare r8_upd_ign")

			// 12. Public SQL cannot spoof view_check_failed_ignore.
			require.Error(t, execErr("select assert(false, concat('uv_db1', char(0), 'r8_cr2_v'), 'view_check_failed_ignore')"))
			require.Error(t, execErr("select assert(true, 'ok', 'view_check_failed_ignore')"))
		})

		t.Run("r9_odku_subquery_check_option_source_order_real_wire", func(t *testing.T) {
			exec(t, "use uv_db1")
			readExplain := func(t *testing.T, q string) []string {
				t.Helper()
				rows, err := db.QueryContext(ctx, "explain "+q)
				require.NoError(t, err, q)
				defer rows.Close()
				var lines []string
				for rows.Next() {
					var s string
					require.NoError(t, rows.Scan(&s))
					lines = append(lines, s)
				}
				require.NoError(t, rows.Err())
				return lines
			}

			exec(t, "create table r9_t (id int primary key, x int not null)")
			exec(t, "create table r9_allowed (x int primary key)")
			exec(t, "create table r9_allowed2 (x int primary key)")
			exec(t, "create table r9_src (seq int primary key, id int not null, x int not null)")
			exec(t, "create view r9_v_in as select id, x from r9_t where x in (select x from r9_allowed) with check option")
			exec(t, "create view r9_v_exists as select id, x from r9_t where exists (select 1 from r9_allowed a where a.x = r9_t.x) with check option")
			exec(t, "create view r9_v_scalar as select id, x from r9_t where x <= (select max(x) from r9_allowed) with check option")
			exec(t, "create view r9_v_chain1 as select id, x from r9_t where x in (select x from r9_allowed)")
			exec(t, "create view r9_v_chain2 as select id, x from r9_v_chain1 where x in (select x from r9_allowed2) with cascaded check option")

			// Seed 1024 allowed values (1..1024) and 1024 ordered source rows where widely separated
			// seq rows (seq=1, 256, 512, 768, 1024) all target PK id=0.
			exec(t, `insert into r9_allowed
				with recursive d(n) as (select 0 union all select n + 1 from d where n < 31)
				select a.n * 32 + b.n + 1 from d a join d b`)
			exec(t, "insert into r9_allowed2 select x from r9_allowed")
			exec(t, `insert into r9_src
				with recursive d(n) as (select 0 union all select n + 1 from d where n < 31),
				nums(n) as (select a.n * 32 + b.n + 1 from d a join d b)
				select n, case when n in (1, 256, 512, 768, 1024) then 0 else n end, n from nums`)

			// 1. Live EXPLAIN check: source-ordinal Window MUST appear below the incoming MARK check join
			// (greater line index in top-down EXPLAIN) and restoration Sort MUST appear above it.
			explainSQL := "insert into r9_v_in (id, x) select id, x from r9_src order by seq on duplicate key update x = values(x)"
			lines := readExplain(t, explainSQL)
			preInsertUKIdx, sortIdx, incomingMarkIdx, windowIdx := -1, -1, -1, -1
			for idx, line := range lines {
				if preInsertUKIdx < 0 && strings.Contains(line, "PreInsert UniqueKey") {
					preInsertUKIdx = idx
				}
				if preInsertUKIdx >= 0 && sortIdx < 0 && strings.Contains(line, "->  Sort") {
					sortIdx = idx
				}
				if sortIdx >= 0 && incomingMarkIdx < 0 && strings.Contains(line, "Join Type: MARK") {
					incomingMarkIdx = idx
				}
				if preInsertUKIdx >= 0 && windowIdx < 0 && strings.Contains(line, "->  Window") {
					windowIdx = idx
				}
			}
			require.GreaterOrEqual(t, preInsertUKIdx, 0, "EXPLAIN missing PreInsertUnique:\n%s", strings.Join(lines, "\n"))
			require.Greater(t, sortIdx, preInsertUKIdx, "EXPLAIN missing restoration Sort below PreInsertUnique:\n%s", strings.Join(lines, "\n"))
			require.Greater(t, incomingMarkIdx, sortIdx, "EXPLAIN missing incoming MARK join below restoration Sort:\n%s", strings.Join(lines, "\n"))
			require.Greater(t, windowIdx, incomingMarkIdx,
				"EXPLAIN source-ordinal Window (line %d) must sit BELOW incoming MARK join (line %d):\n%s",
				windowIdx, incomingMarkIdx, strings.Join(lines, "\n"))

			// 2. Ordered multi-row INSERT ... SELECT ... ORDER BY ... ODKU on IN subquery view:
			// deterministic last offered row (seq=1024 -> x=1024) must win for id=0.
			exec(t, "insert into r9_t values (0, 1)")
			exec(t, explainSQL)
			require.Equal(t, 1024, queryInt(t, "select x from r9_t where id = 0"))
			require.Equal(t, 1020, queryInt(t, "select count(*) from r9_t"))

			// 3. Multi-row VALUES + row-alias + correlated EXISTS + scalar subquery + chained CASCADED views.
			exec(t, "delete from r9_t")
			exec(t, "insert into r9_v_in values (1, 10), (1, 20), (1, 30) on duplicate key update x = values(x)")
			require.Equal(t, [][2]int{{1, 30}}, queryIntPairs(t, "select id, x from r9_t order by id"))

			exec(t, "insert into r9_v_in values (1, 40), (1, 50) as nr on duplicate key update x = nr.x")
			require.Equal(t, [][2]int{{1, 50}}, queryIntPairs(t, "select id, x from r9_t order by id"))

			exec(t, "insert into r9_v_exists values (2, 10), (2, 25), (2, 45) on duplicate key update x = values(x)")
			require.Equal(t, [][2]int{{1, 50}, {2, 45}}, queryIntPairs(t, "select id, x from r9_t order by id"))

			exec(t, "insert into r9_v_scalar values (3, 15), (3, 35) on duplicate key update x = values(x)")
			require.Equal(t, [][2]int{{1, 50}, {2, 45}, {3, 35}}, queryIntPairs(t, "select id, x from r9_t order by id"))

			exec(t, "insert into r9_v_chain2 values (4, 12), (4, 24), (4, 36) on duplicate key update x = values(x)")
			require.Equal(t, [][2]int{{1, 50}, {2, 45}, {3, 35}, {4, 36}}, queryIntPairs(t, "select id, x from r9_t order by id"))

			// 4. Invalid incoming offered row in multi-row ODKU rejects with 1369 atomically,
			// and valid incoming + invalid ODKU updated image also rejects with 1369 atomically.
			requireMySQLErr(t, execErr("insert into r9_v_in values (1, 60), (1, 999999) on duplicate key update x = 70"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r9_v_in values (1, 60), (1, 70) on duplicate key update x = 999999"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 50}, {2, 45}, {3, 35}, {4, 36}}, queryIntPairs(t, "select id, x from r9_t order by id"))

			// 5. Secondary unique key + PK intra-statement multi-row ODKU on subquery CHECK OPTION view.
			exec(t, "create table r9_uk_t (id int primary key, u int unique, x int not null)")
			exec(t, "create view r9_uk_v as select id, u, x from r9_uk_t where x in (select x from r9_allowed) with check option")
			exec(t, "insert into r9_uk_v values (1, 100, 10), (2, 100, 20), (3, 100, 30) on duplicate key update x = values(x)")
			require.Equal(t, [][2]int{{1, 30}}, queryIntPairs(t, "select id, x from r9_uk_t order by id"))
			requireMySQLErr(t, execErr("insert into r9_uk_v values (4, 100, 999999) on duplicate key update x = 40"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 30}}, queryIntPairs(t, "select id, x from r9_uk_t order by id"))

			// 6. Prepared multi-tuple ODKU on subquery CHECK OPTION view across sequential executions.
			exec(t, "delete from r9_t")
			exec(t, "prepare r9_odku_prep from 'insert into r9_v_in values (1, ?), (1, ?) on duplicate key update x = values(x)'")
			exec(t, "set @r9_a = 10, @r9_b = 20")
			exec(t, "execute r9_odku_prep using @r9_a, @r9_b")
			require.Equal(t, [][2]int{{1, 20}}, queryIntPairs(t, "select id, x from r9_t order by id"))
			exec(t, "set @r9_a = 20, @r9_b = 10")
			exec(t, "execute r9_odku_prep using @r9_a, @r9_b")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r9_t order by id"))
			exec(t, "set @r9_a = 30, @r9_b = 999999")
			requireMySQLErr(t, execErr("execute r9_odku_prep using @r9_a, @r9_b"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r9_t order by id"))
			exec(t, "set @r9_a = 30, @r9_b = 40")
			exec(t, "execute r9_odku_prep using @r9_a, @r9_b")
			require.Equal(t, [][2]int{{1, 40}}, queryIntPairs(t, "select id, x from r9_t order by id"))
			exec(t, "deallocate prepare r9_odku_prep")
		})

		t.Run("r10_insert_ignore_subquery_check_option_first_survivor_real_wire", func(t *testing.T) {
			exec(t, "use uv_db1")
			type warnRow struct {
				level   string
				code    int
				message string
			}
			readWarnings := func(t *testing.T) []warnRow {
				t.Helper()
				rows, err := db.QueryContext(ctx, "show warnings")
				require.NoError(t, err)
				defer rows.Close()
				var out []warnRow
				for rows.Next() {
					var w warnRow
					require.NoError(t, rows.Scan(&w.level, &w.code, &w.message))
					out = append(out, w)
				}
				require.NoError(t, rows.Err())
				return out
			}
			assertWarnings := func(t *testing.T, wantCount int, wantView string, msg string) {
				t.Helper()
				warns := readWarnings(t)
				wc := queryInt(t, "select @@warning_count")
				require.Equal(t, wantCount, wc, "%s: @@warning_count mismatch (warnings=%v)", msg, warns)
				require.Len(t, warns, wantCount, "%s: SHOW WARNINGS len mismatch (warnings=%v)", msg, warns)
				wantMsg := fmt.Sprintf("CHECK OPTION failed 'uv_db1.%s'", wantView)
				for _, w := range warns {
					require.Equal(t, "Warning", w.level, msg)
					require.Equal(t, 1369, w.code, msg)
					require.Equal(t, wantMsg, w.message, msg)
				}
			}
			queryIntTriples := func(t *testing.T, q string) [][3]int {
				t.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(t, err, q)
				defer rows.Close()
				var out [][3]int
				for rows.Next() {
					var a, b, c int
					require.NoError(t, rows.Scan(&a, &b, &c))
					out = append(out, [3]int{a, b, c})
				}
				require.NoError(t, rows.Err())
				return out
			}
			readExplain := func(t *testing.T, q string) []string {
				t.Helper()
				rows, err := db.QueryContext(ctx, "explain "+q)
				require.NoError(t, err, q)
				defer rows.Close()
				var lines []string
				for rows.Next() {
					var s string
					require.NoError(t, rows.Scan(&s))
					lines = append(lines, s)
				}
				require.NoError(t, rows.Err())
				return lines
			}

			// Exact R9-F1 concrete witness: lookup table is larger than offered batch (20 rows > 1.2 * 3)
			// so HashJoin builds on the 3 offers and emits matched (1,102,20) BEFORE unmatched (1,101,10).
			exec(t, "create table r10_ig_t (id int primary key, u int not null unique, x int not null)")
			exec(t, "create table r10_ig_lut (x int primary key, ok int null)")
			exec(t, "insert into r10_ig_lut values (20,1),(30,0),(40,1),(50,1),(60,1),(70,1),(80,1),(90,1),(100,1),(110,1),(120,1),(130,1),(140,1),(150,1),(160,1),(170,1),(180,1),(190,1),(200,1),(210,1)")
			exec(t, "create view r10_ig_v as select id, u, x from r10_ig_t where coalesce((select a.ok from r10_ig_lut a where a.x = r10_ig_t.x), 1) = 1 with check option")

			// 1. Live EXPLAIN check: source-ordinal Window sits BELOW the incoming check Join and
			// restoration Sort sits ABOVE both snapshot ANTI joins and the incoming check Join.
			witnessSQL := "insert ignore into r10_ig_v values (1, 101, 10), (1, 102, 20), (1, 103, 30)"
			lines := readExplain(t, witnessSQL)
			sortIdx, checkFilterIdx, checkJoinIdx, windowIdx := -1, -1, -1, -1
			for idx, line := range lines {
				if sortIdx < 0 && strings.Contains(line, "->  Sort") {
					sortIdx = idx
				}
				if sortIdx >= 0 && checkFilterIdx < 0 && strings.Contains(line, "view_check_failed_ignore") {
					checkFilterIdx = idx
				}
				if checkFilterIdx >= 0 && checkJoinIdx < 0 && strings.Contains(line, "->  Join") {
					checkJoinIdx = idx
				}
				if sortIdx >= 0 && windowIdx < 0 && strings.Contains(line, "->  Window") {
					windowIdx = idx
				}
			}
			require.GreaterOrEqual(t, sortIdx, 0, "EXPLAIN missing restoration Sort:\n%s", strings.Join(lines, "\n"))
			require.Greater(t, checkFilterIdx, sortIdx, "EXPLAIN missing ignore check filter below Sort:\n%s", strings.Join(lines, "\n"))
			require.Greater(t, checkJoinIdx, checkFilterIdx, "EXPLAIN missing incoming check Join below filter:\n%s", strings.Join(lines, "\n"))
			if windowIdx <= checkJoinIdx {
				t.Errorf("EXPLAIN source-ordinal Window (line %d) must sit BELOW incoming check Join (line %d):\n%s",
					windowIdx, checkJoinIdx, strings.Join(lines, "\n"))
			}

			// 2. Multi-key INSERT IGNORE witness: (1,101,10) must win, 1 warning 1369 for (1,103,30),
			// and skipped unique key u=102 must remain available for a subsequent insert!
			exec(t, witnessSQL)
			assertWarnings(t, 1, "r10_ig_v", "multi-key INSERT IGNORE R9-F1 witness")
			require.Equal(t, [][3]int{{1, 101, 10}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))
			exec(t, "insert into r10_ig_v values (2, 102, 20)")
			require.Equal(t, [][3]int{{1, 101, 10}, {2, 102, 20}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))

			// 3. Same witness with ON DUPLICATE KEY IGNORE spelling.
			exec(t, "delete from r10_ig_t")
			exec(t, "insert into r10_ig_v values (1, 101, 10), (1, 102, 20), (1, 103, 30) on duplicate key ignore")
			assertWarnings(t, 1, "r10_ig_v", "multi-key ON DUPLICATE KEY IGNORE witness")
			require.Equal(t, [][3]int{{1, 101, 10}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))
			exec(t, "insert into r10_ig_v values (2, 102, 20)")
			require.Equal(t, [][3]int{{1, 101, 10}, {2, 102, 20}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))

			// 4. Controls on empty target: first+third in both orders, reversed eligible order, existing owner.
			exec(t, "delete from r10_ig_t")
			exec(t, "insert ignore into r10_ig_v values (1, 101, 10), (1, 103, 30)")
			assertWarnings(t, 1, "r10_ig_v", "control first+third")
			require.Equal(t, [][3]int{{1, 101, 10}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))

			exec(t, "delete from r10_ig_t")
			exec(t, "insert ignore into r10_ig_v values (1, 103, 30), (1, 101, 10)")
			assertWarnings(t, 1, "r10_ig_v", "control third+first")
			require.Equal(t, [][3]int{{1, 101, 10}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))

			exec(t, "delete from r10_ig_t")
			exec(t, "insert ignore into r10_ig_v values (1, 102, 20), (1, 101, 10)")
			assertWarnings(t, 0, "r10_ig_v", "control reversed eligible order")
			require.Equal(t, [][3]int{{1, 102, 20}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))
			exec(t, "insert into r10_ig_v values (2, 101, 10)")
			require.Equal(t, [][3]int{{1, 102, 20}, {2, 101, 10}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))

			exec(t, "delete from r10_ig_t")
			exec(t, "insert into r10_ig_t values (1, 100, 10)")
			exec(t, "insert ignore into r10_ig_v values (1, 101, 10), (1, 102, 20), (1, 103, 30)")
			assertWarnings(t, 1, "r10_ig_v", "control existing owner")
			require.Equal(t, [][3]int{{1, 100, 10}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))
			exec(t, "insert into r10_ig_v values (2, 101, 10), (3, 102, 20)")
			require.Equal(t, [][3]int{{1, 100, 10}, {2, 101, 10}, {3, 102, 20}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))

			// 5. Single-key PK-only table with the exact same right-oriented scalar lookup witness.
			exec(t, "create table r10_pk_t (id int primary key, x int not null)")
			exec(t, "create view r10_pk_v as select id, x from r10_pk_t where coalesce((select a.ok from r10_ig_lut a where a.x = r10_pk_t.x), 1) = 1 with check option")
			exec(t, "insert ignore into r10_pk_v values (1, 10), (1, 20), (1, 30)")
			assertWarnings(t, 1, "r10_pk_v", "single-key PK-only INSERT IGNORE witness")
			require.Equal(t, [][2]int{{1, 10}}, queryIntPairs(t, "select id, x from r10_pk_t order by id"))

			exec(t, "delete from r10_pk_t")
			exec(t, "insert into r10_pk_v values (1, 20), (1, 10), (1, 30) on duplicate key ignore")
			assertWarnings(t, 1, "r10_pk_v", "single-key PK-only reversed ON DUPLICATE KEY IGNORE")
			require.Equal(t, [][2]int{{1, 20}}, queryIntPairs(t, "select id, x from r10_pk_t order by id"))

			// 6. Ordered INSERT IGNORE ... SELECT ... ORDER BY seq with mixed rejected & accepted offers.
			exec(t, "create table r10_ig_src (seq int primary key, id int not null, u int not null, x int not null)")
			exec(t, "insert into r10_ig_src values (1, 1, 201, 30), (2, 1, 202, 10), (3, 1, 203, 20), (4, 2, 204, 20), (5, 2, 205, 10)")
			exec(t, "delete from r10_ig_t")
			exec(t, "insert ignore into r10_ig_v (id, u, x) select id, u, x from r10_ig_src order by seq")
			// seq=1 rejected (x=30 -> ok=0, 1 warning), seq=2 wins id=1 (u=202,x=10), seq=4 wins id=2 (u=204,x=20).
			assertWarnings(t, 1, "r10_ig_v", "ordered INSERT IGNORE SELECT ORDER BY seq")
			require.Equal(t, [][3]int{{1, 202, 10}, {2, 204, 20}}, queryIntTriples(t, "select id, u, x from r10_ig_t order by id"))

			// 7. INSERT IGNORE with BOTH subquery view CHECK OPTION AND child->parent FK filter.
			exec(t, "create table r10_fk_p (pid int primary key)")
			exec(t, "insert into r10_fk_p values (100)")
			exec(t, "create table r10_fk_c (id int primary key, pid int, x int not null, foreign key (pid) references r10_fk_p(pid))")
			exec(t, "create view r10_fk_v as select id, pid, x from r10_fk_c where coalesce((select a.ok from r10_ig_lut a where a.x = r10_fk_c.x), 1) = 1 with check option")
			// Row 1 fails view check (x=30); Row 2 fails FK (pid=999); Row 3 (1,100,10) is first valid survivor -> wins over Row 4 (1,100,20)!
			exec(t, "insert ignore into r10_fk_v values (1, 100, 30), (1, 999, 10), (1, 100, 10), (1, 100, 20)")
			require.Equal(t, [][3]int{{1, 100, 10}}, queryIntTriples(t, "select id, pid, x from r10_fk_c order by id"))

			// 8. Fake-PK table with a single unique key: first surviving row must win, and NULL unique keys remain distinct.
			exec(t, "create table r10_uk_only_t (u int unique, x int not null)")
			exec(t, "create view r10_uk_only_v as select u, x from r10_uk_only_t where coalesce((select a.ok from r10_ig_lut a where a.x = r10_uk_only_t.x), 1) = 1 with check option")
			exec(t, "insert ignore into r10_uk_only_v values (10, 10), (10, 20), (10, 30), (null, 10), (null, 20)")
			assertWarnings(t, 1, "r10_uk_only_v", "fake-PK single unique key INSERT IGNORE witness")
			require.Equal(t, [][2]int{{10, 10}}, queryIntPairs(t, "select u, x from r10_uk_only_t where u is not null order by u"))
			require.Equal(t, 2, queryInt(t, "select count(*) from r10_uk_only_t where u is null"))
		})

		t.Run("r10c_like_collation_and_check_option_real_wire", func(t *testing.T) {
			exec(t, "use uv_db1")
			type warnRow struct {
				level   string
				code    int
				message string
			}
			readWarnings := func(t *testing.T) []warnRow {
				t.Helper()
				rows, err := db.QueryContext(ctx, "show warnings")
				require.NoError(t, err)
				defer rows.Close()
				var out []warnRow
				for rows.Next() {
					var w warnRow
					require.NoError(t, rows.Scan(&w.level, &w.code, &w.message))
					out = append(out, w)
				}
				require.NoError(t, rows.Err())
				return out
			}
			assertWarnings := func(t *testing.T, wantCount int, wantView string, msg string) {
				t.Helper()
				warns := readWarnings(t)
				wc := queryInt(t, "select @@warning_count")
				require.Equal(t, wantCount, wc, "%s: @@warning_count mismatch (warnings=%v)", msg, warns)
				require.Len(t, warns, wantCount, "%s: SHOW WARNINGS len mismatch (warnings=%v)", msg, warns)
				wantMsg := fmt.Sprintf("CHECK OPTION failed 'uv_db1.%s'", wantView)
				for _, w := range warns {
					require.Equal(t, "Warning", w.level, msg)
					require.Equal(t, 1369, w.code, msg)
					require.Equal(t, wantMsg, w.message, msg)
				}
			}
			queryIDStr := func(t *testing.T, q string) [][2]string {
				t.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(t, err, q)
				defer rows.Close()
				var out [][2]string
				for rows.Next() {
					var id int
					var s string
					require.NoError(t, rows.Scan(&id, &s))
					out = append(out, [2]string{fmt.Sprintf("%d", id), s})
				}
				require.NoError(t, rows.Err())
				return out
			}

			// 1. Exact R10b-F1 witness: conflicting explicit LIKE collations on view DELETE/UPDATE/ODKU
			// MUST raise 1267 (Illegal mix of collations) and leave all rows intact.
			exec(t, "create table r10c_t (id int primary key, s varchar(30) collate utf8mb4_0900_ai_ci)")
			exec(t, "insert into r10c_t values (1, 'A'), (2, 'a')")
			exec(t, "create view r10c_v as select id, s as vcol from r10c_t")
			exec(t, "create view r10c_v2 as select id, vcol as vcol2 from r10c_v")
			exec(t, "create view r10c_v_comp as select id, concat(s, '') as vcol from r10c_t")
			exec(t, "create view r10c_v_sel_cs as select id, (s collate utf8mb4_0900_as_cs) as sc from r10c_t")

			// Control on base table.
			requireMySQLErr(t, execErr("delete from r10c_t where (s collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)"), 1267, "HY000")
			require.Equal(t, [][2]string{{"1", "A"}, {"2", "a"}}, queryIDStr(t, "select id, s from r10c_t order by id"))

			// Rewritten view DML statements: direct, NOT LIKE, reversed operands, aliased, UPDATE, chained, computed, SELECT-list collated, ODKU, prepared.
			for _, q := range []string{
				"delete from r10c_v where (vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
				"delete from r10c_v where (vcol collate utf8mb4_0900_ai_ci) not like ('a' collate utf8mb4_0900_as_cs)",
				"delete from r10c_v where ('a' collate utf8mb4_0900_as_cs) like (vcol collate utf8mb4_0900_ai_ci)",
				"delete a from r10c_v as a where (a.vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
				"update r10c_v set vcol = 'X' where (vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
				"delete from r10c_v2 where (vcol2 collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
				"delete from r10c_v_comp where (vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
				"delete from r10c_v_sel_cs where (sc collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
				"insert into r10c_v values (1, 'z') on duplicate key update vcol = if((vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs), 'x', 'y')",
			} {
				requireMySQLErr(t, execErr(q), 1267, "HY000")
				require.Equal(t, [][2]string{{"1", "A"}, {"2", "a"}}, queryIDStr(t, "select id, s from r10c_t order by id"), q)
			}

			// Prepared statement with explicit COLLATE conflict is rejected at PREPARE time with 1267,
			// while a valid explicit COLLATE override on the parameter matches only 'a' at EXECUTE time.
			requireMySQLErr(t, execErr("prepare r10c_del_prep from 'delete from r10c_v where (vcol collate utf8mb4_0900_ai_ci) like (? collate utf8mb4_0900_as_cs)'"), 1267, "HY000")
			require.Equal(t, [][2]string{{"1", "A"}, {"2", "a"}}, queryIDStr(t, "select id, s from r10c_t order by id"))
			exec(t, "prepare r10c_del_ok from 'delete from r10c_v where vcol like (? collate utf8mb4_0900_as_cs)'")
			exec(t, "set @r10c_pat = 'a'")
			exec(t, "execute r10c_del_ok using @r10c_pat")
			require.Equal(t, [][2]string{{"1", "A"}}, queryIDStr(t, "select id, s from r10c_t order by id"))
			exec(t, "deallocate prepare r10c_del_ok")
			exec(t, "insert into r10c_t values (2, 'a')")

			// Valid explicit COLLATE overrides: as_cs on ai_ci column matches ONLY 'a', not 'A'.
			exec(t, "update r10c_v set vcol = 'b' where (vcol collate utf8mb4_0900_as_cs) like 'a'")
			require.Equal(t, [][2]string{{"1", "A"}, {"2", "b"}}, queryIDStr(t, "select id, s from r10c_t order by id"))
			exec(t, "update r10c_t set s = 'a' where id = 2")
			exec(t, "delete from r10c_v_comp where (vcol collate utf8mb4_0900_as_cs) like 'a'")
			require.Equal(t, [][2]string{{"1", "A"}}, queryIDStr(t, "select id, s from r10c_t order by id"))
			exec(t, "insert into r10c_t values (2, 'a')")
			exec(t, "delete from r10c_v_sel_cs where sc like 'a'")
			require.Equal(t, [][2]string{{"1", "A"}}, queryIDStr(t, "select id, s from r10c_t order by id"))

			// 2. Exact R10b-F1 implicit CHECK OPTION witness: ai_ci accepts ('A','a'), as_cs rejects with 1369.
			exec(t, "create table r10c_tc_ci (id int primary key, s varchar(30) collate utf8mb4_0900_ai_ci, p varchar(30) collate utf8mb4_0900_ai_ci)")
			exec(t, "create view r10c_vc_ci as select id, s, p from r10c_tc_ci where s like p with check option")
			exec(t, "insert into r10c_vc_ci values (1, 'A', 'a')")
			require.Equal(t, [][2]string{{"1", "A"}}, queryIDStr(t, "select id, s from r10c_tc_ci order by id"))
			requireMySQLErr(t, execErr("insert into r10c_vc_ci values (2, 'A', 'b')"), 1369, "HY000")

			exec(t, "create table r10c_tc_cs (id int primary key, s varchar(30) collate utf8mb4_0900_as_cs, p varchar(30) collate utf8mb4_0900_as_cs)")
			exec(t, "create view r10c_vc_cs as select id, s, p from r10c_tc_cs where s like p with check option")
			requireMySQLErr(t, execErr("insert into r10c_vc_cs values (1, 'A', 'a')"), 1369, "HY000")
			require.Equal(t, 0, queryInt(t, "select count(*) from r10c_tc_cs"))

			// INSERT IGNORE & UPDATE IGNORE on implicit as_cs CHECK OPTION view must emit 1369 warnings and keep valid rows.
			exec(t, "insert ignore into r10c_vc_cs values (1, 'A', 'a'), (2, 'a', 'a')")
			assertWarnings(t, 1, "r10c_vc_cs", "INSERT IGNORE implicit as_cs CHECK OPTION")
			require.Equal(t, [][2]string{{"2", "a"}}, queryIDStr(t, "select id, s from r10c_tc_cs order by id"))

			requireMySQLErr(t, execErr("update r10c_vc_cs set s = 'A' where id = 2"), 1369, "HY000")
			require.Equal(t, [][2]string{{"2", "a"}}, queryIDStr(t, "select id, s from r10c_tc_cs order by id"))

			exec(t, "update ignore r10c_vc_cs set s = 'A' where id = 2")
			assertWarnings(t, 1, "r10c_vc_cs", "UPDATE IGNORE implicit as_cs CHECK OPTION")
			require.Equal(t, [][2]string{{"2", "a"}}, queryIDStr(t, "select id, s from r10c_tc_cs order by id"))

			// ODKU against implicit as_cs CHECK OPTION (both incoming-row and updated-row rejection).
			requireMySQLErr(t, execErr("insert into r10c_vc_cs values (2, 'a', 'a') on duplicate key update s = 'A'"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r10c_vc_cs values (3, 'A', 'a') on duplicate key update s = 'a'"), 1369, "HY000")
			require.Equal(t, [][2]string{{"2", "a"}}, queryIDStr(t, "select id, s from r10c_tc_cs order by id"))

			// Table-level DEFAULT COLLATE utf8mb4_0900_as_cs.
			exec(t, "create table r10c_tc_tbl_cs (id int primary key, s varchar(30), p varchar(30)) default collate utf8mb4_0900_as_cs")
			exec(t, "create view r10c_vc_tbl_cs as select id, s, p from r10c_tc_tbl_cs where s like p with check option")
			requireMySQLErr(t, execErr("insert into r10c_vc_tbl_cs values (1, 'A', 'a')"), 1369, "HY000")
			exec(t, "insert into r10c_vc_tbl_cs values (1, 'a', 'a')")
			require.Equal(t, [][2]string{{"1", "a"}}, queryIDStr(t, "select id, s from r10c_tc_tbl_cs order by id"))

			// 3. Subquery CHECK OPTION (projected slots + correlated outer-row LIKE) on as_cs vs ai_ci.
			exec(t, "create table r10c_pats (id int primary key, pat varchar(30) collate utf8mb4_0900_ai_ci)")
			exec(t, "insert into r10c_pats values (1, 'a')")
			exec(t, "create view r10c_vc_sub_cs as select id, s, p from r10c_tc_cs where s like p and exists (select 1 from r10c_pats where id = 1) with check option")
			exec(t, "create view r10c_vc_corr_cs as select id, s, p from r10c_tc_cs where exists (select 1 from r10c_pats rp where r10c_tc_cs.s like rp.pat) with check option")
			exec(t, "create view r10c_vc_corr_ci as select id, s, p from r10c_tc_ci where exists (select 1 from r10c_pats rp where r10c_tc_ci.s like rp.pat) with check option")

			exec(t, "delete from r10c_tc_cs")
			requireMySQLErr(t, execErr("insert into r10c_vc_sub_cs values (1, 'A', 'a')"), 1369, "HY000")
			exec(t, "insert ignore into r10c_vc_sub_cs values (1, 'A', 'a'), (2, 'a', 'a')")
			assertWarnings(t, 1, "r10c_vc_sub_cs", "INSERT IGNORE subquery as_cs CHECK OPTION")
			require.Equal(t, [][2]string{{"2", "a"}}, queryIDStr(t, "select id, s from r10c_tc_cs order by id"))
			requireMySQLErr(t, execErr("update r10c_vc_sub_cs set s = 'A' where id = 2"), 1369, "HY000")
			exec(t, "update ignore r10c_vc_sub_cs set s = 'A' where id = 2")
			assertWarnings(t, 1, "r10c_vc_sub_cs", "UPDATE IGNORE subquery as_cs CHECK OPTION")
			require.Equal(t, [][2]string{{"2", "a"}}, queryIDStr(t, "select id, s from r10c_tc_cs order by id"))

			// Correlated subquery LIKE on outer column: as_cs rejects 'A', ai_ci accepts 'A'.
			requireMySQLErr(t, execErr("insert into r10c_vc_corr_cs values (3, 'A', 'a')"), 1369, "HY000")
			exec(t, "insert into r10c_vc_corr_cs values (3, 'a', 'a')")
			requireMySQLErr(t, execErr("update r10c_vc_corr_cs set s = 'A' where id = 3"), 1369, "HY000")
			exec(t, "insert into r10c_vc_corr_ci values (10, 'A', 'a')")
			require.Equal(t, 2, queryInt(t, "select count(*) from r10c_tc_ci"))

			// 4. Chained LOCAL vs CASCADED CHECK OPTION over implicit as_cs base table.
			exec(t, "create view r10c_ch_base as select id, s as s1, p as p1 from r10c_tc_cs where s like p")
			exec(t, "create view r10c_ch_casc as select id, s1, p1 from r10c_ch_base where id > 0 with cascaded check option")
			exec(t, "create view r10c_ch_loc as select id, s1, p1 from r10c_ch_base where id > 0 with local check option")
			requireMySQLErr(t, execErr("insert into r10c_ch_casc values (20, 'A', 'a')"), 1369, "HY000")
			exec(t, "insert into r10c_ch_loc values (20, 'A', 'a')")
			// Row 20 is outside r10c_ch_base (s like p under as_cs is false), so DELETE through r10c_ch_loc removes 0 rows.
			exec(t, "delete from r10c_ch_loc where id = 20")
			require.Equal(t, 1, queryInt(t, "select count(*) from r10c_tc_cs where id = 20"))

			// 5. ODKU & UPDATE implicit 0900 column LIKE on views with as_cs vs ai_ci columns.
			exec(t, "create view r10c_v_cs as select id, s as vcol, p as pcol from r10c_tc_cs")
			exec(t, "insert into r10c_v_cs values (20, 'A', 'a') on duplicate key update pcol = if(vcol like 'a', 'matched', 'nomatch')")
			require.Equal(t, [][2]string{{"20", "nomatch"}}, queryIDStr(t, "select id, p from r10c_tc_cs where id = 20"))
			exec(t, "update r10c_v_cs set pcol = if(vcol like 'a', 'u_matched', 'u_nomatch') where id = 20")
			require.Equal(t, [][2]string{{"20", "u_nomatch"}}, queryIDStr(t, "select id, p from r10c_tc_cs where id = 20"))

			exec(t, "create view r10c_v_ci as select id, s as vcol, p as pcol from r10c_tc_ci")
			exec(t, "insert into r10c_v_ci values (1, 'A', 'a') on duplicate key update pcol = if(vcol like 'a', 'matched', 'nomatch')")
			require.Equal(t, [][2]string{{"1", "matched"}}, queryIDStr(t, "select id, p from r10c_tc_ci where id = 1"))
			exec(t, "update r10c_v_ci set pcol = if(vcol like 'a', 'u_matched', 'u_nomatch') where id = 1")
			require.Equal(t, [][2]string{{"1", "u_matched"}}, queryIDStr(t, "select id, p from r10c_tc_ci where id = 1"))

			// DML RETURNING on views remains rejected (F3 contract preserved).
			retErr := execErr("insert into r10c_v_cs values (21, 'A', 'a') returning vcol like 'a'")
			require.Error(t, retErr)
			require.Contains(t, retErr.Error(), "DML RETURNING does not support view")
		})

		t.Run("r10d_repeated_update_captured_like_collation_real_wire", func(t *testing.T) {
			type warnRow struct {
				level   string
				code    int
				message string
			}
			readWarnings := func(t *testing.T) []warnRow {
				t.Helper()
				rows, err := db.QueryContext(ctx, "show warnings")
				require.NoError(t, err)
				defer rows.Close()
				var out []warnRow
				for rows.Next() {
					var w warnRow
					require.NoError(t, rows.Scan(&w.level, &w.code, &w.message))
					out = append(out, w)
				}
				require.NoError(t, rows.Err())
				return out
			}
			assertWarnings := func(t *testing.T, wantCount int, wantView string, msg string) {
				t.Helper()
				warns := readWarnings(t)
				wc := queryInt(t, "select @@warning_count")
				require.Equal(t, wantCount, wc, "%s: @@warning_count mismatch (warnings=%v)", msg, warns)
				require.Len(t, warns, wantCount, "%s: SHOW WARNINGS len mismatch (warnings=%v)", msg, warns)
				wantMsg := fmt.Sprintf("CHECK OPTION failed 'uv_db1.%s'", wantView)
				for _, w := range warns {
					require.Equal(t, "Warning", w.level, msg)
					require.Equal(t, 1369, w.code, msg)
					require.Equal(t, wantMsg, w.message, msg)
				}
			}
			queryIDHit := func(t *testing.T) [][2]int {
				t.Helper()
				rows, err := db.QueryContext(ctx, "select id, hit from rc_t order by id")
				require.NoError(t, err)
				defer rows.Close()
				var out [][2]int
				for rows.Next() {
					var id, hit int
					require.NoError(t, rows.Scan(&id, &hit))
					out = append(out, [2]int{id, hit})
				}
				require.NoError(t, rows.Err())
				return out
			}

			// 1. Exact R10c-F1 reproducer: dual-alias repeated UPDATE over WITH CHECK OPTION view.
			exec(t, `create table rc_t (
				id int primary key,
				s_ci varchar(8) collate utf8mb4_0900_ai_ci,
				s_cs varchar(8) collate utf8mb4_0900_as_cs,
				pat varchar(8) collate utf8mb4_0900_ai_ci,
				hit int
			)`)
			exec(t, "create table rc_p (pat varchar(8) collate utf8mb4_0900_ai_ci)")
			exec(t, "insert into rc_p values ('a')")
			exec(t, "insert into rc_t values (1, 'A', 'A', 'a', 9), (2, 'A', 'A', 'a', 9)")
			exec(t, `create view rc_v as select id, s_ci as vci, s_cs as vcs, pat, hit from rc_t
				where hit = 9 or (id = 1 and hit = if(s_ci like pat, 1, 0))
				              or (id = 2 and hit = if(s_cs like pat, 1, 0))
				with check option`)

			exec(t, `update rc_v a join rc_v b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0),
				    b.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 1, 0)
				where a.id = 1`)
			require.Equal(t, [][2]int{{1, 1}, {2, 0}}, queryIDHit(t))

			// 2. Permissive view (WHERE id > 0 WITH CHECK OPTION) must also write (1,1),(2,0), not equal values.
			exec(t, "create view rc_v_perm as select id, s_ci as vci, s_cs as vcs, pat, hit from rc_t where id > 0 with check option")
			exec(t, "update rc_t set hit = 9")
			exec(t, `update rc_v_perm a join rc_v_perm b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0),
				    b.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 1, 0)
				where a.id = 1`)
			require.Equal(t, [][2]int{{1, 1}, {2, 0}}, queryIDHit(t))

			// 3. UPDATE IGNORE over strict CHECK OPTION view: role A passes (hit=1), role B fails check (hit=1 != 0) with 1 warning 1369.
			exec(t, "update rc_t set hit = 9")
			exec(t, `update ignore rc_v a join rc_v b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0),
				    b.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 0, 1)
				where a.id = 1`)
			assertWarnings(t, 1, "rc_v", "UPDATE IGNORE repeated-target captured LIKE check failure on role B")
			require.Equal(t, [][2]int{{1, 1}, {2, 9}}, queryIDHit(t))

			// 4. Cross-alias outer references inside assignment subqueries: a reads b.vcs (0), b reads a.vci (1).
			exec(t, "update rc_t set hit = 9")
			exec(t, `update rc_v_perm a join rc_v_perm b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 1, 0),
				    b.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0)
				where a.id = 1`)
			require.Equal(t, [][2]int{{1, 0}, {2, 1}}, queryIDHit(t))

			// 5. NOT LIKE inside assignment subqueries: a.vci not like 'a' -> 0 (ai_ci), b.vcs not like 'a' -> 1 (as_cs).
			exec(t, "update rc_t set hit = 9")
			exec(t, `update rc_v_perm a join rc_v_perm b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where a.vci not like r.pat), 1, 0),
				    b.hit = if(exists(select 1 from rc_p r where b.vcs not like r.pat), 1, 0)
				where a.id = 1`)
			require.Equal(t, [][2]int{{1, 0}, {2, 1}}, queryIDHit(t))

			// 6. Explicit COLLATE overrides flip both roles; conflicting explicit COLLATE raises 1267.
			exec(t, "update rc_t set hit = 9")
			exec(t, `update rc_v_perm a join rc_v_perm b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where (a.vci collate utf8mb4_0900_as_cs) like r.pat), 1, 0),
				    b.hit = if(exists(select 1 from rc_p r where (b.vcs collate utf8mb4_0900_ai_ci) like r.pat), 1, 0)
				where a.id = 1`)
			require.Equal(t, [][2]int{{1, 0}, {2, 1}}, queryIDHit(t))

			requireMySQLErr(t, execErr(`update rc_v_perm a join rc_v_perm b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where (a.vci collate utf8mb4_0900_ai_ci) like (r.pat collate utf8mb4_0900_as_cs)), 1, 0),
				    b.hit = 0
				where a.id = 1`), 1267, "HY000")
			require.Equal(t, [][2]int{{1, 0}, {2, 1}}, queryIDHit(t))

			// 7. Reversed plain-text literal LIKE captured outer pattern column ('A' like 'a' under ai_ci=1, as_cs=0).
			exec(t, "update rc_t set s_ci = 'a', s_cs = 'a', hit = 9")
			exec(t, `update rc_v_perm a join rc_v_perm b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where 'A' like a.vci), 1, 0),
				    b.hit = if(exists(select 1 from rc_p r where 'A' like b.vcs), 1, 0)
				where a.id = 1`)
			require.Equal(t, [][2]int{{1, 1}, {2, 0}}, queryIDHit(t))

			// 8. Chained CASCADED CHECK OPTION view over repeated-target UPDATE with captured LIKE.
			exec(t, "update rc_t set s_ci = 'A', s_cs = 'A', hit = 9")
			exec(t, `create view rc_v_base as select id, s_ci as vci, s_cs as vcs, pat, hit from rc_t
				where hit = 9 or (id = 1 and hit = if(s_ci like pat, 1, 0))
				              or (id = 2 and hit = if(s_cs like pat, 1, 0))`)
			exec(t, "create view rc_v_casc as select id, vci, vcs, pat, hit from rc_v_base where id > 0 with cascaded check option")
			exec(t, `update rc_v_casc a join rc_v_casc b on b.id = a.id + 1
				set a.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0),
				    b.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 1, 0)
				where a.id = 1`)
			require.Equal(t, [][2]int{{1, 1}, {2, 0}}, queryIDHit(t))
		})

		t.Run("r11_additive_base_schema_explicit_vs_star_views", func(t *testing.T) {
			queryBaseRows := func(t *testing.T) [][5]string {
				t.Helper()
				rows, err := db.QueryContext(ctx, "select coalesce(cast(extra_first as varchar), 'NULL'), id, x, coalesce(cast(extra as varchar), 'NULL'), extra_def from r11_t order by id")
				require.NoError(t, err)
				defer rows.Close()
				var out [][5]string
				for rows.Next() {
					var r [5]string
					require.NoError(t, rows.Scan(&r[0], &r[1], &r[2], &r[3], &r[4]))
					out = append(out, r)
				}
				require.NoError(t, rows.Err())
				return out
			}

			// 1. Create base table and explicit-column vs star views BEFORE additive ALTER TABLE.
			exec(t, "create table r11_t (id int primary key, x int)")
			exec(t, "create view r11_v_exp as select id, x from r11_t where x > 0 with check option")
			exec(t, "create view r11_v_star as select * from r11_t where x > 0 with check option")
			exec(t, "create view r11_v_qstar as select r11_t.* from r11_t where x > 0 with check option")
			exec(t, "create view r11_v_cols (cid, cx) as select * from r11_t where x > 0 with check option")
			exec(t, "create view r11_v_mix as select *, x + 1 as x1 from r11_t")
			exec(t, "create view r11_v_chain as select * from r11_v_star where x < 100 with cascaded check option")

			// Additive schema changes: trailing nullable, trailing NOT NULL DEFAULT, and leading FIRST nullable.
			exec(t, "alter table r11_t add column extra int null")
			exec(t, "alter table r11_t add column extra_def int not null default 7")
			exec(t, "alter table r11_t add column extra_first int null first")

			// Both explicit-column and all star views continue supporting INSERT, UPDATE, DELETE, REPLACE, ODKU, and CHECK OPTION.
			exec(t, "insert into r11_v_exp values (1, 10)")
			exec(t, "insert into r11_v_star values (2, 20)")
			exec(t, "insert into r11_v_qstar (id, x) values (3, 30)")
			exec(t, "insert into r11_v_cols values (4, 40)")
			exec(t, "insert into r11_v_chain values (5, 50)")
			require.Equal(t, [][5]string{
				{"NULL", "1", "10", "NULL", "7"},
				{"NULL", "2", "20", "NULL", "7"},
				{"NULL", "3", "30", "NULL", "7"},
				{"NULL", "4", "40", "NULL", "7"},
				{"NULL", "5", "50", "NULL", "7"},
			}, queryBaseRows(t))

			// Read/DDL/Write unification: SELECT * on frozen star views & explicit-column-list star views
			// returns exact 2 creation-time columns (no extra columns leaked, no 1353 error).
			queryTwoColView := func(t *testing.T, q string) ([]string, [][2]int) {
				t.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(t, err, q)
				defer rows.Close()
				cols, err := rows.Columns()
				require.NoError(t, err, q)
				var out [][2]int
				for rows.Next() {
					var a, b int
					require.NoError(t, rows.Scan(&a, &b), q)
					out = append(out, [2]int{a, b})
				}
				require.NoError(t, rows.Err(), q)
				return cols, out
			}
			wantFiveRows := [][2]int{{1, 10}, {2, 20}, {3, 30}, {4, 40}, {5, 50}}
			starCols, starRows := queryTwoColView(t, "select * from r11_v_star order by id")
			require.Equal(t, []string{"id", "x"}, starCols)
			require.Equal(t, wantFiveRows, starRows)
			namedCols, namedRows := queryTwoColView(t, "select * from r11_v_cols order by cid")
			require.Equal(t, []string{"cid", "cx"}, namedCols)
			require.Equal(t, wantFiveRows, namedRows)

			// INSERT INTO star_view SELECT * FROM star_view succeeds (matching 2-col frozen schema).
			exec(t, "insert into r11_v_star select * from r11_v_star where id = 99")

			// Child SELECT * WITH CHECK OPTION view created AFTER ADD COLUMN freezes 2 cols and works for DML.
			exec(t, "create view r11_v_post_child as select * from r11_v_star where x > 0 with check option")
			postCols, postRows := queryTwoColView(t, "select * from r11_v_post_child order by id")
			require.Equal(t, []string{"id", "x"}, postCols)
			require.Equal(t, wantFiveRows, postRows)
			exec(t, "update r11_v_post_child set x = 21 where id = 2")
			require.Equal(t, 21, queryInt(t, "select x from r11_t where id = 2"))
			exec(t, "update r11_v_post_child set x = 20 where id = 2")
			require.Error(t, execErr("create view r11_v_bad_extra as select id, extra from r11_v_star where x > 0 with check option"))

			// WITH CHECK OPTION remains enforced on both explicit and star views.
			requireMySQLErr(t, execErr("insert into r11_v_exp values (10, -1)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r11_v_star values (11, -1)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r11_v_qstar values (12, -1)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r11_v_cols values (13, -1)"), 1369, "HY000")
			requireMySQLErr(t, execErr("insert into r11_v_chain values (14, 150)"), 1369, "HY000")

			// UPDATE, ODKU, REPLACE, and DELETE work consistently across explicit and star views.
			exec(t, "update r11_v_exp set x = 11 where id = 1")
			exec(t, "update r11_v_star set x = 22 where id = 2")
			exec(t, "insert into r11_v_qstar values (3, 30) on duplicate key update x = 33")
			exec(t, "update r11_v_cols set cx = 44 where cid = 4")
			exec(t, "replace into r11_v_chain values (5, 55)")
			exec(t, "update r11_v_mix set x = 23 where id = 2")
			requireMySQLErr(t, execErr("update r11_v_mix set x1 = 99 where id = 2"), 1288, "HY000")
			require.Equal(t, [][5]string{
				{"NULL", "1", "11", "NULL", "7"},
				{"NULL", "2", "23", "NULL", "7"},
				{"NULL", "3", "33", "NULL", "7"},
				{"NULL", "4", "44", "NULL", "7"},
				{"NULL", "5", "55", "NULL", "7"},
			}, queryBaseRows(t))

			// Newly added base columns are NOT exposed through frozen star view DML.
			require.Error(t, execErr("insert into r11_v_star (id, x, extra) values (9, 9, 1)"))
			require.Error(t, execErr("update r11_v_star set extra = 1 where id = 2"))
			require.Error(t, execErr("delete from r11_v_star where extra is null"))

			// Joined self-DELETE on renamed star view (target + read-side view) succeeds without 1353.
			exec(t, "delete a from r11_v_cols a join r11_v_cols b on a.cid = b.cid where a.cid = 4")
			require.Equal(t, 0, queryInt(t, "select count(*) from r11_t where id = 4"))

			exec(t, "delete from r11_v_exp where id = 1")
			exec(t, "delete from r11_v_star where id = 2")
			exec(t, "delete from r11_v_qstar where id = 3")
			exec(t, "delete from r11_v_chain where id = 5")
			require.Equal(t, 0, queryInt(t, "select count(*) from r11_t"))

			// 2. Additive NOT NULL column without default blocks INSERT (1471) while keeping UPDATE/DELETE working.
			exec(t, "create table r11_t_req (id int primary key, x int)")
			exec(t, "create view r11_v_req_exp as select id, x from r11_t_req")
			exec(t, "create view r11_v_req_star as select * from r11_t_req")
			exec(t, "alter table r11_t_req add column req int not null")
			exec(t, "insert into r11_t_req values (1, 10, 100), (2, 20, 200)")

			requireMySQLErr(t, execErr("insert into r11_v_req_exp values (3, 30)"), 1471, "HY000")
			requireMySQLErr(t, execErr("insert into r11_v_req_star values (3, 30)"), 1471, "HY000")
			exec(t, "update r11_v_req_exp set x = 11 where id = 1")
			exec(t, "update r11_v_req_star set x = 22 where id = 2")
			require.Equal(t, 11, queryInt(t, "select x from r11_t_req where id = 1"))
			require.Equal(t, 22, queryInt(t, "select x from r11_t_req where id = 2"))
			exec(t, "delete from r11_v_req_exp where id = 1")
			exec(t, "delete from r11_v_req_star where id = 2")
			require.Equal(t, 0, queryInt(t, "select count(*) from r11_t_req"))

			// 3. Dropping an original frozen column (even after adding a replacement column to match count)
			// must still reject writes AND reads on both explicit and star views.
			exec(t, "create table r11_t_drop (id int primary key, x int)")
			exec(t, "create view r11_v_drop_exp as select id, x from r11_t_drop")
			exec(t, "create view r11_v_drop_star as select * from r11_t_drop")
			exec(t, "create view r11_v_drop_cols (cid, cx) as select * from r11_t_drop")
			exec(t, "alter table r11_t_drop drop column x")
			exec(t, "alter table r11_t_drop add column y int")

			requireMySQLErr(t, execErr("delete from r11_v_drop_exp"), 1356, "HY000")
			requireMySQLErr(t, execErr("delete from r11_v_drop_star"), 1356, "HY000")
			requireMySQLErr(t, execErr("delete from r11_v_drop_cols"), 1356, "HY000")
			require.Error(t, execErr("select * from r11_v_drop_star"))
			require.Error(t, execErr("select * from r11_v_drop_cols"))

			// 4. Reordered underlying view columns: SELECT, INSERT, UPDATE, CHECK OPTION, and DELETE
			// must agree on exact column identity (p -> a, q -> b) even after ALTER VIEW v1 reorders (id, b, a).
			queryTriple := func(t *testing.T, q string) [][3]int {
				t.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(t, err, q)
				defer rows.Close()
				var out [][3]int
				for rows.Next() {
					var a, b, c int
					require.NoError(t, rows.Scan(&a, &b, &c), q)
					out = append(out, [3]int{a, b, c})
				}
				require.NoError(t, rows.Err(), q)
				return out
			}
			exec(t, "create table r11_ord_t (id int primary key, a int, b int)")
			exec(t, "insert into r11_ord_t values (1, -10, 20), (2, 20, -10)")
			exec(t, "create view r11_ord_v1 as select id, a, b from r11_ord_t")
			exec(t, "create view r11_ord_v2 (k, p, q) as select * from r11_ord_v1")
			exec(t, "create view r11_ord_w as select * from r11_ord_v2 where p > 0 with cascaded check option")
			exec(t, "alter view r11_ord_v1 as select id, b, a from r11_ord_t")

			// SELECT and UPDATE both see row 2 (a=20 > 0) as the sole visible row in r11_ord_w.
			require.Equal(t, [][3]int{{2, 20, -10}}, queryTriple(t, "select k, p, q from r11_ord_w order by k"))
			exec(t, "update r11_ord_w set q = 77")
			require.Equal(t, [][3]int{{1, -10, 20}, {2, 20, 77}}, queryTriple(t, "select id, a, b from r11_ord_t order by id"))
			require.Equal(t, [][3]int{{2, 20, 77}}, queryTriple(t, "select k, p, q from r11_ord_w order by k"))

			// INSERT through w remains visible through SELECT on w (same p=a predicate).
			exec(t, "insert into r11_ord_w values (3, 5, -5)")
			require.Equal(t, [][3]int{{2, 20, 77}, {3, 5, -5}}, queryTriple(t, "select k, p, q from r11_ord_w order by k"))

			// Joined DELETE and simple DELETE delete exact same rows visible via SELECT.
			exec(t, "create table r11_ord_ids (id int primary key)")
			exec(t, "insert into r11_ord_ids values (1), (2)")
			exec(t, "delete r11_ord_w from r11_ord_w join r11_ord_ids on r11_ord_ids.id = r11_ord_w.k")
			require.Equal(t, [][3]int{{1, -10, 20}, {3, 5, -5}}, queryTriple(t, "select id, a, b from r11_ord_t order by id"))
			exec(t, "delete from r11_ord_w")
			require.Equal(t, [][3]int{{1, -10, 20}}, queryTriple(t, "select id, a, b from r11_ord_t order by id"))

			// 5. Database CLONE and SNAPSHOT RESTORE preserve frozen star_source_cols:
			//    - Valid additive-column views clone/restore with identical 2-col frozen schema & writes.
			//    - Broken views (DROP x + ADD y) fail clone/restore rather than rebinding c2 -> y.
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
				defer stop()
				_, _ = db.ExecContext(cleanup, "use uv_db1")
				_, _ = db.ExecContext(cleanup, "drop snapshot if exists r11_sp_ok")
				_, _ = db.ExecContext(cleanup, "drop snapshot if exists r11_sp_bad")
				_, _ = db.ExecContext(cleanup, "drop database if exists r11_clone_ok_dst")
				_, _ = db.ExecContext(cleanup, "drop database if exists r11_clone_ok_src")
				_, _ = db.ExecContext(cleanup, "drop database if exists r11_clone_bad_dst")
				_, _ = db.ExecContext(cleanup, "drop database if exists r11_clone_bad_src")
			}()
			exec(t, "drop snapshot if exists r11_sp_ok")
			exec(t, "drop snapshot if exists r11_sp_bad")
			exec(t, "drop database if exists r11_clone_ok_dst")
			exec(t, "drop database if exists r11_clone_ok_src")
			exec(t, "drop database if exists r11_clone_bad_dst")
			exec(t, "drop database if exists r11_clone_bad_src")

			exec(t, "create database r11_clone_ok_src")
			exec(t, "create table r11_clone_ok_src.t (id int primary key, x int)")
			exec(t, "create view r11_clone_ok_src.plain_v as select * from r11_clone_ok_src.t")
			exec(t, "create view r11_clone_ok_src.named_v (cid, cx) as select t.* from r11_clone_ok_src.t where x > 0 with check option")
			exec(t, "alter table r11_clone_ok_src.t add column extra int default 7 first")
			exec(t, "insert into r11_clone_ok_src.named_v values (1, 10)")

			exec(t, "create database r11_clone_ok_dst clone r11_clone_ok_src")
			cCols, cRows := queryTwoColView(t, "select * from r11_clone_ok_dst.plain_v order by id")
			require.Equal(t, []string{"id", "x"}, cCols)
			require.Equal(t, [][2]int{{1, 10}}, cRows)
			cnCols, cnRows := queryTwoColView(t, "select * from r11_clone_ok_dst.named_v order by cid")
			require.Equal(t, []string{"cid", "cx"}, cnCols)
			require.Equal(t, [][2]int{{1, 10}}, cnRows)
			exec(t, "insert into r11_clone_ok_dst.named_v values (2, 20)")
			requireMySQLErr(t, execErr("insert into r11_clone_ok_dst.named_v values (3, -5)"), 1369, "HY000")
			require.Equal(t, [][3]int{{7, 1, 10}, {7, 2, 20}}, queryTriple(t, "select extra, id, x from r11_clone_ok_dst.t order by id"))

			exec(t, "create snapshot r11_sp_ok for database r11_clone_ok_src")
			exec(t, "insert into r11_clone_ok_src.named_v values (9, 90)")
			exec(t, "restore database r11_clone_ok_src{snapshot='r11_sp_ok'}")
			rsCols, rsRows := queryTwoColView(t, "select * from r11_clone_ok_src.named_v order by cid")
			require.Equal(t, []string{"cid", "cx"}, rsCols)
			require.Equal(t, [][2]int{{1, 10}}, rsRows)
			exec(t, "insert into r11_clone_ok_src.named_v values (2, 20)")
			require.Equal(t, [][3]int{{7, 1, 10}, {7, 2, 20}}, queryTriple(t, "select extra, id, x from r11_clone_ok_src.t order by id"))

			// Broken view (DROP x + ADD y): source rejects 1356, and CLONE / RESTORE must fail rather than rebind c2 -> y.
			exec(t, "create database r11_clone_bad_src")
			exec(t, "create table r11_clone_bad_src.t (id int primary key, x int)")
			exec(t, "create view r11_clone_bad_src.v (c1, c2) as select * from r11_clone_bad_src.t")
			exec(t, "alter table r11_clone_bad_src.t drop column x")
			exec(t, "alter table r11_clone_bad_src.t add column y int")
			exec(t, "insert into r11_clone_bad_src.t values (1, 8)")
			requireMySQLErr(t, execErr("update r11_clone_bad_src.v set c2 = 99 where c1 = 1"), 1356, "HY000")
			require.Equal(t, 8, queryInt(t, "select y from r11_clone_bad_src.t where id = 1"))
			require.Error(t, execErr("create database r11_clone_bad_dst clone r11_clone_bad_src"))
			exec(t, "create snapshot r11_sp_bad for database r11_clone_bad_src")
			require.Error(t, execErr("restore database r11_clone_bad_src{snapshot='r11_sp_bad'}"))
			require.Equal(t, 8, queryInt(t, "select y from r11_clone_bad_src.t where id = 1"))
			exec(t, "use uv_db1")
		})

		t.Run("r11c_frozen_star_sp_pub_sample_boundaries", func(t *testing.T) {
			queryPairs := func(t *testing.T, conn *sql.DB, q string) [][2]int {
				t.Helper()
				rows, err := conn.QueryContext(ctx, q)
				require.NoError(t, err, q)
				defer rows.Close()
				var out [][2]int
				for rows.Next() {
					var a, b int
					require.NoError(t, rows.Scan(&a, &b), q)
					out = append(out, [2]int{a, b})
				}
				require.NoError(t, rows.Err(), q)
				return out
			}
			queryTriples := func(t *testing.T, conn *sql.DB, q string) [][3]int {
				t.Helper()
				rows, err := conn.QueryContext(ctx, q)
				require.NoError(t, err, q)
				defer rows.Close()
				var out [][3]int
				for rows.Next() {
					var a, b, c int
					require.NoError(t, rows.Scan(&a, &b, &c), q)
					out = append(out, [3]int{a, b, c})
				}
				require.NoError(t, rows.Err(), q)
				return out
			}
			queryQuads := func(t *testing.T, conn *sql.DB, q string) [][4]int {
				t.Helper()
				rows, err := conn.QueryContext(ctx, q)
				require.NoError(t, err, q)
				defer rows.Close()
				var out [][4]int
				for rows.Next() {
					var a, b, c, d int
					require.NoError(t, rows.Scan(&a, &b, &c, &d), q)
					out = append(out, [4]int{a, b, c, d})
				}
				require.NoError(t, rows.Err(), q)
				return out
			}

			// B1: Stored procedure local variable or IN parameter with the same name as a base column
			// must NOT shadow bare `*` columns rewritten by freezeStoredViewStarSelect.
			exec(t, "create table r11c_sp_t (id int primary key, x int)")
			exec(t, "insert into r11c_sp_t values (1, 10), (2, 20)")
			exec(t, "create view r11c_sp_v (cid, cx) as select * from r11c_sp_t as s")
			exec(t, "create view r11c_sp_v_plain (cid, cx) as select * from r11c_sp_t")
			exec(t, "create view r11c_sp_vq (cid, cx) as select s.* from r11c_sp_t as s")
			exec(t, "create table r11c_sp_copied (cid int, cx int)")

			exec(t, "create procedure r11c_copy_v() 'begin declare x int default 99; declare s int default 88; insert into r11c_sp_copied select r.cid, r.cx from r11c_sp_v as r; end'")
			exec(t, "call r11c_copy_v()")
			require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryPairs(t, db, "select cid, cx from r11c_sp_copied order by cid"))

			exec(t, "delete from r11c_sp_copied")
			exec(t, "create procedure r11c_copy_v_plain() 'begin declare x int default 99; insert into r11c_sp_copied select r.cid, r.cx from r11c_sp_v_plain as r; end'")
			exec(t, "call r11c_copy_v_plain()")
			require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryPairs(t, db, "select cid, cx from r11c_sp_copied order by cid"))

			exec(t, "delete from r11c_sp_copied")
			exec(t, "create procedure r11c_copy_v_param(in x int) 'begin insert into r11c_sp_copied select r.cid, r.cx from r11c_sp_v as r; end'")
			exec(t, "call r11c_copy_v_param(77)")
			require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryPairs(t, db, "select cid, cx from r11c_sp_copied order by cid"))

			exec(t, "delete from r11c_sp_copied")
			exec(t, "create procedure r11c_copy_vq() 'begin declare x int default 99; insert into r11c_sp_copied select r.cid, r.cx from r11c_sp_vq as r; end'")
			exec(t, "call r11c_copy_vq()")
			require.Equal(t, [][2]int{{1, 10}, {2, 20}}, queryPairs(t, db, "select cid, cx from r11c_sp_copied order by cid"))

			// B3: Published star views (both private-dependency DEFINER and all-public) must agree with publisher
			// after underlying view column reorder (following published_definer_view.sql role/grant setup).
			exec(t, "drop account if exists r11c_sub")
			exec(t, "drop account if exists r11c_pub")
			exec(t, "create account r11c_pub admin_name 'admin' identified by '111'")
			exec(t, "create account r11c_sub admin_name 'admin' identified by '111'")

			pubDB, err := sql.Open("mysql", fmt.Sprintf("r11c_pub#admin#accountadmin:111@tcp(127.0.0.1:%d)/", port))
			require.NoError(t, err)
			defer pubDB.Close()
			pubDB.SetMaxOpenConns(1)

			subDB, err := sql.Open("mysql", fmt.Sprintf("r11c_sub#admin#accountadmin:111@tcp(127.0.0.1:%d)/", port))
			require.NoError(t, err)
			defer subDB.Close()
			subDB.SetMaxOpenConns(1)

			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
				defer stop()
				_, _ = subDB.ExecContext(cleanup, "drop database if exists pv_alias_priv")
				_, _ = subDB.ExecContext(cleanup, "drop database if exists pv_alias_all")
				_, _ = pubDB.ExecContext(cleanup, "drop publication if exists pv_pub_priv")
				_, _ = pubDB.ExecContext(cleanup, "drop publication if exists pv_pub_all")
				_, _ = db.ExecContext(cleanup, "drop account if exists r11c_sub")
				_, _ = db.ExecContext(cleanup, "drop account if exists r11c_pub")
				_, _ = db.ExecContext(cleanup, "use uv_db1")
			}()

			execOn := func(tb testing.TB, conn *sql.DB, q string) {
				tb.Helper()
				_, e := conn.ExecContext(ctx, q)
				require.NoError(tb, e, q)
			}
			execOn(t, pubDB, "create database pv_source")
			execOn(t, pubDB, "create table pv_source.t (id int primary key, a int, b int)")
			execOn(t, pubDB, "insert into pv_source.t values (1, -10, 20), (2, 20, -10)")
			execOn(t, pubDB, "create role pv_owner")
			execOn(t, pubDB, "create user pv_creator identified by '111' default role pv_owner")
			execOn(t, pubDB, "grant connect on account * to pv_owner")
			execOn(t, pubDB, "grant create view on database pv_source to pv_owner")
			execOn(t, pubDB, "grant alter view on database pv_source to pv_owner")
			execOn(t, pubDB, "grant select on table pv_source.t to pv_owner")

			creatorDB, err := sql.Open("mysql", fmt.Sprintf("r11c_pub#pv_creator#pv_owner:111@tcp(127.0.0.1:%d)/", port))
			require.NoError(t, err)
			defer creatorDB.Close()
			creatorDB.SetMaxOpenConns(1)

			execOn(t, creatorDB, "use pv_source")
			execOn(t, creatorDB, "set view_security_type = 'DEFINER'")
			execOn(t, creatorDB, "create view v1 as select id, a, b from t")
			execOn(t, pubDB, "grant select on view pv_source.v1 to pv_owner")
			execOn(t, creatorDB, "create view v2 (k, p, q) as select * from v1")
			execOn(t, creatorDB, "alter view v1 as select id, b, a from t")
			// ALTER VIEW recreates v1 with a new object ID; re-grant SELECT on the altered view.
			execOn(t, pubDB, "grant select on view pv_source.v1 to pv_owner")

			execOn(t, pubDB, "create publication pv_pub_priv database pv_source table pv_source.v2 account r11c_sub")
			execOn(t, pubDB, "create publication pv_pub_all database pv_source account r11c_sub")

			pubRows := queryTriples(t, pubDB, "select k, p, q from pv_source.v2 where p > 0 order by k")
			require.Equal(t, [][3]int{{2, 20, -10}}, pubRows)

			execOn(t, subDB, "create database pv_alias_priv from r11c_pub publication pv_pub_priv")
			execOn(t, subDB, "create database pv_alias_all from r11c_pub publication pv_pub_all")
			execOn(t, subDB, "create role pv_reader")
			execOn(t, subDB, "create user pv_client identified by '111' default role pv_reader")
			execOn(t, subDB, "grant connect on account * to pv_reader")
			execOn(t, subDB, "grant select on view pv_alias_priv.* to pv_reader")
			execOn(t, subDB, "grant select on view pv_alias_all.* to pv_reader")

			readerDB, err := sql.Open("mysql", fmt.Sprintf("r11c_sub#pv_client#pv_reader:111@tcp(127.0.0.1:%d)/", port))
			require.NoError(t, err)
			defer readerDB.Close()
			readerDB.SetMaxOpenConns(1)

			subPrivRows := queryTriples(t, readerDB, "select k, p, q from pv_alias_priv.v2 where p > 0 order by k")
			subAllRows := queryTriples(t, subDB, "select k, p, q from pv_alias_all.v2 where p > 0 order by k")
			require.Equal(t, pubRows, subPrivRows, "private-dep published view must agree with publisher")
			require.Equal(t, pubRows, subAllRows, "all-public published view must agree with publisher")

			// B4: Multi-column SAMPLE mixed with * works for reads (both * before and after SAMPLE)
			// and rejects DML and WITH CHECK OPTION.
			exec(t, "use uv_db1")
			exec(t, "create table r11c_st (id int, x int)")
			exec(t, "insert into r11c_st values (1, 10)")
			exec(t, "create view r11c_sv (c1, c2, c3, c4) as select *, sample(id, x, 1 rows) from r11c_st")
			exec(t, "create view r11c_sv_pre (c1, c2, c3, c4) as select sample(id, x, 1 rows), * from r11c_st")
			require.Equal(t, [][4]int{{1, 10, 1, 10}}, queryQuads(t, db, "select * from r11c_sv"))
			require.Equal(t, [][4]int{{1, 10, 1, 10}}, queryQuads(t, db, "select * from r11c_sv_pre"))
			requireMySQLErr(t, execErr("update r11c_sv set c2 = 20"), 1288, "HY000")
			requireMySQLErr(t, execErr("insert into r11c_sv values (2, 20, 2, 20)"), 1471, "HY000")
			requireMySQLErr(t, execErr("create view r11c_sv_chk as select *, sample(id, x, 1 rows) from r11c_st with check option"), 1368, "HY000")
		})

		t.Run("r11d_sp_dml_scope_and_unicode_star_boundaries", func(t *testing.T) {
			exec(t, "use uv_db1")
			queryPairs := func(tb testing.TB, q string) [][2]int {
				tb.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(tb, err, q)
				defer rows.Close()
				var out [][2]int
				for rows.Next() {
					var a, b int
					require.NoError(tb, rows.Scan(&a, &b), q)
					out = append(out, [2]int{a, b})
				}
				require.NoError(tb, rows.Err(), q)
				return out
			}

			// C1 Direction 1: Caller SP parameter / DECLARE local precedence in view DML,
			// matching ordinary base-table behavior across DELETE, UPDATE, multi-table, INSERT, REPLACE, and ODKU.
			exec(t, "create table r11d_t_base (id int primary key, x int default 42)")
			exec(t, "insert into r11d_t_base values (1, 10), (2, 20)")
			exec(t, "create procedure r11d_del_base(in id int) 'begin delete from r11d_t_base where r11d_t_base.id = id; end'")
			exec(t, "call r11d_del_base(1)")
			baseAfterDel := queryPairs(t, "select id, x from r11d_t_base order by id")
			require.Equal(t, [][2]int{{2, 20}}, baseAfterDel)

			exec(t, "create table r11d_t (id int primary key, x int default 42)")
			exec(t, "insert into r11d_t values (1, 10), (2, 20)")
			exec(t, "create view r11d_v (cid, cx) as select * from r11d_t")

			// Exact C1 repro: DELETE FROM v WHERE v.cid = cid must delete ONLY id=1 (matching base-table control).
			exec(t, "create procedure r11d_del_one(in cid int) 'begin delete from r11d_v where r11d_v.cid = cid; end'")
			exec(t, "call r11d_del_one(1)")
			require.Equal(t, baseAfterDel, queryPairs(t, "select id, x from r11d_t order by id"))

			// Non-column SP parameter name (p_id) must not fail with unknown column.
			exec(t, "insert into r11d_t values (1, 10)")
			exec(t, "create procedure r11d_del_param(in p_id int) 'begin delete from r11d_v where r11d_v.cid = p_id; end'")
			exec(t, "call r11d_del_param(2)")
			require.Equal(t, [][2]int{{1, 10}}, queryPairs(t, "select id, x from r11d_t order by id"))

			// Nested block DECLARE shadowing parameter cid must use innermost local (2).
			exec(t, "insert into r11d_t values (2, 20)")
			exec(t, "create procedure r11d_del_shadow(in cid int) 'begin begin declare cid int default 2; delete from r11d_v where r11d_v.cid = cid; end; end'")
			exec(t, "call r11d_del_shadow(1)")
			require.Equal(t, [][2]int{{1, 10}}, queryPairs(t, "select id, x from r11d_t order by id"))

			// UPDATE SET LHS retains column semantics while RHS & WHERE bind SP locals.
			exec(t, "insert into r11d_t values (2, 20)")
			exec(t, "create procedure r11d_upd_zero(in cid int) 'begin update r11d_v set cx = 0 where r11d_v.cid = cid; end'")
			exec(t, "call r11d_upd_zero(1)")
			require.Equal(t, [][2]int{{1, 0}, {2, 20}}, queryPairs(t, "select id, x from r11d_t order by id"))

			exec(t, "create procedure r11d_upd_add(in cid int, in cx int) 'begin update r11d_v set cx = r11d_v.cx + cx where r11d_v.cid = cid; end'")
			exec(t, "call r11d_upd_add(1, 15)")
			require.Equal(t, [][2]int{{1, 15}, {2, 20}}, queryPairs(t, "select id, x from r11d_t order by id"))

			exec(t, "create procedure r11d_upd_set(in cid int, in cx int) 'begin update r11d_v set cx = cx where r11d_v.cid = cid; end'")
			exec(t, "call r11d_upd_set(1, 77)")
			require.Equal(t, [][2]int{{1, 77}, {2, 20}}, queryPairs(t, "select id, x from r11d_t order by id"))

			// Multi-table UPDATE through two views sharing cid/cx inside SP with IN cid, IN cx.
			exec(t, "create table r11d_t2 (id int primary key, x int)")
			exec(t, "insert into r11d_t2 values (1, 100), (2, 200)")
			exec(t, "create view r11d_v2 (cid, cx) as select * from r11d_t2")
			exec(t, "create procedure r11d_multi_upd(in cid int, in cx int) 'begin update r11d_v a join r11d_v2 b on a.cid = b.cid set a.cx = cx where b.cid = cid; end'")
			exec(t, "call r11d_multi_upd(2, 88)")
			require.Equal(t, [][2]int{{1, 77}, {2, 88}}, queryPairs(t, "select id, x from r11d_t order by id"))

			// INSERT VALUES, REPLACE VALUES, DEFAULT(cx), and ODKU combining qualified view column, VALUES(cx), and SP locals.
			exec(t, "create procedure r11d_ins_vals(in cid int, in cx int) 'begin insert into r11d_v (cid, cx) values (cid, cx); end'")
			exec(t, "call r11d_ins_vals(3, 30)")
			exec(t, "create procedure r11d_rep_vals(in cid int, in cx int) 'begin replace into r11d_v (cid, cx) values (cid, cx); end'")
			exec(t, "call r11d_rep_vals(3, 35)")
			exec(t, "create procedure r11d_ins_def(in p_id int, in cx int) 'begin insert into r11d_v (cid, cx) values (p_id, default(cx)); end'")
			exec(t, "call r11d_ins_def(4, 999)")
			require.Equal(t, [][2]int{{1, 77}, {2, 88}, {3, 35}, {4, 42}}, queryPairs(t, "select id, x from r11d_t order by id"))

			exec(t, "create procedure r11d_odku(in cid int, in cx int, in x int) 'begin insert into r11d_v (cid, cx) values (cid, 100) on duplicate key update cx = r11d_v.cx + values(cx) + cx + x; end'")
			// Existing row (1, 77): 77 (r11d_v.cx) + 100 (values(cx)) + 3 (SP cx) + 5 (SP x) = 185.
			exec(t, "call r11d_odku(1, 3, 5)")
			require.Equal(t, [][2]int{{1, 185}, {2, 88}, {3, 35}, {4, 42}}, queryPairs(t, "select id, x from r11d_t order by id"))

			// C1 Direction 2: Stored view SELECT, WHERE, and WITH CHECK OPTION (scalar and subquery)
			// must NEVER bind caller SP locals.
			exec(t, "create table r11d_wt (id int primary key, x int)")
			exec(t, "insert into r11d_wt values (1, -10), (2, 20)")
			exec(t, "create view r11d_w as select * from r11d_wt where x > 0 with check option")
			exec(t, "create table r11d_out (id int, x int)")
			exec(t, "create procedure r11d_view_iso() 'begin declare x int default -1; insert into r11d_out select r11d_w.id, r11d_w.x from r11d_w; insert into r11d_w values (3, 30); delete from r11d_w; end'")
			exec(t, "call r11d_view_iso()")
			require.Equal(t, [][2]int{{2, 20}}, queryPairs(t, "select id, x from r11d_out order by id"))
			require.Equal(t, [][2]int{{1, -10}}, queryPairs(t, "select id, x from r11d_wt order by id"))

			// CHECK OPTION must still reject (4, -5) even when caller SP has DECLARE x INT DEFAULT 999.
			exec(t, "create procedure r11d_view_chk_fail() 'begin declare x int default 999; insert into r11d_w values (4, -5); end'")
			requireMySQLErr(t, execErr("call r11d_view_chk_fail()"), 1369, "HY000")
			require.Equal(t, [][2]int{{1, -10}}, queryPairs(t, "select id, x from r11d_wt order by id"))

			// Subquery view WHERE / CHECK OPTION isolation when caller SP declares allow_col.
			exec(t, "create table r11d_allow (aid int primary key, allow_col int)")
			exec(t, "insert into r11d_allow values (1, 1)")
			exec(t, "create view r11d_w_sub as select * from r11d_wt where exists (select 1 from r11d_allow where allow_col > 0) with check option")
			exec(t, "delete from r11d_out")
			exec(t, "create procedure r11d_sub_iso() 'begin declare allow_col int default -1; insert into r11d_out select id, x from r11d_w_sub; insert into r11d_w_sub values (5, 50); end'")
			exec(t, "call r11d_sub_iso()")
			require.Equal(t, [][2]int{{1, -10}}, queryPairs(t, "select id, x from r11d_out order by id"))
			require.Equal(t, [][2]int{{1, -10}, {5, 50}}, queryPairs(t, "select id, x from r11d_wt order by id"))

			// C2: Legal Unicode dotted-I column alias in chained star view works for SELECT, UPDATE, and INSERT.
			exec(t, "create table r11d_u (id int primary key, x int)")
			exec(t, "insert into r11d_u values (1, 17)")
			exec(t, "create view r11d_u1 as select id, x as `İ` from r11d_u")
			exec(t, "create view r11d_u2 as select * from r11d_u1")
			require.Equal(t, [][2]int{{1, 17}}, queryPairs(t, "select * from r11d_u2"))
			exec(t, "update r11d_u2 set i = 18 where id = 1")
			require.Equal(t, [][2]int{{1, 18}}, queryPairs(t, "select id, x from r11d_u order by id"))
			exec(t, "update r11d_u2 set `İ` = 19 where id = 1")
			require.Equal(t, [][2]int{{1, 19}}, queryPairs(t, "select * from r11d_u2"))
			exec(t, "insert into r11d_u2 values (2, 22)")
			require.Equal(t, [][2]int{{1, 19}, {2, 22}}, queryPairs(t, "select id, x from r11d_u order by id"))
		})

		t.Run("r11e_order_values_and_odku_row_alias_boundaries", func(t *testing.T) {
			exec(t, "use uv_db1")
			queryPairs := func(tb testing.TB, q string) [][2]int {
				tb.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(tb, err, q)
				defer rows.Close()
				var out [][2]int
				for rows.Next() {
					var a, b int
					require.NoError(tb, rows.Scan(&a, &b), q)
					out = append(out, [2]int{a, b})
				}
				require.NoError(tb, rows.Err(), q)
				return out
			}
			resetFixture := func(tb testing.TB) {
				tb.Helper()
				exec(tb, "delete from r11e_t")
				exec(tb, "insert into r11e_t values (1, 20), (2, 10)")
			}

			exec(t, "create table r11e_t (id int primary key, x int default 42)")
			exec(t, "create view r11e_v (cid, cx) as select * from r11e_t")

			// D1: ORDER BY x, v.cid LIMIT 1 inside SP with IN x / DECLARE x must sort by constant SP local x (deleting/updating id=1),
			// NOT by hidden physical column t.x (which would pick id=2 because 10 < 20).
			resetFixture(t)
			exec(t, "create procedure r11e_del_one(in x int) 'begin delete from r11e_v order by x, r11e_v.cid limit 1; end'")
			exec(t, "call r11e_del_one(99)")
			require.Equal(t, [][2]int{{2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			resetFixture(t)
			exec(t, "create procedure r11e_del_decl() 'begin declare x int default 99; delete from r11e_v order by x, r11e_v.cid limit 1; end'")
			exec(t, "call r11e_del_decl()")
			require.Equal(t, [][2]int{{2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			resetFixture(t)
			exec(t, "create procedure r11e_del_paren(in x int) 'begin delete from r11e_v order by (x), r11e_v.cid limit 1; end'")
			exec(t, "call r11e_del_paren(99)")
			require.Equal(t, [][2]int{{2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			resetFixture(t)
			exec(t, "create procedure r11e_del_ctrl(in p int) 'begin delete from r11e_v order by p, r11e_v.cid limit 1; end'")
			exec(t, "call r11e_del_ctrl(99)")
			require.Equal(t, [][2]int{{2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			resetFixture(t)
			exec(t, "create procedure r11e_upd_one(in x int) 'begin update r11e_v set cx = 0 order by x, r11e_v.cid limit 1; end'")
			exec(t, "call r11e_upd_one(99)")
			require.Equal(t, [][2]int{{1, 0}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			resetFixture(t)
			exec(t, "create procedure r11e_upd_decl() 'begin declare x int default 99; update r11e_v set cx = 0 order by x, r11e_v.cid limit 1; end'")
			exec(t, "call r11e_upd_decl()")
			require.Equal(t, [][2]int{{1, 0}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// D2: Qualified or bare view column refs in INSERT / REPLACE VALUES must fail cleanly
			// and leave base table untouched, NEVER degenerating to bare x captured by SP local x=777.
			resetFixture(t)
			for _, badSQL := range []string{
				"insert into r11e_v (cid, cx) values (3, r11e_v.cx)",
				"insert into r11e_v (cid, cx) values (3, cx)",
				"replace into r11e_v (cid, cx) values (1, r11e_v.cx)",
				"replace into r11e_v (cid, cx) values (1, cx)",
				"replace into r11e_v set cid = 1, cx = r11e_v.cx",
			} {
				require.Error(t, execErr(badSQL), badSQL)
				require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"), badSQL)
			}

			exec(t, "create procedure r11e_put_qual(in x int) 'begin insert into r11e_v (cid, cx) values (3, r11e_v.cx); end'")
			require.Error(t, execErr("call r11e_put_qual(777)"))
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_put_bare_cx(in x int) 'begin insert into r11e_v (cid, cx) values (3, cx); end'")
			require.Error(t, execErr("call r11e_put_bare_cx(777)"))
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_rep_qual(in x int) 'begin replace into r11e_v (cid, cx) values (1, r11e_v.cx); end'")
			require.Error(t, execErr("call r11e_rep_qual(777)"))
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_rep_bare_cx(in x int) 'begin replace into r11e_v (cid, cx) values (1, cx); end'")
			require.Error(t, execErr("call r11e_rep_bare_cx(777)"))
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_put_decl() 'begin declare x int default 777; insert into r11e_v (cid, cx) values (3, r11e_v.cx); end'")
			require.Error(t, execErr("call r11e_put_decl()"))
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_rep_decl() 'begin declare x int default 777; replace into r11e_v (cid, cx) values (1, r11e_v.cx); end'")
			require.Error(t, execErr("call r11e_rep_decl()"))
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_rep_set_qual(in x int) 'begin replace into r11e_v set cid = 1, cx = r11e_v.cx; end'")
			require.Error(t, execErr("call r11e_rep_set_qual(777)"))
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// Valid SP local x, DEFAULT(cx) inside SP, and direct REPLACE ... SET bare cx (= DEFAULT(x)) still work cleanly.
			exec(t, "create procedure r11e_put_sp_x(in x int) 'begin insert into r11e_v (cid, cx) values (3, x); end'")
			exec(t, "call r11e_put_sp_x(777)")
			exec(t, "create procedure r11e_put_def(in x int) 'begin insert into r11e_v (cid, cx) values (4, default(cx)); end'")
			exec(t, "call r11e_put_def(777)")
			exec(t, "create procedure r11e_rep_def(in x int) 'begin replace into r11e_v (cid, cx) values (1, default(cx) + 1); end'")
			exec(t, "call r11e_rep_def(777)")
			require.Equal(t, [][2]int{{1, 43}, {2, 10}, {3, 777}, {4, 42}}, queryPairs(t, "select id, x from r11e_t order by id"))
			exec(t, "replace into r11e_v set cid = 1, cx = cx + 2")
			require.Equal(t, [][2]int{{1, 44}, {2, 10}, {3, 777}, {4, 42}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// D3: ODKU logical view namespace & row-alias ambiguity (matching direct base-table rules).
			resetFixture(t)
			// Direct base-table control: bare x is ambiguous with implicit row alias n.
			require.ErrorContains(t, execErr("insert into r11e_t (id, x) values (1, 100) as n on duplicate key update x = x + n.x"), "ambiguous column reference")
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// D3a: View bare cx with implicit row alias n MUST fail as ambiguous and leave (1, 20) untouched.
			require.ErrorContains(t, execErr("insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = cx + n.cx"), "ambiguous column reference")
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))
			require.ErrorContains(t, execErr("insert into r11e_v values (1, 100) as n on duplicate key update cx = cx + n.cx"), "ambiguous column reference")
			require.Equal(t, [][2]int{{1, 20}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// Qualified old + new succeeds: 20 + 100 = 120.
			exec(t, "insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = r11e_v.cx + n.cx")
			require.Equal(t, [][2]int{{1, 120}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// D3b: Row alias colliding with logical view target name MUST reject and leave table untouched.
			require.ErrorContains(t, execErr("insert into r11e_v (cid, cx) values (1, 999) as r11e_v on duplicate key update cx = r11e_v.cx"), "not unique table/alias")
			require.Equal(t, [][2]int{{1, 120}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// Row alias matching hidden base table name (r11e_t != r11e_v) succeeds: 120 + 5 = 125.
			exec(t, "insert into r11e_v (cid, cx) values (1, 5) as r11e_t on duplicate key update cx = r11e_v.cx + r11e_t.cx")
			require.Equal(t, [][2]int{{1, 125}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// D3c: Explicit row column aliases n(k, z) — bare z binds incoming (100), bare cx binds old (100+50=150),
			// and alias named after hidden base column x binds incoming (33) without colliding with hidden t.x.
			resetFixture(t)
			exec(t, "insert into r11e_v (cid, cx) values (1, 100) as n(k, z) on duplicate key update cx = z")
			require.Equal(t, [][2]int{{1, 100}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))
			exec(t, "insert into r11e_v (cid, cx) values (1, 50) as n(k, z) on duplicate key update cx = cx + z")
			require.Equal(t, [][2]int{{1, 150}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))
			exec(t, "insert into r11e_v (cid, cx) values (1, 33) as n(k, x) on duplicate key update cx = x")
			require.Equal(t, [][2]int{{1, 33}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// Partial target column list: omitted cx is unambiguous old-row ref; n.cx rejected; cid ambiguous.
			exec(t, "insert into r11e_v (cid) values (1) as n on duplicate key update cx = cx + 1")
			require.Equal(t, [][2]int{{1, 34}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))
			require.ErrorContains(t, execErr("insert into r11e_v (cid) values (1) as n on duplicate key update cx = n.cx + 1"), "unknown row alias column")
			require.ErrorContains(t, execErr("insert into r11e_v (cid) values (1) as n on duplicate key update cx = cid"), "ambiguous column reference")
			require.Equal(t, [][2]int{{1, 34}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// VALUES(cx) and DEFAULT(cx) remain unambiguous column refs even with row alias n.
			exec(t, "insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = values(cx) + default(cx)")
			require.Equal(t, [][2]int{{1, 142}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// ODKU with row aliases inside SP: physical base col SP local x=777 does NOT capture cx or z,
			// while bare SP local x binds 777, bare SP local z wins over incoming z, and n.z binds incoming.
			exec(t, "create procedure r11e_odku_sp_x(in x int) 'begin insert into r11e_v (cid, cx) values (1, 10) as n(k, z) on duplicate key update cx = cx + z; end'")
			exec(t, "call r11e_odku_sp_x(777)")
			require.Equal(t, [][2]int{{1, 152}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_odku_sp_x_used(in x int) 'begin insert into r11e_v (cid, cx) values (1, 10) as n(k, z) on duplicate key update cx = cx + z + x; end'")
			exec(t, "call r11e_odku_sp_x_used(777)")
			require.Equal(t, [][2]int{{1, 939}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_odku_sp_z(in z int) 'begin insert into r11e_v (cid, cx) values (1, 88) as n(k, z) on duplicate key update cx = z; end'")
			exec(t, "call r11e_odku_sp_z(555)")
			require.Equal(t, [][2]int{{1, 555}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			exec(t, "create procedure r11e_odku_sp_nz(in z int) 'begin insert into r11e_v (cid, cx) values (1, 88) as n(k, z) on duplicate key update cx = n.z; end'")
			exec(t, "call r11e_odku_sp_nz(555)")
			require.Equal(t, [][2]int{{1, 88}, {2, 10}}, queryPairs(t, "select id, x from r11e_t order by id"))

			// M3 post-merge #36258/#36255 parity: utf8mb4_unicode_ci ('ß' = 'ss', 's' != 'ß') must agree
			// across SELECT, DELETE, scalar & subquery WITH CHECK OPTION, BETWEEN, and repeated-update subqueries.
			exec(t, "create table r11e_uci_t (id int primary key, s varchar(20) collate utf8mb4_unicode_ci, hit int default 0)")
			exec(t, "insert into r11e_uci_t values (1, 'ß', 0), (2, 'ss', 0), (3, 's', 0)")
			exec(t, "create view r11e_uci_v as select id, s from r11e_uci_t where s = 'ss' with check option")
			exec(t, "create table r11e_uci_p (pid int primary key)")
			exec(t, "insert into r11e_uci_p values (1)")
			exec(t, "create view r11e_uci_v_sub as select id, s from r11e_uci_t where exists (select 1 from r11e_uci_p where r11e_uci_t.s = 'ss' and pid = 1) with check option")
			exec(t, "create view r11e_uci_v_bet as select id, s from r11e_uci_t where s between 'sr' and 'st' with check option")
			exec(t, "create view r11e_uci_v_all as select id, s, hit from r11e_uci_t where id > 0 with check option")

			// Scalar CHECK OPTION: 'ß' matches 'ss' under utf8mb4_unicode_ci (succeeds), while 's' does not (1369).
			exec(t, "insert into r11e_uci_v values (4, 'ß')")
			requireMySQLErr(t, execErr("insert into r11e_uci_v values (5, 's')"), 1369, "HY000")

			// BETWEEN CHECK OPTION: 'ß' ('ss') is between 'sr' and 'st' under unicode_ci (succeeds), 's' is not (1369).
			exec(t, "insert into r11e_uci_v_bet values (8, 'ß')")
			requireMySQLErr(t, execErr("insert into r11e_uci_v_bet values (9, 's')"), 1369, "HY000")

			// Subquery CHECK OPTION: 'ß' matches 'ss' under unicode_ci (succeeds), 's' fails 1369.
			exec(t, "insert into r11e_uci_v_sub values (6, 'ß')")
			requireMySQLErr(t, execErr("insert into r11e_uci_v_sub values (7, 's')"), 1369, "HY000")

			// Dual-alias repeated UPDATE with assignment subquery reading unicode_ci column:
			// id=1 ('ß'), 2 ('ss'), 4 ('ß'), 6 ('ß'), 8 ('ß') match 'ss' -> hit=1; id=3 ('s') -> hit=0.
			exec(t, "update r11e_uci_v_all a join r11e_uci_v_all b on a.id = b.id set a.hit = if(exists(select 1 from r11e_uci_p where a.s = 'ss' and pid = 1), 1, 0), b.hit = if(exists(select 1 from r11e_uci_p where b.s = 'ss' and pid = 1), 1, 0)")
			require.Equal(t, [][2]int{{1, 1}, {2, 1}, {3, 0}, {4, 1}, {6, 1}, {8, 1}}, queryPairs(t, "select id, hit from r11e_uci_t order by id"))

			// DELETE through view r11e_uci_v (WHERE s = 'ss') must delete all unicode_ci matches (1, 2, 4, 6, 8), leaving only (3, 's').
			exec(t, "delete from r11e_uci_v")
			require.Equal(t, [][2]int{{3, 0}}, queryPairs(t, "select id, hit from r11e_uci_t order by id"))
		})

		t.Run("r11f_e1_odku_unicode_ci_collate", func(t *testing.T) {
			exec(t, "use uv_db1")
			type uRow struct {
				id  int
				s   string
				hit int
			}
			queryURows := func(tb testing.TB, q string) []uRow {
				tb.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(tb, err, q)
				defer rows.Close()
				var out []uRow
				for rows.Next() {
					var r uRow
					require.NoError(tb, rows.Scan(&r.id, &r.s, &r.hit), q)
					out = append(out, r)
				}
				require.NoError(tb, rows.Err(), q)
				return out
			}

			// E1: ODKU RHS expressions must preserve logical utf8mb4_unicode_ci and explicit COLLATE provenance
			// across incoming row aliases (z, n.z), VALUES(txt), old column (vu.txt), base-name row alias,
			// nested LOCAL/CASCADED CHECK OPTION views, =, IN, BETWEEN, and explicit 1267 conflict checks.
			exec(t, "create table r11f_u (id int primary key, s varchar(20) collate utf8mb4_unicode_ci, hit int)")
			exec(t, "create view r11f_vu (k, txt, h) as select id, s, hit from r11f_u where s = 'ss' with check option")
			exec(t, "create view r11f_vu_base (k, txt, h) as select id, s, hit from r11f_u where s = 'ss'")
			exec(t, "create view r11f_vu_loc as select * from r11f_vu_base where h >= 0 with local check option")
			exec(t, "create view r11f_vu_casc as select * from r11f_vu_base where h >= 0 with cascaded check option")

			resetU := func(tb testing.TB, s string, hit int) {
				tb.Helper()
				exec(tb, "delete from r11f_u")
				exec(tb, fmt.Sprintf("insert into r11f_u values (1, '%s', %d)", s, hit))
			}

			// Exact E1 repro: bare incoming alias z = 'ss' with incoming 'ß' -> (1, 'ss', 1).
			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z = 'ss', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			// Qualified incoming alias n.z = 'ss'.
			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(n.z = 'ss', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			// VALUES(txt) = 'ss'.
			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) on duplicate key update h = if(values(txt) = 'ss', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			// Old-row column r11f_vu.txt = 'ss' when old row stores 'ß'.
			resetU(t, "ß", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ss', 7) on duplicate key update h = if(r11f_vu.txt = 'ss', 1, 0)")
			require.Equal(t, []uRow{{1, "ß", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			// Row alias colliding with hidden base table name (AS r11f_u(a, z, b)).
			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as r11f_u(a, z, b) on duplicate key update h = if(z = 'ss', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			// IN and BETWEEN / NOT BETWEEN operators on incoming alias z.
			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z in ('ss', 'zz'), 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z between 'sr' and 'st', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z not between 'sr' and 'st', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 0}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z > 'sr' and z < 'st', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			// Explicit matching COLLATE succeeds; explicit general_ci override beats column unicode_ci ('ß' != 'ss' -> 0).
			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_unicode_ci, 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z collate utf8mb4_general_ci = 'ss', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 0}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			// Explicit mismatched COLLATE must fail with MySQL 1267 (HY000) and leave (1, 'ss', 9) untouched.
			resetU(t, "ss", 9)
			for _, badSQL := range []string{
				"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_general_ci, 1, 0)",
				"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) on duplicate key update h = if(r11f_vu.txt collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_general_ci, 1, 0)",
				"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) on duplicate key update h = if(values(txt) collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_general_ci, 1, 0)",
			} {
				requireMySQLErr(t, execErr(badSQL), 1267, "HY000")
				require.Equal(t, []uRow{{1, "ss", 9}}, queryURows(t, "select id, s, hit from r11f_u order by id"), badSQL)
			}

			// Nested LOCAL and CASCADED CHECK OPTION views: unicode_ci ODKU works and invalid 's' fails 1369 on CASCADED.
			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu_loc (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z = 'ss', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))

			resetU(t, "ss", 9)
			exec(t, "insert into r11f_vu_casc (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z = 'ss', 1, 0)")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))
			requireMySQLErr(t, execErr("insert into r11f_vu_casc (k, txt, h) values (1, 's', 7) as n(a, z, b) on duplicate key update h = 2"), 1369, "HY000")
			require.Equal(t, []uRow{{1, "ss", 1}}, queryURows(t, "select id, s, hit from r11f_u order by id"))
		})

		t.Run("r11f_e2_multirow_all_default_values", func(t *testing.T) {
			exec(t, "use uv_db1")
			queryPairs := func(tb testing.TB, q string) [][2]int {
				tb.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(tb, err, q)
				defer rows.Close()
				var out [][2]int
				for rows.Next() {
					var a, b int
					require.NoError(tb, rows.Scan(&a, &b), q)
					out = append(out, [2]int{a, b})
				}
				require.NoError(tb, rows.Err(), q)
				return out
			}
			queryTriples := func(tb testing.TB, q string) [][3]int {
				tb.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(tb, err, q)
				defer rows.Close()
				var out [][3]int
				for rows.Next() {
					var a, b, c int
					require.NoError(tb, rows.Scan(&a, &b, &c), q)
					out = append(out, [3]int{a, b, c})
				}
				require.NoError(tb, rows.Err(), q)
				return out
			}

			// E2: Multi-row all-empty VALUES (), () across INSERT, REPLACE, ODKU RowAlias,
			// omitted hidden base columns, generated columns, explicit defaults, and negative controls.
			exec(t, "create table r11f_d (id int auto_increment primary key, x int default 42)")
			exec(t, "create view r11f_vd (cid, cx) as select * from r11f_d")

			// Base table control.
			exec(t, "insert into r11f_d values (), () as n(k, z) on duplicate key update x = z")
			baseRows := queryPairs(t, "select id, x from r11f_d order by id")
			require.Len(t, baseRows, 2)
			require.Greater(t, baseRows[1][0], baseRows[0][0])
			require.Equal(t, 42, baseRows[0][1])
			require.Equal(t, 42, baseRows[1][1])

			// Single-row VALUES () AS n(k, z) control on view.
			exec(t, "delete from r11f_d")
			exec(t, "insert into r11f_vd values () as n(k, z) on duplicate key update cx = z")
			singleOdkuRows := queryPairs(t, "select id, x from r11f_d order by id")
			require.Len(t, singleOdkuRows, 1)
			require.Equal(t, 42, singleOdkuRows[0][1])

			// Exact E2 repro: multi-row VALUES (), () AS n(k, z) ON DUPLICATE KEY UPDATE cx = z on view.
			exec(t, "delete from r11f_d")
			exec(t, "insert into r11f_vd values (), () as n(k, z) on duplicate key update cx = z")
			viewOdkuRows := queryPairs(t, "select id, x from r11f_d order by id")
			require.Len(t, viewOdkuRows, 2)
			require.Greater(t, viewOdkuRows[1][0], viewOdkuRows[0][0])
			require.Equal(t, 42, viewOdkuRows[0][1])
			require.Equal(t, 42, viewOdkuRows[1][1])

			// Plain INSERT and REPLACE multi-row VALUES (), ().
			exec(t, "delete from r11f_d")
			exec(t, "insert into r11f_vd values (), ()")
			insRows := queryPairs(t, "select id, x from r11f_d order by id")
			require.Len(t, insRows, 2)
			require.Greater(t, insRows[1][0], insRows[0][0])
			require.Equal(t, 42, insRows[0][1])
			require.Equal(t, 42, insRows[1][1])

			exec(t, "delete from r11f_d")
			exec(t, "replace into r11f_vd values (), ()")
			repRows := queryPairs(t, "select id, x from r11f_d order by id")
			require.Len(t, repRows, 2)
			require.Greater(t, repRows[1][0], repRows[0][0])
			require.Equal(t, 42, repRows[0][1])
			require.Equal(t, 42, repRows[1][1])

			// Explicit PK default colliding across two empty tuples exercises ODKU RHS z: 42 + 42 = 84.
			exec(t, "create table r11f_du (id int primary key default 1, x int default 42)")
			exec(t, "create view r11f_vdu (cid, cx) as select * from r11f_du")
			exec(t, "insert into r11f_vdu values (), () as n(k, z) on duplicate key update cx = r11f_vdu.cx + z")
			require.Equal(t, [][2]int{{1, 84}}, queryPairs(t, "select id, x from r11f_du order by id"))

			// View omitting hidden base column with default (extra = 99).
			exec(t, "create table r11f_dh (id int auto_increment primary key, x int default 42, extra int default 99)")
			exec(t, "create view r11f_vdh (cid, cx) as select id, x from r11f_dh")
			exec(t, "insert into r11f_vdh values (), ()")
			dh1 := queryTriples(t, "select id, x, extra from r11f_dh order by id")
			require.Len(t, dh1, 2)
			require.Equal(t, [2]int{42, 99}, [2]int{dh1[0][1], dh1[0][2]})
			require.Equal(t, [2]int{42, 99}, [2]int{dh1[1][1], dh1[1][2]})
			exec(t, "delete from r11f_dh")
			exec(t, "insert into r11f_vdh values (), () as n(k, z) on duplicate key update cx = z")
			dh2 := queryTriples(t, "select id, x, extra from r11f_dh order by id")
			require.Len(t, dh2, 2)
			require.Equal(t, [2]int{42, 99}, [2]int{dh2[0][1], dh2[0][2]})
			require.Equal(t, [2]int{42, 99}, [2]int{dh2[1][1], dh2[1][2]})

			// View exposing stored generated column (g = x + 1 = 43).
			exec(t, "create table r11f_dg (id int auto_increment primary key, x int default 42, g int as (x + 1) stored)")
			exec(t, "create view r11f_vdg (cid, cx, cg) as select id, x, g from r11f_dg")
			exec(t, "insert into r11f_vdg values (), ()")
			dg1 := queryTriples(t, "select id, x, g from r11f_dg order by id")
			require.Len(t, dg1, 2)
			require.Equal(t, [2]int{42, 43}, [2]int{dg1[0][1], dg1[0][2]})
			require.Equal(t, [2]int{42, 43}, [2]int{dg1[1][1], dg1[1][2]})
			exec(t, "delete from r11f_dg")
			exec(t, "insert into r11f_vdg values (), () as n(k, z, w) on duplicate key update cx = w")
			dg2 := queryTriples(t, "select id, x, g from r11f_dg order by id")
			require.Len(t, dg2, 2)
			require.Equal(t, [2]int{42, 43}, [2]int{dg2[0][1], dg2[0][2]})
			require.Equal(t, [2]int{42, 43}, [2]int{dg2[1][1], dg2[1][2]})

			// Negative controls: mixed empty/non-empty rows, explicit column list with empty tuples,
			// and WITH CHECK OPTION violation on all-default multi-row insert MUST reject with 0 mutation.
			exec(t, "create view r11f_vd_chk (cid, cx) as select id, x from r11f_d where x > 50 with check option")
			exec(t, "delete from r11f_d")
			requireMySQLErr(t, execErr("insert into r11f_vd_chk values (), ()"), 1369, "HY000")
			require.Empty(t, queryPairs(t, "select id, x from r11f_d order by id"))
			requireMySQLErr(t, execErr("insert into r11f_vd_chk values (), () as n(k, z) on duplicate key update cx = 100"), 1369, "HY000")
			require.Empty(t, queryPairs(t, "select id, x from r11f_d order by id"))

			for _, badSQL := range []string{
				"insert into r11f_vd values (), (1, 2)",
				"insert into r11f_vd values (1, 2), ()",
				"insert into r11f_vd (cid) values ()",
				"insert into r11f_vd (cid) values (), ()",
			} {
				require.Error(t, execErr(badSQL), badSQL)
				require.Empty(t, queryPairs(t, "select id, x from r11f_d order by id"), badSQL)
			}
		})
	})
}
