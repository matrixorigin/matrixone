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

package issues

// issue #31816: the explicit inner DECIMAL CAST keeps its own declared
// precision, scale and typed formatting through DML consumers. A real
// INSERT/UPDATE ... SELECT-projected or assigned expression must evaluate the
// cast at its own (w,s) before any outer assignment even when the destination
// column is wider, and a non-numeric intervening consumer must receive the
// typed decimal value (65.0), never a bare literal payload. Statement-ignore
// writes (INSERT IGNORE, UPDATE IGNORE) and loose sessions keep the
// established single out-of-range warning plus the clip at the CAST's own
// bound; strict non-IGNORE writes reject atomically; standalone queries keep
// the typed overflow rejection.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestIssue31816InnerCastPrecisionThroughDML(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		rootCtx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", port))
		require.NoError(t, err)
		defer db.Close()
		defer func() {
			dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer dropCancel()
			if _, derr := db.ExecContext(dropCtx, "drop database if exists issue_31816_inner"); derr != nil {
				t.Errorf("issue31816 cleanup drop failed: %v", derr)
			}
		}()
		conn, err := db.Conn(rootCtx)
		require.NoError(t, err)
		defer conn.Close()

		// Subtest-local helpers take the subtest's t so fatal assertions mark
		// the running subtest instead of the parent.
		execOK := func(t *testing.T, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(rootCtx, stmt)
			require.NoError(t, err)
		}
		execErr := func(t *testing.T, stmt string, name string) error {
			t.Helper()
			_, err := conn.ExecContext(rootCtx, stmt)
			t.Logf("issue31816 %s: err=%v", name, err)
			return err
		}
		warnCodes := func(t *testing.T, name string) []string {
			t.Helper()
			ws, werr := conn.QueryContext(rootCtx, "show warnings")
			require.NoError(t, werr, name)
			defer ws.Close()
			var codes []string
			var level, code, msg sql.NullString
			for ws.Next() {
				require.NoError(t, ws.Scan(&level, &code, &msg), name)
				codes = append(codes, code.String)
			}
			require.NoError(t, ws.Err(), name)
			return codes
		}
		valueOf := func(t *testing.T, name, query string) string {
			t.Helper()
			var v sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx, query).Scan(&v), name)
			return v.String
		}
		requireTypedInnerOverflow := func(t *testing.T, name string, err error) {
			t.Helper()
			require.Error(t, err, name)
			var merr *mysql.MySQLError
			require.ErrorAs(t, err, &merr, name)
			require.EqualValues(t, 20301, merr.Number, name)
			require.Contains(t, merr.Message, "4096", name)
			require.Contains(t, merr.Message, "Decimal64(4,1)", name)
			require.Contains(t, merr.Message, "beyond the range", name)
		}
		freshWide := func(t *testing.T, seed string) {
			t.Helper()
			execOK(t, "drop table if exists issue_31816_inner.wide")
			execOK(t, "create table issue_31816_inner.wide (id int primary key, d decimal(10,2))")
			if seed != "" {
				execOK(t, "insert into issue_31816_inner.wide values (1, "+seed+")")
			}
		}

		execOK(t, "create database if not exists issue_31816_inner")

		t.Run("inner_bound_rejects_strict_insert_over_wider_column", func(t *testing.T) {
			freshWide(t, "")
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
			requireTypedInnerOverflow(t, "ins_radix_overflow_strict", execErr(t,
				"insert into issue_31816_inner.wide select 1, v from (select cast(0x1000 as decimal(4,1)) as v) s",
				"ins_radix_overflow_strict"))
			var rows int
			require.NoError(t, conn.QueryRowContext(rootCtx,
				"select count(*) from issue_31816_inner.wide").Scan(&rows))
			require.Zero(t, rows, "the strict rejection must leave no inserted row")
		})

		t.Run("inner_bound_clips_insert_ignore_over_wider_column", func(t *testing.T) {
			freshWide(t, "")
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
			execOK(t, "insert ignore into issue_31816_inner.wide select 1, v from (select cast(0x1000 as decimal(4,1)) as v) s")
			require.Equal(t, []string{"1264"}, warnCodes(t, "ins_radix_ignore"),
				"INSERT IGNORE keeps the established single out-of-range warning")
			require.Equal(t, "999.90", valueOf(t, "ins_radix_ignore",
				"select d from issue_31816_inner.wide where id = 1"),
				"the inner CAST's own decimal(4,1) bound clips before the wider column stores 999.90")
		})

		t.Run("inner_bound_clips_loose_insert_over_wider_column", func(t *testing.T) {
			freshWide(t, "")
			execOK(t, "set session sql_mode=''")
			execOK(t, "insert into issue_31816_inner.wide select 1, v from (select cast(0x1000 as decimal(4,1)) as v) s")
			require.Equal(t, []string{"1264"}, warnCodes(t, "ins_radix_loose"))
			require.Equal(t, "999.90", valueOf(t, "ins_radix_loose",
				"select d from issue_31816_inner.wide where id = 1"))
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
		})

		t.Run("inner_bound_clips_update_ignore_over_wider_column", func(t *testing.T) {
			freshWide(t, "1.00")
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
			_, uerr := conn.ExecContext(rootCtx,
				"update ignore issue_31816_inner.wide set d = cast(0x1000 as decimal(4,1)) where id = 1")
			require.NoError(t, uerr, "upd_radix_ignore")
			require.Equal(t, []string{"1264"}, warnCodes(t, "upd_radix_ignore"),
				"UPDATE IGNORE keeps the established single out-of-range warning")
			require.Equal(t, "999.90", valueOf(t, "upd_radix_ignore",
				"select d from issue_31816_inner.wide where id = 1"),
				"the inner CAST's own decimal(4,1) bound clips before the wider column stores 999.90")
		})

		t.Run("inner_bound_rejects_strict_update_preserving_original_value", func(t *testing.T) {
			freshWide(t, "12.34")
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
			requireTypedInnerOverflow(t, "upd_radix_strict", execErr(t,
				"update issue_31816_inner.wide set d = cast(0x1000 as decimal(4,1)) where id = 1",
				"upd_radix_strict"))
			require.Equal(t, "12.34", valueOf(t, "upd_radix_strict",
				"select d from issue_31816_inner.wide where id = 1"),
				"the rejected strict UPDATE must preserve the original row value")
		})

		t.Run("typed_value_flows_to_nonnumeric_consumer", func(t *testing.T) {
			execOK(t, "drop table if exists issue_31816_inner.txt")
			execOK(t, "create table issue_31816_inner.txt (id int primary key, s varchar(32))")
			execOK(t, "insert into issue_31816_inner.txt select 2, v from (select concat(cast(x'41' as decimal(5,1))) as v) s")
			require.Equal(t, "65.0", valueOf(t, "concat_typed",
				"select s from issue_31816_inner.txt where id = 2"),
				"the typed decimal cast value must reach the varchar destination as 65.0, not a bare literal payload")
			execOK(t, "insert into issue_31816_inner.txt select 3, v from (select cast(x'41' as decimal(5,1)) as v) s")
			require.Equal(t, "65.0", valueOf(t, "plain_typed",
				"select s from issue_31816_inner.txt where id = 3"))
		})

		typedMysql := func(t *testing.T, name string, err error, want ...string) {
			t.Helper()
			require.Error(t, err, name)
			var merr *mysql.MySQLError
			require.ErrorAs(t, err, &merr, name)
			require.EqualValues(t, 20301, merr.Number, name)
			for _, w := range want {
				require.Contains(t, merr.Message, w, name)
			}
		}

		t.Run("prepared_writes_keep_ignore_and_strict_policy", func(t *testing.T) {
			freshWide(t, "")
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
			stmtInsVals, perr := conn.PrepareContext(rootCtx,
				"insert ignore into issue_31816_inner.wide values (1, cast(0x1000 as decimal(4,1)))")
			require.NoError(t, perr, "prep_ins_vals_ignore")
			defer stmtInsVals.Close()
			_, xerr := stmtInsVals.ExecContext(rootCtx)
			require.NoError(t, xerr, "exec_ins_vals_ignore")
			require.Equal(t, []string{"1264"}, warnCodes(t, "prep_ins_vals_ignore"),
				"a prepared INSERT IGNORE keeps the single out-of-range warning")
			require.Equal(t, "999.90", valueOf(t, "prep_ins_vals_ignore",
				"select d from issue_31816_inner.wide where id = 1"))

			freshWide(t, "")
			stmtInsSel, perr := conn.PrepareContext(rootCtx,
				"insert ignore into issue_31816_inner.wide select 1, v from (select cast(0x1000 as decimal(4,1)) as v) s")
			require.NoError(t, perr, "prep_ins_sel_ignore")
			defer stmtInsSel.Close()
			_, xerr = stmtInsSel.ExecContext(rootCtx)
			require.NoError(t, xerr, "exec_ins_sel_ignore")
			require.Equal(t, []string{"1264"}, warnCodes(t, "prep_ins_sel_ignore"))
			require.Equal(t, "999.90", valueOf(t, "prep_ins_sel_ignore",
				"select d from issue_31816_inner.wide where id = 1"))

			freshWide(t, "12.30")
			stmtUpd, perr := conn.PrepareContext(rootCtx,
				"update ignore issue_31816_inner.wide set d = cast(0x1000 as decimal(4,1)) where id = 1")
			require.NoError(t, perr, "prep_upd_ignore")
			defer stmtUpd.Close()
			_, xerr = stmtUpd.ExecContext(rootCtx)
			require.NoError(t, xerr, "exec_upd_ignore")
			require.Equal(t, []string{"1264"}, warnCodes(t, "prep_upd_ignore"))
			require.Equal(t, "999.90", valueOf(t, "prep_upd_ignore",
				"select d from issue_31816_inner.wide where id = 1"))

			// The ordinary strict prepared write itself rejects at the inner
			// bound, whether the typed profile surfaces at PREPARE or at
			// EXECUTE, and the prior row stays intact.
			var strictErr error
			stmtStrict, perr := conn.PrepareContext(rootCtx,
				"insert into issue_31816_inner.wide select 2, v from (select cast(0x1000 as decimal(4,1)) as v) s")
			if perr != nil {
				strictErr = perr
			} else {
				defer stmtStrict.Close()
				_, strictErr = stmtStrict.ExecContext(rootCtx)
			}
			typedMysql(t, "prep_strict_write", strictErr, "4096", "Decimal64(4,1)", "beyond the range")
			require.Equal(t, "999.90", valueOf(t, "prep_strict_prior_row",
				"select d from issue_31816_inner.wide where id = 1"),
				"the rejected prepared strict write must preserve the prior row")
		})

		t.Run("new_view_binds_magnitude", func(t *testing.T) {
			execOK(t, "drop view if exists issue_31816_inner.vx")
			execOK(t, "create view issue_31816_inner.vx as select cast(X'41' as decimal(6,4)) as vcol")
			require.Equal(t, "65.0000", valueOf(t, "view_magnitude", "select vcol from issue_31816_inner.vx"))
			require.Equal(t, "65.0000", valueOf(t, "direct_magnitude_control", "select cast(X'41' as decimal(6,4))"))
			var narrow sql.NullString
			serr := conn.QueryRowContext(rootCtx, "select cast(X'41' as decimal(4,4))").Scan(&narrow)
			typedMysql(t, "direct_narrow_error_control", serr, "65", "Decimal64(4,4)", "beyond the range")
			execOK(t, "drop view issue_31816_inner.vx")
		})

		t.Run("folded_constant_keeps_not_null_metadata", func(t *testing.T) {
			execOK(t, "drop table if exists issue_31816_inner.ctas_fold")
			execOK(t, "create table issue_31816_inner.ctas_fold as select cast(X'41' as decimal(5,1)) as c, null as n")
			var cNullable, nNullable string
			query := "select is_nullable from information_schema.columns where table_schema='issue_31816_inner' and table_name='ctas_fold' and column_name="
			require.NoError(t, conn.QueryRowContext(rootCtx, query+"'c'").Scan(&cNullable))
			require.Equal(t, "NO", cNullable, "a provably non-null folded constant must create a NOT NULL CTAS column")
			require.NoError(t, conn.QueryRowContext(rootCtx, query+"'n'").Scan(&nNullable))
			require.Equal(t, "YES", nNullable, "the nullable control column must stay nullable")
			rows, rerr := conn.QueryContext(rootCtx, "select cast(X'41' as decimal(5,1))")
			require.NoError(t, rerr, "fold_metadata_query")
			defer rows.Close()
			cols, cerr := rows.ColumnTypes()
			require.NoError(t, cerr, "fold_metadata_columns")
			if len(cols) > 0 {
				nullable, okAny := cols[0].Nullable()
				t.Logf("issue31816 fold_metadata driver nullable=%v supported=%v", nullable, okAny)
			}
			require.NoError(t, rows.Err(), "fold_metadata_rows")
		})

		t.Run("stored_view_preserves_authored_sql", func(t *testing.T) {
			execOK(t, "drop view if exists issue_31816_inner.vx")
			execOK(t, "create view issue_31816_inner.vx as select cast(X'41' as decimal(6,4)) as vcol")
			var createSQL sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx,
				"select rel_createsql from mo_catalog.mo_tables where relname = 'vx' and reldatabase = 'issue_31816_inner'").Scan(&createSQL))
			require.True(t, createSQL.Valid)
			require.Contains(t, strings.ToLower(createSQL.String), "cast(x'41' as decimal(6,4))")
			require.Equal(t, "65.0000", valueOf(t, "authored_view_rebind", "select vcol from issue_31816_inner.vx"))
			execOK(t, "drop view issue_31816_inner.vx")
		})

		t.Run("delete_predicate_keeps_prior_write_conversion", func(t *testing.T) {
			freshWide(t, "")
			execOK(t, "insert into issue_31816_inner.wide values (1, 999.90), (2, 5.00)")
			execOK(t, "set session sql_mode=''")
			execOK(t, "delete from issue_31816_inner.wide where d = cast(0x1000 as decimal(4,1))")
			require.Equal(t, []string{"1264", "1264"}, warnCodes(t, "del_radix_loose"),
				"a loose DELETE predicate keeps the write conversion's established out-of-range warning for each scanned row (two rows here)")
			require.Equal(t, "5.00", valueOf(t, "del_radix_loose_kept",
				"select d from issue_31816_inner.wide where id = 2"),
				"the non-matching control row must survive the clipped predicate delete")
			var rows int
			require.NoError(t, conn.QueryRowContext(rootCtx,
				"select count(*) from issue_31816_inner.wide where id = 1").Scan(&rows))
			require.Zero(t, rows, "the 999.90 row matches the clipped 999.9 predicate and is deleted")
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
			freshWide(t, "")
			execOK(t, "insert into issue_31816_inner.wide values (1, 999.90), (2, 5.00)")
			requireTypedInnerOverflow(t, "del_radix_strict", execErr(t,
				"delete from issue_31816_inner.wide where d = cast(0x1000 as decimal(4,1))",
				"del_radix_strict"))
			require.Equal(t, "999.90", valueOf(t, "del_radix_strict_kept",
				"select d from issue_31816_inner.wide where id = 1"),
				"the rejected strict DELETE must preserve every prior row")
		})

		t.Run("replace_writes_keep_prior_write_conversion", func(t *testing.T) {
			freshWide(t, "")
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
			requireTypedInnerOverflow(t, "rep_radix_strict", execErr(t,
				"replace into issue_31816_inner.wide values (1, cast(0x1000 as decimal(4,1)))",
				"rep_radix_strict"))
			var rows int
			require.NoError(t, conn.QueryRowContext(rootCtx,
				"select count(*) from issue_31816_inner.wide").Scan(&rows))
			require.Zero(t, rows, "the rejected strict REPLACE must not write")
			execOK(t, "set session sql_mode=''")
			execOK(t, "replace into issue_31816_inner.wide values (1, cast(0x1000 as decimal(4,1)))")
			require.Equal(t, []string{"1264"}, warnCodes(t, "rep_radix_loose"))
			require.Equal(t, "999.90", valueOf(t, "rep_radix_loose",
				"select d from issue_31816_inner.wide where id = 1"))
			execOK(t, "set session sql_mode='STRICT_TRANS_TABLES'")
		})
	})
}

// The folded-constant wire/CTAS oracle runs in its own bounded test: the
// shared write-policy fixture keeps one 300-second root context for its own
// subtests, and the direct-protocol oracle pair (DECIMAL64 + DECIMAL128
// folds, CTAS metadata for both classes, ordinary-literal and NULL controls)
// deserves its own equally bounded lifecycle instead of overflowing the
// write fixture's budget.
func TestIssue31816FoldedMetadataWireOracle(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		rootCtx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", port))
		require.NoError(t, err)
		defer db.Close()
		defer func() {
			dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer dropCancel()
			if _, derr := db.ExecContext(dropCtx, "drop database if exists issue_31816_inner"); derr != nil {
				t.Errorf("issue31816 fold cleanup drop failed: %v", derr)
			}
		}()
		conn, err := db.Conn(rootCtx)
		require.NoError(t, err)
		defer conn.Close()
		execOK := func(t *testing.T, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(rootCtx, stmt)
			require.NoError(t, err)
		}
		valueOf := func(t *testing.T, name, query string) string {
			t.Helper()
			var v sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx, query).Scan(&v), name)
			return v.String
		}
		execOK(t, "create database if not exists issue_31816_inner")
		t.Run("folded_metadata_wire_and_decimal128_oracles", func(t *testing.T) {
			rows, rerr := conn.QueryContext(rootCtx, "select cast(X'41' as decimal(5,1))")
			require.NoError(t, rerr, "wire_query")
			defer rows.Close()
			cols, cerr := rows.ColumnTypes()
			require.NoError(t, cerr, "wire_columns")
			require.Len(t, cols, 1, "wire_column_count")
			nullable, okAny := cols[0].Nullable()
			require.True(t, okAny, "wire_nullable_supported")
			require.False(t, nullable, "the folded radix constant wire metadata must report NOT NULL")
			require.Contains(t, cols[0].DatabaseTypeName(), "DECIMAL", "wire_type_name")
			require.True(t, rows.Next(), "wire_row")
			var direct sql.NullString
			require.NoError(t, rows.Scan(&direct))
			require.Equal(t, "65.0", direct.String, "wire_value")
			require.NoError(t, rows.Err(), "wire_rows")
			rows.Close()

			// The DECIMAL128 fold branch gets its own direct wire oracle so
			// both constant classes prove value, type and NOT NULL at the
			// real MySQL-protocol consumer.
			rows128, r128err := conn.QueryContext(rootCtx, "select cast(0xf4240 as decimal(20,4)) as w128")
			require.NoError(t, r128err, "wire128_query")
			defer rows128.Close()
			cols128, c128err := rows128.ColumnTypes()
			require.NoError(t, c128err, "wire128_columns")
			require.Len(t, cols128, 1, "wire128_column_count")
			nullable128, ok128 := cols128[0].Nullable()
			require.True(t, ok128, "wire128_nullable_supported")
			require.False(t, nullable128, "wire128_nullable")
			require.Contains(t, cols128[0].DatabaseTypeName(), "DECIMAL", "wire128_type_name")
			require.True(t, rows128.Next(), "wire128_row")
			var direct128 sql.NullString
			require.NoError(t, rows128.Scan(&direct128))
			require.Equal(t, "1000000.0000", direct128.String, "wire128_value")
			require.NoError(t, rows128.Err(), "wire128_rows")

			// The shared test connection serializes one open result set at a
			// time: the wire rows are closed above and the DECIMAL128 rows
			// close here before the CTAS statements below.
			rows128.Close()

			execOK(t, "drop table if exists issue_31816_inner.ctas_wire")
			execOK(t, "create table issue_31816_inner.ctas_wire as select cast(X'41' as decimal(5,1)) as c64, cast(0xf4240 as decimal(20,4)) as w128, cast(65 as decimal(5,1)) as oc, null as n")
			query := "select is_nullable, data_type from information_schema.columns where table_schema='issue_31816_inner' and table_name='ctas_wire' and column_name="
			var nullableFlag, typeStr string
			for _, tc := range []struct{ col, wantNullable string }{{"c64", "NO"}, {"w128", "NO"}, {"oc", "NO"}, {"n", "YES"}} {
				require.NoError(t, conn.QueryRowContext(rootCtx, query+"'"+tc.col+"'").Scan(&nullableFlag, &typeStr), tc.col)
				require.Equal(t, tc.wantNullable, nullableFlag, tc.col)
				t.Logf("issue31816 ctas_%s type=%v", tc.col, typeStr)
			}
			require.Equal(t, "65.0", valueOf(t, "ctas_c64_row", "select c64 from issue_31816_inner.ctas_wire"))
			require.Equal(t, "1000000.0000", valueOf(t, "ctas_w128_row", "select w128 from issue_31816_inner.ctas_wire"))
			require.Equal(t, "65.0", valueOf(t, "ctas_oc_row", "select oc from issue_31816_inner.ctas_wire"))
			rows2, r2err := conn.QueryContext(rootCtx, "select n from issue_31816_inner.ctas_wire")
			require.NoError(t, r2err, "ctas_null_query")
			defer rows2.Close()
			require.True(t, rows2.Next(), "ctas_null_row")
			var nullCell sql.NullString
			require.NoError(t, rows2.Scan(&nullCell))
			require.False(t, nullCell.Valid, "the NULL control cell must stay NULL through CTAS")
			require.NoError(t, rows2.Err(), "ctas_null_rows")
		})
	})
}

// New SQL functions bind radix casts exactly as direct statements; their
// caller's arguments and later statements retain their own binding policies.
func TestIssue31816StoredUdfBodyCompatibility(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		rootCtx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", port))
		require.NoError(t, err)
		defer db.Close()
		defer func() {
			dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer dropCancel()
			if _, derr := db.ExecContext(dropCtx, "drop database if exists issue_31816_udf"); derr != nil {
				t.Errorf("issue31816 udf cleanup drop failed: %v", derr)
			}
		}()
		conn, err := db.Conn(rootCtx)
		require.NoError(t, err)
		defer conn.Close()
		execOK := func(t *testing.T, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(rootCtx, stmt)
			require.NoError(t, err)
		}
		valueOf := func(t *testing.T, name, query string) string {
			t.Helper()
			var v sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx, query).Scan(&v), name)
			return v.String
		}
		execOK(t, "create database if not exists issue_31816_udf")
		execOK(t, "use issue_31816_udf")
		t.Run("new_query_body_binds_magnitude", func(t *testing.T) {
			execOK(t, "drop function if exists f41 ()")
			execOK(t, "create function f41() returns decimal(4,4) language sql as 'select cast(X''41'' as decimal(4,4))'")
			var narrow sql.NullString
			require.ErrorContains(t, conn.QueryRowContext(rootCtx, "select f41()").Scan(&narrow), "20301")
			execOK(t, "drop function if exists f41w ()")
			execOK(t, "create function f41w() returns decimal(6,4) language sql as 'select cast(X''41'' as decimal(6,4))'")
			require.Equal(t, "65.0000", valueOf(t, "udf_query_wide", "select f41w()"))
		})
		t.Run("new_scalar_body_binds_magnitude", func(t *testing.T) {
			execOK(t, "drop function if exists fs41 ()")
			execOK(t, "create function fs41 () returns decimal(4,4) language sql as 'cast(X''41'' as decimal(4,4))'")
			var narrow sql.NullString
			require.ErrorContains(t, conn.QueryRowContext(rootCtx, "select fs41()").Scan(&narrow), "20301")
			execOK(t, "drop function if exists fs41w ()")
			execOK(t, "create function fs41w () returns decimal(6,4) language sql as 'cast(X''41'' as decimal(6,4))'")
			require.Equal(t, "65.0000", valueOf(t, "udf_scalar_wide", "select fs41w()"))
			// The caller scope is restored after successful body binds and
			// after a rejected body alike: the same session's direct route
			// keeps the new magnitude semantics.
			execOK(t, "drop function if exists fbad ()")
			execOK(t, "create function fbad () returns decimal(4,4) language sql as 'nosuchfn(X''41'')'")
			var badCall sql.NullString
			berr := conn.QueryRowContext(rootCtx, "select fbad()").Scan(&badCall)
			require.Error(t, berr, "the failing body surfaces its own error")
			require.Equal(t, "65.0000", valueOf(t, "caller_scope_direct_after_bodies",
				"select cast(X'41' as decimal(6,4))"),
				"the direct interactive route stays magnitude after every body bind")
		})
		t.Run("call_site_argument_keeps_magnitude_boundaries", func(t *testing.T) {
			execOK(t, "drop function if exists farg (d decimal(6,4))")
			execOK(t, "create function farg(d decimal(6,4)) returns decimal(6,4) language sql as 'select cast($1 as decimal(6,4))'")
			require.Equal(t, "65.0000", valueOf(t, "udf_arg_magnitude",
				"select farg(cast(X'41' as decimal(6,4)))"),
				"a call-site argument expression keeps the direct magnitude route")
			require.Equal(t, "65.0000", valueOf(t, "direct_wide_control",
				"select cast(X'41' as decimal(6,4))"))
			// The same QueryRow error-control idiom as the stored-view narrow
			// control keeps the driver's row-set accounting (rowserrcheck)
			// clean while asserting the typed call-site rejection.
			var callNarrow sql.NullString
			cerr := conn.QueryRowContext(rootCtx, "select farg(cast(X'41' as decimal(4,4)))").Scan(&callNarrow)
			require.Error(t, cerr, "the direct narrow cast at the call site keeps its typed rejection")
			require.Contains(t, cerr.Error(), "20301", "typed out-of-range rejection")
		})
	})
}

// Procedure statement/condition/SET owners use the saved definition's policy.
// The specialized DML paths keep their own statement write policy.
func TestIssue31816Review6018431168Regressions(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		rootCtx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", port))
		require.NoError(t, err)
		defer db.Close()
		defer func() {
			dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer dropCancel()
			if _, derr := db.ExecContext(dropCtx, "drop database if exists issue_31816_rv"); derr != nil {
				t.Errorf("issue31816 rv cleanup drop failed: %v", derr)
			}
		}()
		conn, err := db.Conn(rootCtx)
		require.NoError(t, err)
		defer conn.Close()
		execOK := func(t *testing.T, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(rootCtx, stmt)
			require.NoError(t, err)
		}
		valueOf := func(t *testing.T, name, query string) string {
			t.Helper()
			var v sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx, query).Scan(&v), name)
			require.True(t, v.Valid, name)
			return v.String
		}
		execMode := func(t *testing.T, mode, stmt string) error {
			t.Helper()
			modeReset := "''"
			if mode != "" {
				modeReset = "'" + mode + "'"
			}
			_, modeErr := conn.ExecContext(rootCtx, "set sql_mode="+modeReset)
			require.NoError(t, modeErr)
			_, eerr := conn.ExecContext(rootCtx, stmt)
			return eerr
		}
		execOK(t, "create database if not exists issue_31816_rv")
		execOK(t, "use issue_31816_rv")

		t.Run("new_procedure_body_binds_magnitude", func(t *testing.T) {
			execOK(t, "drop procedure if exists p_narrow")
			execOK(t, "create procedure p_narrow() 'select cast(X''41'' as decimal(4,4)) as v'")
			var narrow sql.NullString
			require.ErrorContains(t, conn.QueryRowContext(rootCtx, "call p_narrow()").Scan(&narrow), "20301")
			execOK(t, "drop procedure if exists p_wide")
			execOK(t, "create procedure p_wide() 'select cast(X''41'' as decimal(6,4)) as v'")
			require.Equal(t, "65.0000", valueOf(t, "proc_wide", "call p_wide()"))

			execOK(t, "drop procedure if exists p_arg")
			execOK(t, "create procedure p_arg(in x decimal(6,4)) 'select x as v'")
			require.Equal(t, "65.0000", valueOf(t, "proc_call_site_arg",
				"call p_arg(cast(X'41' as decimal(6,4)))"),
				"the call-site argument expression keeps the direct magnitude route")
			require.Equal(t, "65.0000", valueOf(t, "after_proc_body_direct",
				"select cast(X'41' as decimal(6,4))"),
				"the direct interactive route stays magnitude after saved-body execution")
			execOK(t, "drop procedure if exists p_bad")
			execOK(t, "create procedure p_bad() 'select nosuchcol from nosuchtable'")
			_, berr := conn.ExecContext(rootCtx, "call p_bad()")
			require.Error(t, berr, "a failing saved body surfaces its own error")
			require.Equal(t, "65.0000", valueOf(t, "after_proc_error_direct",
				"select cast(X'41' as decimal(6,4))"),
				"the direct route stays magnitude after a failed saved-body call")
		})

		t.Run("starlark_call_argument_context", func(t *testing.T) {
			execOK(t, "drop procedure if exists p_starlark_arg")
			execOK(t, "create procedure p_starlark_arg(in x decimal(6,4), out result varchar(20)) language 'starlark' $$out_result = x$$")
			for _, expr := range []string{"cast(X'41' as decimal(6,4))", "cast(b'1000001' as decimal(6,4))"} {
				execOK(t, "call p_starlark_arg("+expr+", @result)")
				require.Equal(t, valueOf(t, "direct", "select "+expr), valueOf(t, "starlark output", "select @result"))
			}
			_, err := conn.ExecContext(rootCtx, "call p_starlark_arg(cast(X'41' as decimal(4,4)), @result)")
			require.ErrorContains(t, err, "20301")
			require.Equal(t, "65.0000", valueOf(t, "after failing argument", "select cast(X'41' as decimal(6,4))"))
		})

		t.Run("compound_saved_body_cond_and_set", func(t *testing.T) {
			// The compound saved body routes its DECLARE default, its SET arms
			// and its reparsed IF condition through the procedure
			// interpreter's own expression/condition owners, so every arm
			// keeps the authored magnitude binding for the radix literal.
			execOK(t, "drop procedure if exists p_compound")
			execOK(t, "create procedure p_compound() 'begin declare x decimal(6,4) default cast(X''41'' as decimal(6,4)); if x = 65.0000 then select 1 as hit; else select 0 as hit; end if; end'")
			require.Equal(t, "1", valueOf(t, "compound_if_hit",
				"call p_compound()"),
				"the DECLARE default and the reparsed IF condition keep the authored magnitude binding")
			execOK(t, "drop procedure if exists p_setarm")
			execOK(t, "create procedure p_setarm() 'begin declare x decimal(6,4); set x = cast(X''41'' as decimal(6,4)); select x as v; end'")
			require.Equal(t, "65.0000", valueOf(t, "compound_set_arm",
				"call p_setarm()"),
				"the custom-variable SET arm keeps the authored magnitude binding")
			execOK(t, "drop procedure if exists p_userarm")
			execOK(t, "create procedure p_userarm() 'begin set @u = cast(X''41'' as decimal(6,4)); select @u as v; end'")
			require.Equal(t, "65.0000", valueOf(t, "compound_user_set_arm",
				"call p_userarm()"),
				"the user-variable SET arm keeps the authored magnitude binding")
			// Nested saved-body CALL: ExecuteSp latches the outer saved
			// statement's context before the local scope, so the nested
			// actual argument is itself authored saved text and
			// keeps the observed saved-body magnitude binding. The
			// top-level CALL site outside procedures stays magnitude
			// (asserted above via p_arg).
			execOK(t, "drop procedure if exists p_inner")
			execOK(t, "create procedure p_inner(in x decimal(6,4)) 'begin select x as v; end'")
			execOK(t, "drop procedure if exists p_nested")
			execOK(t, "create procedure p_nested() 'begin call p_inner(cast(X''41'' as decimal(6,4))); end'")
			require.Equal(t, "65.0000", valueOf(t, "nested_call_saved_text_arg",
				"call p_nested()"),
				"the nested saved-body actual argument keeps the observed saved-body magnitude binding")
		})
		t.Run("cond_direct_radix_and_bounded_repeat", func(t *testing.T) {
			// The radix literal sits directly in the reparsed IF condition,
			// so this CALL discriminates EvalCond's saved-body binding: with
			// the marker removed the condition would bind the magnitude and
			// miss the branch.
			execOK(t, "drop procedure if exists p_cond")
			execOK(t, "create procedure p_cond() 'begin if cast(X''41'' as decimal(6,4)) = 65.0000 then select 1 as hit; else select 0 as hit; end if; end'")
			require.Equal(t, "1", valueOf(t, "cond_direct_radix_hit",
				"call p_cond()"),
				"a direct radix literal inside the IF condition keeps the authored magnitude binding")
			// Bounded context ownership: repeated SET evaluations in one
			// procedure keep the value stable, so a retained wrapper chain
			// would surface as corrupted scope reads instead of the reused
			// result.
			execOK(t, "drop procedure if exists p_repeat")
			execOK(t, "create procedure p_repeat() 'begin declare i int default 0; declare x decimal(6,4); while i < 20 do set x = cast(X''41'' as decimal(6,4)); set i = i + 1; end while; select x as v; end'")
			require.Equal(t, "65.0000", valueOf(t, "bounded_repeat_set_value",
				"call p_repeat()"),
				"repeated saved-body SET evaluations keep the magnitude without scope corruption")
			require.Equal(t, "65.0000", valueOf(t, "cond_subtest_direct_reuse",
				"select cast(X'41' as decimal(6,4))"),
				"the direct route stays magnitude after saved-condition execution")
		})
		t.Run("legacy_insert_fallback_write_policy", func(t *testing.T) {
			// The legacy INSERT fallback (no unique/primary key with ON
			// DUPLICATE KEY UPDATE) binds the cast inside the assignment
			// owner with the statement's write policy: loose sessions clip
			// to the cast's own bound and keep one out-of-range warning,
			// strict sessions reject typed.
			execOK(t, "drop table if exists wnokey")
			execOK(t, "create table wnokey(id int, d decimal(10,2))")
			odkuSQL := "insert into wnokey values (1, cast(0x1000 as decimal(4,1))) on duplicate key update d = values(d)"
			require.NoError(t, execMode(t, "", odkuSQL),
				"a loose legacy-fallback INSERT with ODKU clips at the cast's own bound")
			// Warning-code evidence read in the immediately-committed
			// diagnostics area of THIS exact loose overflow statement, before
			// any row-reading or mode-changing statement can begin a fresh
			// diagnostics area. The raw immediate wire result is captured
			// exactly: when rows surface here the code must be the single
			// out-of-range 1264; an empty raw result is recorded as the
			// observed emit boundary of this protocol sequence (the count
			// below and the tied evaluator sink carry the code semantics).
			{
				rows, werr := conn.QueryContext(rootCtx, "show warnings")
				require.NoError(t, werr, "show warnings must run in the immediate diagnostics area")
				defer rows.Close()
				var shown []string
				for rows.Next() {
					var level, code, message sql.NullString
					require.NoError(t, rows.Scan(&level, &code, &message))
					shown = append(shown, code.String)
					t.Logf("immediate loose ODKU wire warning: level=%s code=%s message=%s",
						level.String, code.String, message.String)
				}
				require.NoError(t, rows.Err())
				t.Logf("immediate loose ODKU SHOW WARNINGS raw rows=%q", shown)
				require.Equal(t, []string{"1264"}, shown,
					"the immediate diagnostics area of this exact loose overflow statement carries exactly one 1264")
			}
			var looseWarn sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx, "select @@warning_count").Scan(&looseWarn))
			require.Equal(t, "1", looseWarn.String,
				"the loose legacy-fallback INSERT retains exactly one clip warning")
			require.Equal(t, "999.90", valueOf(t, "legacy_loose_stored",
				"select d from wnokey where id = 1"),
				"the odd-key fallback spends the clipped value in the stored row")
			strictErr := execMode(t, "STRICT_TRANS_TABLES", odkuSQL)
			require.Error(t, strictErr, "a strict legacy-fallback INSERT with ODKU keeps the typed rejection")
			var strictNum *mysql.MySQLError
			require.ErrorAs(t, strictErr, &strictNum)
			require.EqualValues(t, 20301, strictNum.Number, "typed out-of-range rejection")
			require.Equal(t, "1", valueOf(t, "legacy_strict_rows_unchanged",
				"select count(*) from wnokey"),
				"the strict legacy-fallback INSERT leaves the table untouched")
			// The ordinary in-range control keeps the fallback's write
			// conversion for a fitting value without any warning.
			execOK(t, "drop table if exists wnokey2")
			execOK(t, "create table wnokey2(id int, d decimal(10,2))")
			require.NoError(t, execMode(t, "",
				"insert into wnokey2 values (2, cast(0x0a as decimal(4,1))) on duplicate key update d = values(d)"),
				"an in-range legacy-fallback INSERT stores the exact value")
			require.Equal(t, "10.00", valueOf(t, "legacy_in_range_stored",
				"select d from wnokey2 where id = 2"),
				"the in-range legacy-fallback value keeps the cast's own scale then rescales")
			// The discriminating prepared route: loose PREPARE and EXECUTE
			// both succeed on the fallback owner and store the clipped value.
			require.NoError(t, execMode(t, "", "set @prep_mode_guard = 0"),
				"set the loose session for the prepared route")
			prepStmt, perr := conn.PrepareContext(rootCtx,
				"insert into wnokey2 values (3, cast(0x1000 as decimal(4,1))) on duplicate key update d = values(d)")
			require.NoError(t, perr, "the loose prepared legacy-fallback ODKU must PREPARE")
			defer prepStmt.Close()
			plr, pexerr := prepStmt.ExecContext(rootCtx)
			require.NoError(t, pexerr, "the loose prepared legacy-fallback ODKU must EXECUTE")
			_ = plr
			{
				rows, pwerr := conn.QueryContext(rootCtx, "show warnings")
				require.NoError(t, pwerr, "show warnings must run in the prepared statement's immediate diagnostics area")
				defer rows.Close()
				var shown []string
				for rows.Next() {
					var level, code, message sql.NullString
					require.NoError(t, rows.Scan(&level, &code, &message))
					shown = append(shown, code.String)
					t.Logf("immediate prepared ODKU wire warning: level=%s code=%s message=%s",
						level.String, code.String, message.String)
				}
				require.NoError(t, rows.Err())
				t.Logf("immediate prepared ODKU SHOW WARNINGS raw rows=%q", shown)
				require.Equal(t, []string{"1264"}, shown,
					"the prepared statement's immediate diagnostics area carries exactly one 1264")
			}
			require.Equal(t, "999.90", valueOf(t, "legacy_prepared_stored",
				"select d from wnokey2 where id = 3"),
				"the prepared legacy-fallback INSERT also clips at the cast's own bound")
			require.Equal(t, "10.00", valueOf(t, "legacy_prepared_preexist_row_value",
				"select d from wnokey2 where id = 2"),
				"the prepared route leaves the pre-existing in-range row untouched")
			// The identical prepared statement under strict execution: the
			// typed rejection surfaces with no effect, and the pre/post row
			// VALUES (not just counts) stay unchanged.
			require.NoError(t, execMode(t, "STRICT_TRANS_TABLES", "set @strict_mode_guard = 0"),
				"set the strict session for the strict prepared route")
			preStrict := valueOf(t, "legacy_strict_pre_row_value",
				"select d from wnokey2 where id = 2")
			strictStmt, sperr := conn.PrepareContext(rootCtx,
				"insert into wnokey2 values (3, cast(0x1000 as decimal(4,1))) on duplicate key update d = values(d)")
			if sperr != nil {
				var spnum *mysql.MySQLError
				require.ErrorAs(t, sperr, &spnum)
				require.EqualValues(t, 20301, spnum.Number,
					"strict prepared route rejected: exact typed diagnostic recorded")
			} else {
				defer strictStmt.Close()
				_, sexerr := strictStmt.ExecContext(rootCtx)
				require.Error(t, sexerr, "the strict prepared legacy-fallback ODKU must reject on EXECUTE")
				var senum *mysql.MySQLError
				require.ErrorAs(t, sexerr, &senum)
				require.EqualValues(t, 20301, senum.Number,
					"typed out-of-range rejection on the strict prepared route")
			}
			require.Equal(t, "1", valueOf(t, "legacy_strict_rowset_unchanged",
				"select count(*) from wnokey2 where id = 3"),
				"the strict prepared route adds no second id=3 row")
			require.Equal(t, "999.90", valueOf(t, "legacy_strict_row_value_unchanged",
				"select d from wnokey2 where id = 3"),
				"the strict prepared route leaves the id=3 row value unchanged")
			require.Equal(t, preStrict, valueOf(t, "legacy_strict_post_row_value",
				"select d from wnokey2 where id = 2"),
				"the strict prepared route leaves the existing row value unchanged")
			// The in-range prepared control stores the exact value with zero
			// retained warnings.
			require.NoError(t, execMode(t, "", "set @loose_mode_guard = 0"),
				"set the loose session for the in-range prepared control")
			inRangeStmt, irerr := conn.PrepareContext(rootCtx,
				"insert into wnokey2 values (5, cast(0x0a as decimal(4,1))) on duplicate key update d = values(d)")
			require.NoError(t, irerr, "the in-range prepared legacy-fallback ODKU must PREPARE")
			defer inRangeStmt.Close()
			_, irexerr := inRangeStmt.ExecContext(rootCtx)
			require.NoError(t, irexerr, "the in-range prepared legacy-fallback ODKU must EXECUTE")
			var inRangeZeroWarn sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx, "select @@warning_count").Scan(&inRangeZeroWarn),
				"the in-range zero-warning count must be read immediately after EXECUTE")
			require.Equal(t, "0", inRangeZeroWarn.String,
				"the in-range prepared control retains no warning immediately after EXECUTE")
			require.Equal(t, "10.00", valueOf(t, "legacy_prepared_in_range_stored",
				"select d from wnokey2 where id = 5"),
				"the in-range prepared control stores the exact value")

		})
		t.Run("scalar_udf_format_keeps_overload", func(t *testing.T) {
			execOK(t, "drop function if exists fsfmt ()")
			execOK(t, "create function fsfmt () returns varchar language sql as 'format(2.5,0)'")
			require.Equal(t, "3", valueOf(t, "udf_scalar_format", "select fsfmt()"),
				"a scalar saved body keeps FORMAT's existing overload")
			execOK(t, "drop function if exists fselfmt ()")
			execOK(t, "create function fselfmt () returns varchar language sql as 'select format(2.5,0)'")
			require.Equal(t, "3", valueOf(t, "udf_select_format", "select fselfmt()"),
				"a SELECT saved body keeps FORMAT's existing overload")
			require.Equal(t, "3", valueOf(t, "ordinary_format", "select format(2.5,0)"),
				"an ordinary FORMAT control is unchanged")
		})

		t.Run("alternate_write_routes_keep_write_policy", func(t *testing.T) {
			execOK(t, "drop table if exists wdel")
			execOK(t, "drop table if exists wsrc")
			execOK(t, "create table wdel(id int primary key, d decimal(10,2))")
			execOK(t, "create table wsrc(id int primary key, x int)")
			execOK(t, "insert into wdel values (1, 999.90), (2, 1.00), (3, 40.60)")
			execOK(t, "insert into wsrc values (1, 1), (2, 2), (3, 3)")
			deleteSQL := "delete wdel from wdel, wsrc where wdel.id = wsrc.id and wdel.d = cast(0x1000 as decimal(4,1))"
			// Loose: the predicate clips at the CAST's own bound, so exactly the
			// cap-matching row is deleted, the in-range and nonmatching rows
			// survive, and the retained warning code is exactly 1264.
			require.NoError(t, execMode(t, "", deleteSQL),
				"a loose multi-target DELETE clips at the cast's own bound")
			// The retained warning surface for these write routes is the direct
			// @@warning_count read - the engine resets it on every subsequent
			// statement and SHOW WARNINGS enumerates no rows for them (both
			// observed in the phase receipts) - so read it immediately after
			// the write, before the row-semantics queries. The clip warns once
			// per joined row, so the three-row join retains three warnings.
			var looseDeleteWarnings sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx, "select @@warning_count").Scan(&looseDeleteWarnings))
			require.Equal(t, "3", looseDeleteWarnings.String,
				"the loose multi-target DELETE retains the per-row clip warnings for its three joined rows")
			require.Equal(t, "2", valueOf(t, "loose_delete_survivors",
				"select count(*) from wdel"))
			require.Equal(t, "0", valueOf(t, "loose_delete_matching_row_gone",
				"select count(*) from wdel where d = 999.90"))
			// Strict: the same statement keeps the typed rejection and leaves
			// every row untouched (strict diagnostics stay separate from the
			// loose range warning above).
			strictDeleteErr := execMode(t, "STRICT_TRANS_TABLES", deleteSQL)
			require.Error(t, strictDeleteErr, "a strict multi-target DELETE keeps the typed rejection")
			var strictDeleteNum *mysql.MySQLError
			require.ErrorAs(t, strictDeleteErr, &strictDeleteNum)
			require.Equal(t, uint16(20301), strictDeleteNum.Number, "typed out-of-range rejection")
			require.Equal(t, "2", valueOf(t, "strict_delete_rows_unchanged",
				"select count(*) from wdel"))
			// INSERT ALL rides the same write conversion in a loose session,
			// storing the clipped value with exactly one 1264; strict rejects
			// without inserting.
			require.NoError(t, execMode(t, "",
				"insert all into wdel(id, d) select 9, cast(0x1000 as decimal(4,1)) as d"),
				"a loose INSERT ALL clips at the cast's own bound")
			var looseInsertAllWarnings sql.NullString
			require.NoError(t, conn.QueryRowContext(rootCtx, "select @@warning_count").Scan(&looseInsertAllWarnings))
			require.Equal(t, "1", looseInsertAllWarnings.String,
				"the loose INSERT ALL retains exactly one clip warning for its single written row")
			require.Equal(t, "999.90", valueOf(t, "insert_all_clipped_row",
				"select d from wdel where id = 9"))
			strictInsertErr := execMode(t, "STRICT_TRANS_TABLES",
				"insert all into wdel(id, d) select 10, cast(0x1000 as decimal(4,1)) as d")
			require.Error(t, strictInsertErr, "a strict INSERT ALL keeps the typed rejection")
			var strictInsertNum *mysql.MySQLError
			require.ErrorAs(t, strictInsertErr, &strictInsertNum)
			require.Equal(t, uint16(20301), strictInsertNum.Number, "typed out-of-range rejection")
			require.Equal(t, "0", valueOf(t, "strict_insert_all_not_stored",
				"select count(*) from wdel where id = 10"))
		})
	})
}

// A real catalog read, database clone, snapshot replay and physical archive
// must all retain newly authored magnitude expressions, not merely accept DDL.
func TestIssue31816PersistedAuthoringCloneAndDump(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		const src = "issue31816_authoring"
		const clone = "issue31816_authoring_clone"
		const snapshot = "issue31816_authoring_snap"
		const target = "issue31816_authoring_target"
		defer func() {
			clean, stop := context.WithTimeout(context.Background(), 60*time.Second)
			defer stop()
			for _, q := range []string{"drop snapshot if exists " + snapshot, "drop database if exists " + clone, "drop database if exists " + target, "drop database if exists " + src} {
				if _, err := conn.ExecContext(clean, q); err != nil {
					t.Errorf("cleanup %s: %v", q, err)
				}
			}
		}()
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		scalar := func(q, expected string) {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&got), q)
			require.Equal(t, expected, got, q)
		}
		exec("create database " + src)
		exec("use " + src)
		exec("create function f() returns decimal(6,4) language sql as 'select cast(0x41 as decimal(6,4))'")
		exec("create function outer_f() returns decimal(6,4) language sql as 'f()'")
		exec("create view v as select cast(b'1000001' as decimal(6,4)) as d")
		exec("create procedure p() 'begin case cast(X''41'' as decimal(6,4)) when 65.0000 then select cast(X''41'' as decimal(6,4)); else select 0; end case; end'")
		exec("create table t (id int primary key, d decimal(6,4) default (cast(x'41' as decimal(6,4))), g decimal(6,4) as (cast(b'1000001' as decimal(6,4))) stored, e decimal(6,4) default (cast(X'' as decimal(6,4))), constraint pos check(id > 0 and g = cast(x'41' as decimal(6,4))))")
		exec("insert into t(id) values(1)")
		verify := func(schema string) {
			t.Helper()
			exec("use " + schema)
			scalar("select outer_f()", "65.0000")
			scalar("select d from v", "65.0000")
			scalar("call p()", "65.0000")
			scalar("select concat(d,':',g,':',e) from t where id=1", "65.0000:65.0000:0.0000")
		}
		verify(src)
		exec("create database " + clone + " clone " + src)
		verify(clone)
		exec("insert into t(id) values(2)")
		scalar("select concat(d,':',g,':',e) from t where id=2", "65.0000:65.0000:0.0000")
		exec("use " + src)
		// CLONE deliberately rejects routines with opaque dynamic SQL
		// because their database references cannot be safely remapped.
		// Same-schema snapshot replay preserves the catalog body verbatim.
		exec("create procedure p_dynamic() 'begin prepare saved_sql from ''select cast(0x41 as decimal(6,4))''; execute saved_sql; deallocate prepare saved_sql; end'")
		scalar("call p_dynamic()", "65.0000")
		exec("create snapshot " + snapshot + " for database " + src)
		exec("drop view v")
		exec("restore database " + src + " {snapshot='" + snapshot + "'}")
		verify(src)
		scalar("call p_dynamic()", "65.0000")

		// The physical archive must carry a complete verified bound tree,
		// because the same source spelling was valid before the radix change.
		path := filepath.Join(t.TempDir(), "archive")
		exec("select mo_ctl('dn','flush','" + src + ".t')")
		exec("dump table t to '" + path + "'")
		bytes, err := os.ReadFile(filepath.Join(path, "manifest.json"))
		require.NoError(t, err)
		var manifest map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(bytes, &manifest))
		require.Equal(t, "3", string(manifest["version"]))
		require.NotEmpty(t, manifest["bound_expressions"])
		exec("create database " + target)
		exec("use " + target)
		exec("load table restored from '" + path + "'")
		scalar("select concat(d,':',g,':',e) from restored where id=1", "65.0000:65.0000:0.0000")
		exec("insert into restored(id) values(2)")
		scalar("select concat(d,':',g,':',e) from restored where id=2", "65.0000:65.0000:0.0000")
		_, err = conn.ExecContext(ctx, "insert into restored(id) values(-1)")
		require.Error(t, err, "the verified CHECK must be active after restore")
		scalar("select count(*) from restored", "2")
	})
}

// Prepared statements own the binding policy of their authoring procedure,
// even when a later EXECUTE runs outside it or builds a new plan generation.
func TestIssue31816PreparedProcedureAuthoringPolicy(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		defer func() {
			clean, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			_, err := db.ExecContext(clean, "drop database if exists issue31816_prepare")
			if err != nil {
				t.Errorf("cleanup procedure fixture: %v", err)
			}
		}()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		value := func(t *testing.T, q string) string {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&got), q)
			return got
		}
		exec(t, "create database issue31816_prepare")
		exec(t, "use issue31816_prepare")
		exec(t, "create table t(id int)")
		exec(t, "insert into t values (1)")

		t.Run("new_quoted_prepare", func(t *testing.T) {
			exec(t, "create procedure p_quoted() 'begin prepare q from ''select cast(0x41 as decimal(6,4))''; execute q; deallocate prepare q; end'")
			require.Equal(t, "65.0000", value(t, "call p_quoted()"))
			require.Equal(t, "65.0000", value(t, "select cast(0x41 as decimal(6,4))"))
		})
		t.Run("new_variable_prepare", func(t *testing.T) {
			exec(t, "create procedure p_var() 'begin set @sql = ''select cast(0x41 as decimal(6,4)) as d''; prepare v from @sql; execute v; deallocate prepare v; end'")
			require.Equal(t, "65.0000", value(t, "call p_var()"))
		})
		t.Run("new_runtime_sql_from_caller", func(t *testing.T) {
			exec(t, "create procedure p_caller() 'begin prepare caller_sql from @runtime_sql; execute caller_sql; deallocate prepare caller_sql; end'")
			exec(t, "set @runtime_sql='select cast(0b1000001 as decimal(6,4))'")
			require.Equal(t, "65.0000", value(t, "call p_caller()"))
		})
		// The released catalog stores a procedure body verbatim, without a
		// radix marker. Seed that exact record for a deterministic replay
		// regression rather than interpreting a new definition as historical.
		historical := func(t *testing.T, name, body string) {
			t.Helper()
			exec(t, "create procedure "+name+"() '"+strings.ReplaceAll(body, "'", "''")+"'")
			// Use the fixture's internal catalog executor, not client DML
			// permissions, to model the released stored row.
			result, err := testutils.GetSQLExecutor(cn).Exec(ctx,
				"update mo_catalog.mo_stored_procedure set body='"+strings.ReplaceAll(body, "'", "''")+"' where db='issue31816_prepare' and name='"+name+"'",
				executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied())
			require.NoError(t, err)
			result.Close()
			var stored string
			require.NoError(t, conn.QueryRowContext(ctx, "select body from mo_catalog.mo_stored_procedure where db='issue31816_prepare' and name=?", name).Scan(&stored))
			require.Equal(t, body, stored)
		}
		for _, tc := range []struct{ name, expr, want string }{
			{"scale_zero", "cast(0x41 as decimal(6,0))", "65"},
			{"zero_value", "cast(0x00 as decimal(6,4))", "0.0000"},
			{"zero_integer_budget", "cast(0b000 as decimal(4,4))", "0.0000"},
		} {
			t.Run(tc.name+"_retained_handle_replays_losslessly", func(t *testing.T) {
				sql := "select " + tc.expr + " as d from t"
				proc, retained, current := "p_old_"+tc.name, "retained_"+tc.name, "current_"+tc.name
				historical(t, proc, "begin prepare "+retained+" from '"+sql+"'; execute "+retained+"; end")
				require.Equal(t, tc.want, value(t, "call "+proc+"()"))
				type columnResult struct {
					value, name, dataType string
					precision, scale      int64
					precise               bool
				}
				read := func(query string) columnResult {
					rows, err := conn.QueryContext(ctx, query)
					require.NoError(t, err)
					defer rows.Close()
					cols, err := rows.ColumnTypes()
					require.NoError(t, err)
					require.Len(t, cols, 1)
					result := columnResult{name: cols[0].Name(), dataType: cols[0].DatabaseTypeName()}
					result.precision, result.scale, result.precise = cols[0].DecimalSize()
					require.True(t, rows.Next())
					require.NoError(t, rows.Scan(&result.value))
					require.False(t, rows.Next())
					require.NoError(t, rows.Err())
					return result
				}
				legacy := read("execute " + retained)
				require.Equal(t, tc.want, legacy.value)
				exec(t, "prepare "+current+" from '"+sql+"'")
				require.Equal(t, legacy, read("execute "+current))
				exec(t, "alter table t add column extra_"+tc.name+" int")
				require.Equal(t, legacy, read("execute "+retained))
				require.Equal(t, legacy, read("execute "+current))
				exec(t, "deallocate prepare "+retained)
				exec(t, "deallocate prepare "+current)
			})
		}
		t.Run("historical_handle_survives_ddl", func(t *testing.T) {
			historical(t, "p_old", "begin prepare retained from 'select cast(0x41 as decimal(6,4)) as d from t'; execute retained; end")
			require.Equal(t, "0.0065", value(t, "call p_old()"))
			require.Equal(t, "0.0065", value(t, "execute retained"))
			exec(t, "alter table t add column extra int")
			require.Equal(t, "0.0065", value(t, "execute retained"))
			exec(t, "deallocate prepare retained")
			require.Equal(t, "65.0000", value(t, "select cast(0x41 as decimal(6,4))"))
		})
		t.Run("historical_parameter_specialization", func(t *testing.T) {
			historical(t, "p_old_param", "begin prepare retained_param from 'select cast(0x41 as decimal(6,4)) where ?=1'; set @p=1; execute retained_param using @p; end")
			require.Equal(t, "0.0065", value(t, "call p_old_param()"))
			exec(t, "set @p=1")
			require.Equal(t, "0.0065", value(t, "execute retained_param using @p"))
			exec(t, "alter table t add column extra_param int")
			_, err := conn.ExecContext(ctx, "execute retained_param")
			require.Error(t, err, "wrong EXECUTE arity must not corrupt the captured policy")
			require.Equal(t, "65.0000", value(t, "select cast(0x41 as decimal(6,4))"))
			require.Equal(t, "0.0065", value(t, "execute retained_param using @p"))
			exec(t, "deallocate prepare retained_param")
		})
		t.Run("historical_parameterized_table_handle", func(t *testing.T) {
			// The prepared handle survives CALL, but the procedure's physical
			// runtime specialization must not survive its background session.
			historical(t, "p_old_table", "begin prepare retained_table from 'select cast(0x41 as decimal(6,4)) from t where id=?'; set @p=1; execute retained_table using @p; end")
			require.Equal(t, "0.0065", value(t, "call p_old_table()"))
			exec(t, "set @p=1")
			require.Equal(t, "0.0065", value(t, "execute retained_table using @p"))
			exec(t, "alter table t add column extra_table int")
			require.Equal(t, "0.0065", value(t, "execute retained_table using @p"))
			exec(t, "deallocate prepare retained_table")
		})
		t.Run("current_handle_executed_by_historical_procedure", func(t *testing.T) {
			exec(t, "prepare current_handle from 'select cast(0x41 as decimal(6,4)) from t'")
			historical(t, "p_old_execute", "begin execute current_handle; end")
			exec(t, "alter table t add column another int")
			require.Equal(t, "65.0000", value(t, "call p_old_execute()"))
			exec(t, "deallocate prepare current_handle")
			require.Equal(t, "65.0000", value(t, "select cast(0x41 as decimal(6,4))"))
		})
	})
}
