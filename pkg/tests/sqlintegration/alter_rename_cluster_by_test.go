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

package sqlintegration

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestAlterRenameCompositeClusterBy(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn := testutils.RequireCN(t, c, 0)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		db := testutils.OpenCN(t, cn)
		defer db.Close()
		conn := testutils.RequireConn(t, ctx, db)
		defer conn.Close()
		const schema = "alter_rename_clusterby"
		testutils.RequireExec(t, ctx, conn, "create database "+schema)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		exec := func(sql string) {
			t.Helper()
			testutils.RequireExec(t, ctx, conn, sql)
		}
		type physicalColumn struct {
			pos, seq int
			typ      []byte
			cluster  int
		}
		hiddenKey := func(name string) (key string, meta physicalColumn) {
			t.Helper()
			err := conn.QueryRowContext(ctx, `select attname, attnum, attr_seqnum, atttyp, attr_is_clusterby
				from mo_catalog.mo_columns where att_database=? and att_relname=?
				and att_is_hidden=1 and attr_is_clusterby=1`, schema, name).
				Scan(&key, &meta.pos, &meta.seq, &meta.typ, &meta.cluster)
			require.NoError(t, err)
			require.True(t, strings.HasPrefix(key, catalog.PrefixCBColName), key)
			return
		}
		type row struct {
			a int
			b string
			c int
		}
		checkRows := func(sql string, want ...row) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, sql)
			require.NoError(t, err)
			defer rows.Close()
			var got []row
			for rows.Next() {
				var r row
				require.NoError(t, rows.Scan(&r.a, &r.b, &r.c))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, want, got, sql)
		}

		exec("use " + schema)
		exec("create table keyed (a int, b varchar(12), c int, key idx_b(b)) cluster by(a,b)")
		exec("insert into keyed values(2,'old-b',20),(1,'old-a',10)")
		originalName, originalMeta := hiddenKey("keyed")

		exec("alter table keyed rename column a to first_a")
		firstName, firstMeta := hiddenKey("keyed")
		require.NotEqual(t, originalName, firstName)
		require.Equal(t, originalMeta, firstMeta)
		checkRows("select * from keyed order by first_a", row{1, "old-a", 10}, row{2, "old-b", 20})

		exec("alter table keyed rename column b to second_b")
		secondName, secondMeta := hiddenKey("keyed")
		require.NotEqual(t, firstName, secondName)
		require.Equal(t, originalMeta, secondMeta)
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, `select count(*) from mo_catalog.mo_columns
			where att_database=? and att_relname='keyed' and attname in (?,?)`,
			schema, originalName, firstName).Scan(&count))
		require.Zero(t, count)
		var indexedColumn string
		require.NoError(t, conn.QueryRowContext(ctx, `select column_name from information_schema.statistics
			where table_schema=? and table_name='keyed' and index_name='idx_b' and seq_in_index=1`,
			schema).Scan(&indexedColumn))
		require.Equal(t, "second_b", indexedColumn)

		// A failure after a valid first clause must not publish a partial rename.
		_, err := conn.ExecContext(ctx, "alter table keyed rename column first_a to spare, rename column second_b to c")
		var sqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &sqlErr)
		require.EqualValues(t, 1060, sqlErr.Number)
		checkRows("select first_a, second_b, c from keyed order by first_a", row{1, "old-a", 10}, row{2, "old-b", 20})

		exec("alter table keyed rename column first_a to temp_a, rename column temp_a to final_a, rename column c to final_c")
		exec("alter table keyed rename column second_b to SECOND_B")
		exec("insert into keyed values(3,'new',30)")
		checkRows("select final_a, second_b, final_c from keyed order by final_a",
			row{1, "old-a", 10}, row{2, "old-b", 20}, row{3, "new", 30})
		var tableName, ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "show create table keyed").Scan(&tableName, &ddl))
		require.Equal(t, "keyed", tableName)
		require.Regexp(t, "(?i)cluster by\\s*\\(\x60?final_a\x60?,\\s*\x60?second_b\x60?\\)", ddl)
		replaySQL := strings.Replace(ddl, "`keyed`", "`replay`", 1)
		require.NotEqual(t, ddl, replaySQL)
		exec(replaySQL)
		exec("insert into replay values(4,'replay',40)")
		checkRows("select final_a, second_b, final_c from replay", row{4, "replay", 40})
		exec("truncate table keyed")
		checkRows("select * from keyed")
		exec("insert into keyed values(5,'truncated',50)")
		checkRows("select final_a, second_b, final_c from keyed", row{5, "truncated", 50})

		exec("create table ordinary (a int, b varchar(12), c int)")
		exec("create table single_key (a int, b varchar(12), c int) cluster by(a)")
		for _, table := range []string{"ordinary", "single_key"} {
			exec("insert into " + table + " values(6,'control',60)")
			exec("alter table " + table + " rename column a to renamed_a")
			checkRows("select renamed_a, b, c from "+table, row{6, "control", 60})
		}
		exec("create table copy_key (a int, b varchar(12), c int, d int) cluster by(a,b,c)")
		exec("insert into copy_key values(7,'copy',70,71)")
		exec("alter table copy_key algorithm=copy, drop column c, rename column b to renamed_b")
		checkRows("select a, renamed_b, d from copy_key", row{7, "copy", 71})
	})
}

func TestAlterRenameCompositeClusterByInTransaction(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn := testutils.RequireCN(t, c, 0)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		db := testutils.OpenCN(t, cn)
		defer db.Close()
		writer := testutils.RequireConn(t, ctx, db)
		defer writer.Close()
		reader := testutils.RequireConn(t, ctx, db)
		defer reader.Close()
		const schema = "txn_rename_clusterby"
		testutils.RequireExec(t, ctx, writer, "create database "+schema)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)

		type keyMeta struct {
			name     string
			pos, seq int
			typ      []byte
		}
		readKey := func(t *testing.T, q interface {
			QueryRowContext(context.Context, string, ...any) *sql.Row
		}, table string) (meta keyMeta) {
			t.Helper()
			err := q.QueryRowContext(ctx, `select attname, attnum, attr_seqnum, atttyp
				from mo_catalog.mo_columns where att_database=? and att_relname=?
				and att_is_hidden=1 and attr_is_clusterby=1`, schema, table).
				Scan(&meta.name, &meta.pos, &meta.seq, &meta.typ)
			require.NoError(t, err)
			return
		}

		for _, tc := range []struct {
			name, alter, first, second string
			rollback                   bool
		}{
			{"single", "rename column a to x", "x", "b", false},
			{"distinct", "rename column a to x, rename column b to y", "x", "y", false},
			{"repeated", "rename column a to mid_a, rename column mid_a to x", "x", "b", false},
			{"reuse", "rename column a to tmp, rename column b to a, rename column tmp to b", "b", "a", false},
			{"rolled_back", "rename column a to x, rename column b to y", "x", "y", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := schema + ".keyed_" + tc.name
				tableName := "keyed_" + tc.name
				tx, err := writer.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer tx.Rollback()
				testutils.RequireExec(t, ctx, tx, "create table "+table+" (a int, b varchar(12)) cluster by(a,b)")
				testutils.RequireExec(t, ctx, tx, "insert into "+table+" values(11,'before')")
				before := readKey(t, tx, tableName)
				require.Equal(t, util.BuildCompositeClusterByColumnName([]string{"a", "b"}), before.name)

				testutils.RequireExec(t, ctx, tx, "alter table "+table+" "+tc.alter)
				testutils.RequireExec(t, ctx, tx, "insert into "+table+" values(12,'after')")
				expected := before
				expected.name = util.BuildCompositeClusterByColumnName([]string{tc.first, tc.second})
				if tc.rollback {
					require.Equal(t, expected, readKey(t, tx, tableName))
					require.NoError(t, tx.Rollback())
					var count int
					require.NoError(t, reader.QueryRowContext(ctx, `select count(*) from mo_catalog.mo_columns
						where att_database=? and att_relname=?`, schema, tableName).Scan(&count))
					require.Zero(t, count)
					_, err := reader.ExecContext(ctx, "select * from "+table)
					var sqlErr *mysql.MySQLError
					require.ErrorAs(t, err, &sqlErr)
					require.EqualValues(t, 1146, sqlErr.Number)
					return
				}

				require.NoError(t, tx.Commit())
				require.Equal(t, expected, readKey(t, reader, tableName))
				var count int
				require.NoError(t, reader.QueryRowContext(ctx, `select count(*) from mo_catalog.mo_columns
					where att_database=? and att_relname=? and attname=?`,
					schema, tableName, before.name).Scan(&count))
				require.Zero(t, count)
				rows, err := reader.QueryContext(ctx, "select "+tc.first+","+tc.second+" from "+table+" order by "+tc.first)
				require.NoError(t, err)
				defer rows.Close()
				var got []string
				for rows.Next() {
					var a int
					var b string
					require.NoError(t, rows.Scan(&a, &b))
					require.Equal(t, 11+len(got), a)
					got = append(got, b)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []string{"before", "after"}, got)
			})
		}
	})
}
