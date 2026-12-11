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

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// TestIssue28349AutoIncrementPublicPaths exercises the three public paths added
// by the auto-increment session/provenance work: one multi-statement COM_QUERY,
// ordered INSERT IGNORE candidate reuse, and REPLACE LAST_INSERT_ID reporting.
// The name refers to the PR; the covered issues are #28237, #28238 and #28239.
func TestIssue28349AutoIncrementPublicPaths(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		dbName := testutils.GetDatabaseName(t)
		dsn := fmt.Sprintf(
			"dump:111@tcp(127.0.0.1:%d)/?multiStatements=true",
			cn.GetServiceConfig().CN.Frontend.Port,
		)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoErrorf(t, err, "exec failed: %s", statement)
		}
		queryInt64Rows := func(t *testing.T, statement string, columns int) [][]int64 {
			t.Helper()
			rows, err := conn.QueryContext(ctx, statement)
			require.NoErrorf(t, err, "query failed: %s", statement)
			defer rows.Close()
			var result [][]int64
			for rows.Next() {
				values := make([]int64, columns)
				dest := make([]any, columns)
				for i := range values {
					dest[i] = &values[i]
				}
				require.NoError(t, rows.Scan(dest...))
				result = append(result, values)
			}
			require.NoError(t, rows.Err())
			return result
		}
		queryInt64 := func(t *testing.T, statement string) int64 {
			t.Helper()
			var value int64
			require.NoError(t, conn.QueryRowContext(ctx, statement).Scan(&value))
			return value
		}
		queryOtherInt64Rows := func(t *testing.T, otherConn *sql.Conn, statement string, columns int) [][]int64 {
			t.Helper()
			rows, err := otherConn.QueryContext(ctx, statement)
			require.NoErrorf(t, err, "query failed on CN1: %s", statement)
			defer rows.Close()
			var result [][]int64
			for rows.Next() {
				values := make([]int64, columns)
				dest := make([]any, columns)
				for i := range values {
					dest[i] = &values[i]
				}
				require.NoError(t, rows.Scan(dest...))
				result = append(result, values)
			}
			require.NoError(t, rows.Err())
			return result
		}
		assertAutoIncrementSeries := func(t *testing.T, rows [][]int64, source string) {
			t.Helper()
			require.Len(t, rows, 3, "%s must return all generated rows", source)
			for i, row := range rows {
				require.Equal(t, int64(i+1), row[1], "%s must preserve inserted values", source)
				require.Equal(t, int64(3), row[0]%4, "%s IDs must follow offset 3 with increment 4", source)
				if i > 0 {
					require.Equal(t, int64(4), row[0]-rows[i-1][0], "%s IDs must be one increment apart", source)
				}
			}
		}

		exec(t, fmt.Sprintf("create database `%s`", dbName))
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			_, _ = conn.ExecContext(cleanupCtx, fmt.Sprintf("drop database if exists `%s`", dbName))
		}()
		exec(t, fmt.Sprintf("use `%s`", dbName))
		exec(t, "set auto_increment_increment = 1")
		exec(t, "set auto_increment_offset = 1")

		exec(t, "create table ai_multi(id bigint auto_increment primary key, v int)")
		// The SET statements and INSERT must share one COM_QUERY. Separate
		// Exec calls would not exercise frontend statement snapshot refresh.
		exec(t, "set auto_increment_increment = 3; set auto_increment_offset = 2; insert into ai_multi(v) values (1), (2), (3)")
		require.Equal(t, [][]int64{{2, 1}, {5, 2}, {8, 3}},
			queryInt64Rows(t, "select id, v from ai_multi order by id", 2))
		exec(t, "drop table ai_multi")

		exec(t, "set auto_increment_increment = 1")
		exec(t, "set auto_increment_offset = 1")
		exec(t, "create table ai_ignore(id bigint auto_increment primary key, uk int unique, v int)")
		exec(t, "insert into ai_ignore(uk, v) values (10, 0)")
		exec(t, "insert ignore into ai_ignore(uk, v) values (20, 1), (10, 2), (30, 3)")
		require.Equal(t, [][]int64{{1, 10}, {2, 20}, {3, 30}},
			queryInt64Rows(t, "select id, uk from ai_ignore order by id", 2))
		require.Equal(t, int64(2), queryInt64(t, "select last_insert_id()"),
			"INSERT IGNORE must publish the first accepted generated candidate")
		exec(t, "drop table ai_ignore")

		t.Run("negative_manual_before_future_positive", func(t *testing.T) {
			defer func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cleanupCancel()
				_, err := conn.ExecContext(cleanupCtx, "set auto_increment_increment = 1")
				require.NoError(t, err)
			}()
			for _, increment := range []int{1, 3} {
				exec(t, fmt.Sprintf("set auto_increment_increment = %d", increment))
				for _, verb := range []string{"insert", "insert ignore"} {
					exec(t, "create table ai_signed(id bigint auto_increment primary key, uk int unique)")
					exec(t, verb+" into ai_signed values(-1,10),(NULL,20),(100,30),(NULL,40)")
					last := int64(101)
					if increment == 3 {
						last = 103
					}
					require.Equal(t, [][]int64{{-1, 10}, {1, 20}, {100, 30}, {last, 40}},
						queryInt64Rows(t, "select id,uk from ai_signed order by uk", 2))
					require.Equal(t, int64(1), queryInt64(t, "select last_insert_id()"))
					exec(t, "drop table ai_signed")
				}
			}
		})

		for _, tc := range []struct {
			name, definition, rows string
		}{
			{"composite", "a varchar(10), b int, unique key uk(a,b)", "('ab1',1),('ab1',1),('ab2',2)"},
			{"prefix", "a varchar(10), b int, unique key uk(a(2))", "('ab1',1),('ab2',1),('cd1',2)"},
			{"check", "a varchar(10), b int check(b > 0), unique key uk(a,b)", "('ab1',1),('ab1',1),('ab2',2)"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "create table ai_aux(id bigint auto_increment primary key, "+tc.definition+")")
				defer exec(t, "drop table ai_aux")
				exec(t, "insert ignore into ai_aux(a,b) values "+tc.rows)
				require.Equal(t, [][]int64{{1, 1}, {2, 2}}, queryInt64Rows(t, "select id,b from ai_aux order by id", 2))
				require.Equal(t, int64(1), queryInt64(t, "select last_insert_id()"))
				// Lookup by the UK, not only a base-table scan, must see final PKs.
				require.Equal(t, [][]int64{{1, 1}}, queryInt64Rows(t, "select id,b from ai_aux where a='ab1' and b=1", 2))
				exec(t, "update ai_aux set b=3 where id=2")
				require.Equal(t, [][]int64{{1, 1}, {2, 3}}, queryInt64Rows(t, "select id,b from ai_aux order by id", 2))
				stmt, err := conn.PrepareContext(ctx, "insert ignore into ai_aux(a,b) values (?,?)")
				require.NoError(t, err)
				defer stmt.Close()
				_, err = stmt.ExecContext(ctx, "xy1", 4)
				require.NoError(t, err)
				_, err = stmt.ExecContext(ctx, "xy1", 4)
				require.NoError(t, err)
				require.Equal(t, int64(3), queryInt64(t, "select count(*) from ai_aux"))
			})
		}

		t.Run("irregular_indexes_final_image", func(t *testing.T) {
			exec(t, "create table ai_irregular(id bigint auto_increment primary key, uk int, g int check(g>=0), body varchar(100), unique key uq(uk,g), index mi using master(body), fulltext fi(body))")
			defer exec(t, "drop table ai_irregular")
			exec(t, "insert ignore into ai_irregular(uk,g,body) values (1,0,'alpha'),(1,0,'beta'),(2,0,'gamma')")
			require.Equal(t, [][]int64{{1, 1}, {2, 2}}, queryInt64Rows(t, "select id,uk from ai_irregular order by id", 2))
			require.Equal(t, int64(1), queryInt64(t, "select last_insert_id()"))
			assertIndexed := func(token string, ids [][]int64) {
				t.Helper()
				require.Equal(t, ids, queryInt64Rows(t, "select id from ai_irregular where match(body) against('"+token+"' in boolean mode) order by id", 1))
				require.Equal(t, ids, queryInt64Rows(t, "select id from ai_irregular force index(mi) where body='"+token+"' order by id", 1))
			}
			assertIndexed("gamma", [][]int64{{2}})
			assertIndexed("beta", nil)

			// Inspect postings too: an orphan can be invisible to the join today
			// and become a false positive when that PK is explicitly inserted later.
			var tableID uint64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='ai_irregular'", strings.ToLower(dbName)).Scan(&tableID))
			var postings string
			require.NoError(t, conn.QueryRowContext(ctx,
				"select index_table_name from mo_catalog.mo_indexes where table_id=? and name='fi' limit 1", tableID).Scan(&postings))
			require.Equal(t, [][]int64{{1}, {2}}, queryInt64Rows(t, "select distinct doc_id from `"+postings+"` order by doc_id", 1))
			assertNoRejectedPostings := func() {
				t.Helper()
				require.Zero(t, queryInt64(t, "select count(*) from `"+postings+"` where word in ('beta','rejected','rollback','failed')"))
			}
			assertNoRejectedPostings()
			exec(t, "insert ignore into ai_irregular(uk,g,body) values (1,0,'rejected'),(4,-1,'rejected')")
			exec(t, "insert ignore into ai_irregular(uk,g,body) select uk,g,body from ai_irregular where false")
			require.Equal(t, int64(2), queryInt64(t, "select count(*) from ai_irregular"))
			assertNoRejectedPostings()

			stmt, err := conn.PrepareContext(ctx, "insert ignore into ai_irregular(uk,g,body) values (?,0,?)")
			require.NoError(t, err)
			defer stmt.Close()
			_, err = stmt.ExecContext(ctx, 3, "delta")
			require.NoError(t, err)
			_, err = stmt.ExecContext(ctx, 3, "rejected")
			require.NoError(t, err)
			assertIndexed("delta", queryInt64Rows(t, "select id from ai_irregular where uk=3", 1))
			assertNoRejectedPostings()

			exec(t, "begin")
			defer exec(t, "rollback")
			exec(t, "insert ignore into ai_irregular(uk,g,body) values (4,0,'rollback')")
			assertIndexed("rollback", queryInt64Rows(t, "select id from ai_irregular where uk=4", 1))
			exec(t, "rollback")
			assertIndexed("rollback", nil)
			_, err = conn.ExecContext(ctx, "insert into ai_irregular(uk,g,body) values (1,0,'failed')")
			require.Error(t, err)
			assertNoRejectedPostings()
			exec(t, "delete from ai_irregular where uk=2")
			assertIndexed("gamma", nil)
			exec(t, "update ai_irregular set body='updated' where uk=1")
			assertIndexed("alpha", nil)
			assertIndexed("updated", [][]int64{{1}})
		})

		t.Run("irregular_ivf_final_image", func(t *testing.T) {
			exec(t, "set experimental_ivf_index=1")
			exec(t, "create table ai_irregular_ivf(id bigint auto_increment primary key, uk int unique, v vecf32(3))")
			defer exec(t, "drop table ai_irregular_ivf")
			exec(t, "create index vi using ivfflat on ai_irregular_ivf(v) lists=1 op_type 'vector_l2_ops'")
			exec(t, "insert ignore into ai_irregular_ivf(uk,v) values (1,'[1,0,0]'),(1,'[0,0,1]'),(2,'[0,1,0]')")
			require.Equal(t, [][]int64{{1, 1}, {2, 2}}, queryInt64Rows(t, "select id,uk from ai_irregular_ivf order by id", 2))
			var entryTable string
			require.NoError(t, conn.QueryRowContext(ctx,
				"select index_table_name from mo_catalog.mo_indexes where name='vi' and algo_table_type='entries' and table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='ai_irregular_ivf')", strings.ToLower(dbName)).Scan(&entryTable))
			// Compare hidden entries with base rows, not just a top-K query that
			// could fall back to a table scan on an untrained, initially empty index.
			require.Equal(t, [][]int64{{1}, {2}}, queryInt64Rows(t, "select __mo_index_pri_col from `"+entryTable+"` order by __mo_index_pri_col", 1))
			require.Equal(t, int64(2), queryInt64(t, "select count(*) from `"+entryTable+"` e join ai_irregular_ivf b on e.__mo_index_pri_col=b.id where l2_distance(e.__mo_index_centroid_fk_entry,b.v)=0"))
		})

		t.Run("irregular_multi_batch", func(t *testing.T) {
			exec(t, "create table ai_irregular_batch(id bigint auto_increment primary key, uk bigint unique, body varchar(16), index mi using master(body), fulltext fi(body))")
			defer exec(t, "drop table ai_irregular_batch")
			// More than two accepted execution batches exercise shared-SINK
			// fanout/backpressure as well as candidate retention across batches.
			exec(t, "insert ignore into ai_irregular_batch(uk,body) select (result+1) div 2, if(result%2=1,'kept','rejected') from generate_series(1,40000) g order by result")
			require.Equal(t, [][]int64{{20000, 1, 20000}}, queryInt64Rows(t, "select count(*),min(id),max(id) from ai_irregular_batch", 3))
			require.Zero(t, queryInt64(t, "select count(*) from ai_irregular_batch where id<>uk or body<>'kept'"))
			require.Equal(t, int64(20000), queryInt64(t, "select count(*) from ai_irregular_batch where match(body) against('kept' in boolean mode)"))
			require.Equal(t, int64(20000), queryInt64(t, "select count(*) from ai_irregular_batch force index(mi) where body='kept'"))
			require.Zero(t, queryInt64(t, "select count(*) from ai_irregular_batch where match(body) against('rejected' in boolean mode)"))
			var postings string
			require.NoError(t, conn.QueryRowContext(ctx,
				"select index_table_name from mo_catalog.mo_indexes where name='fi' and table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='ai_irregular_batch') limit 1", strings.ToLower(dbName)).Scan(&postings))
			require.Equal(t, int64(20000), queryInt64(t, "select count(distinct doc_id) from `"+postings+"`"))
			require.Zero(t, queryInt64(t, "select count(*) from `"+postings+"` p left join ai_irregular_batch b on p.doc_id=b.id where b.id is null or p.word='rejected'"))
		})

		// Non-reordering controls exercise single-key DEDUP with both real and
		// hidden primary keys. Its accepted row is not the join's first child.
		for _, tc := range []struct{ keyDef, indexDef, hint, match string }{
			{"primary key", "fulltext fi(body)", "", "match(body) against('%s' in boolean mode)"},
			{"unique", "index mi using master(body)", "force index(mi)", "body='%s'"},
		} {
			t.Run("irregular_"+tc.keyDef, func(t *testing.T) {
				exec(t, "create table ai_irregular_control(k bigint "+tc.keyDef+", body varchar(100), "+tc.indexDef+")")
				defer exec(t, "drop table ai_irregular_control")
				exec(t, "insert ignore into ai_irregular_control values (1,'alpha'),(1,'beta'),(2,'gamma')")
				require.Equal(t, [][]int64{{1}, {2}}, queryInt64Rows(t, "select k from ai_irregular_control order by k", 1))
				require.Equal(t, [][]int64{{2}}, queryInt64Rows(t, "select k from ai_irregular_control "+tc.hint+" where "+fmt.Sprintf(tc.match, "gamma"), 1))
				require.Empty(t, queryInt64Rows(t, "select k from ai_irregular_control "+tc.hint+" where "+fmt.Sprintf(tc.match, "beta"), 1))
			})
		}

		exec(t, "create table ai_replace(id bigint auto_increment primary key, uk int unique, v int)")
		exec(t, "insert into ai_replace(uk, v) values (10, 1)")
		exec(t, "replace into ai_replace(uk, v) values (10, 2)")
		require.Equal(t, [][]int64{{2, 10, 2}},
			queryInt64Rows(t, "select id, uk, v from ai_replace order by id", 3))
		require.Equal(t, int64(2), queryInt64(t, "select last_insert_id()"),
			"REPLACE must publish the generated replacement key")
		exec(t, "drop table ai_replace")

		t.Run("replace_protocol_id", func(t *testing.T) {
			checkOK := func(result sql.Result, wantRows, wantID int64) {
				t.Helper()
				rows, err := result.RowsAffected()
				require.NoError(t, err)
				require.Equal(t, wantRows, rows)
				id, err := result.LastInsertId()
				require.NoError(t, err)
				require.Equal(t, wantID, id)
			}
			checkQuery := func(statement string, wantRows, wantID int64) {
				t.Helper()
				result, err := conn.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
				checkOK(result, wantRows, wantID)
			}
			sessionID := func(want int64) {
				t.Helper()
				require.Equal(t, want, queryInt64(t, "select last_insert_id()"))
			}

			exec(t, "create table ai_replace_seed(id bigint auto_increment primary key, v int) auto_increment=777")
			exec(t, "insert into ai_replace_seed(v) values (1)")
			sessionID(777)
			exec(t, "create table ai_replace_ok(id bigint auto_increment primary key, uk int unique, v int check(v>=0))")
			checkQuery("replace into ai_replace_ok values (9, 10, 1)", 1, 9)
			checkQuery("replace into ai_replace_ok set id=9, uk=10, v=2", 2, 9)
			sessionID(777)

			stmt, err := conn.PrepareContext(ctx, "replace into ai_replace_ok(id, uk, v) values (?, ?, ?)")
			require.NoError(t, err)
			defer stmt.Close()
			for _, id := range []int64{9, 38} {
				result, err := stmt.ExecContext(ctx, id, 10, id)
				require.NoError(t, err)
				checkOK(result, 2, id)
				sessionID(777)
			}
			require.Equal(t, [][]int64{{38, 10, 38}},
				queryInt64Rows(t, "select id, uk, v from ai_replace_ok where uk=10", 3))

			checkQuery("replace into ai_replace_ok values (100, 20, 1), ((select 3), 30, 2)", 2, 3)
			checkQuery("replace into ai_replace_ok values (-3, 40, 1)", 1, -3)
			sessionID(777)

			exec(t, "create table ai_replace_source(id bigint primary key, uk int)")
			exec(t, "insert into ai_replace_source values (88, 61), (13, 62)")
			checkQuery("replace into ai_replace_ok select id, uk, 1 from ai_replace_source order by id asc", 2, 88)
			checkQuery("replace into ai_replace_ok select id, uk, 2 from ai_replace_source order by id desc", 4, 13)
			sessionID(777)

			// Both source and ordered output cross the generate_series batch
			// boundary. The lowest value arrives in the final batch.
			exec(t, "create table ai_replace_batch(id bigint auto_increment primary key)")
			checkQuery("replace into ai_replace_batch select result from generate_series(1, 8193) g order by result desc", 8193, 1)
			require.Equal(t, [][]int64{{8193, 1, 8193}}, queryInt64Rows(t,
				"select count(*), min(id), max(id) from ai_replace_batch", 3))
			sessionID(777)

			checkQuery("replace into ai_replace_ok values (NULL, 70, 1), (2, 71, 2)", 2, 101)
			sessionID(101)
			checkQuery("replace into ai_replace_ok values (7, 72, 1), (NULL, 73, 2)", 2, 102)
			sessionID(102)
			require.Equal(t, [][]int64{{101, 70}, {2, 71}, {7, 72}, {102, 73}},
				queryInt64Rows(t, "select id, uk from ai_replace_ok where uk between 70 and 73 order by uk", 2))

			exec(t, "create table ai_replace_hidden(uk int unique)")
			checkQuery("replace into ai_replace_hidden values (1)", 1, 0)
			exec(t, "create table ai_replace_hidden_user(id bigint auto_increment unique, v int)")
			checkQuery("replace into ai_replace_hidden_user values (23, 1)", 1, 23)
			sessionID(102)

			exec(t, "set @replace_saved_sql_mode = @@sql_mode")
			func() {
				exec(t, "set sql_mode = 'NO_AUTO_VALUE_ON_ZERO'")
				defer exec(t, "set sql_mode = @replace_saved_sql_mode")
				checkQuery("replace into ai_replace_ok values (77, 74, 1), (0, 75, 2)", 2, 0)
				require.Equal(t, int64(0), queryInt64(t, "select id from ai_replace_ok where uk=75"))
				sessionID(102)
			}()

			_, err = conn.ExecContext(ctx, "replace into ai_replace_ok values (38, 10, -1), (202, 99, 1)")
			require.Error(t, err)
			require.Equal(t, [][]int64{{38, 10, 38}}, queryInt64Rows(t,
				"select id, uk, v from ai_replace_ok where uk in (10,99) order by uk", 3))
			checkQuery("replace into ai_replace_ok select id, uk, v from ai_replace_ok where false", 0, 0)
			checkQuery("replace into ai_replace_ok values (45, 45, 1); replace into ai_replace_ok select id, uk, v from ai_replace_ok where false", 0, 0)
			sessionID(102)

			internal := testutils.GetSQLExecutor(cn)
			result, err := internal.Exec(ctx, "replace into ai_replace_ok values (48, 10, 48), (46, 46, 46)",
				executor.Options{}.WithDatabase(dbName))
			require.NoError(t, err)
			defer result.Close()
			require.Equal(t, uint64(3), result.AffectedRows)
			require.Equal(t, uint64(46), result.LastInsertID)

			exec(t, "create table ai_replace_multiple(grp int primary key, first_id int auto_increment, second_id int auto_increment)")
			checkQuery("replace into ai_replace_multiple(second_id, grp, first_id) values (80, 1, 7)", 1, 7)
			sessionID(102)
			checkQuery("replace into ai_replace_multiple(second_id, grp, first_id) values (NULL, 2, 11)", 1, 81)
			sessionID(81)
			require.Equal(t, [][]int64{{1, 7, 80}, {2, 11, 81}},
				queryInt64Rows(t, "select grp, first_id, second_id from ai_replace_multiple order by grp", 3))

			exec(t, "create table ai_replace_visible_name(pk int primary key, `__mo_fake_pk_col` bigint unsigned auto_increment unique)")
			checkQuery("replace into ai_replace_visible_name values (1, 9223372036854775808)", 1, -1<<63)
			var visibleID uint64
			require.NoError(t, conn.QueryRowContext(ctx, "select `__mo_fake_pk_col` from ai_replace_visible_name where pk=1").Scan(&visibleID))
			require.Equal(t, uint64(1)<<63, visibleID)
			sessionID(81)
		})

		// Two explicit CN endpoints: another writer owns a different range but
		// must honor its own series, independent of the creating session.
		exec(t, "set auto_increment_increment=3; set auto_increment_offset=2")
		exec(t, "create table ai_remote(id bigint auto_increment primary key, v int)")
		defer exec(t, "drop table ai_remote")
		exec(t, "set auto_increment_increment=1; set auto_increment_offset=1")
		exec(t, "insert into ai_remote(v) values (0)")
		require.Equal(t, int64(1), queryInt64(t, "select id from ai_remote"))
		cn1, err := c.GetCNService(1)
		require.NoError(t, err)
		other, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true",
			cn1.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer other.Close()
		other.SetMaxOpenConns(1)
		otherConn, err := other.Conn(ctx)
		require.NoError(t, err)
		defer otherConn.Close()
		_, err = otherConn.ExecContext(ctx, fmt.Sprintf("use `%s`", dbName))
		require.NoError(t, err)
		insertResult, err := otherConn.ExecContext(ctx,
			"set auto_increment_increment=4; set auto_increment_offset=3; insert into ai_remote(v) values (1),(2),(3)")
		require.NoError(t, err)
		writerAffectedRows, err := insertResult.RowsAffected()
		require.NoError(t, err)

		// Freshness-sacrificing mode does not promise that an independent CN0
		// transaction immediately sees a CN1 commit. Preserve that first read
		// as diagnostics, without treating a stale snapshot as a data-loss bug.
		// Scan nullable aggregates so an empty result still leaves useful evidence.
		var immediateCount, immediateMinMod, immediateSpan sql.NullInt64
		err = conn.QueryRowContext(ctx,
			"select count(*), min(id)%4, max(id)-min(id) from ai_remote where v>0").
			Scan(&immediateCount, &immediateMinMod, &immediateSpan)
		require.NoError(t, err)
		immediateCN0Rows := queryInt64Rows(t,
			"select id, v from ai_remote where v>0 order by id", 2)
		writerCN1Rows := queryOtherInt64Rows(t, otherConn,
			"select id, v from ai_remote where v>0 order by id", 2)
		t.Logf("cross-CN auto-increment diagnostic: CN1 affected_rows=%d, immediate CN0 aggregate=(count:%+v,min(id)%%4:%+v,max-min:%+v), immediate CN0 rows=%v, CN1 rows=%v",
			writerAffectedRows, immediateCount, immediateMinMod, immediateSpan, immediateCN0Rows, writerCN1Rows)

		// Wait for the writer CN's latest committed timestamp to be applied on
		// CN0 before asserting cross-CN visibility. The helper uses a bounded
		// timestamp wait; no scheduler delay or polling is involved.
		writerCommitTS := cn1.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
		require.False(t, writerCommitTS.IsEmpty(), "CN1 must publish the autocommit timestamp")
		testutils.WaitLogtailApplied(t, writerCommitTS, cn)

		require.Equal(t, int64(3), writerAffectedRows)
		assertAutoIncrementSeries(t, writerCN1Rows, "CN1 writer session")
		cn0RowsAfterApply := queryInt64Rows(t,
			"select id, v from ai_remote where v>0 order by id", 2)
		assertAutoIncrementSeries(t, cn0RowsAfterApply, "CN0 after logtail apply")
		require.Equal(t, [][]int64{{3, 3, 8}}, queryInt64Rows(t,
			"select count(*), min(id)%4, max(id)-min(id) from ai_remote where v>0", 3))
		require.Equal(t, int64(4), queryInt64(t, "select count(distinct id) from ai_remote"))
	})
}
