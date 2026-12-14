// Copyright 2026 Matrix Origin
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

package embed

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestOdkuSecondaryUniqueKeyUpdateEndToEnd(t *testing.T) {
	defer func() { require.NoError(t, CloseBaseClusterTests()) }()
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(t *testing.T, query string) sql.Result {
			t.Helper()
			res, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
			return res
		}
		expectErrCode := func(t *testing.T, query string, want uint16) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.Error(t, err, query)
			var me *mysql.MySQLError
			require.True(t, errors.As(err, &me), "%s: %v", query, err)
			require.Equal(t, want, me.Number, "%s: %v", query, err)
		}
		queryRows := func(t *testing.T, query string) [][]string {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			var out [][]string
			for rows.Next() {
				vals := make([]sql.NullString, len(cols))
				ptrs := make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				require.NoError(t, rows.Scan(ptrs...))
				row := make([]string, len(cols))
				for i, v := range vals {
					if v.Valid {
						row[i] = v.String
					} else {
						row[i] = "NULL"
					}
				}
				out = append(out, row)
			}
			require.NoError(t, rows.Err())
			return out
		}

		const dbName = "odku_uk_34154_e2e"
		exec(t, "drop database if exists "+dbName)
		exec(t, "create database "+dbName)
		exec(t, "use "+dbName)
		defer func() {
			cleanCtx, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			_, _ = db.ExecContext(cleanCtx, "drop database if exists "+dbName)
		}()

		t.Run("basic_and_freed_uk_reuse_and_chain_collision", func(t *testing.T) {
			exec(t, "create table t_basic (id int primary key, u int unique key, v int)")
			exec(t, "insert into t_basic values (1, 10, 1)")

			// Row 1 collides on u=10 -> updates (1, u: 10->20, v=100), freeing u=10.
			// Row 2 inserts (2, 10, 200) -> u=10 is now free -> pure INSERT!
			// Row 3 inserts (3, 20, 300) -> collides with row 1's newly claimed u=20 -> updates (1, u: 20->30, v=300)!
			exec(t, "insert into t_basic values (99, 10, 100), (2, 10, 200), (3, 20, 300) on duplicate key update u = u + 10, v = values(v)")
			require.Equal(t, [][]string{
				{"1", "30", "300"},
				{"2", "10", "200"},
			}, queryRows(t, "select id, u, v from t_basic order by id"))

			// Verify hidden unique index is consistent via point lookups on old and new keys.
			require.Equal(t, [][]string{{"2", "10"}}, queryRows(t, "select id, u from t_basic where u = 10"))
			require.Equal(t, [][]string(nil), queryRows(t, "select id, u from t_basic where u = 20"))
			require.Equal(t, [][]string{{"1", "30"}}, queryRows(t, "select id, u from t_basic where u = 30"))
		})

		t.Run("empty_primary_key_conflicts_after_insert", func(t *testing.T) {
			for _, tc := range []struct{ typ, first, second string }{
				{"varchar", "''", "''"},
				{"varbinary", "''", "''"},
				{"char", "'   '", "''"},
			} {
				t.Run(tc.typ, func(t *testing.T) {
					table := "t_empty_pk_" + tc.typ
					exec(t, "create table "+table+" (id "+tc.typ+"(8) primary key, u int unique key, v int)")
					exec(t, "insert into "+table+" values ("+tc.first+",10,100), ("+tc.second+",20,200) on duplicate key update u = values(u), v = values(v)")
					require.Equal(t, [][]string{{"20", "200"}}, queryRows(t, "select u, v from "+table))
					require.Empty(t, queryRows(t, "select id from "+table+" where u = 10"))
					require.Equal(t, [][]string{{"200"}}, queryRows(t, "select v from "+table+" where u = 20"))
				})
			}
		})

		t.Run("post_update_duplicate_strict_and_ignore", func(t *testing.T) {
			exec(t, "create table t_dup (id int primary key, u int unique key, v int)")
			exec(t, "insert into t_dup values (1, 10, 1), (2, 20, 2)")

			// Strict mode: updating id=1's u to 20 collides with id=2 -> 1062, no redirect, atomic rollback.
			expectErrCode(t, "insert into t_dup values (1, 99, 100) on duplicate key update u = 20, v = values(v)", 1062)
			require.Equal(t, [][]string{
				{"1", "10", "1"},
				{"2", "20", "2"},
			}, queryRows(t, "select id, u, v from t_dup order by id"))

			// INSERT IGNORE: first action rejected with warning, second action succeeds cleanly.
			exec(t, "insert ignore into t_dup values (1, 99, 100), (3, 30, 300) on duplicate key update u = 20, v = values(v)")
			require.Equal(t, [][]string{
				{"1", "10", "1"},
				{"2", "20", "2"},
				{"3", "30", "300"},
			}, queryRows(t, "select id, u, v from t_dup order by id"))
		})

		t.Run("restored_noop_and_composite_uk_nulls", func(t *testing.T) {
			exec(t, "create table t_comp (id int primary key, u1 int, u2 int, v int, unique key uk_u (u1, u2))")
			exec(t, "insert into t_comp values (1, 1, 10, 100), (2, 1, null, 200)")

			// Update (1, 10) -> (1, 20) -> back to (1, 10) in one batch, plus NULL transition.
			exec(t, "insert into t_comp values (1, 1, 20, 101), (1, 1, 10, 100) on duplicate key update u2 = values(u2), v = values(v)")
			require.Equal(t, [][]string{
				{"1", "1", "10", "100"},
				{"2", "1", "NULL", "200"},
			}, queryRows(t, "select id, u1, u2, v from t_comp order by id"))

			// Transition non-NULL -> NULL and insert another (1, NULL) (allowed in SQL UNIQUE).
			exec(t, "insert into t_comp values (1, 1, null, 111), (3, 1, null, 300) on duplicate key update u2 = values(u2), v = values(v)")
			require.Equal(t, [][]string{
				{"1", "1", "NULL", "111"},
				{"2", "1", "NULL", "200"},
				{"3", "1", "NULL", "300"},
			}, queryRows(t, "select id, u1, u2, v from t_comp order by id"))
		})

		t.Run("fake_pk_and_composite_pk_and_secondary_index", func(t *testing.T) {
			// Fake PK table with secondary unique key + non-unique secondary index.
			exec(t, "create table t_fake (u int unique key, s int, v int, key idx_s (s))")
			exec(t, "insert into t_fake values (10, 1, 100)")
			exec(t, "insert into t_fake values (10, 2, 200), (10, 3, 300) on duplicate key update u = u + 10, s = values(s), v = values(v)")
			require.Equal(t, [][]string{
				{"10", "3", "300"},
				{"20", "2", "200"},
			}, queryRows(t, "select u, s, v from t_fake order by u"))
			require.Equal(t, [][]string(nil), queryRows(t, "select u, s from t_fake where s = 1"))
			require.Equal(t, [][]string{{"20", "2"}}, queryRows(t, "select u, s from t_fake where s = 2"))
			require.Equal(t, [][]string{{"10", "3"}}, queryRows(t, "select u, s from t_fake where s = 3"))

			// Composite PK + secondary unique key.
			exec(t, "create table t_cpk (k1 int, k2 int, u int unique key, v int, primary key (k1, k2))")
			exec(t, "insert into t_cpk values (1, 1, 10, 100)")
			exec(t, "insert into t_cpk values (1, 1, 20, 200), (2, 2, 10, 300) on duplicate key update u = values(u), v = values(v)")
			require.Equal(t, [][]string{
				{"1", "1", "20", "200"},
				{"2", "2", "10", "300"},
			}, queryRows(t, "select k1, k2, u, v from t_cpk order by k1, k2"))
		})

		t.Run("generated_col_uk_and_correlated_subquery_and_prepare", func(t *testing.T) {
			// Generated column inside secondary UNIQUE key.
			exec(t, "create table t_gen (id int primary key, v int, g int generated always as (v * 10) stored, unique key uk_g (g))")
			exec(t, "insert into t_gen (id, v) values (1, 1)")
			exec(t, "insert into t_gen (id, v) values (1, 2), (2, 1) on duplicate key update v = values(v)")
			require.Equal(t, [][]string{
				{"1", "2", "20"},
				{"2", "1", "10"},
			}, queryRows(t, "select id, v, g from t_gen order by id"))

			// Correlated subquery inside ON DUPLICATE KEY UPDATE modifying UK.
			exec(t, "create table t_ref (k int primary key, delta int)")
			exec(t, "insert into t_ref values (1, 50), (2, 60)")
			exec(t, "create table t_corr (id int primary key, u int unique key, v int)")
			exec(t, "insert into t_corr values (1, 10, 1)")
			exec(t, "insert into t_corr values (1, 10, 2), (2, 10, 3) on duplicate key update u = u + (select delta from t_ref where t_ref.k = t_corr.id), v = values(v)")
			require.Equal(t, [][]string{
				{"1", "60", "2"},
				{"2", "10", "3"},
			}, queryRows(t, "select id, u, v from t_corr order by id"))

			// PREPARE / EXECUTE reuse across multiple executions.
			exec(t, "create table t_prep (id int primary key, u int unique key, v int)")
			exec(t, "insert into t_prep values (1, 10, 1)")
			exec(t, "prepare p_odku from 'insert into t_prep values (?, ?, ?) on duplicate key update u = ?, v = values(v)'")
			exec(t, "set @id=1, @u=10, @v=100, @nu=20")
			exec(t, "execute p_odku using @id, @u, @v, @nu")
			exec(t, "set @id=2, @u=10, @v=200, @nu=30")
			exec(t, "execute p_odku using @id, @u, @v, @nu")
			exec(t, "deallocate prepare p_odku")
			require.Equal(t, [][]string{
				{"1", "20", "100"},
				{"2", "10", "200"},
			}, queryRows(t, "select id, u, v from t_prep order by id"))
		})

		t.Run("same_txn_uncommitted_and_concurrent_rc_serialization", func(t *testing.T) {
			exec(t, "create table t_txn (id int primary key, u int unique key, v int)")
			exec(t, "begin")
			exec(t, "insert into t_txn values (1, 10, 1)")
			exec(t, "insert into t_txn values (99, 10, 2), (2, 10, 3) on duplicate key update u = u + 10, v = values(v)")
			exec(t, "commit")
			require.Equal(t, [][]string{
				{"1", "20", "2"},
				{"2", "10", "3"},
			}, queryRows(t, "select id, u, v from t_txn order by id"))

			// Two concurrent RC connections updating u on the same row must serialize cleanly.
			exec(t, "create table t_conc (id int primary key, u int unique key, v int)")
			exec(t, "insert into t_conc values (1, 100, 0)")
			var wg sync.WaitGroup
			errs := make([]error, 2)
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					c, cErr := db.Conn(ctx)
					if cErr != nil {
						errs[worker] = cErr
						return
					}
					defer c.Close()
					if _, cErr = c.ExecContext(ctx, "use "+dbName); cErr != nil {
						errs[worker] = cErr
						return
					}
					for step := 0; step < 5; step++ {
						if _, cErr = c.ExecContext(ctx, "insert into t_conc values (1, 999, 1) on duplicate key update u = u + 1, v = v + 1"); cErr != nil {
							errs[worker] = cErr
							return
						}
					}
				}(i)
			}
			wg.Wait()
			require.NoError(t, errs[0])
			require.NoError(t, errs[1])
			require.Equal(t, [][]string{{"1", "110", "10"}}, queryRows(t, "select id, u, v from t_conc order by id"))
		})

		t.Run("phase1_explicit_not_supported_gates", func(t *testing.T) {
			// Partitioned table gate.
			exec(t, "create table t_part (id int primary key, u int unique key) partition by key(id) partitions 2")
			_, err := conn.ExecContext(ctx, "insert into t_part values (1, 10) on duplicate key update u = 20")
			require.Error(t, err)
			require.Contains(t, err.Error(), "partitioned")

			// Float UK gate.
			exec(t, "create table t_flt (id int primary key, u double unique key)")
			_, err = conn.ExecContext(ctx, "insert into t_flt values (1, 1.5) on duplicate key update u = 2.5")
			require.Error(t, err)
			require.Contains(t, err.Error(), "float/double")

			// Foreign key gate: rejected when foreign_key_checks=1, allowed when 0,
			// including PREPARE/EXECUTE toggle across foreign_key_checks changes.
			exec(t, "create table t_parent (p int primary key)")
			exec(t, "insert into t_parent values (1)")
			exec(t, "create table t_child (id int primary key, p int, u int unique key, foreign key (p) references t_parent(p))")
			exec(t, "insert into t_child values (1, 1, 10)")
			_, err = conn.ExecContext(ctx, "insert into t_child values (1, 1, 10) on duplicate key update u = 20")
			require.Error(t, err)
			require.Contains(t, err.Error(), "foreign-key")

			exec(t, "set foreign_key_checks = 0")
			exec(t, "prepare p_fk from 'insert into t_child values (?, 1, ?) on duplicate key update u = ?'")
			exec(t, "set @id=1, @u=10, @nu=20")
			exec(t, "execute p_fk using @id, @u, @nu")
			require.Equal(t, [][]string{{"1", "1", "20"}}, queryRows(t, "select id, p, u from t_child order by id"))

			exec(t, "set foreign_key_checks = 1")
			_, err = conn.ExecContext(ctx, "execute p_fk using @id, @u, @nu")
			require.Error(t, err)
			require.Contains(t, err.Error(), "foreign-key")
			exec(t, "deallocate prepare p_fk")
		})

		t.Run("last_insert_id_and_on_update_timestamp_and_constraints", func(t *testing.T) {
			// LAST_INSERT_ID() + ON UPDATE CURRENT_TIMESTAMP + no-op preservation.
			exec(t, "create table t_meta (id bigint auto_increment primary key, u int unique key, v int, ts timestamp(6) default '2000-01-01 00:00:00.000000' on update current_timestamp(6))")
			exec(t, "insert into t_meta (u, v) values (10, 1)")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "select last_insert_id()"))
			// No-op UPDATE on UK: ts must stay unchanged.
			exec(t, "insert into t_meta (u, v) values (10, 1) on duplicate key update u = 10, v = 1")
			require.Equal(t, [][]string{{"1", "10", "1", "1"}}, queryRows(t, "select id, u, v, ts = '2000-01-01 00:00:00.000000' from t_meta"))
			// Real UK change: ts must advance.
			exec(t, "insert into t_meta (u, v) values (10, 2) on duplicate key update u = 20, v = values(v)")
			require.Equal(t, [][]string{{"1", "20", "2", "1"}}, queryRows(t, "select id, u, v, ts > '2000-01-01 00:00:00.000000' from t_meta"))
			// Fresh INSERT allocates next auto_increment id and surfaces via LAST_INSERT_ID().
			exec(t, "insert into t_meta (u, v) values (10, 3) on duplicate key update u = 30, v = values(v)")
			rows := queryRows(t, "select id, u, v from t_meta order by id")
			require.Len(t, rows, 2)
			require.Equal(t, rows[1][0], queryRows(t, "select last_insert_id()")[0][0])

			// CHECK constraint violation under strict mode and INSERT IGNORE.
			exec(t, "create table t_chk (id int primary key, u int unique key, v int, check (u > 0))")
			exec(t, "insert into t_chk values (1, 10, 1)")
			_, err := conn.ExecContext(ctx, "insert into t_chk values (1, 99, 2) on duplicate key update u = -5, v = values(v)")
			require.Error(t, err)
			require.Equal(t, [][]string{{"1", "10", "1"}}, queryRows(t, "select id, u, v from t_chk order by id"))

			exec(t, "insert ignore into t_chk values (1, 99, 2), (2, 20, 3) on duplicate key update u = -5, v = values(v)")
			require.Equal(t, [][]string{
				{"1", "10", "1"},
				{"2", "20", "3"},
			}, queryRows(t, "select id, u, v from t_chk order by id"))

			// NOT NULL violation under strict mode rolls back atomically.
			exec(t, "create table t_nn (id int primary key, u int unique key, v int not null)")
			exec(t, "insert into t_nn values (1, 10, 1)")
			_, err = conn.ExecContext(ctx, "insert into t_nn values (1, 10, 2) on duplicate key update u = 20, v = null")
			require.Error(t, err)
			require.Equal(t, [][]string{{"1", "10", "1"}}, queryRows(t, "select id, u, v from t_nn order by id"))
		})

		t.Run("self_select_char_pad_space_collation_explain_fulltext_and_si_conflict", func(t *testing.T) {
			// Self-referencing INSERT INTO t SELECT ... FROM t ON DUPLICATE KEY UPDATE u = ...
			exec(t, "create table t_self (id int primary key, u int unique key, v int)")
			exec(t, "insert into t_self values (1, 10, 1), (2, 20, 2)")
			exec(t, "insert into t_self select id, u, v + 100 from t_self order by id on duplicate key update u = u + 100, v = values(v)")
			require.Equal(t, [][]string{
				{"1", "110", "101"},
				{"2", "120", "102"},
			}, queryRows(t, "select id, u, v from t_self order by id"))

			// CHAR PAD SPACE secondary UNIQUE key update & reuse.
			exec(t, "create table t_char (id int primary key, u char(6) unique key, v int)")
			exec(t, "insert into t_char values (1, 'abc', 1)")
			exec(t, "insert into t_char values (9, 'abc   ', 2), (2, 'abc', 3) on duplicate key update u = 'def', v = values(v)")
			require.Equal(t, [][]string{
				{"1", "def", "2"},
				{"2", "abc", "3"},
			}, queryRows(t, "select id, u, v from t_char order by id"))

			// EXPLAIN and EXPLAIN FORMAT=JSON render ODKU_OVERLAY cleanly.
			expRows := queryRows(t, "explain insert into t_self values (1, 110, 9) on duplicate key update u = u + 1")
			require.NotEmpty(t, expRows)
			expJSON := queryRows(t, "explain format=json insert into t_self values (1, 110, 9) on duplicate key update u = u + 1")
			require.NotEmpty(t, expJSON)

			// Table with FULLTEXT irregular index + secondary UNIQUE key updated together.
			exec(t, "set experimental_fulltext_index = 1")
			exec(t, "create table t_ft_uk (id int primary key, u int unique key, body text)")
			exec(t, "create fulltext index ft_body on t_ft_uk(body)")
			exec(t, "insert into t_ft_uk values (1, 10, 'hello world')")
			exec(t, "insert into t_ft_uk values (9, 10, 'alpha beta'), (2, 10, 'fresh doc') on duplicate key update u = 20, body = values(body)")
			require.Equal(t, [][]string{
				{"1", "20", "alpha beta"},
				{"2", "10", "fresh doc"},
			}, queryRows(t, "select id, u, body from t_ft_uk order by id"))
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "select id from t_ft_uk where match(body) against('alpha') order by id"))
			require.Equal(t, [][]string(nil), queryRows(t, "select id from t_ft_uk where match(body) against('hello') order by id"))
			require.Equal(t, [][]string{{"2"}}, queryRows(t, "select id from t_ft_uk where match(body) against('fresh') order by id"))

			// SI concurrent write-write conflict: Txn1 starts SI, Txn2 commits update to u,
			// Txn1 tries ODKU updating u -> gets clean WW conflict without corruption.
			exec(t, "create table t_si (id int primary key, u int unique key, v int)")
			exec(t, "insert into t_si values (1, 10, 1)")

			c1, err := db.Conn(ctx)
			require.NoError(t, err)
			defer c1.Close()
			c2, err := db.Conn(ctx)
			require.NoError(t, err)
			defer c2.Close()
			_, err = c1.ExecContext(ctx, "use "+dbName)
			require.NoError(t, err)
			_, err = c2.ExecContext(ctx, "use "+dbName)
			require.NoError(t, err)

			_, err = c1.ExecContext(ctx, "set session transaction isolation level repeatable read")
			require.NoError(t, err)
			_, err = c1.ExecContext(ctx, "begin")
			require.NoError(t, err)
			// Pin Txn1's snapshot before Txn2 writes.
			var cnt int
			require.NoError(t, c1.QueryRowContext(ctx, "select count(*) from t_si").Scan(&cnt))
			require.Equal(t, 1, cnt)

			_, err = c2.ExecContext(ctx, "update t_si set u = 20, v = 2 where id = 1")
			require.NoError(t, err)

			_, err = c1.ExecContext(ctx, "insert into t_si values (1, 99, 3) on duplicate key update u = 30, v = 3")
			require.Error(t, err, "SI transaction must detect WW conflict against committed writer")
			_, _ = c1.ExecContext(ctx, "rollback")

			require.Equal(t, [][]string{{"1", "20", "2"}}, queryRows(t, "select id, u, v from t_si order by id"))
		})

		t.Run("bvt_affected_cases_exact_results", func(t *testing.T) {
			expectErrMsg := func(t *testing.T, query string, wantSubstr string) {
				t.Helper()
				_, err := conn.ExecContext(ctx, query)
				require.Error(t, err, query)
				var me *mysql.MySQLError
				require.True(t, errors.As(err, &me), "%s: %v", query, err)
				require.Equal(t, wantSubstr, me.Message, "%s: full err=%v", query, err)
			}

			// 1. last_insert_id_hidden_pk.sql (li_p1)
			exec(t, "drop table if exists li_p1")
			exec(t, "create table li_p1(pk int primary key, `__mo_fake_pk_col` bigint unsigned auto_increment unique key, v int default 0)")
			exec(t, "insert into li_p1(pk) values(10)")
			exec(t, "insert into li_p1(pk, v) values(10, 1) on duplicate key update v = values(v)")
			exec(t, "insert into li_p1(pk, v) values(11, 2) on duplicate key update v = values(v)")
			exec(t, "insert into li_p1(pk, `__mo_fake_pk_col`, v) values(12, 100, 3) on duplicate key update v = values(v)")
			exec(t, "insert into li_p1(pk, `__mo_fake_pk_col`, v) values(11, 3, 2) on duplicate key update v = values(v)")
			exec(t, "insert into li_p1(pk, v) values(10, 9) on duplicate key update `__mo_fake_pk_col` = 999")
			require.Equal(t, [][]string{
				{"10", "999", "1"},
				{"11", "3", "2"},
				{"12", "100", "3"},
			}, queryRows(t, "select pk, `__mo_fake_pk_col`, v from li_p1 order by pk"))

			// 2. generated_column.sql section 45 (t43_odku_generated_unique)
			exec(t, "drop table if exists t43_odku_generated_unique")
			exec(t, `create table t43_odku_generated_unique (id int primary key, doc json, kind varchar(20) generated always as (doc ->> '$.kind') stored, payload int, unique key uk_kind(kind))`)
			exec(t, `insert into t43_odku_generated_unique (id, doc, payload) values (1, '{"kind":"alpha"}', 10), (2, '{"kind":"beta"}', 20)`)
			expectErrMsg(t, `insert into t43_odku_generated_unique (id, doc, payload) values (3, '{"kind":"alpha"}', 30) on duplicate key update doc = json_set(doc, '$.kind', 'beta')`,
				"Duplicate entry 'beta' for key 'kind'")
			require.Equal(t, [][]string{
				{"1", "alpha", "10"},
				{"2", "beta", "20"},
			}, queryRows(t, "select id, kind, payload from t43_odku_generated_unique order by id"))
			require.Equal(t, [][]string{
				{"1", "alpha"},
				{"2", "beta"},
			}, queryRows(t, "select id, kind from t43_odku_generated_unique force index (uk_kind) order by id"))
			exec(t, `insert into t43_odku_generated_unique (id, doc, payload) values (1, '{"kind":"alpha"}', 99) on duplicate key update payload = values(payload)`)
			exec(t, `insert into t43_odku_generated_unique (id, doc, payload) values (1, '{"kind":"gamma"}', 111), (2, '{"kind":"delta"}', 222) on duplicate key update doc = values(doc)`)
			require.Equal(t, [][]string{
				{"1", "gamma", "99"},
				{"2", "delta", "20"},
			}, queryRows(t, "select id, kind, payload from t43_odku_generated_unique order by id"))
			// Row 2 is now 'delta', so updating row 1 to 'beta' succeeds cleanly.
			exec(t, `update t43_odku_generated_unique set doc = json_set(doc, '$.kind', 'beta') where id = 1`)
			require.Equal(t, [][]string{
				{"1", "beta", "99"},
				{"2", "delta", "20"},
			}, queryRows(t, "select id, kind, payload from t43_odku_generated_unique order by id"))

			// 3. insert_duplicate.sql (indup_err_02, indup_err_04, indup_err_05)
			exec(t, "DROP TABLE IF EXISTS indup_err_02")
			exec(t, "CREATE TABLE indup_err_02(id INT, email VARCHAR(50), name VARCHAR(20), UNIQUE KEY uk_email_27 (email))")
			exec(t, `SET @idxsql = CONCAT("SELECT COUNT(*) FROM `+"`"+`", (SELECT DISTINCT index_table_name FROM mo_catalog.mo_indexes WHERE name = 'uk_email_27'), "`+"`"+`")`)
			exec(t, "PREPARE check_idx FROM @idxsql")
			exec(t, "INSERT INTO indup_err_02 VALUES (1, 'user@example.com', 'user1')")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "EXECUTE check_idx"))
			exec(t, "INSERT INTO indup_err_02 VALUES (2, 'user@example.com', 'user2') ON DUPLICATE KEY UPDATE email = 'newemail@example.com', name = VALUES(name)")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "EXECUTE check_idx"))
			exec(t, "INSERT INTO indup_err_02 VALUES (3, 'user@example.com', 'user3') ON DUPLICATE KEY UPDATE email = VALUES(email)")
			require.Equal(t, [][]string{{"2"}}, queryRows(t, "EXECUTE check_idx"))

			exec(t, "DROP TABLE IF EXISTS indup_err_04")
			exec(t, "CREATE TABLE indup_err_04(id INT, col1 VARCHAR(20), col2 VARCHAR(20), value INT, UNIQUE KEY uk_cols_29 (col1, col2))")
			exec(t, `SET @idxsql = CONCAT("SELECT COUNT(*) FROM `+"`"+`", (SELECT DISTINCT index_table_name FROM mo_catalog.mo_indexes WHERE name = 'uk_cols_29'), "`+"`"+`")`)
			exec(t, "PREPARE check_idx FROM @idxsql")
			exec(t, "INSERT INTO indup_err_04 VALUES (1, 'a', 'b', 100)")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "EXECUTE check_idx"))
			exec(t, "INSERT INTO indup_err_04 VALUES (2, 'a', 'b', 200) ON DUPLICATE KEY UPDATE col1 = 'updated', value = VALUES(value)")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "EXECUTE check_idx"))
			exec(t, "INSERT INTO indup_err_04 VALUES (3, 'a', 'b', 300) ON DUPLICATE KEY UPDATE col2 = 'updated', value = VALUES(value)")
			require.Equal(t, [][]string{{"2"}}, queryRows(t, "EXECUTE check_idx"))
			exec(t, "INSERT INTO indup_err_04 VALUES (4, 'a', 'b', 400) ON DUPLICATE KEY UPDATE col1 = VALUES(col1), col2 = VALUES(col2)")
			require.Equal(t, [][]string{{"2"}}, queryRows(t, "EXECUTE check_idx"))

			exec(t, "DROP TABLE IF EXISTS indup_err_05")
			exec(t, "CREATE TABLE indup_err_05(id INT PRIMARY KEY, email VARCHAR(50), name VARCHAR(20), value INT, UNIQUE KEY uk_email_30 (email))")
			exec(t, `SET @idxsql = CONCAT("SELECT COUNT(*) FROM `+"`"+`", (SELECT DISTINCT index_table_name FROM mo_catalog.mo_indexes WHERE name = 'uk_email_30'), "`+"`"+`")`)
			exec(t, "PREPARE check_idx FROM @idxsql")
			exec(t, "INSERT INTO indup_err_05 VALUES (1, 'user@example.com', 'user1', 100)")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "EXECUTE check_idx"))
			expectErrMsg(t, "INSERT INTO indup_err_05 VALUES (1, 'other@example.com', 'user2', 200) ON DUPLICATE KEY UPDATE id = id + 10",
				"unsupported DML: update primary key on duplicate")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "EXECUTE check_idx"))
			exec(t, "INSERT INTO indup_err_05 VALUES (2, 'user@example.com', 'user3', 300) ON DUPLICATE KEY UPDATE email = 'new@example.com'")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "EXECUTE check_idx"))
			expectErrMsg(t, "INSERT INTO indup_err_05 VALUES (1, 'test@example.com', 'user4', 400) ON DUPLICATE KEY UPDATE id = id + 10, email = VALUES(email)",
				"unsupported DML: update primary key on duplicate")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, "EXECUTE check_idx"))

			// 4. on_duplicate_key.sql (fake-pk unique t1, indup_00, real-pk+uk t1)
			exec(t, "drop table if exists bvt_t1")
			exec(t, "create table bvt_t1(a int unique key, b int)")
			exec(t, "insert into bvt_t1 values (1,1)")
			exec(t, "insert into bvt_t1 values (1,11), (2,22), (3,33) on duplicate key update a=a+1,b=100")
			require.Equal(t, [][]string{{"4", "100"}}, queryRows(t, "select * from bvt_t1"))
			exec(t, "delete from bvt_t1")
			exec(t, "insert into bvt_t1 values (1,1),(3,3)")
			expectErrMsg(t, "insert into bvt_t1 values (1,2),(2,22) on duplicate key update a=a+1",
				"Duplicate entry '3' for key 'a'")
			exec(t, "delete from bvt_t1")
			exec(t, "insert into bvt_t1 values (1,1),(3,3)")
			expectErrMsg(t, "insert into bvt_t1 values (1,2),(2,22),(3,33) on duplicate key update a=a+1",
				"Duplicate entry '3' for key 'a'")

			exec(t, "drop table if exists indup_00")
			exec(t, "CREATE TABLE indup_00(`id` INT UNSIGNED,`act_name` VARCHAR(20) NOT NULL,`spu_id` VARCHAR(30) NOT NULL,`uv` BIGINT NOT NULL,`update_time` date default '2020-10-10',unique key idx_act_name_spu_id (act_name,spu_id))")
			exec(t, "insert into indup_00 values (1,'beijing','001',1,'2021-01-03'),(2,'shanghai','002',2,'2022-09-23'),(3,'guangzhou','003',3,'2022-09-23')")
			exec(t, "insert into indup_00 values (6,'shanghai','002',21,'1999-09-23'),(7,'guangzhou','003',31,'1999-09-23') on duplicate key update `act_name`=VALUES(`act_name`), `spu_id`=VALUES(`spu_id`), `uv`=VALUES(`uv`)")
			require.Equal(t, [][]string{
				{"1", "beijing", "001", "1", "2021-01-03"},
				{"2", "shanghai", "002", "21", "2022-09-23"},
				{"3", "guangzhou", "003", "31", "2022-09-23"},
			}, queryRows(t, "select * from indup_00 order by id"))

			exec(t, "drop table if exists bvt_t2")
			exec(t, "create table bvt_t2(a int primary key, b int unique key)")
			exec(t, "insert into bvt_t2 values (1,1),(2,2),(3,3)")
			expectErrMsg(t, "insert into bvt_t2 values (1,20) on duplicate key update b = b + 1",
				"Duplicate entry '2' for key 'b'")
		})

		t.Run("issue34154_modern_bvt_exact_results", func(t *testing.T) {
			// Use clientFoundRows=true to match mo-tester's JDBC CLIENT_FOUND_ROWS mode.
			foundDSN := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/%s?clientFoundRows=true", cn.GetServiceConfig().CN.Frontend.Port, dbName)
			fdb, err := sql.Open("mysql", foundDSN)
			require.NoError(t, err)
			defer fdb.Close()
			fconn, err := fdb.Conn(ctx)
			require.NoError(t, err)
			defer fconn.Close()

			fexec := func(q string) {
				t.Helper()
				_, err := fconn.ExecContext(ctx, q)
				require.NoError(t, err, q)
			}
			fexpectErr := func(q, want string) {
				t.Helper()
				_, err := fconn.ExecContext(ctx, q)
				require.Error(t, err, q)
				var me *mysql.MySQLError
				require.True(t, errors.As(err, &me), "%s: %v", q, err)
				require.Equal(t, want, me.Message, "%s: full=%v", q, err)
			}
			fquery := func(q string) [][]string {
				t.Helper()
				rows, err := fconn.QueryContext(ctx, q)
				require.NoError(t, err, q)
				defer rows.Close()
				cols, err := rows.Columns()
				require.NoError(t, err)
				var out [][]string
				for rows.Next() {
					vals := make([]sql.NullString, len(cols))
					ptrs := make([]any, len(cols))
					for i := range vals {
						ptrs[i] = &vals[i]
					}
					require.NoError(t, rows.Scan(ptrs...))
					row := make([]string, len(cols))
					for i, v := range vals {
						if v.Valid {
							row[i] = v.String
						} else {
							row[i] = "NULL"
						}
					}
					out = append(out, row)
				}
				require.NoError(t, rows.Err())
				return out
			}

			fexec("drop table if exists t_odku_uk_34154")
			fexec("create table t_odku_uk_34154 (id int primary key, u int unique key, v int)")
			fexec("insert into t_odku_uk_34154 values (1, 10, 1)")
			fexec("insert into t_odku_uk_34154 values (99, 10, 100), (2, 10, 200), (3, 20, 300) on duplicate key update u = u + 10, v = values(v)")
			require.Equal(t, [][]string{{"5"}}, fquery("select row_count()"))
			require.Equal(t, [][]string{{"1", "30", "300"}, {"2", "10", "200"}}, fquery("select id, u, v from t_odku_uk_34154 order by id"))
			require.Equal(t, [][]string{{"2", "10"}}, fquery("select id, u from t_odku_uk_34154 where u = 10"))
			require.Equal(t, [][]string(nil), fquery("select id, u from t_odku_uk_34154 where u = 20"))
			require.Equal(t, [][]string{{"1", "30"}}, fquery("select id, u from t_odku_uk_34154 where u = 30"))

			fexpectErr("insert into t_odku_uk_34154 values (1, 99, 999) on duplicate key update u = 10, v = values(v)", "Duplicate entry '10' for key 'u'")
			require.Equal(t, [][]string{{"1", "30", "300"}, {"2", "10", "200"}}, fquery("select id, u, v from t_odku_uk_34154 order by id"))
			fexec("insert ignore into t_odku_uk_34154 values (1, 99, 999), (4, 40, 400) on duplicate key update u = 10, v = values(v)")
			require.Equal(t, [][]string{{"1", "30", "300"}, {"2", "10", "200"}, {"4", "40", "400"}}, fquery("select id, u, v from t_odku_uk_34154 order by id"))

			fexec("drop table if exists t_odku_uk_comp_34154")
			fexec("create table t_odku_uk_comp_34154 (id int primary key, u1 int, u2 int, v int, unique key uk_u (u1, u2))")
			fexec("insert into t_odku_uk_comp_34154 values (1, 1, 10, 100), (2, 1, null, 200)")
			fexec("insert into t_odku_uk_comp_34154 values (1, 1, 20, 101), (1, 1, 10, 100) on duplicate key update u2 = values(u2), v = values(v)")
			require.Equal(t, [][]string{{"4"}}, fquery("select row_count()"))
			require.Equal(t, [][]string{{"1", "1", "10", "100"}, {"2", "1", "NULL", "200"}}, fquery("select id, u1, u2, v from t_odku_uk_comp_34154 order by id"))
			fexec("insert into t_odku_uk_comp_34154 values (1, 1, null, 111), (3, 1, null, 300) on duplicate key update u2 = values(u2), v = values(v)")
			require.Equal(t, [][]string{{"1", "1", "NULL", "111"}, {"2", "1", "NULL", "200"}, {"3", "1", "NULL", "300"}}, fquery("select id, u1, u2, v from t_odku_uk_comp_34154 order by id"))

			fexec("drop table if exists t_odku_uk_ref_34154")
			fexec("create table t_odku_uk_ref_34154 (k int primary key, delta int)")
			fexec("insert into t_odku_uk_ref_34154 values (1, 50)")
			fexec("insert into t_odku_uk_34154 values (1, 30, 500), (5, 30, 600) on duplicate key update u = u + (select delta from t_odku_uk_ref_34154 where k = t_odku_uk_34154.id), v = values(v)")
			require.Equal(t, [][]string{{"1", "80", "500"}, {"2", "10", "200"}, {"4", "40", "400"}, {"5", "30", "600"}}, fquery("select id, u, v from t_odku_uk_34154 order by id"))
			fexec("prepare p_odku_uk_34154 from 'insert into t_odku_uk_34154 values (?, ?, ?) on duplicate key update u = ?, v = values(v)'")
			fexec("set @p_id=2, @p_u=10, @p_v=222, @p_nu=15")
			fexec("execute p_odku_uk_34154 using @p_id, @p_u, @p_v, @p_nu")
			fexec("set @p_id=6, @p_u=10, @p_v=666, @p_nu=25")
			fexec("execute p_odku_uk_34154 using @p_id, @p_u, @p_v, @p_nu")
			fexec("deallocate prepare p_odku_uk_34154")
			require.Equal(t, [][]string{{"1", "80", "500"}, {"2", "15", "222"}, {"4", "40", "400"}, {"5", "30", "600"}, {"6", "10", "666"}}, fquery("select id, u, v from t_odku_uk_34154 order by id"))

			fexec("drop table if exists t_odku_uk_part_34154")
			fexec("create table t_odku_uk_part_34154 (id int primary key, u int unique key) partition by key(id) partitions 2")
			fexpectErr("insert into t_odku_uk_part_34154 values (1, 10) on duplicate key update u = 20", "not supported: ON DUPLICATE KEY UPDATE modifying secondary unique key on partitioned table")
			fexec("drop table t_odku_uk_part_34154")

			fexec("drop table if exists t_odku_uk_flt_34154")
			fexec("create table t_odku_uk_flt_34154 (id int primary key, u double unique key)")
			fexpectErr("insert into t_odku_uk_flt_34154 values (1, 1.5) on duplicate key update u = 2.5", "not supported: ON DUPLICATE KEY UPDATE modifying secondary unique key with float/double key")
			fexec("drop table t_odku_uk_flt_34154")

			fexec("drop table if exists t_odku_uk_fk_c_34154")
			fexec("drop table if exists t_odku_uk_fk_p_34154")
			fexec("create table t_odku_uk_fk_p_34154 (p int primary key)")
			fexec("insert into t_odku_uk_fk_p_34154 values (1)")
			fexec("create table t_odku_uk_fk_c_34154 (id int primary key, p int, u int unique key, foreign key (p) references t_odku_uk_fk_p_34154(p))")
			fexec("insert into t_odku_uk_fk_c_34154 values (1, 1, 10)")
			fexpectErr("insert into t_odku_uk_fk_c_34154 values (1, 1, 10) on duplicate key update u = 20", "not supported: ON DUPLICATE KEY UPDATE modifying secondary unique key on foreign-key table")
			fexec("set foreign_key_checks = 0")
			fexec("insert into t_odku_uk_fk_c_34154 values (1, 1, 10) on duplicate key update u = 20")
			require.Equal(t, [][]string{{"1", "1", "20"}}, fquery("select id, p, u from t_odku_uk_fk_c_34154 order by id"))
			fexec("set foreign_key_checks = 1")
		})

		t.Run("persisted_uppercase_nonfirst_pk_and_row_alias", func(t *testing.T) {
			// Primary key is non-first (col 1) AND uppercase ("MyPK").
			// Pad column (col 0) has disjoint values (999/888) so mistaking col 0 for PK during
			// persisted block pruning would prune out the block and miss the existing row.
			exec(t, "drop table if exists t_upper_pk")
			exec(t, "create table t_upper_pk (pad int, MyPK int primary key, UKey int unique key, Val int)")
			exec(t, "insert into t_upper_pk values (999, 1, 10, 100), (888, 2, 20, 200)")

			// Force flush base table to object storage so block-filter pruning exercises getColDefByName.
			_ = queryRows(t, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.t_upper_pk')", dbName))

			// 1. Direct PK collision on persisted uppercase non-first PK (MyPK=1 -> UKey: 10->110, freeing 10),
			//    followed by reusing freed UKey=10 for MyPK=3.
			exec(t, "insert into t_upper_pk values (111, 1, 99, 101), (222, 3, 10, 300) on duplicate key update UKey = UKey + 100, Val = values(Val)")
			require.Equal(t, [][]string{
				{"999", "1", "110", "101"},
				{"888", "2", "20", "200"},
				{"222", "3", "10", "300"},
			}, queryRows(t, "select pad, MyPK, UKey, Val from t_upper_pk order by MyPK"))

			// 2. UK collision reverse-looking up persisted uppercase non-first PK (UKey=20 -> MyPK=2).
			exec(t, "insert into t_upper_pk values (333, 9, 20, 202) on duplicate key update UKey = 220, Val = values(Val)")
			require.Equal(t, [][]string{
				{"999", "1", "110", "101"},
				{"888", "2", "220", "202"},
				{"222", "3", "10", "300"},
			}, queryRows(t, "select pad, MyPK, UKey, Val from t_upper_pk order by MyPK"))

			// 3. MySQL 8 INSERT ... AS row_alias syntax with secondary UK update on main.
			exec(t, "insert into t_upper_pk values (444, 1, 777, 404), (555, 4, 110, 505) as new_row on duplicate key update UKey = new_row.UKey, Val = new_row.Val")
			require.Equal(t, [][]string{
				{"999", "1", "777", "404"},
				{"888", "2", "220", "202"},
				{"222", "3", "10", "300"},
				{"555", "4", "110", "505"},
			}, queryRows(t, "select pad, MyPK, UKey, Val from t_upper_pk order by MyPK"))
		})
	})
}
