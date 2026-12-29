// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package embed

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUnicodeCIIndexCoveringUsesOriginalValues(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const database = "unicode_ci_index_covering"
		exec := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		exec("CREATE DATABASE " + database)
		defer func() {
			_, err := conn.ExecContext(ctx, "DROP DATABASE "+database)
			require.NoError(t, err)
		}()
		exec("USE " + database)
		exec("CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(40) COLLATE utf8mb4_unicode_ci NOT NULL, UNIQUE KEY ux_s(s))")
		exec("INSERT INTO t VALUES (1, 'Café'), (2, 'zebra'), (3, 'Zorro')")

		read := func(query string) (string, []string) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			columns, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, columns, 1)
			var values []string
			for rows.Next() {
				var value string
				require.NoError(t, rows.Scan(&value))
				values = append(values, value)
			}
			require.NoError(t, rows.Err())
			return columns[0].DatabaseTypeName(), values
		}

		// The base scan is independent of the encoded index values.
		plainType, plainValues := read("SELECT s FROM t ORDER BY s")
		require.Equal(t, "VARCHAR", plainType)
		require.ElementsMatch(t, []string{"Café", "zebra", "Zorro"}, plainValues)
		forcedType, forcedValues := read("SELECT s FROM t FORCE INDEX FOR ORDER BY (ux_s) ORDER BY s")
		require.Equal(t, plainType, forcedType)
		require.Equal(t, plainValues, forcedValues)
	})
}

func TestPadSpaceTextWeights(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(q string) { t.Helper(); _, err := conn.ExecContext(ctx, q); require.NoError(t, err, q) }
		exec("create database pad_space_8 default character set utf8mb4 collate utf8mb4_general_ci")
		defer conn.ExecContext(ctx, "drop database pad_space_8")
		exec("use pad_space_8")
		t.Run("column_charset_overrides_inherited_default", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create table col_defaults(a varchar(8), b varchar(8) character set utf8mb4, c varchar(8) collate utf8mb4_bin, d varchar(8) character set utf8mb4 collate utf8mb4_general_ci)")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "insert into col_defaults values('a ','a ','a ','a ')")
			require.NoError(t, err)
			var a, b, c, d int
			require.NoError(t, conn.QueryRowContext(ctx, "select a='A',b='A',c='A',d='A' from col_defaults").Scan(&a, &b, &c, &d))
			require.Equal(t, []int{1, 0, 0, 1}, []int{a, b, c, d})
			rows, err := conn.QueryContext(ctx, "show full columns from col_defaults")
			require.NoError(t, err)
			defer rows.Close()
			got := make(map[string]string)
			for rows.Next() {
				var field, collation string
				var discard any
				require.NoError(t, rows.Scan(&field, &discard, &collation, &discard, &discard, &discard, &discard, &discard, &discard))
				got[field] = collation
			}
			require.NoError(t, rows.Err())
			require.Equal(t, map[string]string{
				"a": "utf8mb4_general_ci", "b": "utf8mb4_bin", "c": "utf8mb4_bin", "d": "utf8mb4_general_ci",
			}, got)
		})
		exec("set names utf8mb4 collate utf8mb4_general_ci")
		var inside, outside int
		var unknown sql.NullInt64
		require.NoError(t, conn.QueryRowContext(ctx, "select 'A ' between 'a' and 'a', 'A ' not between 'a' and 'a', 'A ' between null and 'a'").Scan(&inside, &outside, &unknown))
		require.Equal(t, 1, inside)
		require.Zero(t, outside)
		require.False(t, unknown.Valid)
		exec("create table descending_key(v varchar(32), unique key uk(v desc)) collate utf8mb4_general_ci")
		exec("insert into descending_key values('A ')")
		_, err = conn.ExecContext(ctx, "insert into descending_key values('a')")
		require.ErrorContains(t, err, "1062")
		exec("create table t(id int primary key,v varchar(32),b varchar(32) collate utf8mb4_bin)")
		exec("insert into t values(1,'a ','a '),(2,'A','A'),(3,'a','a')")
		var n, distinct, bin int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),count(distinct v),count(distinct b) from t where v=?", "a").Scan(&n, &distinct, &bin))
		require.Equal(t, []int{3, 1, 2}, []int{n, distinct, bin})
		exec("create table u(id int primary key,v varchar(32)) collate utf8mb4_general_ci")
		exec("insert into u values(1,'café '),(2,null),(3,null)")
		exec("create unique index uk on u(v)")
		_, err = conn.ExecContext(ctx, "insert into u values(4,'CAFE')")
		require.ErrorContains(t, err, "1062")
		exec("update u set v='y' where id=1")
		exec("insert into u values(4,'CAFE')")
		exec("delete from u where id=4")
		exec("insert into u values(5,'café ')")
		require.NoError(t, conn.QueryRowContext(ctx, "select id from u where v='CAFE'").Scan(&n))
		require.Equal(t, 5, n)
		exec("create table bin_t(v varchar(10) unique) collate utf8mb4_bin")
		exec("insert into bin_t values('A '),('a')")
		exec("alter table bin_t modify v varchar(20)")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from bin_t where v='A'").Scan(&n))
		require.Equal(t, 1, n)

		for _, tc := range []struct{ table, key, alter, col string }{
			{"add_first", "", "add unique key uk(k), modify k varchar(16) collate utf8mb4_unicode_ci, algorithm=inplace", "k"},
			{"modify_first", "", "modify k varchar(16) collate utf8mb4_unicode_ci, add unique key uk(k), algorithm=inplace", "k"},
			{"rename_key", "", "modify k varchar(16) collate utf8mb4_unicode_ci, rename column k to s, add unique key uk(s)", "s"},
			{"change_key", ", unique key uk(k)", "change k v varchar(8) collate utf8mb4_unicode_ci, add column g bool as (v='ss') stored", "v"},
		} {
			t.Run("final_unique_"+tc.table, func(t *testing.T) {
				run := func(sql string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, sql)
					require.NoError(t, err, sql)
				}
				run("create table " + tc.table + "(id int primary key,k varchar(8) collate utf8mb4_general_ci" + tc.key + ")")
				run("insert into " + tc.table + " values(1,'ß')")
				run("alter table " + tc.table + " " + tc.alter)
				var id int
				require.NoError(t, conn.QueryRowContext(ctx, "select id from "+tc.table+" where "+tc.col+"='ss'").Scan(&id))
				require.Equal(t, 1, id)
				if tc.col == "v" {
					var generated int
					require.NoError(t, conn.QueryRowContext(ctx, "select g from "+tc.table).Scan(&generated))
					require.Equal(t, 1, generated)
				}
				_, err := conn.ExecContext(ctx, "insert into "+tc.table+"(id,"+tc.col+") values(2,'ss')")
				require.ErrorContains(t, err, "1062")
			})
		}

		t.Run("modify_inherited_plain", func(t *testing.T) {
			run := func(sql string) {
				t.Helper()
				_, err := conn.ExecContext(ctx, sql)
				require.NoError(t, err, sql)
			}
			run("create table plain_text(c1 varchar(10) collate utf8mb4_bin) collate utf8mb4_general_ci")
			run("insert into plain_text values('AbC ')")
			run("alter table plain_text rename column c1 to c2, algorithm=inplace")
			var equal int
			require.NoError(t, conn.QueryRowContext(ctx, "select c2='abc' from plain_text").Scan(&equal))
			require.Zero(t, equal)
			run("alter table plain_text modify column c2 varchar(10), algorithm=inplace")
			var raw, collation string
			require.NoError(t, conn.QueryRowContext(ctx, "select hex(c2),c2='abc' from plain_text").Scan(&raw, &equal))
			require.Equal(t, "41624320", raw)
			require.Equal(t, 1, equal)
			var discard any
			require.NoError(t, conn.QueryRowContext(ctx, "show full columns from plain_text").Scan(
				&discard, &discard, &collation, &discard, &discard, &discard, &discard, &discard, &discard))
			require.Equal(t, "utf8mb4_general_ci", collation)
		})

		t.Run("modify_inherited_unique", func(t *testing.T) {
			run := func(sql string) {
				t.Helper()
				_, err := conn.ExecContext(ctx, sql)
				require.NoError(t, err, sql)
			}
			run("create table widen(id int primary key,k varchar(8) collate utf8mb4_bin unique)")
			run("insert into widen values(1,'A '),(2,'a')")
			run("alter table widen modify k varchar(12) collate utf8mb4_bin, algorithm=inplace")
			// Removing the override inherits the database's general_ci. The
			// conflicting rows must prevent publication of both column and key.
			_, err := conn.ExecContext(ctx, "alter table widen modify k varchar(16)")
			require.ErrorContains(t, err, "1062")
			var matched int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from widen where k='a'").Scan(&matched))
			require.Equal(t, 1, matched)
			run("delete from widen where id=2")
			run("alter table widen modify k varchar(16)")
			run("alter table widen modify k varchar(24), algorithm=inplace")
			var raw string
			var equal, id int
			require.NoError(t, conn.QueryRowContext(ctx, "select hex(k),k='a' from widen").Scan(&raw, &equal))
			require.Equal(t, "4120", raw)
			require.Equal(t, 1, equal)
			require.NoError(t, conn.QueryRowContext(ctx, "select id from widen where k='a'").Scan(&id))
			require.Equal(t, 1, id)
			_, err = conn.ExecContext(ctx, "insert into widen values(3,'a')")
			require.ErrorContains(t, err, "1062")

			// Same width, different weights. Ensure the new key distinguishes
			// case again without losing PAD SPACE comparisons.
			run("alter table widen modify k varchar(24) collate utf8mb4_bin")
			run("insert into widen values(3,'a')")
			require.NoError(t, conn.QueryRowContext(ctx, "select id,k='a' from widen where k='A'").Scan(&id, &equal))
			require.Equal(t, 1, id)
			require.Zero(t, equal)
			require.NoError(t, conn.QueryRowContext(ctx, "select id from widen where k='a'").Scan(&id))
			require.Equal(t, 3, id)
		})

		exec("create database pad_space_bin default character set utf8mb4 collate utf8mb4_bin")
		defer conn.ExecContext(ctx, "drop database pad_space_bin")
		exec("use pad_space_bin")
		for _, tc := range []struct {
			table, column, index, literal string
			want                          int
		}{
			{"copy_inline", "default 'A ' unique", "", "A", 1},
			{"copy_general", "collate utf8mb4_general_ci default 'a ' unique", "", "A", 1},
			{"copy_unicode", "collate utf8mb4_unicode_ci default 'ß' unique", "", "ss", 1},
			{"copy_full", "default 'A '", ", add unique key uk(k)", "A", 1},
			{"copy_prefix", "default 'A '", ", add unique key uk(k(3))", "A", 0},
			{"copy_composite", "default 'A '", ", add unique key uk(id,k)", "A", 0},
		} {
			t.Run(tc.table, func(t *testing.T) {
				_, err := conn.ExecContext(ctx, "create table "+tc.table+"(id int primary key)")
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, "insert into "+tc.table+" values(1)")
				require.NoError(t, err)
				expr := "k='" + tc.literal + "'"
				_, err = conn.ExecContext(ctx, "alter table "+tc.table+" add column k varchar(8) "+tc.column+
					", add column g bool as ("+expr+") stored"+tc.index+", algorithm=copy")
				require.NoError(t, err)
				var direct, generated int
				require.NoError(t, conn.QueryRowContext(ctx, "select "+expr+",g from "+tc.table).Scan(&direct, &generated))
				require.Equal(t, []int{tc.want, tc.want}, []int{direct, generated})
				_, err = conn.ExecContext(ctx, "insert into "+tc.table+"(id,k) values(2,'"+tc.literal+"')")
				if tc.want == 1 {
					require.ErrorContains(t, err, "1062")
				} else {
					require.NoError(t, err)
					require.NoError(t, conn.QueryRowContext(ctx, "select "+expr+",g from "+tc.table+" where id=2").Scan(&direct, &generated))
					require.Equal(t, []int{1, 1}, []int{direct, generated})
				}
			})
		}
		for _, tc := range []struct {
			table, collation, key string
			want                  int
		}{
			{"raw_composite", "", "unique (id,k)", 0},
			{"raw_prefix", "", "unique (k(3))", 0},
			{"general_composite", " collate utf8mb4_general_ci", "unique (k,id)", 0},
			{"weighted_full", "", "unique (k)", 1},
			{"unicode_prefix", " collate utf8mb4_unicode_ci", "unique (k(3))", 1},
		} {
			t.Run(tc.table, func(t *testing.T) {
				_, err := conn.ExecContext(ctx, "create table "+tc.table+"(id int primary key,g bool as (k='A') stored,k varchar(8)"+tc.collation+",check(k<>'B'),"+tc.key+")")
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, "insert into "+tc.table+"(id,k) values(1,'A ')")
				require.NoError(t, err)
				var direct, generated int
				require.NoError(t, conn.QueryRowContext(ctx, "select k='A',g from "+tc.table).Scan(&direct, &generated))
				require.Equal(t, tc.want, direct)
				require.Equal(t, direct, generated)
				_, err = conn.ExecContext(ctx, "insert into "+tc.table+"(id,k) values(2,'B ')")
				if tc.want == 0 {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "3819")
				}
				_, err = conn.ExecContext(ctx, "insert into "+tc.table+"(id,k) values(3,'B')")
				require.ErrorContains(t, err, "3819")
				_, err = conn.ExecContext(ctx, "alter table "+tc.table+" add column h bool as (k='A') stored, algorithm=copy")
				require.NoError(t, err)
				var added int
				require.NoError(t, conn.QueryRowContext(ctx, "select k='A',g,h from "+tc.table+" where id=1").Scan(&direct, &generated, &added))
				require.Equal(t, []int{tc.want, tc.want, tc.want}, []int{direct, generated, added})
			})
		}
		exec("create table unicode_pair(id int primary key, k varchar(8) collate utf8mb4_unicode_ci, g bool as (k='ss') stored, check(k<>'xss'), unique (id,k))")
		exec("insert into unicode_pair(id,k) values(1,'ß')")
		_, err = conn.ExecContext(ctx, "insert into unicode_pair(id,k) values(2,'xß')")
		require.ErrorContains(t, err, "3819")
		exec("alter table unicode_pair add column h bool as (k='ss') stored, algorithm=copy")
		var scanSS, generatedSS, addedSS int
		require.NoError(t, conn.QueryRowContext(ctx, "select k='ss',g,h from unicode_pair").Scan(&scanSS, &generatedSS, &addedSS))
		require.Equal(t, []int{1, 1, 1}, []int{scanSS, generatedSS, addedSS})
		exec("create table pairs(id int primary key, a varchar(8), g bool as (a='A') stored)")
		exec("insert into pairs(id,a) values(1,'A '),(2,'a')")
		var direct, generated int
		require.NoError(t, conn.QueryRowContext(ctx, "select sum(a='A'),sum(g) from pairs").Scan(&direct, &generated))
		require.Equal(t, []int{1, 1}, []int{direct, generated})
		exec("alter table pairs add column b varchar(8), algorithm=copy")
		exec("update pairs set b=a")
		exec("create unique index uk_b on pairs(b)")
		_, err = conn.ExecContext(ctx, "insert into pairs(id,a,b) values(3,'z','A')")
		require.ErrorContains(t, err, "1062")
		exec("insert into pairs(id,a,b) values(3,'A  ','z')")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from pairs where a='A' and g and (b='A' or b='z')").Scan(&n))
		require.Equal(t, 2, n)

		exec("create table checked_pair(id int primary key, a varchar(8), g bool as (concat(a,'')='A') stored, check(a='A'))")
		exec("insert into checked_pair(id,a) values(1,'A ')")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from checked_pair where g").Scan(&n))
		require.Equal(t, 1, n)
		_, err = conn.ExecContext(ctx, "insert into checked_pair(id,a) values(2,'a')")
		require.ErrorContains(t, err, "3819")

		for _, tc := range []struct{ table, columns string }{
			{"raw_bin", "k varchar(8) primary key, g bool as (k='A') stored"},
			{"raw_ci", "g bool as (k='A') stored, k varchar(8) collate utf8mb4_general_ci, primary key(k)"},
		} {
			t.Run(tc.table, func(t *testing.T) {
				exec := func(q string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, q)
					require.NoError(t, err, q)
				}
				exec("create table " + tc.table + "(" + tc.columns + ")")
				exec("insert into " + tc.table + "(k) values('A'),('A '),('a')")
				var direct, generated, mismatched int
				require.NoError(t, conn.QueryRowContext(ctx, "select sum(k='A'),sum(g),sum(g<>(k='A')) from "+tc.table).Scan(&direct, &generated, &mismatched))
				require.Equal(t, []int{1, 1, 0}, []int{direct, generated, mismatched})
				exec("alter table " + tc.table + " add column h bool as (k='A') stored, algorithm=copy")
				require.NoError(t, conn.QueryRowContext(ctx, "select sum(g),sum(h),sum(h<>(k='A')) from "+tc.table).Scan(&generated, &direct, &mismatched))
				require.Equal(t, []int{1, 1, 0}, []int{generated, direct, mismatched})
			})
		}
		exec("create table checked_key(k varchar(8), check(k<>'A'), primary key(k))")
		exec("insert into checked_key values('A ')")
		_, err = conn.ExecContext(ctx, "insert into checked_key values('A')")
		require.ErrorContains(t, err, "3819")
	})
}
