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
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestSecondaryIndexOrRangeAndLateMaterializationSQL(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()

		const dbName = "secondary_index_or_range_test"
		_, err = db.ExecContext(ctx, "drop database if exists "+dbName)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "create database "+dbName)
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			_, _ = db.ExecContext(cleanupCtx, "drop database if exists "+dbName)
		}()

		explainText := func(query string) string {
			t.Helper()
			rows, err := db.QueryContext(ctx, "explain "+query)
			require.NoError(t, err)
			defer rows.Close()
			var lines []string
			for rows.Next() {
				var line string
				require.NoError(t, rows.Scan(&line))
				lines = append(lines, line)
			}
			require.NoError(t, rows.Err())
			return strings.Join(lines, "\n")
		}

		queryIntRows := func(query string) []int {
			t.Helper()
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err)
			defer rows.Close()
			var ids []int
			for rows.Next() {
				var id int
				require.NoError(t, rows.Scan(&id))
				ids = append(ids, id)
			}
			require.NoError(t, rows.Err())
			return ids
		}

		// 1. Non-unique secondary integer index OR of narrow open intervals:
		// covers negative bounds, duplicates, excluded endpoints, and NULL,
		// both before and after flush to persisted zonemap blocks.
		_, err = db.ExecContext(ctx, fmt.Sprintf(
			"create table %s.t_sk (id int primary key, k int, payload varchar(32), key idx_k(k))", dbName))
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, fmt.Sprintf(
			"insert into %s.t_sk values "+
				"(1,-20,'b1'),(2,-15,'neg1'),(3,-15,'neg2'),(4,-10,'b2'),"+
				"(5,9,'b3'),(6,10,'p10'),(7,11,'p11a'),(8,11,'p11b'),"+
				"(9,19,'p19'),(10,20,'b4'),(11,21,'p21'),(12,29,'p29'),"+
				"(13,30,'b5'),(14,null,'nullrow')", dbName))
		require.NoError(t, err)

		const predicate = "(k > -20 and k < -10) or (k > 9 and k < 20) or (k > 20 and k < 30)"
		wantIDs := []int{2, 3, 6, 7, 8, 9, 11, 12}

		verifySK := func(phase string) {
			t.Helper()
			t.Run("non_unique_or_range_"+phase, func(t *testing.T) {
				indexedSQL := fmt.Sprintf("select id from %s.t_sk force index(idx_k) where %s order by id", dbName, predicate)
				ignoredSQL := fmt.Sprintf("select id from %s.t_sk ignore index(idx_k) where %s order by id", dbName, predicate)
				coveringSQL := fmt.Sprintf("select k from %s.t_sk force index(idx_k) where %s order by k", dbName, predicate)

				plan := explainText(fmt.Sprintf("select id, k, payload from %s.t_sk force index(idx_k) where %s", dbName, predicate))
				require.Contains(t, plan, "Index Table Scan on t_sk.idx_k")
				require.Contains(t, plan, "prefix_in_range")

				gotIndexed := queryIntRows(indexedSQL)
				gotIgnored := queryIntRows(ignoredSQL)
				require.Equal(t, wantIDs, gotIndexed)
				require.Equal(t, gotIgnored, gotIndexed)

				coverPlan := explainText(coveringSQL)
				require.Contains(t, coverPlan, "Index Table Scan on t_sk.idx_k")
				require.Contains(t, coverPlan, "prefix_in_range")
				require.Equal(t, []int{-15, -15, 10, 11, 11, 19, 21, 29}, queryIntRows(coveringSQL))
			})
		}

		verifySK("memory")
		_, err = db.ExecContext(ctx, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.t_sk')", dbName))
		require.NoError(t, err)
		verifySK("flushed")

		// 2. Packed DATETIME->DECIMAL128 mixed-IN filter (exact Q6 #31 scale-0
		// shape + fsp=6 rounding control) and 255-byte bounded varlen late
		// materialization (varchar(255), binary(255), varbinary(255)) after
		// flushing to persisted object blocks.
		_, err = db.ExecContext(ctx, fmt.Sprintf(
			"create table %s.t_dt ("+
				"id int primary key, "+
				"col11 varchar(255), "+
				"col13 datetime, "+
				"col13_fsp6 datetime(6), "+
				"col20 binary(255), "+
				"col21 varbinary(255))", dbName))
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, fmt.Sprintf(
			"insert into %s.t_dt values "+
				"(1, 'row1-v255', '1000-01-01 00:59:05', '1000-01-01 00:59:05.000000', 'b1', 'vb1'),"+
				"(2, 'row2-v255', '2024-01-02 03:04:05', '2024-01-02 03:04:05.499950', 'b2', 'vb2'),"+
				"(3, 'row3-v255', '2024-01-02 03:04:06', '2024-01-02 03:04:05.500000', 'b3', 'vb3'),"+
				"(4, 'row4-v255', '2025-05-06 07:08:09', '2025-05-06 07:08:09.000000', 'b4', 'vb4'),"+
				"(5, null, null, null, null, null)", dbName))
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.t_dt')", dbName))
		require.NoError(t, err)

		t.Run("mixed_datetime_in_and_255b_late_materialization", func(t *testing.T) {
			query := fmt.Sprintf(
				"select id, col11, trim(trailing char(0) from cast(col20 as char)), cast(col21 as char), "+
					"cast(col13_fsp6 as decimal(38, 0)) "+
					"from %s.t_dt "+
					"where col13 in ('1000-01-01 00:59:05', 10000, 20240102030405, 20240102030406) "+
					"order by id", dbName)
			plan := explainText(query)
			require.Contains(t, plan, "cast(t_dt.col13 AS DECIMAL128")

			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err)
			defer rows.Close()

			type dtRow struct {
				id                 int
				c11, c20, c21, dec string
			}
			var got []dtRow
			for rows.Next() {
				var r dtRow
				require.NoError(t, rows.Scan(&r.id, &r.c11, &r.c20, &r.c21, &r.dec))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []dtRow{
				{id: 1, c11: "row1-v255", c20: "b1", c21: "vb1", dec: "10000101005905"},
				{id: 2, c11: "row2-v255", c20: "b2", c21: "vb2", dec: "20240102030405"},
				{id: 3, c11: "row3-v255", c20: "b3", c21: "vb3", dec: "20240102030406"},
			}, got)
		})

		// 3. Composite non-unique secondary index with long (>30B) trailing
		// varchar values and NULL trailing parts, flushed to disk: exercises
		// serial_full(k, payload, id) truncation + prefix_in_range OR pruning
		// across index-join, covering scan, ignore index, and prepared statements.
		_, err = db.ExecContext(ctx, fmt.Sprintf(
			"create table %s.t_comp ("+
				"id int primary key, "+
				"k int, "+
				"payload varchar(255), "+
				"extra varchar(64), "+
				"key idx_kp(k, payload))", dbName))
		require.NoError(t, err)

		longA := strings.Repeat("a", 64)
		longZ := strings.Repeat("z", 64)
		_, err = db.ExecContext(ctx, fmt.Sprintf(
			"insert into %s.t_comp values "+
				"(1, -20, '%s', 'e1'),"+
				"(2, -15, '%s', 'e2'),"+
				"(3, -15, null, 'e3'),"+
				"(4, -10, '%s', 'e4'),"+
				"(5, 9, '%s', 'e5'),"+
				"(6, 10, '%s', 'e6'),"+
				"(7, 11, null, 'e7'),"+
				"(8, 19, '%s', 'e8'),"+
				"(9, 20, '%s', 'e9'),"+
				"(10, 21, '%s', 'e10'),"+
				"(11, 29, '%s', 'e11'),"+
				"(12, 30, '%s', 'e12'),"+
				"(13, null, '%s', 'e13')",
			dbName,
			longA, longZ, longA, longZ, longA, longZ, longA, longZ, longA, longZ, longA))
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.t_comp')", dbName))
		require.NoError(t, err)

		t.Run("composite_non_unique_long_key_or_range_flushed", func(t *testing.T) {
			type compRow struct {
				id      int
				k       int
				payload sql.NullString
				extra   string
			}
			queryComp := func(q string) []compRow {
				t.Helper()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(t, err)
				defer rows.Close()
				var out []compRow
				for rows.Next() {
					var r compRow
					require.NoError(t, rows.Scan(&r.id, &r.k, &r.payload, &r.extra))
					out = append(out, r)
				}
				require.NoError(t, rows.Err())
				return out
			}

			indexedSQL := fmt.Sprintf("select id, k, payload, extra from %s.t_comp force index(idx_kp) where %s order by id", dbName, predicate)
			ignoredSQL := fmt.Sprintf("select id, k, payload, extra from %s.t_comp ignore index(idx_kp) where %s order by id", dbName, predicate)
			coveringSQL := fmt.Sprintf("select k from %s.t_comp force index(idx_kp) where %s order by k, id", dbName, predicate)

			plan := explainText(indexedSQL)
			require.Contains(t, plan, "Index Table Scan on t_comp.idx_kp")
			require.Contains(t, plan, "prefix_in_range")

			gotIndexed := queryComp(indexedSQL)
			gotIgnored := queryComp(ignoredSQL)
			wantRows := []compRow{
				{id: 2, k: -15, payload: sql.NullString{String: longZ, Valid: true}, extra: "e2"},
				{id: 3, k: -15, payload: sql.NullString{}, extra: "e3"},
				{id: 6, k: 10, payload: sql.NullString{String: longA, Valid: true}, extra: "e6"},
				{id: 7, k: 11, payload: sql.NullString{}, extra: "e7"},
				{id: 8, k: 19, payload: sql.NullString{String: longZ, Valid: true}, extra: "e8"},
				{id: 10, k: 21, payload: sql.NullString{String: longZ, Valid: true}, extra: "e10"},
				{id: 11, k: 29, payload: sql.NullString{String: longA, Valid: true}, extra: "e11"},
			}
			require.Equal(t, wantRows, gotIndexed)
			require.Equal(t, gotIgnored, gotIndexed)

			coverPlan := explainText(coveringSQL)
			require.Contains(t, coverPlan, "Index Table Scan on t_comp.idx_kp")
			require.Contains(t, coverPlan, "prefix_in_range")
			require.Equal(t, []int{-15, -15, 10, 11, 19, 21, 29}, queryIntRows(coveringSQL))

			// Prepared statement with bound range parameters must return the exact same rows.
			stmt, err := db.PrepareContext(ctx, fmt.Sprintf(
				"select id from %s.t_comp force index(idx_kp) "+
					"where (k > ? and k < ?) or (k > ? and k < ?) or (k > ? and k < ?) order by id", dbName))
			require.NoError(t, err)
			defer stmt.Close()
			prepRows, err := stmt.QueryContext(ctx, -20, -10, 9, 20, 20, 30)
			require.NoError(t, err)
			defer prepRows.Close()
			var prepIDs []int
			for prepRows.Next() {
				var id int
				require.NoError(t, prepRows.Scan(&id))
				prepIDs = append(prepIDs, id)
			}
			require.NoError(t, prepRows.Err())
			require.Equal(t, []int{2, 3, 6, 7, 8, 10, 11}, prepIDs)
		})
	})
}
