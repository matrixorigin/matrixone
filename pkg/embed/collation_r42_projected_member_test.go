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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestR42ProjectedMemberCollationOverMySQLProtocol(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec(t, "CREATE DATABASE r42_window")
		defer exec(t, "DROP DATABASE r42_window")
		exec(t, "USE r42_window")
		exec(t, "SET sql_mode = ''")
		exec(t, "CREATE TABLE r40_enum (id INT PRIMARY KEY, e ENUM('a','A','') COLLATE utf8mb4_general_ci)")
		exec(t, "INSERT IGNORE INTO r40_enum VALUES (1,1),(2,2)")
		exec(t, "CREATE TABLE r42_set (id INT PRIMARY KEY, s SET('a','A') COLLATE utf8mb4_general_ci)")
		exec(t, "INSERT IGNORE INTO r42_set VALUES (1,1),(2,2)")
		exec(t, "CREATE TABLE r42_members (id INT PRIMARY KEY, g INT, e ENUM('z','a','A','a\\0b','ab','a \\0') COLLATE utf8mb4_bin, s SET('z','a','A','a\\0b','ab','a \\0') COLLATE utf8mb4_bin)")
		exec(t, "INSERT INTO r42_members VALUES (1,1,1,1),(2,1,2,2),(3,2,2,2),(4,2,3,4),(5,3,4,8),(6,3,5,16),(7,4,2,2),(8,4,6,32)")

		for _, member := range []struct{ column, table string }{
			{"e", "r40_enum"}, {"s", "r42_set"},
		} {
			for _, producer := range []string{"derived", "cte"} {
				for _, tc := range []struct {
					collation string
					count     int
				}{
					{"utf8mb4_bin", 1}, {"utf8mb4_0900_as_cs", 1},
					{"utf8mb4_0900_ai_ci", 2}, {"utf8mb4_unicode_ci", 2},
					{"utf8mb4_general_ci", 2}, {"", 2},
				} {
					t.Run("exact/"+member.column+"/"+producer+"/"+tc.collation, func(t *testing.T) {
						expr := member.column
						if tc.collation != "" {
							expr += " COLLATE " + tc.collation
						}
						inner := "SELECT id," + expr + " AS x FROM " + member.table
						prefix, source := "", "("+inner+") d"
						if producer == "cte" {
							prefix, source = "WITH d AS ("+inner+") ", "d"
						}
						rows, err := conn.QueryContext(ctx, prefix+"SELECT id,x,COUNT(*) OVER (PARTITION BY x) FROM "+source+" ORDER BY id")
						require.NoError(t, err)
						defer rows.Close()
						var counts []int
						for i, want := range []string{"a", "A"} {
							require.True(t, rows.Next())
							var id, n int
							var label string
							require.NoError(t, rows.Scan(&id, &label, &n))
							require.Equal(t, i+1, id)
							require.Equal(t, want, label)
							counts = append(counts, n)
						}
						require.False(t, rows.Next())
						require.NoError(t, rows.Err())
						require.Equal(t, []int{tc.count, tc.count}, counts)
						var groups int
						require.NoError(t, conn.QueryRowContext(ctx, prefix+"SELECT COUNT(*) FROM (SELECT COUNT(*) FROM "+source+" GROUP BY x) q").Scan(&groups))
						require.Equal(t, 2/tc.count, groups)
						if producer == "derived" && tc.collation != "" {
							branch := "SELECT " + expr + " AS x FROM " + member.table
							require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM ("+branch+" WHERE id=1 UNION "+branch+" WHERE id=2) q").Scan(&groups))
							require.Equal(t, 2/tc.count, groups)
						}
						rows, err = conn.QueryContext(ctx, prefix+"SELECT RANK() OVER (ORDER BY x) FROM "+source+" ORDER BY id")
						require.NoError(t, err)
						defer rows.Close()
						var ranks []int
						for rows.Next() {
							var rank int
							require.NoError(t, rows.Scan(&rank))
							ranks = append(ranks, rank)
						}
						require.NoError(t, rows.Err())
						switch tc.collation {
						case "":
							require.Equal(t, []int{1, 2}, ranks)
						case "utf8mb4_bin":
							require.Equal(t, []int{2, 1}, ranks)
						case "utf8mb4_0900_as_cs":
							require.ElementsMatch(t, []int{1, 2}, ranks)
						default:
							require.Equal(t, []int{1, 1}, ranks)
						}
					})
				}
			}
		}
		labels := []string{"z", "a", "a", "A", "a\x00b", "ab", "a", "a \x00"}
		for _, column := range []string{"e", "s"} {
			for _, shape := range []string{"derived", "cte", "distinct", "ordered", "union"} {
				for _, tc := range []struct {
					collation string
					peers     [4]bool
				}{
					{"utf8mb4_bin", [4]bool{false, false, false, false}},
					{"utf8mb4_general_ci", [4]bool{false, true, false, false}},
					{"utf8mb4_unicode_ci", [4]bool{false, true, true, true}},
					{"utf8mb4_0900_ai_ci", [4]bool{false, true, true, false}},
					{"utf8mb4_0900_as_cs", [4]bool{false, false, true, false}},
					{"", [4]bool{false, false, false, false}},
				} {
					// The plain control for materialized SETs has separate
					// bitmap-by-label semantics. Check transparent boundaries here.
					if tc.collation == "" && shape != "derived" && shape != "cte" {
						continue
					}
					t.Run("weights/"+column+"/"+shape+"/"+tc.collation, func(t *testing.T) {
						expr := column
						if tc.collation != "" {
							expr += " COLLATE " + tc.collation
						}
						inner := "SELECT id,g," + expr + " AS x FROM r42_members"
						if shape == "distinct" {
							inner = "SELECT DISTINCT id,g," + expr + " AS x FROM r42_members"
						}
						if shape == "ordered" {
							inner += " ORDER BY id LIMIT 8"
						}
						if shape == "union" {
							inner += " WHERE id <= 4 UNION ALL SELECT id,g," + expr + " AS x FROM r42_members WHERE id > 4"
						}
						prefix, source := "", "("+inner+") d"
						if shape == "cte" {
							prefix, source = "WITH d AS ("+inner+") ", "d"
						}
						rows, err := conn.QueryContext(ctx, prefix+"SELECT id,x,COUNT(*) OVER p,RANK() OVER w FROM "+source+" WINDOW p AS (PARTITION BY g,x), w AS (PARTITION BY g ORDER BY x) ORDER BY id")
						require.NoError(t, err)
						defer rows.Close()
						var ranks [4][]int
						for i, label := range labels {
							require.True(t, rows.Next(), "row %d", i)
							var id, n, rank int
							var got string
							require.NoError(t, rows.Scan(&id, &got, &n, &rank))
							require.Equal(t, i+1, id)
							require.Equal(t, label, got)
							ranks[i/2] = append(ranks[i/2], rank)
							if tc.peers[i/2] {
								require.Equal(t, 2, n)
							} else {
								require.Equal(t, 1, n)
							}
						}
						require.False(t, rows.Next())
						require.NoError(t, rows.Err())
						for i, pair := range ranks {
							if tc.peers[i] {
								require.Equal(t, []int{1, 1}, pair)
							} else {
								require.ElementsMatch(t, []int{1, 2}, pair)
							}
						}
						if tc.collation == "" {
							require.Equal(t, []int{1, 2}, ranks[0])
						} else {
							require.Equal(t, []int{2, 1}, ranks[0])
						}
						if tc.collation == "utf8mb4_bin" {
							require.Equal(t, []int{2, 1}, ranks[1])
						}
						rows, err = conn.QueryContext(ctx, prefix+"SELECT g,COUNT(*) FROM (SELECT g,x FROM "+source+" GROUP BY g,x) q GROUP BY g ORDER BY g")
						require.NoError(t, err)
						defer rows.Close()
						for i, peers := range tc.peers {
							require.True(t, rows.Next())
							var g, n int
							require.NoError(t, rows.Scan(&g, &n))
							require.Equal(t, i+1, g)
							if peers {
								require.Equal(t, 1, n)
							} else {
								require.Equal(t, 2, n)
							}
						}
						require.False(t, rows.Next())
						require.NoError(t, rows.Err())
						rows, err = conn.QueryContext(ctx, prefix+"SELECT id FROM "+source+" ORDER BY g,x,id")
						require.NoError(t, err)
						defer rows.Close()
						for i, pair := range ranks {
							want := []int{2*i + 1, 2*i + 2}
							if pair[0] > pair[1] {
								want[0], want[1] = want[1], want[0]
							}
							for _, id := range want {
								require.True(t, rows.Next())
								var got int
								require.NoError(t, rows.Scan(&got))
								require.Equal(t, id, got)
							}
						}
						require.False(t, rows.Next())
						require.NoError(t, rows.Err())
					})
				}
			}
		}
	})
}
