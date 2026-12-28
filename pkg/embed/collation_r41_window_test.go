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

func TestR41WindowMemberCollationOverMySQLProtocol(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec(t, "CREATE DATABASE r41_window")
		defer exec(t, "DROP DATABASE r41_window")
		exec(t, "USE r41_window")
		exec(t, "SET sql_mode = ''")
		exec(t, "CREATE TABLE r40_enum (id INT PRIMARY KEY, e ENUM('a','A','') COLLATE utf8mb4_general_ci)")
		exec(t, "INSERT IGNORE INTO r40_enum VALUES (1,1),(2,2)")
		for _, tc := range []struct {
			name, expr string
			count      int
		}{
			{"exact_R40_M1", "e COLLATE utf8mb4_bin", 1},
			{"as_cs", "e COLLATE utf8mb4_0900_as_cs", 1},
			{"plain_enum", "e", 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rows, err := conn.QueryContext(ctx, "SELECT id,e,e+0,COUNT(*) OVER (PARTITION BY "+tc.expr+") AS n FROM r40_enum ORDER BY id")
				require.NoError(t, err)
				defer rows.Close()
				var counts []int
				for i, want := range []string{"a", "A"} {
					require.True(t, rows.Next())
					var id, ordinal, n int
					var label string
					require.NoError(t, rows.Scan(&id, &label, &ordinal, &n))
					require.Equal(t, i+1, id)
					require.Equal(t, want, label)
					require.Equal(t, i+1, ordinal)
					counts = append(counts, n)
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
				require.Equal(t, []int{tc.count, tc.count}, counts)
			})
		}
		t.Run("explicit_group_by", func(t *testing.T) {
			for _, expr := range []string{"e COLLATE utf8mb4_bin", "e COLLATE utf8mb4_0900_as_cs"} {
				var n int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM (SELECT COUNT(*) FROM r40_enum GROUP BY "+expr+") d").Scan(&n))
				require.Equal(t, 2, n, expr)
			}
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM (SELECT COUNT(*) FROM r40_enum GROUP BY e) d").Scan(&n))
			require.Equal(t, 1, n)
		})
		exec(t, "CREATE TABLE r41_set (id INT PRIMARY KEY, s SET('a','A') COLLATE utf8mb4_general_ci)")
		exec(t, "INSERT IGNORE INTO r41_set VALUES (1,1),(2,2)")
		for _, tc := range []struct {
			name, expr string
			count      int
		}{
			{"set_bin", "s COLLATE utf8mb4_bin", 1},
			{"set_as_cs", "s COLLATE utf8mb4_0900_as_cs", 1},
			{"plain_set", "s", 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rows, err := conn.QueryContext(ctx, "SELECT id,s,s+0,COUNT(*) OVER (PARTITION BY "+tc.expr+") FROM r41_set ORDER BY id")
				require.NoError(t, err)
				defer rows.Close()
				var counts []int
				for i, want := range []string{"a", "A"} {
					require.True(t, rows.Next())
					var id, bitmap, n int
					var label string
					require.NoError(t, rows.Scan(&id, &label, &bitmap, &n))
					require.Equal(t, i+1, id)
					require.Equal(t, want, label)
					require.Equal(t, i+1, bitmap)
					counts = append(counts, n)
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
				require.Equal(t, []int{tc.count, tc.count}, counts)
			})
		}
		// Trailing spaces are stripped from member declarations. A space
		// followed by an ignorable NUL remains a stored member, exposing
		// PAD SPACE versus NO PAD after the UCA weight transformation.
		exec(t, "CREATE TABLE r41_members (id INT PRIMARY KEY, g INT, e ENUM('z','a','A','a\\0b','ab','a \\0') COLLATE utf8mb4_bin, s SET('z','a','A','a\\0b','ab','a \\0') COLLATE utf8mb4_bin)")
		exec(t, "INSERT INTO r41_members VALUES (1,1,1,1),(2,1,2,2),(3,2,2,2),(4,2,3,4),(5,3,4,8),(6,3,5,16),(7,4,2,2),(8,4,6,32)")
		labels := []string{"z", "a", "a", "A", "a\x00b", "ab", "a", "a \x00"}
		for _, column := range []string{"e", "s"} {
			for _, source := range []struct{ name, sql string }{
				{"direct", "r41_members"},
				{"derived", "(SELECT id,g,e,s FROM r41_members) d"},
			} {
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
					t.Run(column+"/"+source.name+"/"+tc.collation, func(t *testing.T) {
						expr := column
						if tc.collation != "" {
							expr += " COLLATE " + tc.collation
						}
						rows, err := conn.QueryContext(ctx, "SELECT id,"+column+",COUNT(*) OVER p,RANK() OVER w,DENSE_RANK() OVER w FROM "+source.sql+" WINDOW p AS (PARTITION BY g,"+expr+"), w AS (PARTITION BY g ORDER BY "+expr+") ORDER BY id")
						require.NoError(t, err)
						defer rows.Close()
						var ranks [4][]int
						for i, label := range labels {
							require.True(t, rows.Next(), "row %d", i)
							var id, n, rank, dense int
							var got string
							require.NoError(t, rows.Scan(&id, &got, &n, &rank, &dense))
							require.Equal(t, i+1, id)
							require.Equal(t, label, got)
							require.Equal(t, rank, dense)
							ranks[i/2] = append(ranks[i/2], rank)
							if tc.peers[i/2] {
								require.Equal(t, 2, n)
								require.Equal(t, 1, rank)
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
					})
				}
			}
		}
	})
}
