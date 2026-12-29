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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestR40WindowCollationOverMySQLProtocol(t *testing.T) {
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
		exec(t, "CREATE DATABASE r40_window")
		defer exec(t, "DROP DATABASE r40_window")
		exec(t, "USE r40_window")
		for _, tc := range []struct {
			collation string
			peers     [4]bool
		}{
			{"utf8mb4_0900_ai_ci", [4]bool{true, true, true, false}},
			{"utf8mb4_unicode_ci", [4]bool{true, true, true, true}},
			{"utf8mb4_general_ci", [4]bool{false, true, false, true}},
			{"utf8mb4_bin", [4]bool{false, false, false, true}},
		} {
			t.Run(tc.collation, func(t *testing.T) {
				exec(t, "CREATE TABLE w (id INT PRIMARY KEY, g INT, s LONGTEXT COLLATE "+tc.collation+", v INT)")
				defer exec(t, "DROP TABLE w")
				values := []string{"a\x00b", "ab", "a", "A", "ß", "ss", "a", "a "}
				for i, s := range values {
					_, err := conn.ExecContext(ctx, "INSERT INTO w VALUES (?, ?, ?, ?)", i+1, i/2, s, i%2+1)
					require.NoError(t, err)
				}
				exec(t, "INSERT INTO w VALUES (9,4,NULL,1),(10,4,NULL,2)")
				rows, err := conn.QueryContext(ctx, `SELECT id, s,
                    COUNT(*) OVER (PARTITION BY g,s), SUM(v) OVER (PARTITION BY g,s),
                    RANK() OVER (PARTITION BY g ORDER BY s), DENSE_RANK() OVER (PARTITION BY g ORDER BY s),
                    ROW_NUMBER() OVER (PARTITION BY g ORDER BY s,id),
                    SUM(v) OVER (PARTITION BY g ORDER BY s RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    RANK() OVER (PARTITION BY g ORDER BY s DESC),
                    COUNT(*) OVER (PARTITION BY g,s ORDER BY id),
                    PERCENT_RANK() OVER (PARTITION BY g ORDER BY s), CUME_DIST() OVER (PARTITION BY g ORDER BY s),
                    LAG(v) OVER (PARTITION BY g ORDER BY s,id), LEAD(v) OVER (PARTITION BY g ORDER BY s,id),
                    FIRST_VALUE(v) OVER (PARTITION BY g ORDER BY s,id), LAST_VALUE(v) OVER (PARTITION BY g ORDER BY s,id)
                    FROM w ORDER BY id`)
				require.NoError(t, err)
				defer rows.Close()
				var rowNumbers [5][]int
				for i := 0; i < 10; i++ {
					require.True(t, rows.Next(), "row %d", i)
					var id, count, sum, rank, dense, row, rangeSum, descRank, combined int
					var s sql.NullString
					var percent, cume float64
					var lag, lead sql.NullInt64
					var first, last int
					require.NoError(t, rows.Scan(&id, &s, &count, &sum, &rank, &dense, &row, &rangeSum, &descRank, &combined, &percent, &cume, &lag, &lead, &first, &last))
					require.Equal(t, i+1, id)
					if i < len(values) {
						require.Equal(t, sql.NullString{String: values[i], Valid: true}, s)
					} else {
						require.False(t, s.Valid)
					}
					rowNumbers[i/2] = append(rowNumbers[i/2], row)
					peers := i >= 8 || tc.peers[i/2]
					require.Equal(t, i%2+1, last)
					if row == 1 {
						require.False(t, lag.Valid)
						require.Equal(t, sql.NullInt64{Int64: int64(2 - i%2), Valid: true}, lead)
						require.Equal(t, i%2+1, first)
					} else {
						require.False(t, lead.Valid)
						require.Equal(t, sql.NullInt64{Int64: int64(2 - i%2), Valid: true}, lag)
						require.Equal(t, 2-i%2, first)
					}
					if peers {
						require.Equal(t, float64(0), percent)
						require.Equal(t, float64(1), cume)
						require.Equal(t, []int{2, 3, 1, 1, 3, 1, i%2 + 1}, []int{count, sum, rank, dense, rangeSum, descRank, combined}, "row %d", id)
					} else {
						require.Equal(t, float64(rank-1), percent)
						require.Equal(t, float64(rank)/2, cume)
						require.Equal(t, 1, count)
						require.Equal(t, i%2+1, sum)
						require.Equal(t, rank, dense)
						require.Equal(t, 3, rank+descRank)
						require.Equal(t, 1, combined)
						if rank == 1 {
							require.Equal(t, i%2+1, rangeSum)
						} else {
							require.Equal(t, 3, rangeSum)
						}
					}
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
				for _, got := range rowNumbers {
					require.ElementsMatch(t, []int{1, 2}, got)
				}
			})
		}
		t.Run("long_text_multiple_collations", func(t *testing.T) {
			exec(t, "CREATE TABLE w (id INT PRIMARY KEY, s LONGTEXT COLLATE utf8mb4_0900_ai_ci)")
			defer exec(t, "DROP TABLE w")
			prefix := strings.Repeat("x", 66000)
			for i, s := range []string{prefix + "a\x00b", prefix + "ab", prefix + "ac"} {
				_, err := conn.ExecContext(ctx, "INSERT INTO w VALUES (?,?)", i+1, s)
				require.NoError(t, err)
			}
			rows, err := conn.QueryContext(ctx, `SELECT id,s,COUNT(*) OVER(PARTITION BY s),
                COUNT(*) OVER(PARTITION BY s COLLATE utf8mb4_bin),RANK() OVER(ORDER BY s),
                DENSE_RANK() OVER(ORDER BY s COLLATE utf8mb4_unicode_ci) FROM w ORDER BY id`)
			require.NoError(t, err)
			defer rows.Close()
			for i, value := range []string{prefix + "a\x00b", prefix + "ab", prefix + "ac"} {
				require.True(t, rows.Next())
				var id, count, bin, rank, dense int
				var s string
				require.NoError(t, rows.Scan(&id, &s, &count, &bin, &rank, &dense))
				require.Equal(t, i+1, id)
				require.Equal(t, value, s)
				if i < 2 {
					require.Equal(t, []int{2, 1, 1, 1}, []int{count, bin, rank, dense})
				} else {
					require.Equal(t, []int{1, 1, 3, 2}, []int{count, bin, rank, dense})
				}
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
		t.Run("volatile_single_evaluation", func(t *testing.T) {
			exec(t, "CREATE TABLE w (id INT PRIMARY KEY)")
			defer exec(t, "DROP TABLE w")
			exec(t, "INSERT INTO w VALUES (1),(2)")
			exec(t, "CREATE SEQUENCE ps START WITH 9")
			exec(t, "CREATE SEQUENCE os START WITH 9")
			rows, err := conn.QueryContext(ctx, `SELECT COUNT(*) OVER(PARTITION BY NEXTVAL('ps') COLLATE utf8mb4_unicode_ci),
                ROW_NUMBER() OVER(ORDER BY NEXTVAL('os') COLLATE utf8mb4_0900_ai_ci) FROM w`)
			require.NoError(t, err)
			defer rows.Close()
			var ranks []int
			for rows.Next() {
				var count, rank int
				require.NoError(t, rows.Scan(&count, &rank))
				require.Equal(t, 1, count)
				ranks = append(ranks, rank)
			}
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
			require.ElementsMatch(t, []int{1, 2}, ranks)
			var partitionValue, orderValue int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CURRVAL('ps'),CURRVAL('os')").Scan(&partitionValue, &orderValue))
			require.Equal(t, 10, partitionValue)
			require.Equal(t, 10, orderValue)
		})
	})
}

func TestR40ForcedUCASecondaryIndexOverMySQLProtocol(t *testing.T) {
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
		exec(t, "CREATE DATABASE r40_index")
		defer exec(t, "DROP DATABASE r40_index")
		exec(t, "USE r40_index")
		for _, collation := range []string{"utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci"} {
			t.Run(collation, func(t *testing.T) {
				exec(t, "CREATE TABLE i (id INT PRIMARY KEY, s VARCHAR(20) COLLATE "+collation+", payload VARCHAR(20), KEY idx(s))")
				defer exec(t, "DROP TABLE i")
				for i, s := range []string{"ab", "a\x00b", "AB", "ac"} {
					_, err := conn.ExecContext(ctx, "INSERT INTO i VALUES (?,?,?)", i+1, s, fmt.Sprintf("p%d", i+1))
					require.NoError(t, err)
				}
				const query = "SELECT payload,s FROM i FORCE INDEX(idx) WHERE s='ab' ORDER BY payload"
				explain := func() string {
					rows, err := conn.QueryContext(ctx, "EXPLAIN "+query)
					require.NoError(t, err)
					defer rows.Close()
					var planText string
					for rows.Next() {
						var line string
						require.NoError(t, rows.Scan(&line))
						planText += line + "\n"
					}
					require.NoError(t, rows.Err())
					return planText
				}()
				require.Contains(t, explain, "Index Table Scan on i.idx")
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err)
				defer rows.Close()
				var got []string
				for rows.Next() {
					var p, s string
					require.NoError(t, rows.Scan(&p, &s))
					got = append(got, p+":"+s)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []string{"p1:ab", "p2:a\x00b", "p3:AB"}, got)
			})
		}
	})
}
