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

	"github.com/go-sql-driver/mysql"

	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintR4Wire(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, _ ServiceOperator, _ string, conn *sql.Conn, wire *castWarningWireConn) {
		exec := func(t *testing.T, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		check := func(t *testing.T, count int, want []castWarningRow) {
			t.Helper()
			require.EqualValues(t, count, wire.LastWarningCount(t))
			require.Equal(t, want, readShowWarnings(t, ctx, conn))
		}
		duplicate := func(id int) castWarningRow {
			return castWarningRow{"Warning", 1062, fmt.Sprintf("Duplicate entry '%d' for key 'id'", id)}
		}
		t.Run("ordered", func(t *testing.T) {
			for _, limit := range []int{1, 2, 3, 100} {
				t.Run(fmt.Sprint(limit), func(t *testing.T) {
					exec(t, "DROP TABLE IF EXISTS cr1_order")
					exec(t, "CREATE TABLE cr1_order(id INT PRIMARY KEY, n INT, CONSTRAINT ck_n CHECK(n > 0))")
					exec(t, "INSERT INTO cr1_order VALUES (7,1),(8,1)")
					exec(t, fmt.Sprintf("SET max_error_count=%d", limit))
					exec(t, "INSERT IGNORE INTO cr1_order VALUES (1,1),(7,1),(1,2),(8,1),(9,-1)")
					want := []castWarningRow{duplicate(7), duplicate(1), duplicate(8), {"Warning", 3819, "Check constraint 'ck_n' is violated"}}
					check(t, len(want), want[:min(limit, len(want))])
				})
			}
		})
		t.Run("conversion", func(t *testing.T) {
			exec(t, "SET max_error_count=100")
			exec(t, "CREATE TABLE cr1_source(id INT PRIMARY KEY, s VARCHAR(10))")
			exec(t, "CREATE TABLE cr1_conv(id INT PRIMARY KEY, n INT, s VARCHAR(10))")
			vals := make([]string, 80)
			for i := range vals {
				vals[i] = fmt.Sprintf("(%d,'5x')", i+1)
			}
			exec(t, "INSERT INTO cr1_source VALUES "+strings.Join(vals, ","))
			want := make([]castWarningRow, 80)
			for i := range want {
				want[i] = castWarningRow{"Warning", 1292, "Truncated incorrect INTEGER value: '5x'"}
			}
			t.Run("insert", func(t *testing.T) {
				exec(t, "INSERT IGNORE INTO cr1_conv SELECT id,CAST(s AS SIGNED),s FROM cr1_source")
				check(t, 80, want)
			})
			t.Run("update", func(t *testing.T) {
				exec(t, "DELETE FROM cr1_conv")
				exec(t, "INSERT INTO cr1_conv SELECT id,0,s FROM cr1_source")
				exec(t, "UPDATE IGNORE cr1_conv SET n=CAST(s AS SIGNED)")
				check(t, 80, want)
			})
		})
		t.Run("ordered_select_mixed", func(t *testing.T) {
			exec(t, "CREATE TABLE cr1_mixed_src(seq INT PRIMARY KEY,id INT,s VARCHAR(10))")
			exec(t, "INSERT INTO cr1_mixed_src VALUES (1,1,'5x'),(2,7,'1'),(3,1,'2'),(4,8,'1'),(5,9,'-1')")
			want := []castWarningRow{{"Warning", 1292, "Truncated incorrect INTEGER value: '5x'"}, duplicate(7), duplicate(1), duplicate(8), {"Warning", 3819, "Check constraint 'ck_n' is violated"}}
			for _, limit := range []int{2, 3, 100} {
				t.Run(fmt.Sprint(limit), func(t *testing.T) {
					exec(t, "DROP TABLE IF EXISTS cr1_mixed")
					exec(t, "CREATE TABLE cr1_mixed(id INT PRIMARY KEY,n INT,CONSTRAINT ck_n CHECK(n>0))")
					exec(t, "INSERT INTO cr1_mixed VALUES (7,1),(8,1)")
					exec(t, fmt.Sprintf("SET max_error_count=%d", limit))
					exec(t, "INSERT IGNORE INTO cr1_mixed SELECT id,CAST(s AS SIGNED) FROM cr1_mixed_src ORDER BY seq")
					check(t, len(want), want[:min(limit, len(want))])
				})
			}
		})
		t.Run("batch_split", func(t *testing.T) {
			exec(t, "SET max_error_count=2")
			exec(t, "CREATE TABLE cr1_split(id INT PRIMARY KEY,n INT,CONSTRAINT ck_n CHECK(n>0))")
			exec(t, "INSERT INTO cr1_split VALUES (90001,1)")
			vals := []string{"(1,1)", "(90001,1)"}
			for i := 2; i <= 8192; i++ {
				vals = append(vals, fmt.Sprintf("(%d,1)", i))
			}
			vals = append(vals, "(1,2)", "(90002,-1)")
			exec(t, "INSERT IGNORE INTO cr1_split VALUES "+strings.Join(vals, ","))
			check(t, 3, []castWarningRow{duplicate(90001), duplicate(1)})
		})
		t.Run("composite_and_unique", func(t *testing.T) {
			exec(t, "SET max_error_count=3")
			exec(t, "CREATE TABLE cr1_keys(a INT,b INT,c INT UNIQUE,PRIMARY KEY(a,b))")
			exec(t, "INSERT INTO cr1_keys VALUES (1,2,10)")
			exec(t, "INSERT IGNORE INTO cr1_keys VALUES (1,2,10),(3,4,10),(5,6,50),(5,6,60)")
			check(t, 3, []castWarningRow{
				{"Warning", 1062, "Duplicate entry '(1,2)' for key '(a,b)'"},
				{"Warning", 1062, "Duplicate entry '10' for key 'c'"},
				{"Warning", 1062, "Duplicate entry '(5,6)' for key '(a,b)'"},
			})
		})

		t.Run("ordered_update", func(t *testing.T) {
			for _, limit := range []int{1, 2, 3} {
				t.Run(fmt.Sprint(limit), func(t *testing.T) {
					exec(t, "DROP TABLE IF EXISTS cr1_update")
					exec(t, "CREATE TABLE cr1_update(id INT PRIMARY KEY,n INT,CONSTRAINT ck_n CHECK(n>0))")
					exec(t, "INSERT INTO cr1_update VALUES (1,1),(2,1),(3,1),(4,1)")
					exec(t, fmt.Sprintf("SET max_error_count=%d", limit))
					exec(t, "UPDATE IGNORE cr1_update SET id=CASE WHEN id IN (2,4) THEN 1 ELSE id END,n=CASE WHEN id=3 THEN -1 ELSE n END ORDER BY id")
					want := []castWarningRow{duplicate(1), {"Warning", 3819, "Check constraint 'ck_n' is violated"}, duplicate(1)}
					check(t, len(want), want[:limit])
				})
			}
		})
		t.Run("ordered_update_duplicate_only", func(t *testing.T) {
			for _, limit := range []int{1, 2, 3} {
				t.Run(fmt.Sprint(limit), func(t *testing.T) {
					exec(t, "DROP TABLE IF EXISTS cr1_update_pk")
					exec(t, "CREATE TABLE cr1_update_pk(id INT PRIMARY KEY,n INT)")
					exec(t, "INSERT INTO cr1_update_pk VALUES (1,1),(2,1),(3,1),(4,1),(5,1)")
					exec(t, fmt.Sprintf("SET max_error_count=%d", limit))
					exec(t, "UPDATE IGNORE cr1_update_pk SET id=CASE WHEN id IN (2,5) THEN 1 WHEN id IN (3,4) THEN 9 ELSE id END WHERE id>1 ORDER BY id")
					want := []castWarningRow{duplicate(1), duplicate(9), duplicate(1)}
					check(t, len(want), want[:limit])
				})
			}
		})

		t.Run("failure", func(t *testing.T) {
			exec(t, "SET max_error_count=100")
			exec(t, "CREATE TABLE cr1_failure_src(id INT PRIMARY KEY,s VARCHAR(10))")
			exec(t, "INSERT INTO cr1_failure_src VALUES (1,'-1x'),(2,'2')")
			exec(t, "CREATE TABLE cr1_failure(id INT PRIMARY KEY,n INT,CONSTRAINT ck_n CHECK(n>0),CONSTRAINT ck_hard CHECK(_check_constraint_assert(id<>2,'hard failure')))")
			_, err := conn.ExecContext(ctx, "INSERT IGNORE INTO cr1_failure SELECT id,CAST(s AS SIGNED) FROM cr1_failure_src ORDER BY id")
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 3819, mysqlErr.Number)
			require.Equal(t, []castWarningRow{{"Warning", 1292, "Truncated incorrect INTEGER value: '-1x'"}, {"Error", 3819, "constraint violation: hard failure"}}, readShowWarnings(t, ctx, conn))
		})
	})
}
