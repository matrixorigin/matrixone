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

package sqlintegration

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"

	"github.com/stretchr/testify/require"
)

// Wire contracts for a Year order key in a bounded numeric RANGE frame
// (#33171): the selected key column answers YEAR result metadata while the
// offset executes in the signed integral domain, and the authored ascending
// example returns the equal-peer group and the NULL key group. An INTERVAL
// bound on the same key is rejected during binding for SELECT and EXPLAIN
// alike (#33396); a DATE key keeps its interval frame behavior.
func TestYearNumericRangeWireContracts(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		cn := testutils.RequireCN(t, c, 0)
		db := testutils.OpenCN(t, cn)
		defer db.Close()
		db.SetMaxOpenConns(1)
		defer cleanupSQLIntegration(t, cn, "drop database if exists year_range_wire")
		for _, q := range []string{
			"create database year_range_wire",
			"use year_range_wire",
			"create table y(id int primary key, k year, v int)",
			"insert into y values (1,2020,10),(2,2021,20),(3,2021,30),(4,2022,40),(5,2024,50),(6,NULL,60)",
			"create table dt(id int primary key, d date, v int)",
			"insert into dt values (1,'2020-01-01',10),(2,'2021-01-01',20),(3,'2021-06-30',30),(4,'2023-01-01',40),(5,NULL,50)",
		} {
			testutils.RequireExec(t, ctx, db, q)
		}

		t.Run("year numeric range rows keep year wire metadata", func(t *testing.T) {
			rows, err := db.QueryContext(ctx,
				"select id, k, sum(v) over(order by k range between 1 preceding and current row) s from y order by id")
			require.NoError(t, err)
			defer rows.Close()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, cols, 3)
			require.Equal(t, "INT", cols[0].DatabaseTypeName(), cols[0].Name())
			require.Equal(t, "YEAR", cols[1].DatabaseTypeName(), cols[1].Name())
			// SUM over an exact-value integer reports DECIMAL, as in MySQL.
			require.Equal(t, "DECIMAL", cols[2].DatabaseTypeName(), cols[2].Name())
			n := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
			want := [][]sql.NullInt64{
				{n(1), n(2020), n(10)},
				{n(2), n(2021), n(60)},
				{n(3), n(2021), n(60)},
				{n(4), n(2022), n(90)},
				{n(5), n(2024), n(50)},
				{n(6), {}, n(60)},
			}
			for i, expected := range want {
				require.True(t, rows.Next(), "row %d", i)
				got := make([]sql.NullInt64, len(cols))
				dest := make([]any, len(cols))
				for j := range dest {
					dest[j] = &got[j]
				}
				require.NoError(t, rows.Scan(dest...))
				require.Equal(t, expected, got)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})

		t.Run("year fractional offsets keep value-distance semantics", func(t *testing.T) {
			// Expected rows are the exact oracle (review 6102317432), not a
			// comparison with another rounding path: the signed domain folded
			// 0.75 to 1 and widened these frames.
			n := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
			yearWireRows := func(t *testing.T, query string, want [][]sql.NullInt64) {
				t.Helper()
				rows, err := db.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				cols, err := rows.ColumnTypes()
				require.NoError(t, err)
				require.Len(t, cols, 3)
				require.Equal(t, "INT", cols[0].DatabaseTypeName(), cols[0].Name())
				require.Equal(t, "YEAR", cols[1].DatabaseTypeName(), cols[1].Name())
				require.Equal(t, "DECIMAL", cols[2].DatabaseTypeName(), cols[2].Name())
				for i, expected := range want {
					require.True(t, rows.Next(), "row %d of %s", i, query)
					got := make([]sql.NullInt64, len(cols))
					dest := make([]any, len(cols))
					for j := range dest {
						dest[j] = &got[j]
					}
					require.NoError(t, rows.Scan(dest...))
					require.Equal(t, expected, got)
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}
			yearWireRows(t,
				"select id, k, sum(v) over(order by k range between 0.75 preceding and current row) s from y order by id",
				[][]sql.NullInt64{
					{n(1), n(2020), n(10)},
					{n(2), n(2021), n(50)},
					{n(3), n(2021), n(50)},
					{n(4), n(2022), n(40)},
					{n(5), n(2024), n(50)},
					{n(6), {}, n(60)},
				})
			yearWireRows(t,
				"select id, k, sum(v) over(order by k range between current row and 0.75 following) s from y order by id",
				[][]sql.NullInt64{
					{n(1), n(2020), n(10)},
					{n(2), n(2021), n(50)},
					{n(3), n(2021), n(50)},
					{n(4), n(2022), n(40)},
					{n(5), n(2024), n(50)},
					{n(6), {}, n(60)},
				})
			// 1.75 must not round up to 2: that would add the 2020 row to
			// id=4's frame and return 100 instead of 90.
			yearWireRows(t,
				"select id, k, sum(v) over(order by k range between 1.75 preceding and current row) s from y order by id",
				[][]sql.NullInt64{
					{n(1), n(2020), n(10)},
					{n(2), n(2021), n(60)},
					{n(3), n(2021), n(60)},
					{n(4), n(2022), n(90)},
					{n(5), n(2024), n(50)},
					{n(6), {}, n(60)},
				})
			yearWireRows(t,
				"select id, k, sum(v) over(order by k desc range between 0.75 preceding and current row) s from y order by id",
				[][]sql.NullInt64{
					{n(1), n(2020), n(10)},
					{n(2), n(2021), n(50)},
					{n(3), n(2021), n(50)},
					{n(4), n(2022), n(40)},
					{n(5), n(2024), n(50)},
					{n(6), {}, n(60)},
				})
		})

		t.Run("year fractional and integral prepared offsets share one handle", func(t *testing.T) {
			stmt := testutils.RequirePrepare(t, ctx, db, "select id, sum(v) over(order by k range between ? preceding and current row) s from y order by id")
			defer stmt.Close()
			n := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
			check := func(t *testing.T, param float64, want [][]sql.NullInt64) {
				t.Helper()
				rows, err := stmt.QueryContext(ctx, param)
				require.NoError(t, err)
				defer rows.Close()
				cols, err := rows.ColumnTypes()
				require.NoError(t, err)
				require.Len(t, cols, 2)
				require.Equal(t, "INT", cols[0].DatabaseTypeName(), cols[0].Name())
				require.Equal(t, "DECIMAL", cols[1].DatabaseTypeName(), cols[1].Name())
				for i, expected := range want {
					require.True(t, rows.Next(), "row %d", i)
					got := make([]sql.NullInt64, len(cols))
					dest := make([]any, len(cols))
					for j := range dest {
						dest[j] = &got[j]
					}
					require.NoError(t, rows.Scan(dest...))
					require.Equal(t, expected, got)
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}
			check(t, 0.75, [][]sql.NullInt64{
				{n(1), n(10)}, {n(2), n(50)}, {n(3), n(50)},
				{n(4), n(40)}, {n(5), n(50)}, {n(6), n(60)},
			})
			check(t, 1, [][]sql.NullInt64{
				{n(1), n(10)}, {n(2), n(60)}, {n(3), n(60)},
				{n(4), n(90)}, {n(5), n(50)}, {n(6), n(60)},
			})
			check(t, 1.75, [][]sql.NullInt64{
				{n(1), n(10)}, {n(2), n(60)}, {n(3), n(60)},
				{n(4), n(90)}, {n(5), n(50)}, {n(6), n(60)},
			})
		})

		t.Run("review repro fractional year frame", func(t *testing.T) {
			testutils.RequireExec(t, ctx, db, "create table rf2(id int primary key, k year, v int)")
			testutils.RequireExec(t, ctx, db, "insert into rf2 values (1,2020,10),(2,2021,20)")
			n := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
			for _, tc := range []struct {
				query  string
				s1, s2 int64
			}{
				{"select id, k, sum(v) over(order by k range between 0.75 preceding and current row) s from rf2 order by id", 10, 20},
				{"select id, k, sum(v) over(order by k range between 1 preceding and current row) s from rf2 order by id", 10, 30},
			} {
				rows, err := db.QueryContext(ctx, tc.query)
				require.NoError(t, err, tc.query)
				func() {
					defer rows.Close()
					for i, want := range []sql.NullInt64{n(tc.s1), n(tc.s2)} {
						require.True(t, rows.Next(), "row %d", i)
						var id int64
						var s sql.NullInt64
						require.NoError(t, rows.Scan(&id, new(any), &s))
						require.Equal(t, int64(i+1), id)
						require.Equal(t, want, s)
					}
					require.False(t, rows.Next())
					require.NoError(t, rows.Err())
				}()
			}
		})

		t.Run("year integer boundary precision keeps frame membership", func(t *testing.T) {
			// The exact side of the integer threshold decides membership
			// (review 6102317432 follow-up): 0.999999999999 PRECEDING stays
			// below the 1 threshold while 1 PRECEDING reaches it, mirrored on
			// the end bound where 1.000000000001 crosses it and 1 does not.
			// Prepared bounds must keep those distances when the exact decimal
			// parameter changes between executions of one handle, at every
			// admitted scale: a 20-digit literal binds as decimal128 beyond
			// binary FP precision, and a typed DECIMAL(65,20) parameter binds
			// as decimal256, which floor/ceiling still reduce exactly.
			testutils.RequireExec(t, ctx, db, "create table rf3(id int primary key, k year, v int)")
			testutils.RequireExec(t, ctx, db, "insert into rf3 values (1,2020,10),(2,2021,20)")
			n := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
			for _, tc := range []struct {
				query string
				s     []sql.NullInt64
			}{
				{"select id, sum(v) over(order by k range between 0.999999999999 preceding and current row) s from rf3 order by id", []sql.NullInt64{n(10), n(20)}},
				{"select id, sum(v) over(order by k range between 0.99999999999999999999 preceding and current row) s from rf3 order by id", []sql.NullInt64{n(10), n(20)}},
				{"select id, sum(v) over(order by k range between 1 preceding and current row) s from rf3 order by id", []sql.NullInt64{n(10), n(30)}},
				{"select id, sum(v) over(order by k range between unbounded preceding and 1.000000000001 preceding) s from rf3 order by id", []sql.NullInt64{{}, {}}},
				{"select id, sum(v) over(order by k range between unbounded preceding and 1.00000000000000000001 preceding) s from rf3 order by id", []sql.NullInt64{{}, {}}},
				{"select id, sum(v) over(order by k range between unbounded preceding and 1 preceding) s from rf3 order by id", []sql.NullInt64{{}, n(10)}},
				{"select id, sum(v) over(order by k range between 0.999999999999 following and unbounded following) s from rf3 order by id", []sql.NullInt64{n(20), {}}},
			} {
				rows, err := db.QueryContext(ctx, tc.query)
				require.NoError(t, err, tc.query)
				func() {
					defer rows.Close()
					for i, want := range tc.s {
						require.True(t, rows.Next(), "row %d of %s", i, tc.query)
						var id int64
						var s sql.NullInt64
						require.NoError(t, rows.Scan(&id, &s))
						require.Equal(t, int64(i+1), id, tc.query)
						require.Equal(t, want, s, tc.query)
					}
					require.False(t, rows.Next())
					require.NoError(t, rows.Err())
				}()
			}
			testutils.RequireExec(t, ctx, db,
				"PREPARE ststart FROM 'SELECT id, SUM(v) OVER(ORDER BY k RANGE BETWEEN ? PRECEDING AND CURRENT ROW) AS s FROM rf3 ORDER BY id'")
			defer testutils.RequireExec(t, ctx, db, "DEALLOCATE PREPARE ststart")
			for _, tc := range []struct {
				param string
				want  []sql.NullInt64
			}{
				{"0.999999999999", []sql.NullInt64{n(10), n(20)}},
				{"0.99999999999999999999", []sql.NullInt64{n(10), n(20)}},
				{"CAST(0.99999999999999999999 AS DECIMAL(65,20))", []sql.NullInt64{n(10), n(20)}},
				{"1", []sql.NullInt64{n(10), n(30)}},
				{"1.000000000001", []sql.NullInt64{n(10), n(30)}},
			} {
				testutils.RequireExec(t, ctx, db, "SET @p = "+tc.param)
				rows, err := db.QueryContext(ctx, "EXECUTE ststart USING @p")
				require.NoError(t, err, tc.param)
				func() {
					defer rows.Close()
					for i, want := range tc.want {
						require.True(t, rows.Next(), "row %d @p=%s", i, tc.param)
						var id int64
						var s sql.NullInt64
						require.NoError(t, rows.Scan(&id, &s))
						require.Equal(t, int64(i+1), id, tc.param)
						require.Equal(t, want, s, tc.param)
					}
					require.False(t, rows.Next())
					require.NoError(t, rows.Err())
				}()
			}
			testutils.RequireExec(t, ctx, db,
				"PREPARE stend FROM 'SELECT id, SUM(v) OVER(ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND ? PRECEDING) AS s FROM rf3 ORDER BY id'")
			defer testutils.RequireExec(t, ctx, db, "DEALLOCATE PREPARE stend")
			for _, tc := range []struct {
				param string
				want  []sql.NullInt64
			}{
				{"1.000000000001", []sql.NullInt64{{}, {}}},
				{"1.00000000000000000001", []sql.NullInt64{{}, {}}},
				{"CAST(1.00000000000000000001 AS DECIMAL(65,20))", []sql.NullInt64{{}, {}}},
				{"1", []sql.NullInt64{{}, n(10)}},
				{"0.999999999999", []sql.NullInt64{{}, n(10)}},
			} {
				testutils.RequireExec(t, ctx, db, "SET @p = "+tc.param)
				rows, err := db.QueryContext(ctx, "EXECUTE stend USING @p")
				require.NoError(t, err, tc.param)
				func() {
					defer rows.Close()
					for i, want := range tc.want {
						require.True(t, rows.Next(), "row %d @p=%s", i, tc.param)
						var id int64
						var s sql.NullInt64
						require.NoError(t, rows.Scan(&id, &s))
						require.Equal(t, int64(i+1), id, tc.param)
						require.Equal(t, want, s, tc.param)
					}
					require.False(t, rows.Next())
					require.NoError(t, rows.Err())
				}()
			}
		})

		t.Run("year negative prepared bound rejects and recovers one handle", func(t *testing.T) {
			// The integer-distance reduction must not lift a negative offset
			// across zero (review 6103000588): a prepared -0.1 bound takes the
			// established non-negative RANGE rejection in both rounding
			// orientations, the same handle stays usable afterwards, typed
			// DECIMAL(65,20) parameters reject the same way, and valid
			// fractional/integral offsets keep their exact rows.
			testutils.RequireExec(t, ctx, db, "create table rf4(id int primary key, k year, v int)")
			testutils.RequireExec(t, ctx, db, "insert into rf4 values (1,2020,10),(2,2021,20)")
			n := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
			rejected := func(t *testing.T, err error) {
				t.Helper()
				require.Error(t, err, "negative RANGE offset must be rejected")
				require.ErrorContains(t, err,
					"window RANGE frame bound must be a finite non-negative numeric value")
			}
			checkRows := func(t *testing.T, label string, rows *sql.Rows, want []sql.NullInt64) {
				t.Helper()
				defer rows.Close()
				for i, w := range want {
					require.True(t, rows.Next(), "row %d of %s", i, label)
					var id int64
					var s sql.NullInt64
					require.NoError(t, rows.Scan(&id, &s))
					require.Equal(t, int64(i+1), id, label)
					require.Equal(t, w, s, label)
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}
			testutils.RequireExec(t, ctx, db,
				"PREPARE stn1 FROM 'SELECT id, SUM(v) OVER(ORDER BY k RANGE BETWEEN ? PRECEDING AND CURRENT ROW) AS s FROM rf4 ORDER BY id'")
			defer testutils.RequireExec(t, ctx, db, "DEALLOCATE PREPARE stn1")
			for _, tc := range []struct {
				param string
				fail  bool
				want  []sql.NullInt64
			}{
				{"-0.1", true, nil},
				{"CAST(-0.7 AS DECIMAL(65,20))", true, nil},
				{"CAST(-1.7 AS DECIMAL(65,20))", true, nil},
				{"0.75", false, []sql.NullInt64{n(10), n(20)}},
				{"1", false, []sql.NullInt64{n(10), n(30)}},
				{"CAST(0.99999999999999999999 AS DECIMAL(65,20))", false, []sql.NullInt64{n(10), n(20)}},
			} {
				testutils.RequireExec(t, ctx, db, "SET @p = "+tc.param)
				rows, err := db.QueryContext(ctx, "EXECUTE stn1 USING @p")
				if tc.fail {
					rejected(t, err)
					continue
				}
				require.NoError(t, err, tc.param)
				checkRows(t, "stn1 @p="+tc.param, rows, tc.want)
			}
			testutils.RequireExec(t, ctx, db,
				"PREPARE stn2 FROM 'SELECT id, SUM(v) OVER(ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND ? PRECEDING) AS s FROM rf4 ORDER BY id'")
			defer testutils.RequireExec(t, ctx, db, "DEALLOCATE PREPARE stn2")
			for _, tc := range []struct {
				param string
				fail  bool
				want  []sql.NullInt64
			}{
				{"-0.1", true, nil},
				{"CAST(-0.7 AS DECIMAL(65,20))", true, nil},
				{"0.1", false, []sql.NullInt64{{}, n(10)}},
				{"0.75", false, []sql.NullInt64{{}, n(10)}},
				{"1", false, []sql.NullInt64{{}, n(10)}},
			} {
				testutils.RequireExec(t, ctx, db, "SET @p = "+tc.param)
				rows, err := db.QueryContext(ctx, "EXECUTE stn2 USING @p")
				if tc.fail {
					rejected(t, err)
					continue
				}
				require.NoError(t, err, tc.param)
				checkRows(t, "stn2 @p="+tc.param, rows, tc.want)
			}
			// Parameter binding mode: the binary-protocol prepared statement
			// rejects the negative value on the affected END orientation and
			// recovers on the same handle with distinct positive results.
			stmt := testutils.RequirePrepare(t, ctx, db, "SELECT id, SUM(v) OVER(ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND ? PRECEDING) AS s FROM rf4 ORDER BY id")
			defer stmt.Close()
			negativeRows, err := stmt.QueryContext(ctx, -0.1)
			if negativeRows != nil {
				func() {
					defer negativeRows.Close()
					require.NoError(t, negativeRows.Err())
				}()
			}
			rejected(t, err)
			rows, err := stmt.QueryContext(ctx, 0.75)
			require.NoError(t, err)
			checkRows(t, "binary end @p=0.75", rows, []sql.NullInt64{{}, n(10)})
			rows, err = stmt.QueryContext(ctx, 1.25)
			require.NoError(t, err)
			checkRows(t, "binary end @p=1.25", rows, []sql.NullInt64{{}, {}})
		})

		rejected := func(t *testing.T, q string) {
			t.Helper()
			_, err := db.ExecContext(ctx, q)
			require.Error(t, err, q)
			var sqlErr *mysql.MySQLError
			require.True(t, errors.As(err, &sqlErr), "%v (%s)", err, q)
			require.EqualValues(t, 1064, sqlErr.Number, q)
			require.Equal(t, "42000", string(sqlErr.SQLState[:]), q)
			require.ErrorContains(t, err,
				"Window '<unnamed window>' with RANGE frame has ORDER BY expression of numeric type, INTERVAL bound value not allowed", q)
		}
		t.Run("year interval bound rejected on select", func(t *testing.T) {
			rejected(t, "select id, sum(v) over(order by k range between interval 1 year preceding and current row) from y order by id")
		})
		t.Run("year interval bound rejected on explain", func(t *testing.T) {
			rejected(t, "explain select id, sum(v) over(order by k range between interval 1 year preceding and current row) from y")
		})

		t.Run("date interval bound positive control", func(t *testing.T) {
			rows, err := db.QueryContext(ctx,
				"select id, d, sum(v) over(order by d range between interval 1 year preceding and current row) s from dt order by id")
			require.NoError(t, err)
			defer rows.Close()
			cols, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, cols, 3)
			require.Equal(t, "INT", cols[0].DatabaseTypeName(), cols[0].Name())
			require.Equal(t, "DATE", cols[1].DatabaseTypeName(), cols[1].Name())
			// SUM over an exact-value integer reports DECIMAL, as in MySQL.
			require.Equal(t, "DECIMAL", cols[2].DatabaseTypeName(), cols[2].Name())
			str := func(v string) sql.NullString { return sql.NullString{String: v, Valid: true} }
			want := [][]sql.NullString{
				{str("1"), str("2020-01-01"), str("10")},
				{str("2"), str("2021-01-01"), str("30")},
				{str("3"), str("2021-06-30"), str("50")},
				{str("4"), str("2023-01-01"), str("40")},
				{str("5"), {}, str("50")},
			}
			for i, expected := range want {
				require.True(t, rows.Next(), "row %d", i)
				got := make([]sql.NullString, len(cols))
				dest := make([]any, len(cols))
				for j := range dest {
					dest[j] = &got[j]
				}
				require.NoError(t, rows.Scan(dest...))
				require.Equal(t, expected, got)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
	})
}
